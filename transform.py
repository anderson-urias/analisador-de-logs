import sys
import logging
import pandas as pd
from pathlib import Path
from dataclasses import dataclass
from typing import Optional
import pyarrow

# Importações comuns

sys.path.insert(0, str(Path(__file__).parent.parent))

# Logger
try:
    from common.logger_config import setup_logger
    # Nome genérico para template, ajuste ao copiar
    logger = setup_logger("pipeline.transform")
except ImportError:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("transform")

from common.transform_utils import get_bronze_files, save_silver_chunk 

ENTITY_NAME = "web_server_logs" 
INPUT_FILE_PATTERN = "access.log" 
CHUNK_SIZE = 50000
BASE_DIR = str(Path(__file__).parent)

def renomeia_colunas(df):
    df.columns = ["ip_proxy", "identd", "user", "timestamp", "time_zone", "request", "status_code", "response_size", "referer", "user_agent", "ip_client"]
    return df

def casting_timestamp(df):
    df['timestamp'] = pd.to_datetime(df['timestamp'], format='[%d/%b/%Y:%H:%M:%S', errors='coerce')
    nat_count = df['timestamp'].isna().sum()
    if nat_count > 0:
        logger.warning(f"⚠️  {nat_count} timestamp(s) inválido(s) convertido(s) para NaT.")
    df = df.drop(columns=['time_zone'])
    return df

def transform_requests(df):
    df['method'] = df['request'].str.split().str[0]

    df['endpoint'] = df['request'].str.split().str[1]

    df['protocol'] = df['request'].str.split().str[2]

    df = df.drop(columns=['request'])
    return df

def extrai_browser(user_agent):
    ua = str(user_agent)
    if 'Chrome' in ua:
        return 'Chrome'
    elif 'Firefox' in ua:
        return 'Firefox'
    elif 'Safari' in ua and 'Chrome' not in ua:
        return 'Safari'
    elif 'Edge' in ua:
        return 'Edge'
    else:
        return 'Other'

def extrai_browser_version(user_agent, browser):
    ua = str(user_agent)
    try:
        if browser == 'Chrome':
            return ua.split('Chrome/')[1].split()[0]
        elif browser == 'Firefox':
            return ua.split('Firefox/')[1].split()[0]
        elif browser == 'Safari':
            if 'Version/' in ua:
                return ua.split('Version/')[1].split()[0]
            return 'Unknown'
        elif browser == 'Edge':
            return ua.split('Edge/')[1].split()[0]
        else:
            return 'Unknown'
    except IndexError:
        logger.debug(f"Versão de browser não encontrada para: {ua[:80]}")
        return 'Unknown'

def extrai_os(user_agent):
    ua = str(user_agent)
    if 'Windows' in ua:
        return 'Windows'
    elif 'Mac OS X' in ua:
        return 'MacOS'
    elif 'Linux' in ua:
        return 'Linux'
    elif 'Android' in ua:
        return 'Android'
    elif 'iPhone' in ua or 'iPad' in ua:
        return 'iOS'
    else:
        return 'Other'

def extrai_dispositivo(user_agent):
    ua = str(user_agent)
    
    # Bots primeiro
    if any(x in ua.lower() for x in ['bot', 'crawler', 'spider', 'slurp', 'scraper']):
        return 'Bot'
    
    # Tablets (antes do mobile — Android sem "Mobile" = tablet)
    if 'iPad' in ua or 'Tablet' in ua or ('Android' in ua and 'Mobile' not in ua):
        return 'Tablet'
    
    # Mobile
    if 'Mobile' in ua or 'iPhone' in ua or 'Android' in ua:
        return 'Mobile'
    
    return 'Desktop'

def transform_chunk(df_chunk: pd.DataFrame) -> pd.DataFrame:
    
    # Aplicar as transformações em sequência
    df_chunk = renomeia_colunas(df_chunk)
    df_chunk = casting_timestamp(df_chunk)
    df_chunk = transform_requests(df_chunk)
    df_chunk['browser'] = df_chunk['user_agent'].apply(extrai_browser)
    df_chunk['browser_version'] = df_chunk.apply(lambda row: extrai_browser_version(row['user_agent'], row['browser']), axis=1)
    df_chunk['os'] = df_chunk['user_agent'].apply(extrai_os)
    df_chunk['device_type'] = df_chunk['user_agent'].apply(extrai_dispositivo) 
    df_chunk = df_chunk.drop(columns=['user_agent'])                                                                                       

    return df_chunk


# =============================================================================
# CAMADA DE POO: EntidadeLog, Leitor e Processador
# =============================================================================


@dataclass
class EntidadeLog:
    """Representa o schema Silver de um registro de log de acesso ao servidor web."""
    ip_proxy: str
    identd: str
    user: str
    timestamp: str
    status_code: int
    response_size: str
    referer: str
    ip_client: str
    # Campos derivados pelo Processador
    method: Optional[str] = None
    endpoint: Optional[str] = None
    protocol: Optional[str] = None
    browser: Optional[str] = None
    browser_version: Optional[str] = None
    os: Optional[str] = None
    device_type: Optional[str] = None


class Leitor:
    """Responsável por ler o arquivo de log bruto (Bronze) em chunks."""

    def __init__(self, file_path: str, chunk_size: int = CHUNK_SIZE):
        self.file_path = file_path
        self.chunk_size = chunk_size

    def ler_chunks(self):
        """Itera sobre o arquivo retornando DataFrames com chunk_size linhas cada."""
        return pd.read_csv(
            self.file_path,
            sep=' ',
            header=None,
            chunksize=self.chunk_size,
            on_bad_lines='skip',
        )


class Processador:
    """Responsável por transformar chunks brutos em registros estruturados (Silver)."""

    def __init__(self, entity_name: str, base_dir: str):
        self.entity_name = entity_name
        self.base_dir = base_dir
        self._entity_logged = False

    def processar(self, df_chunk: pd.DataFrame) -> pd.DataFrame:
        """Aplica todas as transformações de limpeza e enriquecimento a um chunk."""
        df_silver = transform_chunk(df_chunk)
        if not self._entity_logged and not df_silver.empty:
            row = df_silver.iloc[0]
            entidade = EntidadeLog(
                ip_proxy=row["ip_proxy"],
                identd=row["identd"],
                user=row["user"],
                timestamp=row["timestamp"],
                status_code=row["status_code"],
                response_size=row["response_size"],
                referer=row["referer"],
                ip_client=row["ip_client"],
                method=row["method"],
                endpoint=row["endpoint"],
                protocol=row["protocol"],
                browser=row["browser"],
                browser_version=row["browser_version"],
                os=row["os"],
                device_type=row["device_type"],
            )
            logger.info(
                f"✅ POO - EntidadeLog: {entidade.ip_proxy} | "
                f"{entidade.method} {entidade.endpoint} | HTTP {entidade.status_code}"
            )
            self._entity_logged = True
        return df_silver

    def salvar(self, df_silver: pd.DataFrame, file_name: str, partition_date: str) -> None:
        """Persiste o chunk processado como parquet particionado por data."""
        save_silver_chunk(
            df_silver,
            self.entity_name,
            file_name,
            self.base_dir,
            partition_date=partition_date,
        )


def main():
    logger.info("="*60)
    logger.info(f"🔨 INICIANDO TRANSFORM: {ENTITY_NAME}")
    
    # Busca arquivos usando a função comum e o padrão definido
    files = get_bronze_files(INPUT_FILE_PATTERN, BASE_DIR)
    
    if not files:
        logger.warning(f"⚠️  Nenhum arquivo encontrado para o padrão: {INPUT_FILE_PATTERN}")
        logger.warning("   Verifique se o Extract rodou corretamente.")
        return

    total_rows = 0
    processador = Processador(ENTITY_NAME, BASE_DIR)

    for file_path in files:
        logger.info(f"📖 Processando arquivo: {file_path}")
        
        try:
            leitor = Leitor(file_path, CHUNK_SIZE)

            for i, chunk in enumerate(leitor.ler_chunks()):
                # 1. Transformar (via Processador)
                df_silver = processador.processar(chunk)

                # 2. Salvar particionado por data
                base_name = Path(file_path).stem
                date_col = df_silver['timestamp'].dt.date.astype(str)

                for j, (date, df_partition) in enumerate(df_silver.groupby(date_col, dropna=False)):
                    if pd.isna(date):
                        logger.warning(f"⚠️  Ignorando {len(df_partition)} linhas com timestamp inválido.")
                        continue
                    out_name = f"{base_name}_silver_c{i}_p{j}.parquet"
                    processador.salvar(df_partition, out_name, str(date))

                total_rows += len(df_silver)
                
        except Exception as e:
            logger.error(f"❌ Erro ao processar {file_path}: {e}")
            continue

    logger.info(f"🎉 Sucesso! Total registros processados: {total_rows}")
    logger.info("="*60)

if __name__ == "__main__":
    main()
    print(BASE_DIR)
