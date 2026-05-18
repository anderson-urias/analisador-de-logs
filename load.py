import sys
import glob
import logging
import numpy as np
import pandas as pd
import pyarrow.dataset as ds
from pathlib import Path
from typing import Optional
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).parent))

from common.logger_config import setup_logger
from common.db_utils import query_df

logger = setup_logger("pipeline.load")

BASE_DIR = str(Path(__file__).parent)
SILVER_DIR = str(Path(BASE_DIR) / "data" / "data_silver" / "web_server_logs")
GOLD_DIR = str(Path(BASE_DIR) / "data" / "data_gold")
ENTITY_NAME = "web_server_logs"


# =============================================================================
# FUNÇÕES DE SUPORTE
# =============================================================================

def classificar_hostname(hostname: str, ip: str) -> str:
    """Classifica o hostname em uma categoria de origem."""
    h = str(hostname).lower()
    if h == str(ip).lower() or h == "":
        return "Desconhecido"
    if any(x in h for x in ["msnbot", "search.msn.com"]):
        return "Bot - Bing"
    if any(x in h for x in ["googlebot", "google.com", "crawl.google"]):
        return "Bot - Google"
    if "ahrefs.com" in h:
        return "Bot - Ahrefs"
    if any(x in h for x in ["amazonaws.com", "ovh.net", "hetzner", "vultr", "linode", "digitalocean"]):
        return "Cloud / Datacenter"
    if h.endswith(".ir"):
        return "Rede Iraniana"
    return "Internacional"


def extrair_prefixo_endpoint(endpoint: str) -> str:
    """Extrai o prefixo do caminho da URL (ex: /product/123 → /product/)."""
    try:
        path = urlparse(str(endpoint)).path
        parts = [p for p in path.split("/") if p]
        if not parts:
            return "/"
        return f"/{parts[0]}/"
    except Exception:
        return "/"


def extrair_id_produto(endpoint: str) -> Optional[str]:
    """Extrai o ID numérico de endpoints /product/{ID}/."""
    try:
        path = urlparse(str(endpoint)).path
        parts = [p for p in path.split("/") if p]
        if len(parts) >= 2 and parts[0] == "product" and parts[1].isdigit():
            return parts[1]
        return None
    except Exception:
        return None


def get_silver_files() -> list:
    pattern = str(Path(SILVER_DIR) / "**" / "*.parquet")
    return sorted(glob.glob(pattern, recursive=True))


def load_silver(files: list) -> pd.DataFrame:
    logger.info(f"📂 Lendo {len(files)} arquivos Silver...")
    dataset = ds.dataset(files, format="parquet")
    df = dataset.to_table().to_pandas()
    logger.info(f"   → {len(df):,} registros carregados")
    return df


def load_hostnames() -> pd.DataFrame:
    return query_df(BASE_DIR, "SELECT client, hostname FROM hostnames")


def save_gold(df: pd.DataFrame, name: str) -> None:
    Path(GOLD_DIR).mkdir(parents=True, exist_ok=True)
    path = str(Path(GOLD_DIR) / f"{name}.parquet")
    df.to_parquet(path, index=False, compression="snappy")
    logger.info(f"💾 Gold salvo: {path} ({len(df):,} linhas)")


# =============================================================================
# CLASSE CARREGADOR (POO)
# =============================================================================

class Carregador:
    """Responsável por ler a camada Silver, enriquecer e gerar a camada Gold (KPIs)."""

    def __init__(self, base_dir: str):
        self.base_dir = base_dir

    def enriquecer(self, df: pd.DataFrame, hostnames: pd.DataFrame) -> pd.DataFrame:
        """Faz JOIN com a tabela de hostnames e classifica a origem de cada IP."""
        df = df.merge(hostnames, left_on="ip_proxy", right_on="client", how="left")
        df["hostname"] = df["hostname"].fillna(df["ip_proxy"])
        logger.info(f"   → {len(df):,} registros após merge com hostnames")
        h = df["hostname"].str.lower().fillna("")
        ip_lower = df["ip_proxy"].str.lower()
        conditions = [
            (h == ip_lower) | (h == ""),
            h.str.contains(r"msnbot|search\.msn\.com", regex=True, na=False),
            h.str.contains(r"googlebot|google\.com|crawl\.google", regex=True, na=False),
            h.str.contains(r"ahrefs\.com", regex=True, na=False),
            h.str.contains(r"amazonaws\.com|ovh\.net|hetzner|vultr|linode|digitalocean", regex=True, na=False),
            h.str.endswith(".ir", na=False),
        ]
        choices = [
            "Desconhecido",
            "Bot - Bing",
            "Bot - Google",
            "Bot - Ahrefs",
            "Cloud / Datacenter",
            "Rede Iraniana",
        ]
        df["origem"] = np.select(conditions, choices, default="Internacional")
        df["endpoint_prefixo"] = df["endpoint"].apply(extrair_prefixo_endpoint)
        df["produto_id"] = df["endpoint"].apply(extrair_id_produto)
        return df

    def gerar_kpis(self, df: pd.DataFrame) -> None:
        logger.info("📊 Gerando KPIs...")

        # 1. Top IPs por volume
        kpi_top_ips = (
            df.groupby(["ip_proxy", "hostname", "origem"])
            .size()
            .reset_index(name="total_requisicoes")
            .sort_values("total_requisicoes", ascending=False)
            .head(1000)
        )
        save_gold(kpi_top_ips, "kpi_top_ips")

        # 2. Distribuição de status HTTP por dia
        df["data"] = df["timestamp"].dt.date.astype(str)
        kpi_status = (
            df.groupby(["data", "status_code"])
            .size()
            .reset_index(name="total")
            .sort_values(["data", "total"], ascending=[True, False])
        )
        save_gold(kpi_status, "kpi_status_codes")

        # 3. Tráfego por tipo de dispositivo
        kpi_device = (
            df.groupby("device_type")
            .size()
            .reset_index(name="total")
            .sort_values("total", ascending=False)
        )
        save_gold(kpi_device, "kpi_device_type")

        # 4. Top bots por hostname
        bots_df = df[df["device_type"] == "Bot"]
        kpi_bots = (
            bots_df.groupby(["hostname", "origem"])
            .size()
            .reset_index(name="total_requisicoes")
            .sort_values("total_requisicoes", ascending=False)
            .head(100)
        )
        save_gold(kpi_bots, "kpi_top_bots")

        # 5. Top prefixos de endpoint
        kpi_endpoints = (
            df.groupby("endpoint_prefixo")
            .size()
            .reset_index(name="total")
            .sort_values("total", ascending=False)
            .head(50)
        )
        save_gold(kpi_endpoints, "kpi_endpoints")

        # 6. Tráfego por hora do dia
        df["hora"] = df["timestamp"].dt.hour
        kpi_hourly = (
            df.groupby("hora")
            .size()
            .reset_index(name="total")
            .sort_values("hora")
        )
        save_gold(kpi_hourly, "kpi_hourly_traffic")

        # 7. Produtos mais acessados
        produtos_df = df[df["produto_id"].notna()]
        kpi_products = (
            produtos_df.groupby("produto_id")
            .size()
            .reset_index(name="total_acessos")
            .sort_values("total_acessos", ascending=False)
            .head(200)
        )
        save_gold(kpi_products, "kpi_top_products")

        # 8. Endpoints com mais 404
        kpi_404 = (
            df[df["status_code"] == 404]
            .groupby("endpoint")
            .size()
            .reset_index(name="total_404")
            .sort_values("total_404", ascending=False)
            .head(100)
        )
        save_gold(kpi_404, "kpi_error_404")

        logger.info("✅ Todos os KPIs gerados com sucesso")


# =============================================================================
# MAIN
# =============================================================================

def main():
    logger.info("=" * 60)
    logger.info("📦 INICIANDO LOAD: Silver → Gold")

    files = get_silver_files()
    if not files:
        logger.warning("⚠️  Nenhum arquivo Silver encontrado. Rode o transform.py primeiro.")
        return

    df = load_silver(files)
    hostnames = load_hostnames()

    carregador = Carregador(BASE_DIR)
    try:
        df = carregador.enriquecer(df, hostnames)
        carregador.gerar_kpis(df)
    except Exception as e:
        logger.error(f"❌ Erro na geração de KPIs: {e}")
        raise

    logger.info(f"🎉 Gold disponível em: {GOLD_DIR}")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
