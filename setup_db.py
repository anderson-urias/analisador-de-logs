import sys
import logging
import pandas as pd
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from common.logger_config import setup_logger
from common.db_utils import execute_ddl, bulk_insert, get_db_path

logger = setup_logger("pipeline.setup_db")

BASE_DIR = str(Path(__file__).parent)
HOSTNAME_CSV = str(Path(BASE_DIR) / "data" / "data_bronze" / "client_hostname.csv")

DDL_HOSTNAMES = """
CREATE TABLE IF NOT EXISTS hostnames (
    client       TEXT PRIMARY KEY,
    hostname     TEXT,
    alias_list   TEXT,
    address_list TEXT
)
"""

DDL_IP_BLACKLIST = """
CREATE TABLE IF NOT EXISTS ip_blacklist (
    ip         TEXT PRIMARY KEY,
    reason     TEXT,
    added_at   TEXT DEFAULT (CURRENT_TIMESTAMP)
)
"""


def load_hostnames(base_dir: str) -> None:
    logger.info(f"📖 Lendo {HOSTNAME_CSV}")
    df = pd.read_csv(HOSTNAME_CSV, dtype=str).fillna("")

    # Normaliza nomes de colunas
    df.columns = ["client", "hostname", "alias_list", "address_list"]
    logger.info(f"   → {len(df):,} registros lidos")

    # Remove duplicatas pelo IP (client é PK)
    before = len(df)
    df = df.drop_duplicates(subset="client")
    removed = before - len(df)
    if removed > 0:
        logger.warning(f"   → {removed} duplicata(s) removida(s) pelo IP (client)")

    bulk_insert(base_dir, "hostnames", df, if_exists="replace")


def main():
    logger.info("=" * 60)
    logger.info("🗄️  INICIANDO SETUP DO BANCO DE CONTROLE")

    try:
        execute_ddl(BASE_DIR, DDL_HOSTNAMES)
        logger.info("✅ Tabela 'hostnames' pronta")

        execute_ddl(BASE_DIR, DDL_IP_BLACKLIST)
        logger.info("✅ Tabela 'ip_blacklist' pronta")

        load_hostnames(BASE_DIR)
    except Exception as e:
        logger.error(f"❌ Erro no setup do banco: {e}")
        raise

    logger.info(f"🎉 Banco DuckDB criado em: {get_db_path(BASE_DIR)}")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
