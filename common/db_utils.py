import duckdb
import pandas as pd
from pathlib import Path
from common.logger_config import setup_logger

logger = setup_logger("common.db_utils")


def get_db_path(base_dir: str) -> str:
    return str(Path(base_dir) / "data" / "control.db")


def get_connection(base_dir: str) -> duckdb.DuckDBPyConnection:
    db_path = get_db_path(base_dir)
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(db_path)


def execute_ddl(base_dir: str, sql: str) -> None:
    logger.debug(f"DDL: {sql.strip()}")
    try:
        conn = get_connection(base_dir)
        conn.execute(sql)
        conn.close()
    except Exception as e:
        logger.error(f"❌ Erro ao executar DDL: {e}")
        raise


def bulk_insert(base_dir: str, table: str, df: pd.DataFrame, if_exists: str = "replace") -> None:
    try:
        conn = get_connection(base_dir)
        if if_exists == "replace":
            conn.execute(f"DELETE FROM {table}")
        conn.register("_tmp", df)
        conn.execute(f"INSERT INTO {table} SELECT * FROM _tmp")
        conn.close()
        logger.info(f"💾 {len(df)} linhas inseridas em '{table}'")
    except Exception as e:
        logger.error(f"❌ Erro ao inserir em '{table}': {e}")
        raise


def query_df(base_dir: str, sql: str, params: tuple = ()) -> pd.DataFrame:
    logger.debug(f"Query: {sql.strip()}")
    conn = get_connection(base_dir)
    result = conn.execute(sql, list(params)).df()
    conn.close()
    return result
