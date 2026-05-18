import os
import glob
import pandas as pd
from pathlib import Path
from common.logger_config import setup_logger

logger = setup_logger("common.transform_utils")

def get_bronze_files(input_file_pattern: str, base_dir: str) -> list[str]:
    bronze_dir = os.path.join(base_dir, "data", "data_bronze")
    search_path = os.path.join(bronze_dir, input_file_pattern)
    files = sorted(glob.glob(search_path))
    logger.info(f"🔍 Buscando Bronze: {search_path} → {len(files)} arquivo(s) encontrado(s)")
    return files

def save_silver_chunk(df: pd.DataFrame, entity_name: str, file_name: str, base_dir: str, partition_date: str = None):
    """
    partition_date: string no formato 'DD-MM-YYYY'. Se fornecido, salva em subpastas dia=/mes=/ano=.
    """
    local_dir = os.path.join(base_dir, "data", "data_silver", entity_name)

    if partition_date:
        date = pd.to_datetime(partition_date, format='%Y-%m-%d', errors='coerce')
        local_dir = os.path.join(
            local_dir,
            f"ano={date.year}",
            f"mes={date.month:02d}",
            f"dia={date.day:02d}"
        )

    if df.empty:
        logger.warning(f"⚠️  DataFrame vazio — chunk '{file_name}' não será salvo.")
        return

    os.makedirs(local_dir, exist_ok=True)

    path = os.path.join(local_dir, file_name)
    df.to_parquet(path, index=False, compression='snappy')
    logger.info(f"💾 Local Salvo: {path}")