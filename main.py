"""
Orquestrador da pipeline de auditoria de logs de acesso.

Ordem de execução:
    1. setup_db  — cria o banco de controle SQLite e importa os dados de referência
    2. transform — processa o access.log (Bronze → Silver)
    3. load      — agrega os dados Silver em KPIs (Silver → Gold)

Para visualizar o dashboard após rodar este script:
    streamlit run dashboard.py
"""

import sys
import time
import logging
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from common.logger_config import setup_logger

logger = setup_logger("pipeline.main")


def run_setup_db():
    import setup_db
    setup_db.main()


def run_transform():
    import transform
    transform.main()


def run_load():
    import load
    load.main()


def main():
    start = time.time()
    logger.info("=" * 60)
    logger.info("🚀 INICIANDO PIPELINE COMPLETA")
    logger.info("=" * 60)

    try:
        logger.info("\n[1/3] Banco de controle...")
        run_setup_db()
    except Exception as e:
        logger.error(f"❌ Falha em setup_db: {e}")
        sys.exit(1)

    try:
        logger.info("\n[2/3] Transform (Bronze → Silver)...")
        run_transform()
    except Exception as e:
        logger.error(f"❌ Falha em transform: {e}")
        sys.exit(1)

    try:
        logger.info("\n[3/3] Load (Silver → Gold)...")
        run_load()
    except Exception as e:
        logger.error(f"❌ Falha em load: {e}")
        sys.exit(1)

    elapsed = time.time() - start
    logger.info("=" * 60)
    logger.info(f"✅ Pipeline concluída em {elapsed:.1f}s")
    logger.info("   Para visualizar o dashboard, execute:")
    logger.info("   streamlit run dashboard.py")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
