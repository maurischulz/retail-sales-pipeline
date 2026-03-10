"""
config.py — Configurações centralizadas do pipeline.
Altere aqui volumes de dados, paths e parâmetros do Spark.
"""
from pathlib import Path

# ── Paths ─────────────────────────────────────────────────────────────────────
BASE_DIR = Path(__file__).parent
DATA_RAW = BASE_DIR / "data" / "raw"
DATA_PROCESSED = BASE_DIR / "data" / "processed"
DB_PATH = str(DATA_PROCESSED / "warehouse.duckdb")

# ── Volumes de dados sintéticos ───────────────────────────────────────────────
NUM_CUSTOMERS = 200
NUM_PRODUCTS = 50
NUM_SELLERS = 20
NUM_SALES = 5_000
DATE_START = "2023-01-01"
DATE_END = "2024-12-31"

# ── Spark ─────────────────────────────────────────────────────────────────────
SPARK_APP_NAME = "RetailSalesPipeline"
SPARK_MASTER = "local[*]"
SPARK_SHUFFLE_PARTITIONS = "4"  # baixo para dados sintéticos locais
