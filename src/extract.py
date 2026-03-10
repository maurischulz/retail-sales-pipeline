"""
extract.py — Lê os CSVs gerados e retorna Spark DataFrames com schema explícito.

O schema explícito evita inferência automática (lenta e propensa a erros de tipo),
garantindo integridade dos tipos desde a entrada do pipeline.
"""
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

sys.path.insert(0, str(Path(__file__).parent.parent))
from config import DATA_RAW, SPARK_APP_NAME, SPARK_MASTER, SPARK_SHUFFLE_PARTITIONS

# ── Schema explícito por tabela ───────────────────────────────────────────────
_SCHEMAS: dict[str, StructType] = {
    "customers": StructType(
        [
            StructField("customer_id", IntegerType(), nullable=False),
            StructField("customer_name", StringType(), nullable=False),
            StructField("segment", StringType(), nullable=True),
            StructField("region", StringType(), nullable=True),
            StructField("state", StringType(), nullable=True),
            StructField("city", StringType(), nullable=True),
        ]
    ),
    "products": StructType(
        [
            StructField("product_id", IntegerType(), nullable=False),
            StructField("product_name", StringType(), nullable=False),
            StructField("category", StringType(), nullable=True),
            StructField("subcategory", StringType(), nullable=True),
            StructField("unit_cost", DoubleType(), nullable=False),
        ]
    ),
    "sellers": StructType(
        [
            StructField("seller_id", IntegerType(), nullable=False),
            StructField("seller_name", StringType(), nullable=False),
            StructField("team", StringType(), nullable=True),
            StructField("region", StringType(), nullable=True),
        ]
    ),
    "sales": StructType(
        [
            StructField("sale_id", IntegerType(), nullable=False),
            StructField("sale_date", StringType(), nullable=False),
            StructField("customer_id", IntegerType(), nullable=False),
            StructField("product_id", IntegerType(), nullable=False),
            StructField("seller_id", IntegerType(), nullable=False),
            StructField("quantity", IntegerType(), nullable=False),
            StructField("unit_price", DoubleType(), nullable=False),
            StructField("gross_revenue", DoubleType(), nullable=False),
            StructField("discount", DoubleType(), nullable=False),
            StructField("net_revenue", DoubleType(), nullable=False),
            StructField("cost_total", DoubleType(), nullable=False),
            StructField("margin", DoubleType(), nullable=False),
        ]
    ),
}


# ── SparkSession ──────────────────────────────────────────────────────────────

def get_spark() -> SparkSession:
    """Retorna uma SparkSession configurada para execução local."""
    return (
        SparkSession.builder.appName(SPARK_APP_NAME)
        .master(SPARK_MASTER)
        .config("spark.sql.shuffle.partitions", SPARK_SHUFFLE_PARTITIONS)
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


# ── Extract ───────────────────────────────────────────────────────────────────

def extract(spark: SparkSession) -> dict[str, DataFrame]:
    """Lê todos os CSVs e retorna um dicionário {nome: DataFrame}."""
    frames: dict[str, DataFrame] = {}
    for name, schema in _SCHEMAS.items():
        path = str(DATA_RAW / f"{name}.csv")
        df = spark.read.csv(path, header=True, schema=schema)
        count = df.count()
        print(f"  [extract] {name}: {count:,} linhas")
        frames[name] = df
    return frames
