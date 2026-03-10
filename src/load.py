"""
load.py — Persiste as camadas do Star Schema no DuckDB.

DuckDB lê DataFrames pandas diretamente via referência de variável local,
sem necessidade de exportar para arquivo intermediário.
"""
import sys
from pathlib import Path

import duckdb
from pyspark.sql import DataFrame

sys.path.insert(0, str(Path(__file__).parent.parent))
from config import DATA_PROCESSED, DB_PATH

# Ordem de carga respeita dependências (dimensões antes do fato)
_LOAD_ORDER = ["dim_date", "dim_customer", "dim_product", "dim_seller", "fct_sales"]


def _spark_df_to_duckdb(
    df: DataFrame,
    table_name: str,
    con: duckdb.DuckDBPyConnection,
) -> None:
    """Converte um Spark DataFrame para pandas e carrega no DuckDB."""
    pandas_df = df.toPandas()  # noqa: F841 — necessário para o DuckDB localizar
    con.execute(f"DROP TABLE IF EXISTS {table_name}")
    con.execute(f"CREATE TABLE {table_name} AS SELECT * FROM pandas_df")
    count = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
    print(f"  [load] {table_name}: {count:,} linhas carregadas")


def load(layers: dict[str, DataFrame]) -> None:
    """Recebe o dicionário de layers e persiste no warehouse DuckDB."""
    DATA_PROCESSED.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(DB_PATH)

    for table_name in _LOAD_ORDER:
        if table_name in layers:
            _spark_df_to_duckdb(layers[table_name], table_name, con)

    con.close()
    print(f"\n  ✓ Warehouse disponível em: {DB_PATH}")
