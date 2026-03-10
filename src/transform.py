"""
transform.py — Aplica transformações PySpark e constrói as camadas do Star Schema.

Dimensões geradas:
    dim_date        — calendário analítico de 2 anos
    dim_customer    — clientes com chave surrogate
    dim_product     — produtos com chave surrogate
    dim_seller      — vendedores com chave surrogate

Fato gerado:
    fct_sales       — transações enriquecidas com chaves surrogate
"""
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, str(Path(__file__).parent.parent))
from config import DATE_END, DATE_START


# ── Dimensão: Calendário ──────────────────────────────────────────────────────

def _build_dim_date(spark: SparkSession) -> DataFrame:
    """
    Gera dim_date com todos os dias entre DATE_START e DATE_END.
    date_key é um inteiro no formato YYYYMMDD (ex: 20230115).
    """
    return spark.sql(
        f"""
        SELECT
            CAST(date_format(d, 'yyyyMMdd') AS INT)  AS date_key,
            d                                         AS date,
            YEAR(d)                                   AS year,
            MONTH(d)                                  AS month,
            QUARTER(d)                                AS quarter,
            date_format(d, 'MMMM')                   AS month_name,
            DAYOFWEEK(d)                              AS day_of_week,
            date_format(d, 'EEEE')                   AS weekday_name,
            CASE WHEN DAYOFWEEK(d) IN (1, 7)
                 THEN TRUE ELSE FALSE END             AS is_weekend
        FROM (
            SELECT EXPLODE(SEQUENCE(
                TO_DATE('{DATE_START}'),
                TO_DATE('{DATE_END}'),
                INTERVAL 1 DAY
            )) AS d
        )
        """
    )


# ── Dimensão: Clientes ────────────────────────────────────────────────────────

def _build_dim_customer(customers: DataFrame) -> DataFrame:
    w = Window.orderBy("customer_id")
    return customers.select(
        F.row_number().over(w).alias("customer_key"),
        F.col("customer_id"),
        F.col("customer_name"),
        F.upper(F.col("segment")).alias("segment"),
        F.col("region"),
        F.col("state"),
        F.col("city"),
    )


# ── Dimensão: Produtos ────────────────────────────────────────────────────────

def _build_dim_product(products: DataFrame) -> DataFrame:
    w = Window.orderBy("product_id")
    return products.select(
        F.row_number().over(w).alias("product_key"),
        F.col("product_id"),
        F.col("product_name"),
        F.col("category"),
        F.col("subcategory"),
        F.round(F.col("unit_cost"), 2).alias("unit_cost"),
    )


# ── Dimensão: Vendedores ──────────────────────────────────────────────────────

def _build_dim_seller(sellers: DataFrame) -> DataFrame:
    w = Window.orderBy("seller_id")
    return sellers.select(
        F.row_number().over(w).alias("seller_key"),
        F.col("seller_id"),
        F.col("seller_name"),
        F.col("team"),
        F.col("region"),
    )


# ── Fato: Vendas ──────────────────────────────────────────────────────────────

def _build_fct_sales(
    sales: DataFrame,
    dim_customer: DataFrame,
    dim_product: DataFrame,
    dim_seller: DataFrame,
) -> DataFrame:
    """
    Substitui as chaves naturais (customer_id, product_id, seller_id) pelas
    chaves surrogate das dimensões e converte sale_date em date_key inteiro.
    """
    return (
        sales
        .withColumn(
            "date_key",
            F.regexp_replace(F.col("sale_date"), "-", "").cast("int"),
        )
        .join(
            dim_customer.select("customer_key", "customer_id"),
            on="customer_id",
            how="left",
        )
        .join(
            dim_product.select("product_key", "product_id"),
            on="product_id",
            how="left",
        )
        .join(
            dim_seller.select("seller_key", "seller_id"),
            on="seller_id",
            how="left",
        )
        .select(
            F.col("sale_id"),
            F.col("date_key"),
            F.col("customer_key"),
            F.col("product_key"),
            F.col("seller_key"),
            F.col("quantity"),
            F.round(F.col("unit_price"), 2).alias("unit_price"),
            F.round(F.col("gross_revenue"), 2).alias("gross_revenue"),
            F.round(F.col("discount"), 2).alias("discount"),
            F.round(F.col("net_revenue"), 2).alias("net_revenue"),
            F.round(F.col("cost_total"), 2).alias("cost_total"),
            F.round(F.col("margin"), 2).alias("margin"),
        )
    )


# ── Orquestrador ──────────────────────────────────────────────────────────────

def transform(frames: dict[str, DataFrame], spark: SparkSession) -> dict[str, DataFrame]:
    """Recebe os DataFrames brutos e retorna as camadas do Star Schema."""
    dim_date = _build_dim_date(spark)
    dim_customer = _build_dim_customer(frames["customers"])
    dim_product = _build_dim_product(frames["products"])
    dim_seller = _build_dim_seller(frames["sellers"])
    fct_sales = _build_fct_sales(
        frames["sales"], dim_customer, dim_product, dim_seller
    )

    layers = {
        "dim_date": dim_date,
        "dim_customer": dim_customer,
        "dim_product": dim_product,
        "dim_seller": dim_seller,
        "fct_sales": fct_sales,
    }

    for name, df in layers.items():
        print(f"  [transform] {name}: {df.count():,} linhas")

    return layers
