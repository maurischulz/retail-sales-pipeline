"""
quality_check.py — Validações pós-carga no warehouse DuckDB.

Cada check é uma tupla (nome, query SQL, predicado).
O predicado recebe o valor retornado pela query e retorna True se passou.
"""
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).parent.parent))
from config import DB_PATH

# ── Definição dos checks ──────────────────────────────────────────────────────
# (nome, query, predicado: valor -> bool)
_CHECKS: list[tuple[str, str, object]] = [
    (
        "fct_sales tem registros",
        "SELECT COUNT(*) FROM fct_sales",
        lambda v: v > 0,
    ),
    (
        "sem date_key nulo em fct_sales",
        "SELECT COUNT(*) FROM fct_sales WHERE date_key IS NULL",
        lambda v: v == 0,
    ),
    (
        "sem customer_key nulo em fct_sales",
        "SELECT COUNT(*) FROM fct_sales WHERE customer_key IS NULL",
        lambda v: v == 0,
    ),
    (
        "sem product_key nulo em fct_sales",
        "SELECT COUNT(*) FROM fct_sales WHERE product_key IS NULL",
        lambda v: v == 0,
    ),
    (
        "sem seller_key nulo em fct_sales",
        "SELECT COUNT(*) FROM fct_sales WHERE seller_key IS NULL",
        lambda v: v == 0,
    ),
    (
        "sem receita líquida negativa",
        "SELECT COUNT(*) FROM fct_sales WHERE net_revenue < 0",
        lambda v: v == 0,
    ),
    (
        "sem sale_id duplicado",
        "SELECT COUNT(*) - COUNT(DISTINCT sale_id) FROM fct_sales",
        lambda v: v == 0,
    ),
    (
        "dim_date cobre ao menos 365 dias",
        "SELECT COUNT(*) FROM dim_date",
        lambda v: v >= 365,
    ),
    (
        "dim_customer sem customer_key duplicado",
        "SELECT COUNT(*) - COUNT(DISTINCT customer_key) FROM dim_customer",
        lambda v: v == 0,
    ),
    (
        "dim_product sem product_key duplicado",
        "SELECT COUNT(*) - COUNT(DISTINCT product_key) FROM dim_product",
        lambda v: v == 0,
    ),
    (
        "integridade referencial: date_key existe em dim_date",
        """
        SELECT COUNT(*) FROM fct_sales f
        WHERE NOT EXISTS (
            SELECT 1 FROM dim_date d WHERE d.date_key = f.date_key
        )
        """,
        lambda v: v == 0,
    ),
]


# ── Runner ────────────────────────────────────────────────────────────────────

def run_checks() -> bool:
    """Executa todos os checks e retorna True se todos passaram."""
    con = duckdb.connect(DB_PATH)
    all_passed = True

    print("\n  === Quality Checks ===")
    for name, query, predicate in _CHECKS:
        value = con.execute(query.strip()).fetchone()[0]
        passed = predicate(value)
        status = "✓ PASS" if passed else "✗ FAIL"
        print(f"  {status}  {name}  (resultado: {value})")
        if not passed:
            all_passed = False

    con.close()
    summary = "✓ Todos os checks passaram." if all_passed else "✗ Alguns checks falharam — revise os dados."
    print(f"\n  {summary}")
    return all_passed
