"""
generate_data.py — Gera dados sintéticos de vendas usando Faker.

Produz 4 arquivos CSV em data/raw/:
    customers.csv   — clientes com segmento, região e estado
    products.csv    — produtos com categoria, subcategoria e custo
    sellers.csv     — vendedores com equipe e região
    sales.csv       — transações de venda com métricas financeiras
"""
import random
import sys
from pathlib import Path

import pandas as pd
from faker import Faker

sys.path.insert(0, str(Path(__file__).parent.parent))
from config import (
    DATA_RAW,
    DATE_END,
    DATE_START,
    NUM_CUSTOMERS,
    NUM_PRODUCTS,
    NUM_SALES,
    NUM_SELLERS,
)

fake = Faker("pt_BR")
random.seed(42)
Faker.seed(42)

# ── Domínios ──────────────────────────────────────────────────────────────────
SEGMENTS = ["Varejo", "Atacado", "E-commerce", "Corporativo"]

REGIONS: dict[str, list[str]] = {
    "Sul": ["PR", "SC", "RS"],
    "Sudeste": ["SP", "RJ", "MG", "ES"],
    "Centro-Oeste": ["GO", "MT", "MS", "DF"],
    "Norte": ["AM", "PA", "RO"],
    "Nordeste": ["BA", "CE", "PE"],
}

CATEGORIES: dict[str, list[str]] = {
    "Eletrônicos": ["Smartphone", "Notebook", "Tablet", "Fone de Ouvido", "Smartwatch"],
    "Móveis": ["Cadeira", "Mesa", "Armário", "Estante", "Sofá"],
    "Eletrodomésticos": ["Geladeira", "Fogão", "Micro-ondas", "Lava-Louça", "Ar-Condicionado"],
    "Vestuário": ["Camisa", "Calça", "Vestido", "Tênis", "Jaqueta"],
    "Alimentos": ["Café", "Biscoito", "Suco", "Macarrão", "Arroz"],
}

TEAMS = ["Norte", "Sul", "Sudeste", "Nacional", "Key Account"]
DISCOUNT_OPTIONS = [0.0, 0.0, 0.0, 0.05, 0.10, 0.15]  # 50% sem desconto


# ── Geradores ─────────────────────────────────────────────────────────────────

def _generate_customers() -> pd.DataFrame:
    rows = []
    for i in range(1, NUM_CUSTOMERS + 1):
        region = random.choice(list(REGIONS.keys()))
        state = random.choice(REGIONS[region])
        rows.append(
            {
                "customer_id": i,
                "customer_name": fake.company(),
                "segment": random.choice(SEGMENTS),
                "region": region,
                "state": state,
                "city": fake.city(),
            }
        )
    return pd.DataFrame(rows)


def _generate_products() -> pd.DataFrame:
    rows = []
    for i in range(1, NUM_PRODUCTS + 1):
        category = random.choice(list(CATEGORIES.keys()))
        subcategory = random.choice(CATEGORIES[category])
        cost = round(random.uniform(20.0, 2_000.0), 2)
        rows.append(
            {
                "product_id": i,
                "product_name": f"{subcategory} {fake.word().capitalize()} {random.randint(100, 999)}",
                "category": category,
                "subcategory": subcategory,
                "unit_cost": cost,
            }
        )
    return pd.DataFrame(rows)


def _generate_sellers() -> pd.DataFrame:
    rows = []
    for i in range(1, NUM_SELLERS + 1):
        rows.append(
            {
                "seller_id": i,
                "seller_name": fake.name(),
                "team": random.choice(TEAMS),
                "region": random.choice(list(REGIONS.keys())),
            }
        )
    return pd.DataFrame(rows)


def _generate_sales(
    customers: pd.DataFrame,
    products: pd.DataFrame,
    sellers: pd.DataFrame,
) -> pd.DataFrame:
    sale_dates = pd.date_range(DATE_START, DATE_END, freq="D").tolist()
    customer_ids = customers["customer_id"].tolist()
    seller_ids = sellers["seller_id"].tolist()

    rows = []
    for i in range(1, NUM_SALES + 1):
        product_row = products.sample(1).iloc[0]
        sale_date = random.choice(sale_dates)
        quantity = random.randint(1, 20)
        unit_price = round(float(product_row["unit_cost"]) * random.uniform(1.2, 2.5), 2)
        discount_pct = random.choice(DISCOUNT_OPTIONS)
        gross = round(quantity * unit_price, 2)
        discount = round(gross * discount_pct, 2)
        net = round(gross - discount, 2)
        cost_total = round(quantity * float(product_row["unit_cost"]), 2)
        margin = round(net - cost_total, 2)

        rows.append(
            {
                "sale_id": i,
                "sale_date": sale_date.strftime("%Y-%m-%d"),
                "customer_id": random.choice(customer_ids),
                "product_id": int(product_row["product_id"]),
                "seller_id": random.choice(seller_ids),
                "quantity": quantity,
                "unit_price": unit_price,
                "gross_revenue": gross,
                "discount": discount,
                "net_revenue": net,
                "cost_total": cost_total,
                "margin": margin,
            }
        )
    return pd.DataFrame(rows)


# ── Entry point ───────────────────────────────────────────────────────────────

def run() -> None:
    DATA_RAW.mkdir(parents=True, exist_ok=True)

    customers = _generate_customers()
    products = _generate_products()
    sellers = _generate_sellers()
    sales = _generate_sales(customers, products, sellers)

    customers.to_csv(DATA_RAW / "customers.csv", index=False)
    products.to_csv(DATA_RAW / "products.csv", index=False)
    sellers.to_csv(DATA_RAW / "sellers.csv", index=False)
    sales.to_csv(DATA_RAW / "sales.csv", index=False)

    print(f"  ✓ customers.csv  — {len(customers):,} linhas")
    print(f"  ✓ products.csv   — {len(products):,} linhas")
    print(f"  ✓ sellers.csv    — {len(sellers):,} linhas")
    print(f"  ✓ sales.csv      — {len(sales):,} linhas")
    print(f"  Dados salvos em: {DATA_RAW}")


if __name__ == "__main__":
    run()
