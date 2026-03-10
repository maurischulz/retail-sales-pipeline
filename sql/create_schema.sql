-- =============================================================================
-- create_schema.sql — DDL do Star Schema: Retail Sales Warehouse
-- Compatível com DuckDB 0.10+
-- =============================================================================

-- Dimensão Calendário
CREATE TABLE IF NOT EXISTS dim_date (
    date_key     INTEGER PRIMARY KEY,   -- formato YYYYMMDD (ex: 20230115)
    date         DATE        NOT NULL,
    year         INTEGER,
    month        INTEGER,
    quarter      INTEGER,
    month_name   VARCHAR,
    day_of_week  INTEGER,               -- 1=domingo, 7=sábado (padrão Spark/ISO)
    weekday_name VARCHAR,
    is_weekend   BOOLEAN
);

-- Dimensão Clientes
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key   INTEGER PRIMARY KEY,  -- chave surrogate
    customer_id    INTEGER  NOT NULL,    -- chave natural (origem)
    customer_name  VARCHAR  NOT NULL,
    segment        VARCHAR,              -- VAREJO / ATACADO / E-COMMERCE / CORPORATIVO
    region         VARCHAR,
    state          VARCHAR(2),
    city           VARCHAR
);

-- Dimensão Produtos
CREATE TABLE IF NOT EXISTS dim_product (
    product_key    INTEGER PRIMARY KEY,
    product_id     INTEGER  NOT NULL,
    product_name   VARCHAR  NOT NULL,
    category       VARCHAR,
    subcategory    VARCHAR,
    unit_cost      DECIMAL(12, 2)
);

-- Dimensão Vendedores
CREATE TABLE IF NOT EXISTS dim_seller (
    seller_key     INTEGER PRIMARY KEY,
    seller_id      INTEGER  NOT NULL,
    seller_name    VARCHAR  NOT NULL,
    team           VARCHAR,
    region         VARCHAR
);

-- Tabela Fato: Vendas
CREATE TABLE IF NOT EXISTS fct_sales (
    sale_id        INTEGER PRIMARY KEY,
    date_key       INTEGER     REFERENCES dim_date(date_key),
    customer_key   INTEGER     REFERENCES dim_customer(customer_key),
    product_key    INTEGER     REFERENCES dim_product(product_key),
    seller_key     INTEGER     REFERENCES dim_seller(seller_key),
    quantity       INTEGER,
    unit_price     DECIMAL(12, 2),
    gross_revenue  DECIMAL(12, 2),
    discount       DECIMAL(12, 2),
    net_revenue    DECIMAL(12, 2),
    cost_total     DECIMAL(12, 2),
    margin         DECIMAL(12, 2)
);
