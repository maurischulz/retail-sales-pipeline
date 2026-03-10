-- =============================================================================
-- queries.sql — Queries analíticas de exemplo sobre o warehouse
-- Execute com: duckdb data/processed/warehouse.duckdb < sql/queries.sql
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Evolução mensal de receita e margem
-- -----------------------------------------------------------------------------
SELECT
    d.year,
    d.month,
    d.month_name,
    SUM(f.net_revenue)                                              AS receita_liquida,
    SUM(f.margin)                                                   AS margem_total,
    ROUND(SUM(f.margin) / NULLIF(SUM(f.net_revenue), 0) * 100, 2)  AS margem_pct
FROM fct_sales f
JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;

-- -----------------------------------------------------------------------------
-- 2. Top 10 produtos por receita líquida
-- -----------------------------------------------------------------------------
SELECT
    p.product_name,
    p.category,
    p.subcategory,
    SUM(f.quantity)      AS total_unidades,
    SUM(f.net_revenue)   AS receita_liquida,
    SUM(f.margin)        AS margem_total
FROM fct_sales f
JOIN dim_product p ON f.product_key = p.product_key
GROUP BY p.product_name, p.category, p.subcategory
ORDER BY receita_liquida DESC
LIMIT 10;

-- -----------------------------------------------------------------------------
-- 3. Receita por região e segmento de cliente
-- -----------------------------------------------------------------------------
SELECT
    c.region,
    c.segment,
    COUNT(DISTINCT f.sale_id)        AS num_vendas,
    COUNT(DISTINCT f.customer_key)   AS num_clientes,
    SUM(f.net_revenue)               AS receita_liquida,
    ROUND(AVG(f.net_revenue), 2)     AS ticket_medio
FROM fct_sales f
JOIN dim_customer c ON f.customer_key = c.customer_key
GROUP BY c.region, c.segment
ORDER BY receita_liquida DESC;

-- -----------------------------------------------------------------------------
-- 4. Ranking de vendedores por receita (com margem média)
-- -----------------------------------------------------------------------------
SELECT
    s.seller_name,
    s.team,
    COUNT(f.sale_id)                                                AS num_vendas,
    SUM(f.net_revenue)                                              AS receita_liquida,
    ROUND(AVG(f.margin / NULLIF(f.net_revenue, 0)) * 100, 2)       AS margem_media_pct
FROM fct_sales f
JOIN dim_seller s ON f.seller_key = s.seller_key
GROUP BY s.seller_name, s.team
ORDER BY receita_liquida DESC;

-- -----------------------------------------------------------------------------
-- 5. Vendas em dias úteis vs. fim de semana
-- -----------------------------------------------------------------------------
SELECT
    CASE WHEN d.is_weekend THEN 'Fim de Semana' ELSE 'Dia Útil' END AS tipo_dia,
    COUNT(f.sale_id)             AS num_vendas,
    SUM(f.net_revenue)           AS receita_liquida,
    ROUND(AVG(f.net_revenue), 2) AS ticket_medio
FROM fct_sales f
JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.is_weekend
ORDER BY tipo_dia;

-- -----------------------------------------------------------------------------
-- 6. Análise de descontos: impacto por categoria
-- -----------------------------------------------------------------------------
SELECT
    p.category,
    COUNT(f.sale_id)                                                AS num_vendas,
    ROUND(AVG(f.discount / NULLIF(f.gross_revenue, 0)) * 100, 2)   AS desconto_medio_pct,
    SUM(f.discount)                                                 AS total_desconto,
    SUM(f.net_revenue)                                              AS receita_liquida
FROM fct_sales f
JOIN dim_product p ON f.product_key = p.product_key
WHERE f.discount > 0
GROUP BY p.category
ORDER BY desconto_medio_pct DESC;

-- -----------------------------------------------------------------------------
-- 7. Receita acumulada (YTD) por mês — 2024
-- -----------------------------------------------------------------------------
SELECT
    d.month,
    d.month_name,
    SUM(f.net_revenue)                                              AS receita_mensal,
    SUM(SUM(f.net_revenue)) OVER (ORDER BY d.month ROWS UNBOUNDED PRECEDING) AS receita_ytd
FROM fct_sales f
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.year = 2024
GROUP BY d.month, d.month_name
ORDER BY d.month;
