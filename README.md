# Retail Sales Data Pipeline

Pipeline de engenharia de dados **end-to-end** para análise de vendas no varejo, construído com **PySpark**, **DuckDB**, **Star Schema** e orquestrado com **Apache Airflow 2.x**.

> Todos os dados são **sintéticos**, gerados com a biblioteca Faker — nenhuma informação real de empresa foi utilizada.

---

## Arquitetura

```
┌──────────────────────┐
│  Fontes Sintéticas   │  Faker + pandas → customers.csv, products.csv,
│  (generate_data.py)  │  sellers.csv, sales.csv
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│      EXTRACT         │  PySpark — leitura de CSVs com schema explícito
│      extract.py      │  Validação de tipos e contagem de registros
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│     TRANSFORM        │  PySpark — limpeza, enriquecimento e modelagem
│     transform.py     │  Star Schema: fct_sales + dim_date + dim_customer
│                      │              + dim_product + dim_seller
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│       LOAD           │  DuckDB — warehouse analítico local (sem servidor)
│       load.py        │  Persistência das camadas dimensionais e fato
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│   QUALITY CHECK      │  Validação: contagens, nulos, duplicatas,
│   quality_check.py   │  integridade referencial e margens negativas
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│    AIRFLOW DAG       │  Orquestração diária com TaskFlow API
│    (Airflow 2.x)     │  generate → etl → quality_check
└──────────────────────┘
```

---

## Stack Técnica

| Camada            | Tecnologia                              |
|-------------------|-----------------------------------------|
| Geração de dados  | Python 3.11 · Faker · pandas            |
| Processamento     | PySpark 3.5 (modo local — `local[*]`)   |
| Warehouse         | DuckDB 0.10                             |
| Modelagem         | Star Schema (1 fato · 4 dimensões)      |
| Orquestração      | Apache Airflow 2.8 (TaskFlow API)       |

---

## Modelo de Dados — Star Schema

```
                     ┌────────────┐
                     │  dim_date  │
                     │────────────│
                     │ date_key PK│
                     │ year       │
                     │ month      │
                     │ quarter    │
                     │ is_weekend │
                     └─────┬──────┘
                           │
┌──────────────┐    ┌──────┴───────┐    ┌──────────────┐
│ dim_customer │    │  fct_sales   │    │  dim_product │
│──────────────│    │──────────────│    │──────────────│
│customer_key  ├────┤ sale_id  PK  ├────┤ product_key  │
│customer_name │    │ date_key  FK │    │ product_name │
│ segment      │    │customer_keyFK│    │ category     │
│ region       │    │product_key FK│    │ subcategory  │
│ state        │    │seller_key  FK│    │ unit_cost    │
└──────────────┘    │ quantity     │    └──────────────┘
                    │ unit_price   │
┌──────────────┐    │gross_revenue │
│  dim_seller  │    │ discount     │
│──────────────│    │ net_revenue  │
│ seller_key   ├────┤ cost_total   │
│ seller_name  │    │ margin       │
│ team         │    └──────────────┘
│ region       │
└──────────────┘
```

### fct_sales — métricas

| Coluna         | Tipo        | Descrição                         |
|----------------|-------------|-----------------------------------|
| sale_id        | INTEGER     | Chave primária                    |
| date_key       | INTEGER     | FK → dim_date (formato YYYYMMDD)  |
| customer_key   | INTEGER     | FK → dim_customer                 |
| product_key    | INTEGER     | FK → dim_product                  |
| seller_key     | INTEGER     | FK → dim_seller                   |
| quantity       | INTEGER     | Quantidade vendida                |
| unit_price     | DECIMAL     | Preço unitário praticado          |
| gross_revenue  | DECIMAL     | Receita bruta                     |
| discount       | DECIMAL     | Valor do desconto aplicado        |
| net_revenue    | DECIMAL     | Receita líquida                   |
| cost_total     | DECIMAL     | Custo total do item               |
| margin         | DECIMAL     | Margem absoluta                   |

---

## Estrutura do Projeto

```
retail-sales-pipeline/
├── README.md
├── config.py                     # Configurações centralizadas (paths, volumes)
├── pipeline.py                   # Entry point — execução sem Airflow
├── requirements.txt              # Dependências core
├── requirements-airflow.txt      # Dependências Airflow
├── .gitignore
├── src/
│   ├── generate_data.py          # Gerador de dados sintéticos (Faker)
│   ├── extract.py                # Leitura de CSVs com schema explícito (PySpark)
│   ├── transform.py              # Transformações PySpark + modelagem Star Schema
│   ├── load.py                   # Persistência no DuckDB
│   └── quality_check.py         # Validação pós-carga
├── sql/
│   ├── create_schema.sql         # DDL do Star Schema (DuckDB)
│   └── queries.sql               # Queries analíticas de exemplo
├── dags/
│   └── sales_pipeline_dag.py    # DAG Airflow (TaskFlow API)
└── data/
    ├── raw/                      # CSVs gerados (gitignored)
    └── processed/                # warehouse.duckdb (gitignored)
```

---

## Como Executar

### 1. Configurar ambiente

```bash
python -m venv .venv

# Windows
.venv\Scripts\activate

# Linux/Mac
source .venv/bin/activate

pip install -r requirements.txt
```

### 2. Execução manual (sem Airflow)

```bash
python pipeline.py
```

Saída esperada:
```
==================================================
  Retail Sales Data Pipeline
==================================================

[1/4] Gerando dados sintéticos...
✓ customers.csv  — 200 linhas
✓ products.csv   — 50 linhas
✓ sellers.csv    — 20 linhas
✓ sales.csv      — 5000 linhas

[2/4] Extraindo dados com PySpark...
[extract] customers: 200 linhas
[extract] products: 50 linhas
[extract] sellers: 20 linhas
[extract] sales: 5000 linhas

[3/4] Transformando e modelando Star Schema...
[transform] dim_date: 730 linhas
[transform] dim_customer: 200 linhas
[transform] dim_product: 50 linhas
[transform] dim_seller: 20 linhas
[transform] fct_sales: 5000 linhas

[4/4] Carregando no DuckDB...
[load] dim_date: 730 linhas carregadas
...

=== Quality Checks ===
  ✓ PASS  row_count_fct_sales (resultado: 5000)
  ✓ PASS  no_null_date_key (resultado: 0)
  ✓ PASS  no_duplicate_sale_id (resultado: 0)
  ...
✓ Todos os checks passaram.
```

### 3. Consultar o warehouse

```bash
python -c "
import duckdb
con = duckdb.connect('data/processed/warehouse.duckdb')
print(con.execute('''
    SELECT d.year, d.month_name, 
           ROUND(SUM(f.net_revenue),2) AS receita,
           ROUND(SUM(f.margin),2) AS margem
    FROM fct_sales f
    JOIN dim_date d ON f.date_key = d.date_key
    GROUP BY d.year, d.month, d.month_name
    ORDER BY d.year, d.month
    LIMIT 6
''').fetchdf())
"
```

### 4. Com Airflow (opcional)

```bash
pip install -r requirements-airflow.txt

export AIRFLOW_HOME=$(pwd)/airflow_home   # Linux/Mac
$env:AIRFLOW_HOME = "$(pwd)\airflow_home" # Windows PowerShell

airflow db init
airflow users create --username admin --password admin \
    --firstname Admin --lastname User --role Admin --email admin@example.com

# Em dois terminais separados:
airflow webserver --port 8080
airflow scheduler

# Ou trigger manual:
airflow dags trigger retail_sales_pipeline
```

Acesse: `http://localhost:8080` (admin/admin)

---

## Queries de Exemplo

```sql
-- Receita e margem por mês
SELECT d.year, d.month_name,
       ROUND(SUM(f.net_revenue), 2)  AS receita_liquida,
       ROUND(SUM(f.margin), 2)       AS margem_total,
       ROUND(AVG(f.margin / NULLIF(f.net_revenue,0)) * 100, 2) AS margem_pct
FROM fct_sales f
JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;

-- Top 5 vendedores por receita
SELECT s.seller_name, s.team,
       COUNT(f.sale_id) AS num_vendas,
       ROUND(SUM(f.net_revenue), 2) AS receita
FROM fct_sales f
JOIN dim_seller s ON f.seller_key = s.seller_key
GROUP BY s.seller_name, s.team
ORDER BY receita DESC LIMIT 5;
```

Ver [sql/queries.sql](sql/queries.sql) para mais exemplos.

---

## Decisões Técnicas

**Por que DuckDB?**
Banco analítico embutido (sem servidor), otimizado para queries OLAP em colunar. Perfeito para desenvolvimento local sem infraestrutura. Em produção, a camada de load pode ser trocada por Snowflake, BigQuery ou Redshift com alteração mínima em `load.py`.

**Por que PySpark em modo local?**
Demonstra domínio da API Spark sem exigir cluster. Para escalar, basta trocar `.master("local[*]")` por `.master("yarn")` ou apontar para Databricks/EMR. O código não muda.

**Star Schema vs OBT (One Big Table)**
Star Schema escolhido deliberadamente por ser o padrão corporativo de BI: separa fatos mensuráveis de dimensões descritivas, otimiza queries com predicates pushdown e tem suporte nativo a filtros no Power BI e cubos OLAP.

**Airflow TaskFlow API**
Padrão desde Airflow 2.0. Elimina o boilerplate de `PythonOperator` e torna as dependências entre tasks explícitas e legíveis.

---

## Contexto

Projeto desenvolvido para demonstrar capacidade técnica em engenharia de dados, com foco em:

- Construção de pipelines ETL/ELT escaláveis com PySpark
- Modelagem dimensional (Star Schema) para BI corporativo
- Qualidade e rastreabilidade de dados
- Orquestração de pipelines com Apache Airflow
- Integração entre camadas: ingestão → transformação → warehouse → validação
