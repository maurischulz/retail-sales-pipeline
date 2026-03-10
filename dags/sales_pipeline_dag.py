"""
sales_pipeline_dag.py — Apache Airflow DAG usando TaskFlow API (Airflow 2.x).

Pipeline:
    generate_data → run_etl → quality_check

Nota sobre design:
    PySpark DataFrames não são serializáveis para XCom entre tasks.
    Por isso, extract + transform + load rodam em uma única task (run_etl),
    que mantém a SparkSession ativa durante todo o processamento.
    Esse é o padrão recomendado para pipelines PySpark com Airflow.

Execução local (sem servidor Airflow):
    export AIRFLOW_HOME=$(pwd)/airflow_home
    airflow db init
    airflow dags trigger retail_sales_pipeline
"""
from __future__ import annotations

import sys
from pathlib import Path

from airflow.decorators import dag, task
from airflow.utils.dates import days_ago

# Permite importar módulos do projeto a partir do diretório pai do dags/
PROJECT_ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


@dag(
    dag_id="retail_sales_pipeline",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["data-engineering", "pyspark", "duckdb", "star-schema"],
    doc_md="""
## Retail Sales Pipeline

End-to-end pipeline de dados sintéticos de varejo.

### Stages
| # | Task | Descrição |
|---|------|-----------|
| 1 | `generate_data` | Gera CSVs sintéticos com Faker |
| 2 | `run_etl` | Extract (PySpark) → Transform (Star Schema) → Load (DuckDB) |
| 3 | `quality_check` | Valida contagens, nulos, duplicatas e integridade referencial |

### Stack
`Python` • `PySpark 3.5` • `DuckDB` • `Faker` • `Airflow 2.x TaskFlow API`
""",
)
def retail_sales_pipeline() -> None:

    @task(task_id="generate_data")
    def generate_data() -> dict:
        """Gera os CSVs sintéticos em data/raw/."""
        from src.generate_data import run
        run()
        return {"status": "ok"}

    @task(task_id="run_etl")
    def run_etl() -> dict:
        """
        Executa Extract → Transform → Load em sequência com PySpark.

        Extract + Transform + Load são mantidos em uma task única porque
        Spark DataFrames não são serializáveis para XCom entre tasks Airflow.
        """
        from src.extract import extract, get_spark
        from src.load import load
        from src.transform import transform

        spark = get_spark()
        raw_frames = extract(spark)
        star_schema_layers = transform(raw_frames, spark)
        spark.stop()
        load(star_schema_layers)
        return {"status": "ok"}

    @task(task_id="quality_check")
    def quality_check() -> dict:
        """Valida a integridade do warehouse após a carga."""
        from src.quality_check import run_checks

        passed = run_checks()
        if not passed:
            raise ValueError(
                "Quality checks falharam — verifique os logs para detalhes."
            )
        return {"status": "ok", "checks": "all_passed"}

    # Encadeamento das tasks
    generate_data() >> run_etl() >> quality_check()


# Instancia o DAG
retail_sales_pipeline()
