"""
pipeline.py — Entry point para execução do pipeline sem Airflow.

Uso:
    python pipeline.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from src.generate_data import run as generate_data
from src.extract import get_spark, extract
from src.transform import transform
from src.load import load
from src.quality_check import run_checks


def main() -> None:
    print("=" * 50)
    print("  Retail Sales Data Pipeline")
    print("=" * 50)

    print("\n[1/4] Gerando dados sintéticos...")
    generate_data()

    print("\n[2/4] Extraindo dados com PySpark...")
    spark = get_spark()
    raw_frames = extract(spark)

    print("\n[3/4] Transformando e modelando Star Schema...")
    star_schema_layers = transform(raw_frames, spark)
    spark.stop()

    print("\n[4/4] Carregando no DuckDB...")
    load(star_schema_layers)

    print("\n[5/5] Validando qualidade dos dados...")
    passed = run_checks()

    if not passed:
        print("\n✗ Pipeline concluído com alertas de qualidade.")
        sys.exit(1)

    print("\n✓ Pipeline concluído com sucesso!")


if __name__ == "__main__":
    main()
