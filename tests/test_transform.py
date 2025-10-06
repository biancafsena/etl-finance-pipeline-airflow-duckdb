import pandas as pd
from dags.etl_finance_pipeline import generate_source_data, ingest_to_bronze, transform_to_silver, aggregate_to_gold
from pathlib import Path

def test_silver_schema(tmp_path):
    from dags import etl_finance_pipeline as m
    m.PROJECT_ROOT = tmp_path
    m.DATA_DIR = tmp_path / "data"
    m.BRONZE = m.DATA_DIR / "bronze"
    m.SILVER = m.DATA_DIR / "silver"
    m.GOLD = m.DATA_DIR / "gold"
    m.SOURCE = m.DATA_DIR / "source"
    m.WAREHOUSE = tmp_path / "warehouse" / "warehouse.duckdb"
    (m.DATA_DIR).mkdir(parents=True, exist_ok=True)
    (m.BRONZE).mkdir(parents=True, exist_ok=True)
    (m.SILVER).mkdir(parents=True, exist_ok=True)
    (m.GOLD).mkdir(parents=True, exist_ok=True)
    (tmp_path / "warehouse").mkdir(parents=True, exist_ok=True)

    run_date = "2025-01-02"
    generate_source_data(run_date)
    ingest_to_bronze(run_date)
    transform_to_silver(run_date)
    aggregate_to_gold(run_date)

    gold_part = [p for p in (m._partition_path(m.GOLD, pd.to_datetime(run_date).date())).iterdir()]
    assert gold_part, "gold partition missing"
