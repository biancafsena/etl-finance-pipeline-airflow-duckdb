from dags.etl_finance_pipeline import generate_source_data, ingest_to_bronze, validate_bronze

def test_bronze_quality(tmp_path):
    from dags import etl_finance_pipeline as m
    m.PROJECT_ROOT = tmp_path
    m.DATA_DIR = tmp_path / "data"
    m.BRONZE = m.DATA_DIR / "bronze"
    m.SILVER = m.DATA_DIR / "silver"
    m.GOLD = m.DATA_DIR / "gold"
    m.SOURCE = m.DATA_DIR / "source"
    (m.DATA_DIR).mkdir(parents=True, exist_ok=True)
    (m.BRONZE).mkdir(parents=True, exist_ok=True)
    (m.SILVER).mkdir(parents=True, exist_ok=True)
    (m.GOLD).mkdir(parents=True, exist_ok=True)

    run_date = "2025-01-03"
    generate_source_data(run_date)
    ingest_to_bronze(run_date)
    validate_bronze(run_date)
