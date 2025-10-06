from __future__ import annotations
import os
from datetime import datetime, timedelta, date
from pathlib import Path
import pandas as pd
import duckdb
from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data"
BRONZE = DATA_DIR / "bronze"
SILVER = DATA_DIR / "silver"
GOLD = DATA_DIR / "gold"
SOURCE = DATA_DIR / "source"
WAREHOUSE = PROJECT_ROOT / "warehouse" / "warehouse.duckdb"
SQL_DIR = PROJECT_ROOT / "sql"

for d in [DATA_DIR, BRONZE, SILVER, GOLD, SOURCE, PROJECT_ROOT / "warehouse"]:
    d.mkdir(parents=True, exist_ok=True)

def _partition_path(base: Path, run_date: date) -> Path:
    return base / f"dt={run_date.strftime('%Y-%m-%d')}"

def generate_source_data(run_date: str, **_):
    rd = datetime.strptime(run_date, "%Y-%m-%d").date()
    src_dir = _partition_path(SOURCE, rd)
    src_dir.mkdir(parents=True, exist_ok=True)
    n = 5000
    rng = pd.Series(range(n))
    df_tx = pd.DataFrame({
        "transaction_id": rng.apply(lambda x: f"T{rd.strftime('%Y%m%d')}{x:05d}"),
        "customer_id": rng.sample(frac=1, random_state=42).reset_index(drop=True).mod(1200).add(1000),
        "product": (rng % 4).map({0:"consignado",1:"emprestimo",2:"limite_especial",3:"seguro"}),
        "amount": (rng % 100).astype(float) * 10 + 5.0,
        "currency": "BRL",
        "status": (rng % 20).map({0:"chargeback",1:"cancelado"}).fillna("aprovado"),
        "event_ts": pd.date_range(f"{run_date} 09:00:00", periods=n, freq="min")
    })
    df_tx.loc[df_tx.index[::111], "amount"] = -1.0
    df_tx.loc[df_tx.index[::250], "status"] = None
    df_ct = pd.DataFrame({
        "contract_id": [f"C{rd.strftime('%Y%m')}{i:04d}" for i in range(1200)],
        "customer_id": range(1000, 2200),
        "score": (pd.Series(range(1200)) % 100) + 300,
        "limit": 1000 + (pd.Series(range(1200)) % 50) * 100,
        "segment": (pd.Series(range(1200)) % 3).map({0:"varejo",1:"prime",2:"pj"})
    })
    df_tx.to_csv(src_dir / "transactions.csv", index=False)
    df_ct.to_json(src_dir / "contracts.json", orient="records", lines=True)

def ingest_to_bronze(run_date: str, **_):
    rd = datetime.strptime(run_date, "%Y-%m-%d").date()
    src = _partition_path(SOURCE, rd)
    bronze = _partition_path(BRONZE, rd)
    bronze.mkdir(parents=True, exist_ok=True)
    df_tx = pd.read_csv(src / "transactions.csv")
    df_ct = pd.read_json(src / "contracts.json", lines=True)
    df_tx.to_parquet(bronze / "transactions.parquet", index=False, compression="zstd")
    df_ct.to_parquet(bronze / "contracts.parquet", index=False, compression="zstd")

def validate_bronze(run_date: str, **_):
    rd = datetime.strptime(run_date, "%Y-%m-%d").date()
    bronze = _partition_path(BRONZE, rd)
    df_tx = pd.read_parquet(bronze / "transactions.parquet")
    issues = []
    required_cols = {"transaction_id","customer_id","product","amount","currency","status","event_ts"}
    if not required_cols.issubset(df_tx.columns):
        issues.append(f"Missing cols: {required_cols - set(df_tx.columns)}")
    if df_tx["amount"].isna().any():
        issues.append("amount has nulls")
    print("validate_bronze:", len(df_tx), "rows; min_amount=", df_tx["amount"].min())
    if issues:
        raise ValueError("Data quality failed: " + "; ".join(issues))

def transform_to_silver(run_date: str, **_):
    rd = datetime.strptime(run_date, "%Y-%m-%d").date()
    bronze = _partition_path(BRONZE, rd)
    silver = _partition_path(SILVER, rd)
    silver.mkdir(parents=True, exist_ok=True)
    tx = pd.read_parquet(bronze / "transactions.parquet")
    ct = pd.read_parquet(bronze / "contracts.parquet")
    tx = tx.dropna(subset=["status"])
    tx = tx[tx["amount"] >= 0]
    tx["event_ts"] = pd.to_datetime(tx["event_ts"], errors="coerce")
    tx = tx.dropna(subset=["event_ts"])
    tx = tx.sort_values("event_ts").drop_duplicates(subset=["transaction_id"], keep="last")
    tx["customer_id"] = tx["customer_id"].astype("int64")
    for prod, dfp in tx.groupby("product"):
        outp = silver / f"product={prod}"
        outp.mkdir(parents=True, exist_ok=True)
        dfp.to_parquet(outp / "transactions.parquet", index=False, compression="zstd")
    ct["customer_sk"] = ct["customer_id"]
    ct.to_parquet(silver / "dim_contracts.parquet", index=False, compression="zstd")

def aggregate_to_gold(run_date: str, **_):
    rd = datetime.strptime(run_date, "%Y-%m-%d").date()
    silver = _partition_path(SILVER, rd)
    gold = _partition_path(GOLD, rd)
    gold.mkdir(parents=True, exist_ok=True)
    parts = []
    for p in silver.iterdir():
        if p.is_dir() and p.name.startswith("product="):
            parts.append(pd.read_parquet(p / "transactions.parquet"))
    tx = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    dim_contracts = pd.read_parquet(silver / "dim_contracts.parquet")
    fact = tx.merge(dim_contracts[["customer_id","customer_sk","segment","limit","score"]],
                    on="customer_id", how="left")
    fact["is_chargeback"] = (fact["status"] == "chargeback").astype("int8")
    fact["is_cancel"] = (fact["status"] == "cancelado").astype("int8")
    fact.to_parquet(gold / "fact_transactions.parquet", index=False, compression="zstd")
    dim_contracts.to_parquet(gold / "dim_contracts.parquet", index=False, compression="zstd")

def semantic_layer_duckdb(run_date: str, **_):
    rd = datetime.strptime(run_date, "%Y-%m-%d").date()
    gold = _partition_path(GOLD, rd)
    con = duckdb.connect(str(WAREHOUSE))
    con.execute('PRAGMA threads=4;')
    con.execute(f"""
        CREATE OR REPLACE VIEW fact_transactions AS
        SELECT * FROM read_parquet('{(gold / "fact_transactions.parquet").as_posix()}');
    """)
    con.execute(f"""
        CREATE OR REPLACE VIEW dim_contracts AS
        SELECT * FROM read_parquet('{(gold / "dim_contracts.parquet").as_posix()}');
    """)
    q = con.execute("""
    WITH b AS (
      SELECT product,
             COUNT(*)                        AS n_ops,
             SUM(amount)                     AS vol,
             SUM(is_chargeback)              AS chargebacks
      FROM fact_transactions
      WHERE amount >= 10
      GROUP BY product
    )
    SELECT product,
           n_ops,
           vol,
           chargebacks,
           ROUND(100.0 * chargebacks / NULLIF(n_ops,0), 2) AS chargeback_rate_pct
    FROM b
    ORDER BY vol DESC
""").fetchdf()
    print("semantic_layer_duckdb metrics:\n", q)


def export_gold_csv(run_date: str, **_):
    rd = datetime.strptime(run_date, "%Y-%m-%d").date()
    gold = _partition_path(GOLD, rd)
    pd.read_parquet(gold / "fact_transactions.parquet").to_csv(gold / "fact_transactions.csv", index=False)
    pd.read_parquet(gold / "dim_contracts.parquet").to_csv(gold / "dim_contracts.csv", index=False)

default_args = {"owner":"bianca","depends_on_past":False,"retries":1,"retry_delay":timedelta(minutes=2)}

with DAG(
    dag_id="etl_finance_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2024,1,1),
    catchup=False,
    max_active_runs=1,
    tags=["finance","bronze-silver-gold","duckdb"],
) as dag:
    run_date = "{{ ds }}"
    t1 = PythonOperator(task_id="generate_source_data", python_callable=generate_source_data, op_kwargs={"run_date": run_date})
    t2 = PythonOperator(task_id="ingest_to_bronze", python_callable=ingest_to_bronze, op_kwargs={"run_date": run_date})
    t3 = PythonOperator(task_id="validate_bronze", python_callable=validate_bronze, op_kwargs={"run_date": run_date})
    t4 = PythonOperator(task_id="transform_to_silver", python_callable=transform_to_silver, op_kwargs={"run_date": run_date})
    t5 = PythonOperator(task_id="aggregate_to_gold", python_callable=aggregate_to_gold, op_kwargs={"run_date": run_date})
    t6 = PythonOperator(task_id="semantic_layer_duckdb", python_callable=semantic_layer_duckdb, op_kwargs={"run_date": run_date})
    t7 = PythonOperator(task_id="export_gold_csv", python_callable=export_gold_csv, op_kwargs={"run_date": run_date})
    t1 >> t2 >> t3 >> t4 >> t5 >> t6 >> t7
