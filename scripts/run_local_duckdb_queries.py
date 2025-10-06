import duckdb
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WAREHOUSE = ROOT / "warehouse" / "warehouse.duckdb"
con = duckdb.connect(str(WAREHOUSE))
print("Tabelas/Views existentes:")
try:
    print(con.execute("SHOW ALL TABLES").fetchdf())
except Exception as e:
    print("Warehouse vazio ainda. Rode a DAG primeiro.", e)
