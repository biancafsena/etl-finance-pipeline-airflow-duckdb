import os, pathlib, datetime as dt

def ensure_dir(path: str):
    os.makedirs(path, exist_ok=True)

def partition_dir(base_dir: str, date=None) -> str:
    if date is None:
        date = dt.date.today()
    part = f"dt={date.strftime('%Y-%m-%d')}"
    full = os.path.join(base_dir, part)
    ensure_dir(full)
    return full

def project_root() -> str:
    return pathlib.Path(__file__).resolve().parents[1].as_posix()
