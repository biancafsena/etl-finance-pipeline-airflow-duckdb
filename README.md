# ETL Finance Pipeline — Bronze ▸ Silver ▸ Gold (Airflow → DuckDB)

Pipeline **end-to-end** para domínio financeiro (consignado, empréstimo, limite especial e seguros), com **orquestração em Airflow**, camadas **bronze/silver/gold**, **Parquet (ZSTD)**, **regras de Data Quality**, **camada semântica** em **DuckDB** e **exports para BI**.

> **Stack:** Airflow 2.x · Python 3.10+ · DuckDB · Pandas · PyArrow · (opcional) Polars · PyTest

---

## ✨ Destaques
- **Orquestração** em Airflow com dependências claras (bronze → silver → gold).
- **Parquet + ZSTD**: formato colunar com compressão e leitura seletiva (projeção/pruning).
- **Data Quality** no caminho (checagens e falhas explicáveis).
- **Camada semântica**: views em DuckDB apontando para o **gold** (sem mover dados).
- **Exports**: CSVs prontos para BI/relatórios.
- **Testes** com `pytest` (transformações e qualidade).
- **Portabilidade**: arquitetura padrão de mercado, simples de “lift-and-shift” (storage de objetos / DWH gerenciado).

---

## 📁 Estrutura

├─ dags/ # DAG principal do Airflow
├─ data/
│ ├─ source/ # dados de origem (sintéticos)
│ ├─ bronze/ # landing (partição por data)
│ ├─ silver/ # limpo/normalizado (partição por data e por produto)
│ └─ gold/ # fato/dim + exports para BI
├─ warehouse/ # catálogo DuckDB (views)
├─ sql/ # consultas e modelos SQL
├─ tests/ # testes de transformação/qualidade
├─ scripts/ # utilitários (ex.: consultas no DuckDB)
└─ reports/images/ # prints para postagem



## 🚀 Como rodar (Airflow Standalone)
> **macOS (Apple Silicon)** e Linux funcionam bem. Recomenda-se `Python 3.12`.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Airflow básico
export AIRFLOW_HOME=$(pwd)/.airflow_home
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow db init
airflow users create --role Admin --username airflow --password airflow --firstname A --lastname F --email a@b.com || true

# Adiciona a DAG
mkdir -p $AIRFLOW_HOME/dags && ln -sf $(pwd)/dags/etl_finance_pipeline.py $AIRFLOW_HOME/dags/

# Sobe webserver + scheduler
airflow standalone
# UI: http://localhost:8080  (user: airflow / pass: airflow)



## Testes (qualidade/transformação)

# tornar pacotes reconhecíveis (se necessário)
: > dags/__init__.py
: > tests/__init__.py

# executar testes
PYTHONPATH=. pytest -q



## Validação rápida (sem passar pelo UI)

# consultas de exemplo na camada semântica (DuckDB)
python scripts/run_local_duckdb_queries.py


O script imprime:

- Views/Tabelas registradas,
- Top produtos por volume, e
- Amostra de fact_transactions.



## O que tem neste repositório
- dags/etl_finance_pipeline.py: DAG principal (gerar fonte → bronze → validar → silver → gold → semantic layer → export).
- sql/gold_models.sql: exemplo de consulta analítica com pruning/projeção.
- tests/: testes com pytest.
- scripts/run_local_duckdb_queries.py: utilitário de checagem.



## Sugestões de prints (para compartilhar)

- Graph View e Gantt (durantes e tempos por task).
- Logs de validate_bronze e semantic_layer_duckdb (métricas/KPIs).
- Estrutura data/bronze → silver → gold.
- Comparativo Parquet vs CSV (tamanho).
- SELECT no DuckDB sobre o gold.



## Portabilidade (lift-and-shift)

A hierarquia de camadas e os contratos (Parquet particionado + views) permitem migrar para:
- Storage de objetos (mesma árvore bronze/silver/gold),
- DWH gerenciado (adaptando ingest/export e pontos de conexão),
- Orquestradores/esteiras corporativos (CI/CD, linters, etc.).



## Dados

Todos os dados são sintéticos e servem apenas para demonstração.



## Licença

MIT 


