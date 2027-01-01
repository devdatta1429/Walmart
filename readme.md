# Walmart End-to-End Data Engineering Pipeline

An end-to-end retail data engineering project that ingests Walmart operational datasets into **Neon Serverless Postgres**, transforms them through a **Databricks Unity Catalog Medallion Lakehouse** (`bronze` → `silver_technical` → `silver_obt` → `gold` Star Schema & SCD Type 2) using **dbt-databricks**, and orchestrates the entire workflow with **Apache Airflow 3.4.1** in **Docker Compose**.

---

## Architecture

### High-Level Overview
![Walmart Architecture Overview](Images/walmart_architecture_simple.jpg)

### Detailed Technical Blueprint
![Walmart Detailed Architecture](Images/walmart_architecture_in_depth.png)

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| **Operational Database** | Neon Serverless Postgres (`walmart_dbt` project, `raw` schema) |
| **Ingestion** | Python (`psycopg2` `TRUNCATE` + `COPY`), Databricks SDK (`WorkspaceClient` Jobs API) |
| **Lakehouse & Storage** | Databricks Unity Catalog (`walmart`), Delta Lake |
| **Transformations & Modeling** | `dbt-core` (>=1.12.8), `dbt-databricks` (>=1.10.9) |
| **Orchestration** | Apache Airflow 3.4.1 (`CeleryExecutor`) |
| **Containerization & Infra** | Docker Compose, `postgres:16`, `redis:7.2-bookworm` |

---

## Project Structure

```text
Walmart/
├── Images/                              # Architecture diagrams
│   ├── walmart_architecture_simple.jpg  # High-level overview with tool logos
│   └── walmart_architecture_4k.png      # 4K technical architecture blueprint
├── walmart_dataset/                     # Source CSVs, DDL & Postgres loader
│   ├── data/                            # 6 retail CSVs (42,796 total rows)
│   ├── ddl/walmart_schema.sql           # DDL for raw schema tables
│   └── load_data.py                     # Idempotent loader (TRUNCATE + COPY)
├── DBT/
│   ├── walmart_project/                 # dbt project (catalog: walmart)
│   │   ├── dbt_project.yml
│   │   ├── macros/custom_schema.sql     # Strips target.schema prefix
│   │   ├── models/
│   │   │   ├── source/sources.yml       # walmart.bronze source definitions
│   │   │   ├── silver_technical/        # 6 incremental *_tech models + properties.yml
│   │   │   ├── silver_obt/              # obt_business.sql (Jinja 6-table LEFT JOIN)
│   │   │   └── Gold/
│   │   │       ├── ephemeral/           # 5 staging views (eph_*)
│   │   │       └── fact/fact_orders.sql # Gold fact table
│   │   ├── snapshots/                   # 5 SCD Type 2 snapshots (dim_*)
│   │   └── tests/test_obt.sql           # Singular FK null check (warn)
│   └── airflow/                         # Dockerized Airflow 3.4.1 setup
│       ├── dockerfile                   # apache/airflow:3.4.1 + dbt-core + dbt-databricks
│       ├── docker-compose.yaml          # CeleryExecutor + Postgres 16 + Redis 7.2
│       ├── requirements.txt
│       └── dags/
│           ├── orchestrate.py           # 10-task sequential DAG (orchestrate)
│           └── test.py                  # Databricks Jobs API trigger
├── credentials/                         # Git-ignored secrets (databricks.env, airflow.cfg)
├── .env / .env.local                    # Git-ignored environment variables
├── .gitignore
└── readme.md
```

---

## Pipeline Layers

### 1. Source Data & Neon Serverless Postgres (`walmart_dataset/`)
- **Datasets (42,796 rows):**
  - `customers.csv` (2,000 rows)
  - `stores.csv` (25 rows)
  - `products.csv` (500 rows)
  - `employees.csv` (250 rows)
  - `orders.csv` (10,000 rows)
  - `order_items.csv` (30,021 rows)
- **Loader:** `walmart_dataset/load_data.py` reads `DATABASE_URL_UNPOOLED` from `.env.local`, targets `walmart_db`, and runs `TRUNCATE TABLE` + `COPY FROM STDIN` for idempotent loads into the `raw` schema.

### 2. Bronze Layer (`walmart.bronze`)
- Declared in `DBT/walmart_project/models/source/sources.yml` (`walmart_databricks`).
- Ingestion is triggered programmatically via `DBT/airflow/dags/test.py` using the Databricks Jobs API (`WorkspaceClient.jobs.run_now`).
- Monitored with `dbt source freshness`.

### 3. Silver Layer (`walmart.silver_technical` & `walmart.silver_obt`)
- **`silver_technical`:** 6 incremental models (`customers_tech`, `employees_tech`, `order_items_tech`, `orders_tech`, `products_tech`, `stores_tech`) using `unique_key`, `processed_at`, and `updated_timestamp > MAX(updated_timestamp)` watermarks.
- **`silver_obt`:** `obt_business.sql` dynamically builds a 6-table `LEFT JOIN` anchored on `orders_tech` using a Jinja `for`-loop and adds `obt_b_processed_at`.
- **Data Quality Tests:**
  - `models/silver_technical/properties.yml`: `not_null` and `unique` on `orders_tech.order_id` and `products_tech.product_id` (filtered `where: "price > 0"`).
  - `tests/test_obt.sql`: singular test (`severity: warn`) checking for `NULL` across all 6 business keys.

### 4. Gold Layer (`walmart.gold` — Star Schema & SCD Type 2)
- **Staging Views (`models/Gold/ephemeral/`):** `eph_customers`, `eph_employees`, `eph_orders`, `eph_products`, `eph_stores` (materialized as `view` from `ref('obt_business')`).
- **SCD Type 2 Snapshots (`snapshots/`):** `dim_customers`, `dim_employees`, `dim_orders`, `dim_products`, `dim_stores` configured with `strategy: timestamp` and `dbt_valid_to_current: "to_date('9999-12-31')"`.
- **Fact Table (`models/Gold/fact/fact_orders.sql`):** Materialized as `table` with 6 foreign keys (`order_id`, `order_item_id`, `customer_id`, `employee_id`, `product_id`, `store_id`) and 4 measures (`total_amount`, `quantity`, `unit_price`, `line_amount`).
- **Custom Schema Macro (`macros/custom_schema.sql`):** Overrides `generate_schema_name` so Unity Catalog schemas use exact names (`silver_technical`, `silver_obt`, `gold`) without a `target.schema` prefix.

### 5. Orchestration (`DBT/airflow/`)
- **DAG (`dags/orchestrate.py`):** Scheduled daily at `11:00` (`0 11 * * *`, `America/New_York`), chaining 10 tasks:
  ```text
  ingest_cdc >> clean_target >> source_freshness >> silver_technical >> silver_technical_tests
  >> silver_business >> silver_business_tests >> gold_ephemeral >> gold_dimensions >> gold_facts
  ```

---

## Quickstart

### 1. Load Raw CSVs into Neon Postgres
```powershell
uv run --env-file .env.local python walmart_dataset/load_data.py
```

### 2. Run dbt Locally
```powershell
cd DBT\walmart_project
dbt source freshness
dbt run
dbt test
dbt snapshot
```

### 3. Run Apache Airflow (Docker Compose)
```powershell
cd DBT\airflow
docker compose build
docker compose up -d
```

---

## Security & Credentials
All sensitive files and local artifacts are excluded via `.gitignore`:
- `credentials/` (`databricks.env` for Databricks host/token, `airflow.cfg` for Airflow `secret_key`)
- `.env` / `.env.local` (Neon API key & database connection strings)
- `profiles.yml` (dbt Databricks connection profile)
- `.user.yml`, `target/`, `dbt_packages/`, `logs/`, `.venv/`, `linkedin/`
