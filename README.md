# Meltano & Airflow ELT Pipeline

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Containerized ELT data pipeline built with **Meltano**, **Apache Airflow**, and **PostgreSQL**. It extracts transactional data from both a source PostgreSQL database (Northwind schema) and local CSV files into date-partitioned staging files, then loads the consolidated dataset into an analytical target PostgreSQL database.

**Stack:** Python, Meltano (`tap-postgres`, `tap-csv`, `target-csv`, `target-postgres`), Apache Airflow, PostgreSQL 15, Docker Compose.

---

## Architecture

```text
  ┌──────────────────────────┐        ┌──────────────────────────┐
  │  postgres_source (:5433) │        │  data/order_details.csv  │
  │  (Northwind DB, 11 tbls) │        └────────────┬─────────────┘
  └────────────┬─────────────┘                     │
               │ tap-postgres-*                    │ tap-csv
               ▼                                   ▼
  ┌──────────────────────────┐        ┌──────────────────────────┐
  │    target-db-csv         │        │       target-csv         │
  │ data/postgres/<table>/   │        │ data/csv/$EXECUTION_DATE │
  │   $EXECUTION_DATE/*.csv  │        └────────────┬─────────────┘
  └────────────┬─────────────┘                     │
               └──────────────┬────────────────────┘
                              │  Step 2: tap-csv2 → target-postgres
                              ▼
               ┌──────────────────────────────┐
               │   postgres_target (:5434)    │
               │   targetdb (consolidated)    │
               └──────────────┬───────────────┘
                              │  Analytical SQL join export
                              ▼
               ┌──────────────────────────────┐
               │  data/final/final_file.csv   │
               └──────────────────────────────┘
```

### Orchestration DAGs

| DAG ID | Purpose | Tasks |
| --- | --- | --- |
| `pipeline_step1` | Extract CSV + 11 Northwind PostgreSQL tables into date-partitioned CSVs | `tap-csv_target-csv` → 11× `tap_postgres_target_db_csv_<table>` |
| `pipeline_step2` | Load all date-partitioned CSVs from Step 1 into `targetdb` | `tap-csv2_target-postgres` |
| `pipeline_full` | End-to-end daily ELT pipeline combining Step 1 and Step 2 | Step 1 → Step 2 |

> **Design note:** The Northwind dump defines 13 tables, two of which (`customer_customer_demo` and `customer_demographics`) are empty. Because `tap-postgres` errors when selecting empty tables, the DAGs intentionally extract the 11 populated tables while keeping all 13 extractors declared in `files/meltano.yml`.

---

## Project structure

```text
.
├── data/
│   ├── order_details.csv              # Source CSV dataset
│   └── final/                         # Destination for exported SQL query output
├── files/
│   ├── meltano.yml                    # Meltano extractors, loaders, and Airflow config
│   └── northwind.sql                  # Northwind PostgreSQL schema & seed data
├── meltano/
│   └── orchestrate/dags/
│       ├── .airflowignore
│       ├── elt_tasks.py               # Shared task builders & Meltano directory resolution
│       ├── pipeline_step1.py          # Step 1 extraction DAG
│       ├── pipeline_step2.py          # Step 2 loading DAG
│       └── pipeline_full.py           # Full ELT DAG
├── docker-compose.yml                 # Source & target PostgreSQL 15 services + healthchecks
├── LICENSE
└── README.md
```

---

## Prerequisites

- [Git](https://git-scm.com/downloads)
- [Docker & Docker Compose](https://www.docker.com/)
- [Python 3.12](https://www.python.org/downloads/)
- [pipx](https://pipx.pypa.io/stable/installation/) (recommended for installing Meltano in an isolated environment)
- [Meltano](https://docs.meltano.com/guide/installation-guide) (`pipx install meltano`)
- [Apache Airflow](https://airflow.apache.org/docs/apache-airflow/stable/installation/index.html) (`2.10.1` pinned in `files/meltano.yml`)

---

## Quick start

### 1. Clone the repository

```bash
git clone https://github.com/vitorluizpaz/meltano-airflow-elt-pipeline.git
cd meltano-airflow-elt-pipeline
```

### 2. Start PostgreSQL containers

`docker-compose.yml` starts two PostgreSQL 15 containers on a shared `data-net` bridge network:
- `postgres_source` on port `5433` (`northwind`, user `source_user`) — automatically seeded on first startup from `files/northwind.sql`
- `postgres_target` on port `5434` (`targetdb`, user `target_user`)

```bash
docker compose up -d
docker compose ps
```

Wait until both services report `healthy`.

> **Note:** If you already created `pg_source_data` previously without the seed script, load it manually:
> ```bash
> docker cp ./files/northwind.sql postgres_source:/tmp/northwind.sql
> docker exec -it postgres_source psql -U source_user -d northwind -f /tmp/northwind.sql
> ```

### 3. Initialize Meltano and install plugins

```bash
cd meltano
meltano init . --no_usage_stats
cp ../files/meltano.yml ./meltano.yml
meltano lock --update --all
meltano install
```

### 4. Configure and start Apache Airflow

Initialize Airflow's metadata database (if not already initialized) and point `dags_folder` in `~/airflow/airflow.cfg` to the absolute path of `meltano/orchestrate/dags`:

```bash
airflow db migrate
sed -i.bak "s|^dags_folder = .*|dags_folder = $(pwd)/orchestrate/dags|" ~/airflow/airflow.cfg
airflow standalone
```

### 5. Trigger the pipeline

In a second terminal:

```bash
# Run step by step
airflow dags unpause pipeline_step1
airflow dags unpause pipeline_step2

# Or run the full ELT pipeline for a specific execution date (backfill)
airflow dags trigger pipeline_full -e 2024-01-15
```

After testing, pause the DAGs to stop scheduled runs:

```bash
airflow dags pause pipeline_full
```

---

## Verify results & export analytical query

Once `pipeline_full` (or `pipeline_step1` followed by `pipeline_step2`) finishes, `data/csv/<date>/` and `data/postgres/<table>/<date>/` will contain the staged CSVs, and `targetdb` will hold the loaded tables.

Export the joined `orders` and `order_details` dataset directly from `postgres_target`:

```bash
docker exec postgres_target psql -U target_user -d targetdb -c \
  "\copy (SELECT o.order_id, od.product_id, od.unit_price, od.quantity, od.discount FROM orders o JOIN order_details od ON o.order_id = od.order_id) TO STDOUT WITH CSV HEADER" \
  > data/final/final_file.csv
```

---

## License

MIT — see [LICENSE](LICENSE).
