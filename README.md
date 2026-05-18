# 🌀 Airflow-Data-Pipeline — Dockerized Orchestration

<p align="center">
  <img src="https://img.shields.io/badge/Apache_Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white" alt="Airflow"/>
  <img src="https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker"/>
  <img src="https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" alt="PostgreSQL"/>
  <img src="https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white" alt="Spark"/>
  <img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python"/>
</p>

## 🎯 Project Overview

Dockerized data pipeline orchestrated by **Apache Airflow** processing daily retail sales. Features **BranchPythonOperator** for conditional execution, **TaskGroups** for logical organization, **PySpark** transformations, and **idempotent** SQL upserts.

## 🏗️ Architecture

```mermaid
flowchart TB
    subgraph Docker ["🐳 Docker Compose"]
        subgraph AF ["🌀 Apache Airflow"]
            WS[Webserver\n:8080]
            SC[Scheduler]
        end
        PG[(PostgreSQL 15\nSource + Analytics)]
    end

    subgraph DAG ["📋 Daily Sales DAG (06:00 UTC)"]
        direction TB
        CS{🔍 Check Source\nBranchOperator}
        SK[⏭️ Skip Pipeline]
        EX["📥 Extract to CSV"]
        DQ["✅ Quality Check"]
        SP["⚡ Spark Transform"]
        LS["📊 Load Store Summary"]
        LP["📦 Load Product Summary"]
        NT["📧 Send Notification"]

        CS -->|data exists| EX --> DQ --> SP
        CS -->|no data| SK
        SP --> LS & LP --> NT
    end

    SC --> DAG
    PG <--> DAG
```

## 🚀 Features

- 🔀 **BranchPythonOperator** — skips pipeline on empty days (weekends, holidays)
- 📦 **TaskGroups** — logical grouping for extract and load phases
- ✅ **Data quality checks** — null detection, negative amounts, future dates
- 🔄 **Idempotent** — `ON CONFLICT DO UPDATE` SQL + Spark overwrite mode
- 📅 **Backfill** support via `{{ ds }}` Jinja templating
- 🐳 **Fully dockerized** — Airflow + PostgreSQL in one `docker-compose up`
- 🔔 **Alerting** — email on failure + completion notification task

## 📂 Project Structure

```
Airflow-Data-Pipeline/
├── 📁 dags/
│   ├── daily_sales_pipeline.py       # Main DAG definition
│   └── scripts/
│       └── transform_sales.py        # PySpark aggregation script
├── 📁 sql/
│   ├── init_schema.sql               # DB tables + indexes
│   ├── load_daily_summary.sql        # Upsert query ({{ ds }})
│   └── seed_data.sql                 # Generated test data
├── 📁 src/generators/
│   └── sales_loader.py               # Data generator + SQL seeder
├── 📁 tests/
│   └── test_dag.py                   # DAG parsing + transform tests
├── docker-compose.yml                # Airflow + PostgreSQL
├── Makefile                          # Quick commands
└── requirements.txt
```

## 🚀 Quick Start

```bash
# Start everything
docker-compose up -d

# Initialize Airflow
docker-compose up airflow-init

# Seed database with sample data
make seed

# Open Airflow UI
open http://localhost:8080    # admin / admin

# Run tests
pytest tests/ -v

# Stop
docker-compose down
```

## 👨‍💻 Author

**Othmane Sadiki** — Data Engineer

[![LinkedIn](https://img.shields.io/badge/LinkedIn-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/sadiki-othmane/)
[![GitHub](https://img.shields.io/badge/GitHub-181717?style=for-the-badge&logo=github&logoColor=white)](https://github.com/othmanestd)
