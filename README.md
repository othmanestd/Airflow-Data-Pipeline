# Airflow-Data-Pipeline

## Overview
Dockerized data pipeline orchestrated by **Apache Airflow** processing daily retail
sales through PostgreSQL source, PySpark transformations, and analytics loading.

## Architecture
![Architecture](architecture/architecture.png)

**DAG Flow:**
```
[Check Source] --data exists--> [Extract CSV] --> [Quality Check] --> [Spark Transform] --> [Load Store Summary] --> [Notify]
              |                                                                         --> [Load Product Summary] -^
              +--no data------> [Skip Pipeline]
```

## Tech Stack
| Component | Technology |
|-----------|-----------|
| Orchestration | Apache Airflow 2.8.1 |
| Source DB | PostgreSQL 15 |
| Processing | PySpark (local mode) |
| Containerization | Docker, docker-compose |
| Testing | pytest |
| Language | Python, SQL |

## Key Features
- **BranchPythonOperator** for conditional execution (skip on empty days)
- **TaskGroups** for logical grouping (extract, load)
- **Idempotent** runs via execution date + upsert SQL
- **Data quality checks** before transformation (nulls, negatives, future dates)
- **Backfill support** with `{{ ds }}` templating
- **Docker healthchecks** on all services

## Quick Start
```bash
# Start services
docker-compose up -d

# Initialize Airflow
docker-compose up airflow-init

# Seed database
make seed

# Open Airflow UI
open http://localhost:8080
# Login: admin / admin

# Run tests
pytest tests/ -v

# Stop
docker-compose down
```

## Project Structure
```
Airflow-Data-Pipeline/
|-- dags/
|   |-- daily_sales_pipeline.py     # Main DAG
|   +-- scripts/
|       +-- transform_sales.py      # PySpark transformation
|-- sql/
|   |-- init_schema.sql             # DB schema
|   |-- load_daily_summary.sql      # Upsert query
|   +-- seed_data.sql               # Generated sample data
|-- src/generators/
|   +-- sales_loader.py             # Data generator
|-- tests/
|   +-- test_dag.py                 # DAG + transform tests
|-- config/
|   +-- pipeline_config.yaml
|-- docker-compose.yml
|-- Makefile
+-- requirements.txt
```

## Author
**Othmane Sadiki** - [LinkedIn](https://www.linkedin.com/in/sadiki-othmane/) - othmanesadiki6114@gmail.com
