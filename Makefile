# Airflow Data Pipeline - Makefile

.PHONY: up down init seed test logs status

up:
	docker-compose up -d
	@echo "Airflow UI: http://localhost:8080 (admin/admin)"

down:
	docker-compose down

init:
	docker-compose up airflow-init

seed:
	python3 src/generators/sales_loader.py
	docker exec -i airflow-data-pipeline-postgres-1 psql -U airflow -d airflow < sql/seed_data.sql
	@echo "Database seeded with sample data"

test:
	pytest tests/ -v

logs:
	docker-compose logs -f airflow-scheduler

status:
	docker-compose ps
