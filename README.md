# Airflow + Spark ETL Project (Docker Compose)

Short description
- This repository contains a small ETL project orchestrated with Apache Airflow, using Spark for data processing, Postgres for metadata and data storage, Redis as Celery broker, and MinIO for object storage. The whole stack is composed with `docker-compose` for local development.

Key components
- `apache/airflow` (webserver, scheduler, worker) — runs the DAGs in `dags/`.
- `spark` (master/worker) — performs heavy data transforms and writes Parquet outputs.
- `postgres` — Airflow metadata DB and target database.
- `redis` — Celery broker for distributed task execution.
- `minio` — S3-compatible object storage used by some DAGs.

How to run (local development)
1. From the project root, build and start the stack:

```bash
cd /path/to/project
docker compose up --build -d
```

2. Open the Airflow UI at `http://localhost:8000` (default admin user: `admin`, password: `1234` unless overridden in env).

3. Monitor logs:

```bash
docker compose logs -f --tail=200 airflow-worker
docker compose logs -f --tail=200 airflow-master
```

Important variables & tips
- Airflow Variables used by DAGs include `specified_day_of_month` (default: 28) — set via the Airflow UI when necessary.
- External API keys (e.g., `RAPIDAPI_KEY`) and service credentials are expected in environment variables or `.env` used by `docker-compose`.
- Spark jobs that write Parquet files can take a few minutes; wait up to ~10 minutes for larger runs. If jobs remain stuck, check worker logs and clear/mark stuck task instances using the Airflow CLI.

Quick troubleshooting
- If tasks are stuck in `queued` or `running`: ensure `airflow-worker` is up, then inspect worker logs and the database task states.
- To clear stuck tasks:

```bash
docker compose exec airflow-master airflow tasks clear <dag_id> -s <start_date> -e <end_date> --yes
```

Where to look next
- DAG code lives in the `dags/` directory. Modify or inspect DAGs there and re-deploy by restarting containers or updating the mounted files.

License / Notes
- This README is a short local-dev summary. For production deployment, additional steps are required (secrets management, persistent volumes, scaling, proper Spark cluster, etc.).
