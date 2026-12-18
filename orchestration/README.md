# Orchestration and Dashboard (ADIA-01)

Airflow conducts the system, Grafana shows it. Spark computes the
KPIs; this part never recomputes them, it loads the answers into
PostgreSQL with a source label and a freshness timestamp.

## Run

    docker compose -f docker-compose.dashboard.yml up -d
    docker compose -f docker-compose.airflow.yml up -d

- Grafana: http://localhost:3000 (admin / admin_local)
- Airflow: http://localhost:8085 (standalone, one laptop)
- KPI PostgreSQL: localhost:5433, database adia_kpis

## Pieces

| File | Role |
|---|---|
| dashboard/postgres/init.sql | 6 KPI tables, source in every key |
| dashboard/loader/load_kpis.py | Idempotent loader: upsert, one transaction, freshness stamp last |
| dashboard/grafana/ | Datasource and dashboard as code (provisioning) |
| orchestration/dags/monitoring_dag.py | Every 15 min: check analytics file, reload KPIs |
| orchestration/dags/batch_dag.py | Manual rebuild: Bronze/Silver and Clean/Train in parallel, join at scoring |

## Design decisions

- Streaming runs forever outside Airflow; a task must end, so the
  monitoring DAG watches freshness instead of running streaming.
- The lakehouse profile has no dependencies between jobs, so the
  batch DAG runs each service by name, in order. Never
  `docker compose --profile lakehouse up`.
- Every KPI row carries its source (live_streaming, gold_ml_batch,
  sample_test) so live, batch and sample numbers never mix.
- Idempotent loading: retries and reruns give the same final state.
- Stale but honest: if a step fails, the dashboard keeps the last
  good load with its old timestamp instead of showing wrong data.

## Limits

- Airflow standalone uses the SequentialExecutor; production would
  use LocalExecutor or Celery.
- Batch Spark tasks are docker compose commands, so that DAG needs
  Docker access where Airflow runs. The monitoring DAG is proven
  end to end.
- sample_test is a test fixture, never a result.