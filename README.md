# SEN 337 Assignment 3 – Working Airflow DAGs

## Student Information

- **Name:** Fahad Bin Nasir
- **Enrollment:** 02-131232-105
- **Section:** BSE-7A
- **University:** Bahria University Karachi
- **Course:** SEN 337 – Introduction to ML Ops

## Project Overview

This project implements three Apache Airflow DAGs based on a study-data processing pipeline. The workflows demonstrate parallel execution, branching, XCom communication, retries, scheduling and idempotency. All workflows execute locally on CPU without requiring cloud services.

## DAG 1 – Fan-out and Fan-in

File: `dags/dag1_fan_out_fan_in.py`

DAG ID: `study_metrics_fan_out_fan_in`

This DAG prepares study records and calculates attendance and quiz performance through two parallel tasks. The results are combined using a non-default `all_done` trigger rule, followed by the generation of a study metrics report. It contains five tasks and demonstrates linear dependencies, fan-out, fan-in and trigger rules.

![DAG 1 Graph](screenshots/dag1_graph.png)

## DAG 2 – Branching Pipeline

File: `dags/dag2_branching_pipeline.py`

DAG ID: `study_model_branching_pipeline`

This DAG ingests study records, validates the data, scores a model and evaluates its performance. Based on the evaluation, a BranchPythonOperator selects either the promotion or rejection path. XCom transfers values between tasks, while the scoring task is configured with two retries and a retry delay of 10 seconds. The DAG contains eight tasks.

![DAG 2 Graph](screenshots/dag2_graph.png)

## DAG 3 – Scheduled and Idempotent Pipeline

File: `dags/dag3_scheduled_idempotent.py`

DAG ID: `daily_study_snapshot_idempotent`

This DAG creates a daily study-data snapshot using a BashOperator and verifies the generated CSV file. The output filename contains the logical date, ensuring that rerunning the same logical date overwrites the existing file rather than creating duplicates. It contains four tasks and uses the `@daily` schedule.

**Catchup choice:** `catchup=False` is used to avoid automatically backfilling historical daily intervals that are unnecessary for this demonstration.

![DAG 3 Graph](screenshots/dag3_graph.png)

## Environment

- Apache Airflow: 2.10.5
- Python: 3.12.9
- PostgreSQL: 15
- Docker Engine: 29.8.0
- Docker Compose: 5.5.1
- Executor: LocalExecutor
- Operating environment: Windows with Docker Desktop and WSL 2

## Installation and Setup

Install Docker Desktop with WSL 2 support and Git.

Clone this repository and open its root directory in a terminal.

Create a local `.env` file containing:

```env
AIRFLOW_DB_PASSWORD=<your-local-database-password>
```

Download the required Docker images:

```bash
docker compose pull
```

Start Airflow and PostgreSQL:

```bash
docker compose up -d
```

Check container status:

```bash
docker compose ps
```

Retrieve the standalone Airflow administrator password:

```bash
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Open `http://localhost:8080` in a browser and log in using the administrator account.

Unpause the three DAGs and trigger them from the Airflow interface.

Check for DAG import errors:

```bash
docker compose exec airflow airflow dags list-import-errors
```

Stop the containers when finished:

```bash
docker compose stop
```

No additional Python packages are required because the DAGs use Airflow operators and Python standard-library modules.

## Execution Results

All three DAGs were successfully executed in the local Airflow environment without import errors.

| DAG | Tasks | Approximate Duration | Result |
|---|---:|---:|---|
| DAG 1 | 5 | 22 seconds | Success |
| DAG 2 | 8 | 15 seconds | Success |
| DAG 3 | 4 | 9 seconds | Success |

DAG 2 selected the promotion branch and skipped the rejection branch as expected.

## Successful DAG Run

![Successful DAG Run](screenshots/successful_run.png)

## Idempotency Verification

DAG 3 generated the following logical-date-based output files:

- `study_snapshot_2026-12-12.csv`
- `study_snapshot_2026-12-13.csv`

The December 13 manual run was cleared and executed again using the same logical date. The December 13 output file was overwritten, its modification time changed from 6:04 PM to 6:18 PM, and the total number of CSV files remained two. This verified the idempotency of the pipeline.

## Repository Structure

```text
sen337-assignment3-airflow/
├── dags/
│   ├── dag1_fan_out_fan_in.py
│   ├── dag2_branching_pipeline.py
│   └── dag3_scheduled_idempotent.py
├── screenshots/
│   ├── dag1_graph.png
│   ├── dag2_graph.png
│   ├── dag3_graph.png
│   └── successful_run.png
├── docker-compose.yaml
├── README.md
├── requirements.txt
└── .gitignore
```

Local credentials, generated data, database files, logs and Python cache files are excluded from version control.