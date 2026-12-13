"""Scheduled study snapshot demonstrating catchup, BashOperator, and idempotency."""

from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

OUTPUT_DIR = Path(__file__).resolve().parent / "data" / "dag3"


def prepare_snapshot_metadata(**context):
    """Prepare metadata using the run's logical date."""
    logical_date = context["logical_date"].strftime("%Y-%m-%d")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    metadata = {
        "logical_date": logical_date,
        "output_file": str(OUTPUT_DIR / f"study_snapshot_{logical_date}.csv"),
    }
    print(f"Prepared snapshot metadata: {metadata}")
    return metadata


def verify_snapshot(**context):
    """Verify that the BashOperator created the expected logical-date file."""
    logical_date = context["logical_date"].strftime("%Y-%m-%d")
    output_file = OUTPUT_DIR / f"study_snapshot_{logical_date}.csv"
    if not output_file.exists():
        raise FileNotFoundError(f"Expected snapshot was not created: {output_file}")
    contents = output_file.read_text(encoding="utf-8").strip()
    if logical_date not in contents:
        raise ValueError("Snapshot content does not contain its logical date")
    print(f"Verified snapshot: {output_file}")


def record_snapshot_summary(**context):
    """Print a concise completion summary after the snapshot is verified."""
    logical_date = context["logical_date"].strftime("%Y-%m-%d")
    output_file = OUTPUT_DIR / f"study_snapshot_{logical_date}.csv"
    print(f"Daily study snapshot completed: {output_file.name}")


with DAG(
    dag_id="daily_study_snapshot_idempotent",
    description="Create and verify a daily study snapshot with a logical-date filename.",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    tags=["sen337", "study-data", "scheduled", "idempotent"],
) as dag:
    prepare = PythonOperator(
        task_id="prepare_snapshot_metadata",
        python_callable=prepare_snapshot_metadata,
    )

    write_snapshot = BashOperator(
        task_id="write_daily_snapshot",
        bash_command=(
            "mkdir -p '{{ params.output_dir }}' && "
            "printf 'logical_date,study_status\\n{{ ds }},daily_snapshot\\n' "
            "> '{{ params.output_dir }}/study_snapshot_{{ ds }}.csv'"
        ),
        params={"output_dir": str(OUTPUT_DIR)},
    )

    verify = PythonOperator(
        task_id="verify_daily_snapshot",
        python_callable=verify_snapshot,
    )

    summary = PythonOperator(
        task_id="record_snapshot_summary",
        python_callable=record_snapshot_summary,
    )

    prepare >> write_snapshot >> verify >> summary
