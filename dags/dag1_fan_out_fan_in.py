"""Study-data quality pipeline demonstrating fan-out and fan-in."""

from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

DATA_DIR = Path(__file__).resolve().parent / "data" / "dag1"


def prepare_study_records():
    """Create a small deterministic study dataset for this run."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    records = [
        {"student": "S001", "attendance_pct": 92, "quiz_score": 88},
        {"student": "S002", "attendance_pct": 76, "quiz_score": 71},
        {"student": "S003", "attendance_pct": 84, "quiz_score": 95},
        {"student": "S004", "attendance_pct": 58, "quiz_score": 62},
        {"student": "S005", "attendance_pct": 97, "quiz_score": 91},
    ]
    return records


def calculate_attendance(ti):
    """Calculate the class attendance average using the prepared records."""
    records = ti.xcom_pull(task_ids="prepare_study_records")
    average = sum(row["attendance_pct"] for row in records) / len(records)
    result = {"average_attendance_pct": round(average, 2)}
    print(f"Attendance metric: {result}")
    return result


def calculate_quiz_performance(ti):
    """Calculate the class quiz average using the prepared records."""
    records = ti.xcom_pull(task_ids="prepare_study_records")
    average = sum(row["quiz_score"] for row in records) / len(records)
    result = {"average_quiz_score": round(average, 2)}
    print(f"Quiz metric: {result}")
    return result


def join_metrics(ti):
    """Collect both parallel results; this task uses a non-default trigger rule."""
    attendance = ti.xcom_pull(task_ids="calculate_attendance")
    quiz = ti.xcom_pull(task_ids="calculate_quiz_performance")
    summary = {
        "attendance": attendance or {"status": "unavailable"},
        "quiz": quiz or {"status": "unavailable"},
    }
    print(f"Joined metrics: {summary}")
    return summary


def write_study_report(ti):
    """Write the joined metrics to a small text report."""
    summary = ti.xcom_pull(task_ids="join_metrics")
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    report_path = DATA_DIR / "study_metrics_report.txt"
    report_path.write_text(
        "Study Metrics Report\n"
        f"Attendance: {summary['attendance']}\n"
        f"Quiz performance: {summary['quiz']}\n",
        encoding="utf-8",
    )
    print(f"Report written to {report_path}")


with DAG(
    dag_id="study_metrics_fan_out_fan_in",
    description="Prepare study records, calculate parallel metrics, and join results.",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["sen337", "study-data", "fan-out-fan-in"],
) as dag:
    prepare = PythonOperator(
        task_id="prepare_study_records",
        python_callable=prepare_study_records,
    )

    attendance = PythonOperator(
        task_id="calculate_attendance",
        python_callable=calculate_attendance,
    )

    quiz = PythonOperator(
        task_id="calculate_quiz_performance",
        python_callable=calculate_quiz_performance,
    )

    join = PythonOperator(
        task_id="join_metrics",
        python_callable=join_metrics,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    report = PythonOperator(
        task_id="write_study_report",
        python_callable=write_study_report,
    )

    prepare >> [attendance, quiz] >> join >> report
