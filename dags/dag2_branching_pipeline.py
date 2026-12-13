"""Study model scoring pipeline demonstrating XCom, retries, and branching."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule


def ingest_study_data():
    """Return a small deterministic dataset for the scoring exercise."""
    rows = [
        {"student": "S101", "study_hours": 8, "attendance_pct": 94, "result": 1},
        {"student": "S102", "study_hours": 3, "attendance_pct": 61, "result": 0},
        {"student": "S103", "study_hours": 7, "attendance_pct": 87, "result": 1},
        {"student": "S104", "study_hours": 2, "attendance_pct": 55, "result": 0},
        {"student": "S105", "study_hours": 6, "attendance_pct": 82, "result": 1},
    ]
    print(f"Ingested {len(rows)} study records")
    return rows


def validate_study_data(ti):
    """Validate required fields and pass valid rows to the next task via XCom."""
    rows = ti.xcom_pull(task_ids="ingest_study_data")
    required = {"student", "study_hours", "attendance_pct", "result"}
    valid_rows = [row for row in rows if required.issubset(row.keys())]
    if not valid_rows:
        raise ValueError("No valid study records were found")
    print(f"Validated {len(valid_rows)} of {len(rows)} records")
    return valid_rows


def score_study_model(ti):
    """Compute a simple transparent score; retries demonstrate task recovery."""
    rows = ti.xcom_pull(task_ids="validate_study_data")
    correct = 0
    for row in rows:
        predicted_result = int(
            row["study_hours"] >= 5 and row["attendance_pct"] >= 75
        )
        correct += int(predicted_result == row["result"])
    accuracy = correct / len(rows)
    result = {"accuracy": round(accuracy, 2), "records_scored": len(rows)}
    print(f"Scoring result: {result}")
    return result


def evaluate_model(ti):
    """Evaluate the score against the promotion threshold."""
    score = ti.xcom_pull(task_ids="score_study_model")
    threshold = 0.80
    decision = {
        "accuracy": score["accuracy"],
        "threshold": threshold,
        "promote": score["accuracy"] >= threshold,
    }
    print(f"Evaluation: {decision}")
    return decision


def choose_model_path(ti):
    """Select exactly one downstream path based on the evaluation XCom."""
    decision = ti.xcom_pull(task_ids="evaluate_model")
    return "promote_model" if decision["promote"] else "reject_model"


def promote_model(ti):
    decision = ti.xcom_pull(task_ids="evaluate_model")
    print(f"Model promoted with accuracy {decision['accuracy']}")


def reject_model(ti):
    decision = ti.xcom_pull(task_ids="evaluate_model")
    print(f"Model rejected with accuracy {decision['accuracy']}")


def record_pipeline_outcome(ti):
    """Record that the selected branch completed."""
    decision = ti.xcom_pull(task_ids="evaluate_model")
    print(f"Pipeline decision recorded: {decision}")


with DAG(
    dag_id="study_model_branching_pipeline",
    description="Ingest and validate study data, score a model, and branch on evaluation.",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["sen337", "study-data", "branching", "xcom"],
) as dag:
    ingest = PythonOperator(
        task_id="ingest_study_data",
        python_callable=ingest_study_data,
    )

    validate = PythonOperator(
        task_id="validate_study_data",
        python_callable=validate_study_data,
    )

    score = PythonOperator(
        task_id="score_study_model",
        python_callable=score_study_model,
        retries=2,
        retry_delay=timedelta(seconds=10),
    )

    evaluate = PythonOperator(
        task_id="evaluate_model",
        python_callable=evaluate_model,
    )

    branch = BranchPythonOperator(
        task_id="choose_model_path",
        python_callable=choose_model_path,
    )

    promote = PythonOperator(
        task_id="promote_model",
        python_callable=promote_model,
    )

    reject = PythonOperator(
        task_id="reject_model",
        python_callable=reject_model,
    )

    outcome = PythonOperator(
        task_id="record_pipeline_outcome",
        python_callable=record_pipeline_outcome,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    ingest >> validate >> score >> evaluate >> branch
    branch >> [promote, reject] >> outcome
