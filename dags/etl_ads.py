import os
from datetime import datetime

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator, get_current_context

DATA_DIR = "/opt/airflow/dags/data"


def validate_data():
    def get_errors(
        errors: pd.DataFrame, check_data_slice: pd.DataFrame, check_name: str
    ) -> pd.DataFrame:
        check_data = check_data_slice.copy()
        check_data["type"] = check_name

        return pd.concat([errors, check_data], ignore_index=True)

    impressions = pd.read_csv(os.path.join(DATA_DIR, "impressions.csv"))
    clicks = pd.read_csv(os.path.join(DATA_DIR, "clicks.csv"))

    errors = pd.DataFrame()

    # find duplicate in impressions req_id
    duplicate_impressions_slice = impressions[
        impressions.duplicated(subset=["req_id"], keep=False)
    ]
    errors = get_errors(errors, duplicate_impressions_slice, "duplicate_impressions")

    required_fields = ["req_id", "user_id", "campaign_id", "creative_id"]
    # check empty in impressions
    nulls_mask = impressions[required_fields].isna().any(axis=1)
    nulls = impressions[nulls_mask]
    errors = get_errors(errors, nulls, "nulls_impressions")

    nulls_mask = clicks[required_fields].isna().any(axis=1)
    nulls = clicks[nulls_mask]
    errors = get_errors(errors, nulls, "nulls_clicks")

    # # 4. Клики без импрешнов
    # merged = clicks.merge(impressions, on="req_id", how="left", indicator=True)
    # orphan_clicks = merged[merged["_merge"] == "left_only"]
    # if not orphan_clicks.empty:
    #     errors.append(
    #         ("clicks_without_impressions", orphan_clicks.to_dict(orient="records"))
    #     )

    # TODO: add check that click after impression

    # save report
    REPORT_DIR = os.path.join(DATA_DIR, "validation_errors")
    os.makedirs(REPORT_DIR, exist_ok=True)

    context = get_current_context()
    run_time = int(datetime.fromisoformat(context["ts"]).timestamp())
    print(run_time)
    print(type(run_time))
    REPORT_FILE = os.path.join(REPORT_DIR, f"{run_time}.csv")

    errors.to_csv(REPORT_FILE, index=False)

    print("Validation finished. Report saved to", REPORT_FILE)
    return REPORT_FILE


with DAG(
    dag_id="etl_ads",
    start_date=datetime(2025, 1, 1),
    schedule="@once",
    catchup=False,
):
    validate_task = PythonOperator(
        task_id="validate_data", python_callable=validate_data
    )
