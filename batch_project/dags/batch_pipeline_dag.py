from __future__ import annotations

from datetime import timedelta
import urllib.error
import urllib.request
import pendulum
from airflow import DAG
from airflow.sensors.python import PythonSensor
from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator,
)
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateBatchOperator,
)


# =============================================================================
# Google Cloud configuration
# =============================================================================

PROJECT_ID = "project-10ac8fd3-a322-4114-ab1"
REGION = "us-central1"

BUCKET = f"gs://{PROJECT_ID}-data-lake"

DATAPROC_SERVICE_ACCOUNT = (
    f"dataproc-spark-sa@{PROJECT_ID}.iam.gserviceaccount.com"
)

SUBNETWORK_URI = (
    f"projects/{PROJECT_ID}"
    f"/regions/{REGION}"
    "/subnetworks/default"
)


# =============================================================================
# Cloud Run Job configuration
# =============================================================================

GX_JOB_NAME = "gx-validation"
DBT_RUN_JOB_NAME = "dbt-run"
DBT_TEST_JOB_NAME = "dbt-test"


# =============================================================================
# Month to process
# =============================================================================


PROCESS_YEAR = "{{ dag_run.conf.get('year', data_interval_end.subtract(months=2).strftime('%Y')) }}"
PROCESS_MONTH = "{{ dag_run.conf.get('month', data_interval_end.subtract(months=2).strftime('%m')) }}"

# Lịch chạy tự động mặc định ghi dữ liệu vào BigQuery staging.
# Khi cần ghi dữ liệu staging, truyền staging_mode = write.
STAGING_RUN_MODE = (
    "{{ dag_run.conf.get('staging_mode', 'write') }}"
)


# =============================================================================
# Dataproc Serverless configuration
# =============================================================================

EXECUTION_CONFIG = {
    "service_account": DATAPROC_SERVICE_ACCOUNT,
    "subnetwork_uri": SUBNETWORK_URI,
}

RUNTIME_CONFIG = {
    "version": "2.3",
    "properties": {
        "spark.dynamicAllocation.enabled": "false",
        "spark.executor.instances": "2",
        "spark.driver.cores": "4",
        "spark.executor.cores": "4",
    },
}


# =============================================================================
# DAG definition
# =============================================================================


def tlc_taxi_files_available(year: str, month: str) -> bool:
    """Kiểm tra Yellow và Green Taxi Parquet đã được TLC phát hành chưa."""

    year = str(year)
    month = str(month).zfill(2)

    all_available = True

    for taxi_type in ("yellow", "green"):
        url = (
            "https://d37ci6vzurychx.cloudfront.net/trip-data/"
            f"{taxi_type}_tripdata_{year}-{month}.parquet"
        )

        request = urllib.request.Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0",
                "Range": "bytes=0-3",
            },
        )

        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                signature = response.read(4)

            available = signature == b"PAR1"

        except (
            urllib.error.HTTPError,
            urllib.error.URLError,
            TimeoutError,
        ) as error:
            print(
                f"[TLC CHECK] {taxi_type} {year}-{month} "
                f"is not available: {error}"
            )
            available = False

        if available:
            print(
                f"[TLC CHECK] Available: "
                f"{taxi_type}_tripdata_{year}-{month}.parquet"
            )
        else:
            print(
                f"[TLC CHECK] Waiting for: "
                f"{taxi_type}_tripdata_{year}-{month}.parquet"
            )
            all_available = False

    return all_available


with DAG(
    dag_id="nyc_taxi_batch_pipeline",
    description=(
        "NYC Taxi monthly pipeline: Bronze, Silver, Staging, "
        "Great Expectations and dbt"
    ),
    start_date=pendulum.datetime(
        2026,
        1,
        1,
        tz="Asia/Ho_Chi_Minh",
    ),

    schedule="0 6 28 * *",

    catchup=False,
    max_active_runs=1,

    default_args={
        "owner": "tram",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
    },

    tags=[
        "nyc-taxi",
        "dataproc",
        "cloud-run",
        "great-expectations",
        "dbt",
    ],
) as dag:


    # =========================================================================
    # Task 0: Wait for NYC TLC monthly files
    # =========================================================================

    wait_for_tlc_data = PythonSensor(
        task_id="wait_for_tlc_data",
        python_callable=tlc_taxi_files_available,
        op_kwargs={
            "year": PROCESS_YEAR,
            "month": PROCESS_MONTH,
        },
        poke_interval=24 * 60 * 60,
        timeout=10 * 24 * 60 * 60,
        mode="reschedule",
        retries=0,
    )

    # =========================================================================
    # Task 1: Ingest raw data to Bronze
    # =========================================================================

    ingest_bronze = DataprocCreateBatchOperator(
        task_id="ingest_bronze",

        project_id=PROJECT_ID,
        region=REGION,

        batch_id=(
            "ingest-bronze-"
            "{{ ts_nodash | lower }}"
        ),

        batch={
            "pyspark_batch": {
                "main_python_file_uri": (
                    f"{BUCKET}/scripts/"
                    "01_ingest_to_bronze.py"
                ),
                "args": [
                    PROJECT_ID,
                    PROCESS_YEAR,
                    PROCESS_MONTH,
                ],
            },

            "environment_config": {
                "execution_config": EXECUTION_CONFIG,
            },

            "runtime_config": RUNTIME_CONFIG,
        },
    )

    # =========================================================================
    # Task 2: Transform Bronze to Silver
    # =========================================================================

    bronze_to_silver = DataprocCreateBatchOperator(
        task_id="bronze_to_silver",

        project_id=PROJECT_ID,
        region=REGION,

        batch_id=(
            "bronze-silver-"
            "{{ ts_nodash | lower }}"
        ),

        batch={
            "pyspark_batch": {
                "main_python_file_uri": (
                    f"{BUCKET}/scripts/"
                    "02_bronze_to_silver.py"
                ),
                "args": [
                    PROJECT_ID,
                    PROCESS_YEAR,
                    PROCESS_MONTH,
                ],
            },

            "environment_config": {
                "execution_config": EXECUTION_CONFIG,
            },

            "runtime_config": RUNTIME_CONFIG,
        },
    )

    # =========================================================================
    # Task 3: Load Silver data to BigQuery Staging
    # =========================================================================

    silver_to_staging = DataprocCreateBatchOperator(
        task_id="silver_to_staging",

        project_id=PROJECT_ID,
        region=REGION,

        batch_id=(
            "silver-staging-"
            "{{ ts_nodash | lower }}"
        ),

        batch={
            "pyspark_batch": {
                "main_python_file_uri": (
                    f"{BUCKET}/scripts/"
                    "03_silver_to_staging.py"
                ),
                "args": [
                    PROJECT_ID,
                    PROCESS_YEAR,
                    PROCESS_MONTH,
                    STAGING_RUN_MODE,
                ],
            },

            "environment_config": {
                "execution_config": EXECUTION_CONFIG,
            },

            "runtime_config": RUNTIME_CONFIG,
        },
    )

    # =========================================================================
    # Task 4: Validate monthly staging data with Great Expectations
    # =========================================================================
    #
    # Ghi đè tham số mặc định của Cloud Run Job bằng năm và tháng
    # được truyền khi trigger DAG.
    #

    gx_validation = CloudRunExecuteJobOperator(
        task_id="gx_validation",

        project_id=PROJECT_ID,
        region=REGION,
        job_name=GX_JOB_NAME,

        overrides={
            "container_overrides": [
                {
                    "args": [
                        PROCESS_YEAR,
                        PROCESS_MONTH,
                    ],
                }
            ],
        },

        timeout_seconds=1800,
        deferrable=False,
    )

    # =========================================================================
    # Task 5: Build dbt models
    # =========================================================================

    dbt_run = CloudRunExecuteJobOperator(
        task_id="dbt_run",

        project_id=PROJECT_ID,
        region=REGION,
        job_name=DBT_RUN_JOB_NAME,

        timeout_seconds=1800,
        deferrable=False,
    )

    # =========================================================================
    # Task 6: Run dbt data tests
    # =========================================================================

    dbt_test = CloudRunExecuteJobOperator(
        task_id="dbt_test",

        project_id=PROJECT_ID,
        region=REGION,
        job_name=DBT_TEST_JOB_NAME,

        timeout_seconds=1800,
        deferrable=False,
    )

    # =========================================================================
    # Pipeline dependencies
    # =========================================================================

    (
        wait_for_tlc_data
        >> ingest_bronze
        >> bronze_to_silver
        >> silver_to_staging
        >> gx_validation
        >> dbt_run
        >> dbt_test
    )
