"""
MediFlow Analytics - Airflow ETL Orchestration.

Supports:
- Daily scheduled ETL execution
- Full-refresh and incremental loading
- Dynamic row-count verification
- Primary-key completeness verification
- Database connection validation
- Automatic task retries
"""

import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import text


# --------------------------------------------------
# Project configuration
# --------------------------------------------------

PROJECT_DIR = Path("/opt/mediflow")

CONFIG_PATH = (
    PROJECT_DIR / "config" / "docker_config.yaml"
)

DATABASE_NAME = "mediflow_docker"


# --------------------------------------------------
# Load mode configuration
# --------------------------------------------------

def get_load_mode():
    """Return and validate the configured ETL load mode."""

    load_mode = os.getenv(
        "MEDIFLOW_LOAD_MODE",
        "full",
    ).strip().lower()

    if load_mode not in ("full", "incremental"):
        raise ValueError(
            f"Invalid load mode: {load_mode}. "
            "Expected 'full' or 'incremental'."
        )

    return load_mode


# --------------------------------------------------
# Task 1: Check PostgreSQL connection
# --------------------------------------------------

def check_database_connection():
    """Validate connectivity and the target database."""

    from etl.load import get_engine

    engine = get_engine(str(CONFIG_PATH))

    try:
        with engine.connect() as connection:

            database = connection.execute(
                text("SELECT current_database()")
            ).scalar_one()

            if database != DATABASE_NAME:
                raise RuntimeError(
                    f"Unexpected database: {database}. "
                    f"Expected: {DATABASE_NAME}"
                )

            print(f"PASS: Connected to {database}")

    finally:
        engine.dispose()


# --------------------------------------------------
# Task 2: Execute MediFlow ETL
# --------------------------------------------------

def run_mediflow_etl():
    """Execute the pipeline using the selected load mode."""

    load_mode = get_load_mode()

    environment = os.environ.copy()

    environment["MEDIFLOW_CONFIG"] = str(CONFIG_PATH)
    environment["MEDIFLOW_LOAD_MODE"] = load_mode

    print("Starting MediFlow ETL pipeline...")
    print(f"Load mode: {load_mode.upper()}")

    subprocess.run(
        [sys.executable, "run_pipeline.py"],
        cwd=str(PROJECT_DIR),
        env=environment,
        check=True,
    )

    print("PASS: MediFlow ETL completed successfully.")

    # Pass the actual execution mode to the verification task.
    return load_mode


# --------------------------------------------------
# Task 3: Verify PostgreSQL records
# --------------------------------------------------

def verify_loaded_records(**context):
    """
    Verify loaded records against the cleaned source files.

    Full refresh:
        Database primary keys must exactly match incoming keys.

    Incremental:
        Every incoming primary key must exist in PostgreSQL.
        Additional historical records are permitted.
    """

    import pandas as pd
    import yaml

    from etl.load import get_engine, LOAD_ORDER
    from etl.incremental_load import PRIMARY_KEYS

    task_instance = context["ti"]

    load_mode = task_instance.xcom_pull(
        task_ids="run_mediflow_etl"
    )

    if load_mode not in ("full", "incremental"):
        raise RuntimeError(
            f"Invalid or missing pipeline load mode: {load_mode}"
        )

    with CONFIG_PATH.open(
        "r",
        encoding="utf-8",
    ) as config_file:

        config = yaml.safe_load(config_file)

    processed_dir = Path(
        config.get("paths", {}).get(
            "processed_data_dir",
            "data/processed",
        )
    )

    if not processed_dir.is_absolute():
        processed_dir = PROJECT_DIR / processed_dir

    print("=" * 60)
    print("Starting dynamic database verification")
    print(f"Load mode: {load_mode.upper()}")
    print(f"Processed directory: {processed_dir}")
    print("=" * 60)

    engine = get_engine(str(CONFIG_PATH))

    total_expected = 0
    total_actual = 0

    try:
        with engine.connect() as connection:

            database = connection.execute(
                text("SELECT current_database()")
            ).scalar_one()

            if database != DATABASE_NAME:
                raise RuntimeError(
                    f"Unexpected database: {database}"
                )

            for table_name in LOAD_ORDER:

                primary_key = PRIMARY_KEYS[table_name]

                csv_path = (
                    processed_dir / f"{table_name}.csv"
                )

                if not csv_path.is_file():
                    raise FileNotFoundError(
                        f"Missing cleaned dataset: {csv_path}"
                    )

                clean_df = pd.read_csv(
                    csv_path,
                    usecols=[primary_key],
                    dtype={primary_key: "string"},
                    keep_default_na=False,
                )

                expected_count = len(clean_df)

                if (
                    clean_df[primary_key].isna().any()
                    or clean_df[primary_key].str.strip().eq("").any()
                ):
                    raise RuntimeError(
                        f"{table_name}: null or empty primary keys"
                    )

                if clean_df[primary_key].duplicated().any():
                    raise RuntimeError(
                        f"{table_name}: duplicate primary keys"
                    )

                expected_keys = set(
                    clean_df[primary_key].tolist()
                )

                # Table and column names come from trusted
                # internal mappings, not external input.
                result = connection.execute(
                    text(
                        f"SELECT CAST({primary_key} AS TEXT) "
                        f"FROM {table_name}"
                    )
                )

                actual_key_list = result.scalars().all()

                actual_count = len(actual_key_list)
                actual_keys = set(actual_key_list)

                if len(actual_keys) != actual_count:
                    raise RuntimeError(
                        f"{table_name}: duplicate database keys"
                    )

                missing_keys = expected_keys - actual_keys
                extra_keys = actual_keys - expected_keys

                if missing_keys:
                    raise RuntimeError(
                        f"{table_name}: "
                        f"{len(missing_keys)} incoming records "
                        "are missing from PostgreSQL"
                    )

                if load_mode == "full":

                    if actual_count != expected_count or extra_keys:
                        raise RuntimeError(
                            f"{table_name}: full-refresh mismatch. "
                            f"Expected {expected_count:,}, "
                            f"found {actual_count:,}"
                        )

                elif load_mode == "incremental":

                    if actual_count < expected_count:
                        raise RuntimeError(
                            f"{table_name}: incremental mismatch. "
                            f"Expected at least {expected_count:,}, "
                            f"found {actual_count:,}"
                        )

                print(
                    f"PASS: {table_name} | "
                    f"incoming={expected_count:,} | "
                    f"database={actual_count:,} | "
                    f"additional={len(extra_keys):,}"
                )

                total_expected += expected_count
                total_actual += actual_count

            print("=" * 60)
            print("All 8 tables verified successfully.")
            print(f"Load mode: {load_mode.upper()}")
            print(f"Incoming records: {total_expected:,}")
            print(f"Database records: {total_actual:,}")
            print("=" * 60)

    finally:
        engine.dispose()


# --------------------------------------------------
# Airflow configuration
# --------------------------------------------------

default_args = {
    "owner": "mediflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


with DAG(
    dag_id="mediflow_etl",
    description=(
        "MediFlow daily ETL with dynamic "
        "database verification"
    ),
    start_date=pendulum.datetime(
        2026, 11, 24, 0, 0,
        tz="Asia/Kolkata",
    ),
    schedule="0 2 * * *",
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=[
        "mediflow",
        "etl",
        "data-engineering",
    ],
) as dag:

    check_database = PythonOperator(
        task_id="check_database_connection",
        python_callable=check_database_connection,
    )

    run_etl = PythonOperator(
        task_id="run_mediflow_etl",
        python_callable=run_mediflow_etl,
    )

    verify_records = PythonOperator(
        task_id="verify_loaded_records",
        python_callable=verify_loaded_records,
    )

    check_database >> run_etl >> verify_records