"""
End-to-end integration tests for MediFlow Analytics.

Tests:
- Synthetic data generation
- Full ETL pipeline execution
- Quarantine generation
- Database primary-key completeness
- Incremental idempotency
- Record insertion and updates
- Historical record preservation

Uses temporary source files and an isolated test database.
"""

import os
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest
import yaml
from sqlalchemy import text

from etl.load import LOAD_ORDER, get_engine
from etl.incremental_load import PRIMARY_KEYS


pytestmark = pytest.mark.skipif(
    os.getenv("RUN_DB_INTEGRATION_TESTS") != "1",
    reason="Requires an isolated PostgreSQL test database",
)

PROJECT_DIR = Path(__file__).resolve().parents[1]
TEST_DATABASE = "mediflow_analytics_test"


@pytest.fixture
def pipeline_environment(tmp_path):
    """Prepare isolated source files and pipeline configuration."""

    generator = PROJECT_DIR / "scripts" / "generate_data.py"

    subprocess.run(
        [sys.executable, str(generator)],
        cwd=tmp_path,
        check=True,
    )

    raw_dir = tmp_path / "data" / "raw"
    processed_dir = tmp_path / "data" / "processed"

    with open(
        PROJECT_DIR / "config" / "test_config.yaml",
        encoding="utf-8",
    ) as file:
        config = yaml.safe_load(file)

    config["paths"] = {
        "raw_data_dir": str(raw_dir),
        "processed_data_dir": str(processed_dir),
        "logs_dir": str(tmp_path / "logs"),
    }

    config_path = tmp_path / "test_config.yaml"

    with config_path.open("w", encoding="utf-8") as file:
        yaml.safe_dump(config, file)

    engine = get_engine(str(config_path))

    try:
        with engine.connect() as conn:
            database = conn.execute(
                text("SELECT current_database()")
            ).scalar_one()

            assert database == TEST_DATABASE, (
                f"SAFETY STOP: Unexpected database {database}"
            )

        yield {
            "config_path": config_path,
            "raw_dir": raw_dir,
            "processed_dir": processed_dir,
            "engine": engine,
            "working_dir": tmp_path,
        }

    finally:
        engine.dispose()


def execute_pipeline(environment, load_mode):
    """Execute the actual pipeline entry point."""

    env = os.environ.copy()

    env["MEDIFLOW_CONFIG"] = str(
        environment["config_path"]
    )

    env["MEDIFLOW_LOAD_MODE"] = load_mode

    result = subprocess.run(
        [
            sys.executable,
            str(PROJECT_DIR / "run_pipeline.py"),
        ],
        cwd=environment["working_dir"],
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=300,
    )

    assert result.returncode == 0, (
        f"Pipeline failed in {load_mode} mode.\n"
        f"STDOUT:\n{result.stdout}\n"
        f"STDERR:\n{result.stderr}"
    )

    return result


def get_database_keys(engine):
    """Return primary-key sets for all eight database tables."""

    snapshots = {}

    with engine.connect() as conn:
        for table in LOAD_ORDER:
            primary_key = PRIMARY_KEYS[table]

            keys = conn.execute(
                text(
                    f"SELECT CAST({primary_key} AS TEXT) "
                    f"FROM {table}"
                )
            ).scalars().all()

            assert len(keys) == len(set(keys))

            snapshots[table] = set(keys)

    return snapshots


def get_processed_keys(processed_dir):
    """Return primary-key sets from transformed CSV files."""

    snapshots = {}

    for table in LOAD_ORDER:
        primary_key = PRIMARY_KEYS[table]

        path = processed_dir / f"{table}.csv"

        assert path.is_file(), (
            f"Missing processed dataset: {table}"
        )

        df = pd.read_csv(
            path,
            usecols=[primary_key],
            dtype={primary_key: "string"},
            keep_default_na=False,
        )

        assert not df.empty
        assert not df[primary_key].duplicated().any()
        assert not df[primary_key].str.strip().eq("").any()

        snapshots[table] = set(df[primary_key])

    return snapshots


def test_complete_etl_pipeline(pipeline_environment):
    """
    Verify full-refresh and incremental ETL execution.

    The full refresh establishes a baseline.
    Incremental runs must preserve existing records,
    insert new records, and update changed records.
    """

    environment = pipeline_environment
    engine = environment["engine"]
    processed_dir = environment["processed_dir"]
    raw_dir = environment["raw_dir"]

    # ----------------------------------------------
    # Stage 1: Full-refresh pipeline
    # ----------------------------------------------

    execute_pipeline(environment, "full")

    baseline = get_database_keys(engine)

    expected = get_processed_keys(processed_dir)

    assert baseline == expected

    # Confirm that invalid source records were quarantined.
    rejected_dir = processed_dir / "rejected"

    assert rejected_dir.is_dir()

    rejected_files = list(
        rejected_dir.glob("*_rejected.csv")
    )

    assert rejected_files, (
        "Expected rejected records from synthetic data"
    )

    # ----------------------------------------------
    # Stage 2: Repeat unchanged incremental load
    # ----------------------------------------------

    execute_pipeline(environment, "incremental")

    repeated = get_database_keys(engine)

    assert repeated == baseline, (
        "Repeated incremental load changed primary keys"
    )

    # ----------------------------------------------
    # Stage 3: Modify temporary source records
    # ----------------------------------------------

    patients_path = raw_dir / "patients.csv"

    patients = pd.read_csv(patients_path)

    patient_id = int(
        min(baseline["patients"], key=int)
    )

    patient_mask = (
        patients["patient_id"] == patient_id
    )

    original_city = patients.loc[
        patient_mask, "city"
    ].iloc[0]

    updated_city = (
        "Kochi"
        if original_city != "Kochi"
        else "Bangalore"
    )

    patients.loc[
        patient_mask, "city"
    ] = updated_city

    patients.to_csv(
        patients_path,
        index=False,
    )

    appointments_path = raw_dir / "appointments.csv"

    appointments = pd.read_csv(appointments_path)

    # Remove one valid appointment from the incoming
    # data. Incremental loading must preserve it.
    historical_id = int(
        min(baseline["appointments"], key=int)
    )

    historical_row = appointments.loc[
        appointments["appointment_id"] == historical_id
    ].copy()

    assert len(historical_row) == 1

    appointments = appointments.loc[
        appointments["appointment_id"] != historical_id
    ].copy()

    # Insert a new valid appointment.
    new_id = int(
        appointments["appointment_id"].max()
    ) + 1000

    new_row = historical_row.copy()
    new_row["appointment_id"] = new_id

    appointments = pd.concat(
        [appointments, new_row],
        ignore_index=True,
    )

    appointments.to_csv(
        appointments_path,
        index=False,
    )

    # ----------------------------------------------
    # Stage 4: Incremental load with changes
    # ----------------------------------------------

    execute_pipeline(environment, "incremental")

    updated = get_database_keys(engine)

    incoming = get_processed_keys(processed_dir)

    for table in LOAD_ORDER:
        assert incoming[table].issubset(
            updated[table]
        )

        assert baseline[table].issubset(
            updated[table]
        )

    expected_appointments = (
        baseline["appointments"] | {str(new_id)}
    )

    assert (
        updated["appointments"]
        == expected_appointments
    )

    assert str(historical_id) in updated["appointments"]
    assert str(historical_id) not in incoming["appointments"]

    assert str(new_id) in updated["appointments"]

    # Verify that the changed column was updated.
    with engine.connect() as conn:

        actual_city = conn.execute(
            text(
                "SELECT city FROM patients "
                "WHERE patient_id = :patient_id"
            ),
            {"patient_id": patient_id},
        ).scalar_one()

        assert actual_city == updated_city

    # ----------------------------------------------
    # Stage 5: Repeat modified incremental load
    # ----------------------------------------------

    execute_pipeline(environment, "incremental")

    final_snapshot = get_database_keys(engine)

    assert final_snapshot == updated