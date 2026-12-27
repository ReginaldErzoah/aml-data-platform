
from uuid import uuid4

from aml_data_platform.database import get_connection
from aml_data_platform.maintenance import (
    find_stale_pipeline_runs,
    mark_stale_pipeline_runs,
    update_pipeline_heartbeat,
)


def test_stale_pipeline_run_recovery():
    run_id = uuid4()

    try:
        # Create a simulated abandoned pipeline run.
        with get_connection() as connection:
            connection.execute(
                """
                INSERT INTO aml.pipeline_runs (
                    run_id,
                    status,
                    input_file,
                    started_at,
                    last_heartbeat_at
                )
                VALUES (
                    %s,
                    'running',
                    'data/raw/test_stale.csv',
                    NOW() - INTERVAL '2 hours',
                    NOW() - INTERVAL '2 hours'
                )
                """,
                (run_id,),
            )

        # Confirm that the run is detected.
        stale_runs = find_stale_pipeline_runs(
            timeout_minutes=60
        )

        assert any(
            run["run_id"] == str(run_id)
            for run in stale_runs
        )

        # Mark stale runs as failed.
        updated_count = mark_stale_pipeline_runs(
            timeout_minutes=60
        )

        assert updated_count >= 1

        # Verify the database record.
        with get_connection() as connection:
            result = connection.execute(
                """
                SELECT status, error_type, finished_at
                FROM aml.pipeline_runs
                WHERE run_id = %s
                """,
                (run_id,),
            ).fetchone()

        assert result is not None
        assert result[0] == "failed"
        assert result[1] == "PipelineTimeout"
        assert result[2] is not None

    finally:
        with get_connection() as connection:
            connection.execute(
                """
                DELETE FROM aml.pipeline_runs
                WHERE run_id = %s
                """,
                (run_id,),
            )


def test_update_pipeline_heartbeat():
    run_id = uuid4()

    try:
        # Create an active pipeline run.
        with get_connection() as connection:
            connection.execute(
                """
                INSERT INTO aml.pipeline_runs (
                    run_id,
                    status,
                    input_file,
                    started_at,
                    last_heartbeat_at
                )
                VALUES (
                    %s,
                    'running',
                    'data/raw/test_heartbeat.csv',
                    NOW() - INTERVAL '10 minutes',
                    NOW() - INTERVAL '10 minutes'
                )
                """,
                (run_id,),
            )

        # Refresh its heartbeat.
        update_pipeline_heartbeat(str(run_id))

        # Verify the heartbeat was updated.
        with get_connection() as connection:
            result = connection.execute(
                """
                SELECT
                    status,
                    started_at,
                    last_heartbeat_at
                FROM aml.pipeline_runs
                WHERE run_id = %s
                """,
                (run_id,),
            ).fetchone()

        assert result is not None
        assert result[0] == "running"
        assert result[2] is not None
        assert result[2] > result[1]

    finally:
        with get_connection() as connection:
            connection.execute(
                """
                DELETE FROM aml.pipeline_runs
                WHERE run_id = %s
                """,
                (run_id,),
            )


def test_update_heartbeat_rejects_inactive_run():
    run_id = uuid4()

    try:
        # Create a completed pipeline run.
        with get_connection() as connection:
            connection.execute(
                """
                INSERT INTO aml.pipeline_runs (
                    run_id,
                    status,
                    input_file,
                    started_at,
                    finished_at
                )
                VALUES (
                    %s,
                    'success',
                    'data/raw/test_completed.csv',
                    NOW() - INTERVAL '10 minutes',
                    NOW()
                )
                """,
                (run_id,),
            )

        try:
            update_pipeline_heartbeat(str(run_id))
            assert False, "Expected ValueError was not raised."

        except ValueError:
            pass

    finally:
        with get_connection() as connection:
            connection.execute(
                """
                DELETE FROM aml.pipeline_runs
                WHERE run_id = %s
                """,
                (run_id,),
            )
