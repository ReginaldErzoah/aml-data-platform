
from datetime import timedelta

from aml_data_platform.database import get_connection


def find_stale_pipeline_runs(
    timeout_minutes: int = 60,
) -> list[dict[str, object]]:
    """
    Find pipeline runs whose last heartbeat exceeds
    the configured timeout.
    """

    if timeout_minutes <= 0:
        raise ValueError("Timeout must be greater than zero.")

    cutoff_time = timedelta(minutes=timeout_minutes)

    with get_connection() as connection:
        rows = connection.execute(
            """
            SELECT
                run_id,
                input_file,
                started_at,
                last_heartbeat_at
            FROM aml.pipeline_runs
            WHERE status = 'running'
              AND COALESCE(
                    last_heartbeat_at,
                    started_at
                  ) < NOW() - %s
            ORDER BY started_at ASC
            """,
            (cutoff_time,),
        ).fetchall()

    return [
        {
            "run_id": str(row[0]),
            "input_file": row[1],
            "started_at": row[2],
            "last_heartbeat_at": row[3],
        }
        for row in rows
    ]


def mark_stale_pipeline_runs(
    timeout_minutes: int = 60,
) -> int:
    """
    Mark pipeline runs that have exceeded their heartbeat
    timeout as failed.

    Returns the number of runs updated.
    """

    if timeout_minutes <= 0:
        raise ValueError("Timeout must be greater than zero.")

    cutoff_time = timedelta(minutes=timeout_minutes)

    with get_connection() as connection:
        result = connection.execute(
            """
            UPDATE aml.pipeline_runs
            SET
                status = 'failed',
                finished_at = NOW(),
                duration_seconds = EXTRACT(
                    EPOCH FROM (NOW() - started_at)
                ),
                error_type = 'PipelineTimeout',
                error_message = (
                    'Pipeline run exceeded its heartbeat timeout.'
                ),
                updated_at = NOW()
            WHERE status = 'running'
              AND COALESCE(
                    last_heartbeat_at,
                    started_at
                  ) < NOW() - %s
            RETURNING run_id
            """,
            (cutoff_time,),
        )

        updated_runs = result.fetchall()

    return len(updated_runs)


def update_pipeline_heartbeat(run_id: str) -> None:
    """
    Refresh the heartbeat timestamp of an active pipeline run.
    """

    with get_connection() as connection:
        result = connection.execute(
            """
            UPDATE aml.pipeline_runs
            SET
                last_heartbeat_at = NOW(),
                updated_at = NOW()
            WHERE run_id = %s
              AND status = 'running'
            RETURNING run_id
            """,
            (run_id,),
        )

        updated_run = result.fetchone()

    if updated_run is None:
        raise ValueError(
            f"Cannot update heartbeat for inactive or unknown run: {run_id}"
        )
