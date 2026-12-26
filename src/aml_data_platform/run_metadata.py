import json
import os
import tempfile
from pathlib import Path


def write_run_metadata(
    metadata: dict[str, object],
    output_directory: Path = Path("logs/runs"),
) -> Path:

    output_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    run_id = metadata["run_id"]

    output_path = output_directory / f"run_{run_id}.json"

    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=output_directory,
            prefix=".run-",
            suffix=".tmp",
            delete=False,
        ) as file:

            temporary_path = Path(file.name)

            json.dump(
                metadata,
                file,
                indent=4,
            )

            file.flush()
            os.fsync(file.fileno())

        os.replace(
            temporary_path,
            output_path,
        )

        return output_path

    except Exception:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)

        raise
