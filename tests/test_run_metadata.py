import json

from aml_data_platform.run_metadata import write_run_metadata


def test_write_run_metadata(tmp_path):

    metadata = {
        "run_id": "abc123",
        "status": "success",
        "duration_seconds": 12.5,
        "counts": {
            "records_extracted": 100,
            "records_validated": 95,
            "records_rejected": 5,
        },
    }

    output_path = write_run_metadata(
        metadata=metadata,
        output_directory=tmp_path,
    )

    assert output_path.is_file()
    assert output_path.name == "run_abc123.json"

    saved_metadata = json.loads(
        output_path.read_text(encoding="utf-8")
    )

    assert saved_metadata == metadata
    assert saved_metadata["status"] == "success"
    assert saved_metadata["counts"]["records_rejected"] == 5
