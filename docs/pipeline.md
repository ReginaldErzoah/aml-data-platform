# Data Pipeline Engineering

## 1. Overview

The pipeline processes financial transaction data through a streaming ETL workflow.

Its primary objective is to process large datasets without loading the entire source file into memory.

## 2. Pipeline Components

| Module | Responsibility |
|---|---|
| extract.py | Read transaction records from CSV |
| validate.py | Validate transaction records |
| transform.py | Standardize valid transaction records |
| pipeline.py | Coordinate pipeline execution |
| parquet_writer.py | Generate and publish Parquet outputs |
| storage.py | Configure Cloudflare R2 access |
| run_metadata.py | Record pipeline execution metadata |
| logging_config.py | Configure application logging |
| maintenance.py | Manage pipeline heartbeats and stale runs |

## 3. Extraction

The extraction stage reads records incrementally from the source CSV file.

This approach supports large datasets without requiring the entire dataset to reside in memory.

## 4. Validation

Transaction records are checked against the pipeline's validation rules.

Records that fail validation are classified as rejected records.

## 5. Transformation

Valid transaction records are standardized before publication.

Transformation includes the required data type conversions and field normalization.

## 6. Output Classification

The pipeline separates records into two categories:

| Output | Description |
|---|---|
| Processed | Records that pass validation and transformation |
| Rejected | Records that fail validation or cannot be processed |

## 7. Batching and Memory Management

The pipeline uses batch-based output writing.

The current batch size is configured in pipeline.py.

This limits memory consumption during large dataset processing.

## 8. Parquet Generation and Publication

The parquet_writer module:

- Writes processed records to Parquet.
- Writes rejected records to Parquet.
- Publishes outputs to Cloudflare R2.
- Organizes objects by pipeline run ID.
- Generates publication metadata.
- Verifies published outputs.

## 9. Pipeline Execution Tracking

Each execution receives a unique run ID.

The pipeline records:

- Execution status.
- Input file.
- Output location.
- Start and completion timestamps.
- Processing counts.
- Duration.
- Error details.

Execution metadata is stored in Supabase and also written locally as JSON.

## 10. Error Handling and Recovery

The pipeline records failed executions and attempts to update their metadata.

Heartbeat updates help identify executions that remain in a running state beyond the configured timeout.

Publication verification helps confirm that expected outputs are available in R2.

Advanced automatic retries and resumable processing remain future improvements.

## 11. Testing

The project uses pytest to test individual components and pipeline behaviour.

Run the test suite:

```bash
uv run pytest
```

## 12. Current Processing Result

The initial full-dataset execution successfully processed the IBM AML HI-Small dataset.

| Metric | Result |
|---|---:|
| Extracted records | 5,078,345 |
| Validated records | 5,078,345 |
| Rejected records | 0 |
| Published processed records | 5,078,345 |
| Published rejected records | 0 |
| Execution duration | 109.08 seconds |
| Publication verification | Verified |

This is a recorded execution result, not a guaranteed performance benchmark.
