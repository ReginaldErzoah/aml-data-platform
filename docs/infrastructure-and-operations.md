# Infrastructure and Operations

## 1. Overview

The platform uses external infrastructure for object storage and operational metadata, with DuckDB providing analytical access.

## 2. Environment Configuration

Sensitive configuration is loaded through environment variables using python-dotenv.

The project requires the following configuration:

### Supabase

- SUPABASE_DB_HOST
- SUPABASE_DB_PORT
- SUPABASE_DB_NAME
- SUPABASE_DB_USER
- SUPABASE_DB_PASSWORD

### Cloudflare R2

- R2_ACCOUNT_ID
- R2_ACCESS_KEY_ID
- R2_SECRET_ACCESS_KEY
- R2_BUCKET_NAME

Credentials must remain private and must never be committed to version control.

## 3. Supabase PostgreSQL

Supabase is used as the operational metadata database.

The current pipeline uses the `aml.pipeline_runs` table to track executions.

Tracked information includes:

- Run ID.
- Status.
- Input file.
- Output location.
- Execution timestamps.
- Processing statistics.
- Error information.
- Last heartbeat timestamp.

Transaction-level datasets are stored in R2 rather than Supabase.

## 4. Cloudflare R2

Cloudflare R2 provides object storage for Parquet datasets.

The current object organization follows this pattern:

```text
aml-data/
├── processed/
│   └── runs/
│       └── <run_id>/
│           └── transactions.parquet
└── rejected/
    └── runs/
        └── <run_id>/
            └── rejected_transactions.parquet
```

Publication metadata and manifests are also maintained by the publishing workflow.

## 5. DuckDB Analytics

DuckDB connects to the published Parquet datasets using its S3-compatible storage support.

The analytics module:

1. Retrieves the latest published run.
2. Verifies publication information.
3. Configures access to R2.
4. Creates analytical views over Parquet files.
5. Provides a connection for analytical queries.

## 6. Logging and Audit Records

The platform maintains application logs and local JSON execution records.

The local execution records are stored under:

```text
logs/
├── pipeline.log
└── runs/
    └── run_<run_id>.json
```

Supabase provides centralized pipeline execution metadata.

## 7. Heartbeats and Stale Runs

The maintenance module provides:

- Pipeline heartbeat updates.
- Stale execution detection.
- Stale execution failure updates.

The heartbeat mechanism helps identify potentially abandoned pipeline executions.

## 8. Running the Pipeline

Synchronize dependencies:

```bash
uv sync
```

Place the source CSV in:

```text
data/raw/
```

Update the source file path in main.py.

Execute:

```bash
uv run python main.py
```

The execution prints processing counts and publication verification results.

## 9. Running Analytics

Execute:

```bash
uv run python -m aml_data_platform.analytics_queries
```

## 10. Running Tests

Execute:

```bash
uv run pytest
```

## 11. Code Quality

Run Ruff:

```bash
uv run ruff check .
```

## 12. Future Operational Improvements

Planned improvements include:

- Prefect orchestration.
- Automated retries and recovery.
- Data quality monitoring.
- Data reconciliation.
- Docker-based deployment.
- GitHub Actions CI/CD.
- Structured observability.
- Access control and security hardening.
- Automated infrastructure and deployment management.
