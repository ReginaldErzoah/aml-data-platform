# System Architecture

## 1. Project Overview

The AML Data Platform is a Python-based financial data engineering platform designed to process large-scale anti-money laundering transaction datasets.

It provides reliable data ingestion, validation, transformation, storage, pipeline tracking, and analytical access.

## 2. Current Architecture

The current architecture consists of four major components:

| Component | Technology | Responsibility |
|---|---|---|
| ETL pipeline | Python | Extract, validate and transform transactions |
| Object storage | Cloudflare R2 | Store processed and rejected Parquet datasets |
| Metadata database | Supabase PostgreSQL | Track pipeline execution and operational metadata |
| Analytics engine | DuckDB | Query published Parquet datasets |

## 3. Data Flow

1. A source CSV file is placed in the raw data directory.
2. The extraction module reads records incrementally.
3. The validation module checks transaction records.
4. Valid records are transformed into standardized representations.
5. Invalid records are classified as rejected records.
6. Both datasets are written to Parquet files.
7. Parquet outputs are published to Cloudflare R2.
8. Publication is verified.
9. Pipeline execution metadata is recorded in Supabase.
10. DuckDB provides analytical access to published datasets.

## 4. Storage Architecture

### Cloudflare R2

R2 stores transaction-level data.

- Processed transactions.
- Rejected transactions.
- Publication manifests.

Objects are organized by pipeline run.

### Supabase PostgreSQL

Supabase stores operational metadata rather than transaction-level records.

The current metadata includes:

- Pipeline run identifiers.
- Input file information.
- Execution status.
- Start and completion timestamps.
- Processing counts.
- Duration.
- Error information.
- Heartbeat timestamps.

### DuckDB

DuckDB provides analytical queries over Parquet datasets published to R2.

A local DuckDB database is used for analytics.

## 5. Architectural Principles

- Reliability before complexity.
- Memory-efficient processing.
- Separation of transaction data and operational metadata.
- Reproducibility.
- Traceability.
- Modularity.
- Testability.
- Secure credential management.

## 6. Future Architecture

The platform is intended to evolve into a broader financial intelligence system.

Planned capabilities include:

- Automated orchestration with Prefect.
- Advanced financial analytics.
- Feature engineering.
- Machine learning for suspicious transaction detection.
- Experiment tracking and model management with MLflow.
- Prediction services using FastAPI.
- An intelligence dashboard using Streamlit.
- AI-assisted investigation and decision support.

These capabilities are planned and should not be interpreted as currently implemented.
