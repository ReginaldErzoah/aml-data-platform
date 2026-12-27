# AML Data Platform

A Python-based data engineering platform for processing large-scale anti-money laundering (AML) transaction data.

The platform extracts, validates, and transforms financial transaction records, publishes processed datasets to Cloudflare R2 in Parquet format, and tracks pipeline execution metadata in Supabase PostgreSQL.

## Architecture

The platform uses a streaming ETL pipeline to process transaction data and separates transaction storage from pipeline metadata management.

```mermaid
flowchart TD
    A["Source CSV Files"] --> B["Extract"]
    B --> C["Validate"]
    C --> D["Transform"]
    D --> E{"Route Records"}

    E -->|Valid Records| F["Processed Parquet"]
    E -->|Rejected Records| G["Rejected Parquet"]

    F --> H[("Cloudflare R2")]
    G --> H

    B -.-> I["Pipeline Metadata"]
    C -.-> I
    D -.-> I
    H -.-> J["Publication Verification"]

    I --> K[("Supabase PostgreSQL")]
    I --> L["Local JSON Audit & Logs"]

    H --> M["DuckDB Analytics"]
    M --> N["Financial Data Analysis"]
```

### Pipeline Workflow

1. **Extract** - Read transaction records from CSV files using a streaming approach.
2. **Validate** - Check records for missing, invalid, or inconsistent values.
3. **Transform** - Standardize valid transaction records.
4. **Separate** - Route valid and rejected records into their respective outputs.
5. **Publish** - Store processed and rejected Parquet datasets in Cloudflare R2.
6. **Track** - Record pipeline execution metadata, processing statistics, and errors in Supabase PostgreSQL and local JSON audit files.
7. **Analyse** - Query published Parquet datasets using DuckDB.

### Storage Responsibilities

| Component | Responsibility |
|---|---|
| Cloudflare R2 | Stores processed and rejected transaction datasets in Parquet format. |
| Supabase PostgreSQL | Stores pipeline execution metadata, status, statistics, and timestamps. |
| DuckDB | Queries published Parquet datasets for analytical workloads. |
| Local filesystem | Stores application logs and JSON execution audit records. |

## Technology Stack

| Category | Technology |
|---|---|
| Language | Python |
| Package management | uv |
| Data processing | Python |
| Data format | Apache Parquet |
| Object storage | Cloudflare R2 |
| Metadata database | PostgreSQL (Supabase) |
| Analytics | DuckDB |
| Testing | Pytest |
| Code quality | Ruff |
| Version control | Git and GitHub |

## Project Structure

```text
aml-data-platform/
├── data/
│   └── raw/                 # Source transaction files
├── logs/
│   └── runs/                # Local pipeline execution records
├── sql/                     # Database SQL scripts
├── src/
│   └── aml_data_platform/
│       ├── analytics.py
│       ├── analytics_queries.py
│       ├── database.py
│       ├── extract.py
│       ├── logging_config.py
│       ├── maintenance.py
│       ├── parquet_writer.py
│       ├── pipeline.py
│       ├── run_metadata.py
│       ├── storage.py
│       ├── transform.py
│       └── validate.py
├── docs/
├── tests/
├── main.py
├── pyproject.toml
└── uv.lock
```

## Getting Started

### Prerequisites

- Python 3.13+
- [uv](https://docs.astral.sh/uv/)
- A Supabase PostgreSQL database
- A Cloudflare R2 bucket

### Installation

Clone the repository:

```bash
git clone https://github.com/ReginaldErzoah/aml-data-platform.git
cd aml-data-platform
```

Install dependencies:

```bash
uv sync
```

### Environment Variables

Create a `.env` file in the project root and configure the required credentials:

```env
SUPABASE_DB_HOST=
SUPABASE_DB_PORT=
SUPABASE_DB_NAME=
SUPABASE_DB_USER=
SUPABASE_DB_PASSWORD=

R2_ACCOUNT_ID=
R2_ACCESS_KEY_ID=
R2_SECRET_ACCESS_KEY=
R2_BUCKET_NAME=
```

Keep your `.env` file private. Never commit credentials to GitHub.

### Run the Pipeline

Place your source CSV file in `data/raw/`.

Update the input file path in `main.py`, then execute:

```bash
uv run python main.py
```

The pipeline processes the dataset and publishes the resulting Parquet files to Cloudflare R2.

### Run Tests

```bash
uv run pytest
```

### Run Analytics

```bash
uv run python -m aml_data_platform.analytics_queries
```

## Current Capabilities

- Streaming processing of large CSV datasets.
- Transaction validation and transformation.
- Separation of valid and rejected records.
- Parquet dataset generation.
- Cloudflare R2 data publication.
- Publication verification.
- Supabase pipeline execution tracking.
- Pipeline heartbeat and stale-run management.
- Local JSON execution audit records.
- DuckDB analytics over published datasets.

## Project Direction

The platform is being developed as the data engineering foundation for a broader financial intelligence system.

Planned capabilities include:

- Automated pipeline orchestration and advanced DataOps.
- Data quality monitoring and reconciliation.
- Advanced financial analytics and feature engineering.
- Machine learning for suspicious transaction detection.
- Model lifecycle management with MLflow.
- Prediction services using FastAPI.
- An interactive financial intelligence dashboard.
- AI-assisted investigation and decision support.

The system is designed to support human investigation. Risk indicators and model predictions are not proof of criminal activity.

## Development Principles

- Reliability before complexity.
- Streaming and memory-efficient data processing.
- Reproducible pipeline execution.
- Data integrity and traceability.
- Modular, testable code.
- Secure handling of financial data and credentials.

## License

See the [LICENSE](LICENSE) file.