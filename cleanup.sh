
#!/usr/bin/env bash

set -euo pipefail

echo "======================================"
echo " AML DATA PLATFORM - PROJECT CLEANUP"
echo "======================================"

# Confirm project root.
if [[ ! -f "pyproject.toml" || ! -d "src/aml_data_platform" ]]; then
    echo "Error: Run this script from the project root."
    exit 1
fi

echo ""
echo "This cleanup will remove:"
echo "- Generated Parquet datasets"
echo "- DuckDB analytics database"
echo "- Pipeline logs and run metadata"
echo "- Python cache files"
echo "- Temporary files"

echo ""
read -r -p "Continue? (yes/no): " confirmation

if [[ "$confirmation" != "yes" ]]; then
    echo "Cleanup cancelled."
    exit 0
fi

echo ""
echo "Cleaning generated data..."

# Remove generated pipeline outputs.
rm -rf data/processed/*
rm -rf data/rejected/*
rm -rf data/runs/*

# Remove DuckDB analytics database.
rm -f data/analytics.duckdb
rm -f data/analytics.duckdb.wal

# Remove logs and execution metadata.
rm -rf logs/*

# Remove Python cache directories.
find src tests -type d -name "__pycache__" \
    -prune -exec rm -rf {} +

# Remove Python compiled files.
find src tests -type f \( \
    -name "*.pyc" -o \
    -name "*.pyo" \
\) -delete

# Remove temporary files.
find . -type f \( \
    -name "*.tmp" -o \
    -name "*.temp" \
\) \
    -not -path "./.venv/*" \
    -delete

echo ""
echo "======================================"
echo " CLEANUP COMPLETED"
echo "======================================"

echo ""
echo "Preserved:"
echo "- Python source code"
echo "- Tests"
echo "- SQL scripts"
echo "- Original raw dataset"
echo "- Environment configuration"
echo "- Project documentation"

echo ""
echo "Git status:"
git status --short

echo ""
echo "Project cleanup completed successfully."
