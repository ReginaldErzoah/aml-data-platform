# AML Data Platform
Anti Money Laudering Platform

Data Source:
https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml/


### Project structure

```
aml-data-engineering-platform/
│
├── data/
│   ├── raw/
│   │   └── HI-Small_Trans.csv
│   │
│   ├── processed/
│   └── rejected/
│
├── src/
│   └── aml_pipeline/
│       ├── __init__.py
│       ├── extract.py
│       ├── validate.py
│       ├── transform.py
│       ├── load.py
│       └── pipeline.py
│
├── sql/
│   └── schema.sql
│
├── tests/
│   ├── test_extract.py
│   ├── test_validate.py
│   └── test_transform.py
│
├── logs/
│
├── main.py
│
├── pyproject.toml
├── uv.lock
├── .env
├── .env.example
├── .gitignore
└── README.md
```