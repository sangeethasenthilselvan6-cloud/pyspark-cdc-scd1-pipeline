
# PySpark CDC Pipeline – SCD Type 1

## Project Overview

This project demonstrates a batch-based Change Data Capture (CDC) pipeline using PySpark.

It processes employee data by identifying INSERT, UPDATE, and DELETE operations and applies Slowly Changing Dimension Type 1 (SCD Type 1) logic to maintain the latest employee records.

The pipeline runs locally using PySpark.

## Technologies Used

- Python
- Apache PySpark
- PyArrow
- Pandas
- Parquet
- Git and GitHub

## Project Structure

```text
cdc_scd1_pipeline/
│
├── src/
│   ├── employee_pipeline.py
│   └── employee_cdc_pipeline.py
│
├── resources/
│   ├── input/
│   │   ├── employees_initial.csv
│   │   └── employees_updates.csv
│   │
│   └── output/
│       └── employees_cdc/
│
├── .gitignore
└── README.md
```

## Pipeline Workflow

1. Read the initial employee dataset.
2. Read the incoming CDC records.
3. Identify INSERT, UPDATE, and DELETE operations.
4. Apply DELETE operations by removing matching employee records.
5. Apply UPDATE operations by replacing existing employee records with their latest values.
6. Apply INSERT operations by adding new employee records.
7. Combine the resulting records.
8. Write the final dataset in Parquet format.

## SCD Type 1 Implementation

SCD Type 1 overwrites existing records with updated values.

It does not maintain historical versions of records.

| CDC Operation | Pipeline Behaviour |
|---|---|
| INSERT | Adds a new employee |
| UPDATE | Replaces the existing employee record |
| DELETE | Removes the employee record |

## Prerequisites

- Python installed
- Java compatible with your PySpark version
- PySpark
- Pandas
- PyArrow

## Setup Instructions

Clone the repository:

```bash
git clone https://github.com/sangeethasenthilselvan6-cloud/pyspark-cdc-scd1-pipeline.git
```

Navigate into the project:

```bash
cd pyspark-cdc-scd1-pipeline
```

Create a virtual environment:

```bash
python3 -m venv .venv
```

Activate it on Linux or WSL:

```bash
source .venv/bin/activate
```

Install dependencies:

```bash
pip install pyspark pandas pyarrow
```

## Run the Pipeline

Run the CDC pipeline from the project root:

```bash
python src/employee_cdc_pipeline.py
```

The final processed dataset is written to:

```text
resources/output/employees_cdc/
```

## Key Learning Outcomes

- Understanding batch-based CDC processing
- Implementing SCD Type 1 transformations
- Using PySpark DataFrame operations
- Performing joins and anti-joins
- Handling INSERT, UPDATE, and DELETE operations
- Writing processed data in Parquet format
- Managing a data engineering project using Git

## Future Enhancements

- Add structured logging and exception handling.
- Implement data quality validations.
- Add unit tests using Pytest.
- Introduce incremental processing.
- Implement SCD Type 2.
- Add AWS S3 integration.
- Automate pipeline execution using Apache Airflow.

---

**Author:** Sangeetha Senthilselvan
