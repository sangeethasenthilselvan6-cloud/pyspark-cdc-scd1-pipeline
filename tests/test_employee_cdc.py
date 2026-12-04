
import pytest

import src.employee_cdc_pipeline as pipeline

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)
from pyspark.sql.functions import col
from src.cdc_transformations import apply_cdc_operations
from src.cdc_validations import (
    validate_final_employee_data,
    validate_employee_schema
)
from src.cdc_validations import validate_employee_nulls
from src.cdc_validations import validate_employee_business_rules
from src.cdc_validations import validate_cdc_operations

@pytest.fixture
def spark():

    session = (
        SparkSession.builder
        .appName("Employee_CDC_Tests")
        .master("local[2]")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture
def initial_employee_data(spark):

    schema = StructType([
        StructField("employee_id", IntegerType(), False),
        StructField("name", StringType(), True),
        StructField("department", StringType(), True),
        StructField("salary", IntegerType(), True)
    ])

    data = [
        (101, "John", "IT", 50000),
        (102, "David", "HR", 45000),
        (103, "Sarah", "Finance", 60000)
    ]

    return spark.createDataFrame(data, schema)


def test_update_employee(spark, initial_employee_data):

    updates = [
        (101, "John", "IT", 55000, "UPDATE")
    ]

    update_schema = initial_employee_data.schema.add(
        "operation", StringType(), True
    )

    updates_df = spark.createDataFrame(updates, update_schema)

    result_df = apply_cdc_operations(
        initial_employee_data,
        updates_df
    )

    john = (
        result_df
        .filter(result_df.employee_id == 101)
        .first()
    )

    assert john.salary == 55000
    assert result_df.count() == 3


def test_insert_employee(spark, initial_employee_data):

    updates = [
        (104, "Anita", "HR", 48000, "INSERT")
    ]

    update_schema = initial_employee_data.schema.add(
        "operation", StringType(), True
    )

    updates_df = spark.createDataFrame(updates, update_schema)

    result_df = apply_cdc_operations(
        initial_employee_data,
        updates_df
    )

    assert result_df.count() == 4

    anita = (
        result_df
        .filter(result_df.employee_id == 104)
        .first()
    )

    assert anita is not None
    assert anita.name == "Anita"


def test_delete_employee(spark, initial_employee_data):

    updates = [
        (103, "Sarah", "Finance", 60000, "DELETE")
    ]

    update_schema = initial_employee_data.schema.add(
        "operation", StringType(), True
    )

    updates_df = spark.createDataFrame(updates, update_schema)

    result_df = apply_cdc_operations(
        initial_employee_data,
        updates_df
    )

    assert result_df.count() == 2

    deleted_employee = (
        result_df
        .filter(result_df.employee_id == 103)
        .count()
    )

    assert deleted_employee == 0


def test_empty_cdc_input(spark, initial_employee_data):

    update_schema = initial_employee_data.schema.add(
        "operation", StringType(), True
    )

    # Create a genuinely empty DataFrame
    updates_df = spark.createDataFrame(
        [],
        update_schema
    )

    result_df = apply_cdc_operations(
        initial_employee_data,
        updates_df
    )

    assert result_df.count() == 3

    # Existing employee records should remain unchanged
    assert result_df.filter(
        result_df.employee_id == 101
    ).first().salary == 50000



def test_duplicate_employee_ids_are_detected(
    spark, initial_employee_data
):

    duplicate_data = [
        (101, "John", "IT", 50000),
        (101, "John", "IT", 55000)
    ]

    duplicate_df = spark.createDataFrame(
        duplicate_data,
        initial_employee_data.schema
    )

    duplicate_count = (
        duplicate_df
        .groupBy("employee_id")
        .count()
        .filter("count > 1")
        .count()
    )

    assert duplicate_count == 1


def test_invalid_cdc_operation_is_detected(spark):

    invalid_data = [
        (105, "Peter", "IT", 60000, "UPSERT")
    ]

    schema = StructType([
        StructField("employee_id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("department", StringType(), True),
        StructField("salary", IntegerType(), True),
        StructField("operation", StringType(), True)
    ])

    updates_df = spark.createDataFrame(invalid_data, schema)

    invalid_operations = updates_df.filter(
        ~col("operation").isin("INSERT", "UPDATE", "DELETE")
        | col("operation").isNull()
    )

    assert invalid_operations.count() == 1


def test_valid_employee_data(spark):
    data = [
        (1, "Arun", "IT", 60000),
        (2, "Priya", "HR", 55000)
    ]

    columns = ["employee_id", "name", "department", "salary"]

    df = spark.createDataFrame(data, columns)

    # Should not raise an exception
    validate_final_employee_data(df)


def test_null_employee_id_is_detected(spark):
    data = [
        (None, "Arun", "IT", 60000),
        (2, "Priya", "HR", 55000)
    ]

    columns = ["employee_id", "name", "department", "salary"]

    df = spark.createDataFrame(data, columns)

    with pytest.raises(ValueError, match="Null values detected in employee data"):
        validate_final_employee_data(df)


def test_duplicate_employee_id_is_detected(spark):
    from src.cdc_validations import validate_duplicate_employee_ids

    data = [
        (1, "Arun", "IT", 60000),
        (1, "Priya", "HR", 55000),
        (2, "David", "Finance", 50000)
    ]

    columns = ["employee_id", "name", "department", "salary"]

    df = spark.createDataFrame(data, columns)

    with pytest.raises(ValueError, match="duplicate employee IDs"):
        validate_duplicate_employee_ids(df)

def test_missing_initial_file_returns_false(monkeypatch, tmp_path):

    # Point the initial file to a nonexistent temporary file
    monkeypatch.setattr(
        pipeline,
        "INITIAL_PATH",
        tmp_path / "missing_initial.csv"
    )

    # Point the updates file to another nonexistent temporary file
    monkeypatch.setattr(
        pipeline,
        "UPDATES_PATH",
        tmp_path / "updates.csv"
    )

    result = pipeline.run_employee_cdc_pipeline()

    assert result is False

def test_missing_updates_file_returns_false(monkeypatch, tmp_path):

    # Create a temporary initial file
    initial_file = tmp_path / "employees_initial.csv"
    initial_file.write_text(
        "employee_id,name,department,salary\n"
        "101,John,IT,50000\n"
    )

    monkeypatch.setattr(
        pipeline,
        "INITIAL_PATH",
        initial_file
    )

    monkeypatch.setattr(
        pipeline,
        "UPDATES_PATH",
        tmp_path / "missing_updates.csv"
    )

    result = pipeline.run_employee_cdc_pipeline()

    assert result is False    

def test_missing_required_columns_returns_false(monkeypatch, tmp_path):

    # Create initial CSV with missing salary column
    initial_file = tmp_path / "employees_initial.csv"

    initial_file.write_text(
        "employee_id,name,department\n"
        "101,John,IT\n"
    )

    # Create valid CDC updates CSV
    updates_file = tmp_path / "employees_updates.csv"

    updates_file.write_text(
        "employee_id,name,department,salary,operation\n"
        "101,John,IT,55000,UPDATE\n"
    )

    monkeypatch.setattr(
        pipeline,
        "INITIAL_PATH",
        initial_file
    )

    monkeypatch.setattr(
        pipeline,
        "UPDATES_PATH",
        updates_file
    )

    result = pipeline.run_employee_cdc_pipeline()

    assert result is False    


def test_valid_employee_schema(spark):

    schema = StructType([
        StructField("employee_id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("department", StringType(), True),
        StructField("salary", IntegerType(), True)
    ])

    data = [
        (101, "John", "IT", 50000)
    ]

    df = spark.createDataFrame(data, schema)

    validate_employee_schema(df)

def test_employee_schema_detects_missing_columns(spark):

    schema = StructType([
        StructField("employee_id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("department", StringType(), True)
    ])

    data = [
        (101, "John", "IT")
    ]

    df = spark.createDataFrame(data, schema)

    with pytest.raises(
        ValueError,
        match="Missing required columns"
    ):
        validate_employee_schema(df)


def test_employee_data_without_nulls(spark):
    data = [
        (101, "John", "IT", 50000)
    ]

    columns = ["employee_id", "name", "department", "salary"]

    df = spark.createDataFrame(data, columns)

    validate_employee_nulls(df)


def test_employee_null_values_are_detected(spark):
    data = [
        (101, "John", None, 50000),
        (102, None, "HR", 55000)
    ]

    columns = ["employee_id", "name", "department", "salary"]

    df = spark.createDataFrame(data, columns)

    with pytest.raises(ValueError, match="Null values detected"):
        validate_employee_nulls(df)


def test_valid_employee_salary(spark):
    data = [
        (101, "John", "IT", 50000),
        (102, "Priya", "HR", 60000)
    ]

    columns = ["employee_id", "name", "department", "salary"]

    df = spark.createDataFrame(data, columns)

    validate_employee_business_rules(df)


def test_invalid_employee_salary_is_detected(spark):
    data = [
        (101, "John", "IT", 50000),
        (102, "Priya", "HR", -5000),
        (103, "David", "Finance", 0)
    ]

    columns = ["employee_id", "name", "department", "salary"]

    df = spark.createDataFrame(data, columns)

    with pytest.raises(ValueError, match="Invalid salary detected"):
        validate_employee_business_rules(df)


def test_valid_cdc_operations(spark):

    data = [
        (101, "INSERT"),
        (102, "UPDATE"),
        (103, "DELETE")
    ]

    schema = ["employee_id", "operation"]

    df = spark.createDataFrame(data, schema)

    validate_cdc_operations(df)


def test_invalid_cdc_operation_is_rejected(spark):

    data = [
        (101, "UPSERT")
    ]

    schema = ["employee_id", "operation"]

    df = spark.createDataFrame(data, schema)

    with pytest.raises(ValueError, match="Invalid CDC operations"):
        validate_cdc_operations(df)


def test_null_cdc_operation_is_rejected(spark):

    data = [
        (101, None)
    ]

    schema = StructType([
        StructField("employee_id", IntegerType(), True),
        StructField("operation", StringType(), True)
    ])

    df = spark.createDataFrame(data, schema)

    with pytest.raises(ValueError, match="Invalid CDC operations"):
        validate_cdc_operations(df)
