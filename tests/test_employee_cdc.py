
import pytest

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)
from pyspark.sql.functions import col
from src.cdc_transformations import apply_cdc_operations
from src.cdc_validations import validate_final_employee_data


@pytest.fixture(scope="module")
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

    with pytest.raises(ValueError, match="null employee IDs"):
        validate_final_employee_data(df)


def test_duplicate_employee_id_is_detected(spark):
    data = [
        (1, "Arun", "IT", 60000),
        (1, "Priya", "HR", 55000)
    ]

    columns = ["employee_id", "name", "department", "salary"]

    df = spark.createDataFrame(data, columns)

    with pytest.raises(ValueError, match="duplicate employee IDs"):
        validate_final_employee_data(df)

