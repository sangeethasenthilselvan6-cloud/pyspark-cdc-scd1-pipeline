
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, sum as spark_sum, when
from pyspark.sql.types import (
    IntegerType,
    StringType
)


def validate_employee_schema(df: DataFrame) -> None:
    """
    Validate required employee columns and data types.
    """

    expected_schema = {
        "employee_id": IntegerType,
        "name": StringType,
        "department": StringType,
        "salary": IntegerType
    }

    actual_schema = {
        field.name: type(field.dataType)
        for field in df.schema.fields
    }

    # Check missing columns
    missing_columns = set(expected_schema) - set(actual_schema)

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {sorted(missing_columns)}"
        )

    # Check incorrect data types
    invalid_columns = []

    for column_name, expected_type in expected_schema.items():

        actual_type = actual_schema[column_name]

        if actual_type != expected_type:
            invalid_columns.append(
                f"{column_name}: expected {expected_type.__name__}, "
                f"got {actual_type.__name__}"
            )

    if invalid_columns:
        raise ValueError(
            "Invalid employee schema: " + "; ".join(invalid_columns)
        )

def validate_employee_nulls(df: DataFrame) -> None:
    """
    Check null values across required employee columns
    using a single Spark aggregation.
    """

    required_columns = [
        "employee_id",
        "name",
        "department",
        "salary"
    ]

    null_expressions = [
        spark_sum(
            when(col(column_name).isNull(), 1).otherwise(0)
        ).alias(column_name)
        for column_name in required_columns
    ]

    null_counts = df.agg(*null_expressions).first().asDict()

    invalid_columns = {
        column_name: count
        for column_name, count in null_counts.items()
        if count is not None and count > 0
    }

    if invalid_columns:
        raise ValueError(
            f"Null values detected in employee data: {invalid_columns}"
        )

def validate_final_employee_data(final_df: DataFrame) -> None:
    """
    Validate final employee data.
    """

    validate_employee_nulls(final_df)
    validate_duplicate_employee_ids(final_df)

def validate_employee_business_rules(df: DataFrame) -> None:
    """
    Validate employee business rules.

    Rules:
    1. Salary must be greater than zero.
    """

    invalid_salary_count = (
        df
        .filter(col("salary") <= 0)
        .count()
    )

    if invalid_salary_count > 0:
        raise ValueError(
            f"Invalid salary detected: {invalid_salary_count} records "
            "have salary less than or equal to zero"
        )

def validate_cdc_operations(df: DataFrame) -> None:
    """
    Ensure CDC operation values are valid.
    """

    allowed_operations = ["INSERT", "UPDATE", "DELETE"]

    invalid_operation_count = (
        df
        .filter(
            col("operation").isNull()
            | (~col("operation").isin(*allowed_operations))
        )
        .count()
    )

    if invalid_operation_count > 0:
        raise ValueError(
            f"Invalid CDC operations detected: "
            f"{invalid_operation_count} records"
        )
def validate_employee_data_quality(df: DataFrame) -> None:
    """
    Run complete employee data quality validation.
    """

    validate_employee_schema(df)
    validate_final_employee_data(df)
    validate_employee_business_rules(df)

def validate_duplicate_employee_ids(df: DataFrame) -> None:
    """
    Ensure employee IDs are unique.
    """

    duplicate_count = (
        df
        .groupBy("employee_id")
        .count()
        .filter(col("count") > 1)
        .count()
    )

    if duplicate_count > 0:
        raise ValueError(
            f"Final dataset contains {duplicate_count} duplicate employee IDs"
        )    