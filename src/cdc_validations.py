
from pyspark.sql import DataFrame
from pyspark.sql.functions import col


def validate_final_employee_data(final_df: DataFrame) -> None:
    """
    Validate final employee data.

    Checks:
    1. Employee IDs should not be null.
    2. Employee IDs should be unique.

    Raises:
        ValueError: If validation fails.
    """

    # Check for null employee IDs
    null_id_count = (
        final_df
        .filter(col("employee_id").isNull())
        .count()
    )

    if null_id_count > 0:
        raise ValueError(
            f"Final dataset contains {null_id_count} null employee IDs"
        )

    # Check for duplicate employee IDs
    duplicate_count = (
        final_df
        .groupBy("employee_id")
        .count()
        .filter(col("count") > 1)
        .count()
    )

    if duplicate_count > 0:
        raise ValueError(
            f"Final dataset contains {duplicate_count} duplicate employee IDs"
        )

    return None
