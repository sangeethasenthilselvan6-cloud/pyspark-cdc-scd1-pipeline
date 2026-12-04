
from pathlib import Path
import sys

from pyspark.sql import SparkSession

try:
    from .logger_config import get_logger
    from .cdc_transformations import apply_cdc_operations
    from .cdc_validations import (
        validate_employee_data_quality,
        validate_employee_schema,
        validate_employee_nulls,
        validate_cdc_operations
    )

except ImportError:
    from logger_config import get_logger
    from cdc_transformations import apply_cdc_operations
    from cdc_validations import (
        validate_employee_data_quality,
        validate_employee_schema,
        validate_employee_nulls,
        validate_cdc_operations
    )


# ==================================================
# 1. PROJECT CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

INITIAL_PATH = PROJECT_ROOT / "resources" / "input" / "employees_initial.csv"
UPDATES_PATH = PROJECT_ROOT / "resources" / "input" / "employees_updates.csv"
OUTPUT_PATH = PROJECT_ROOT / "resources" / "output" / "employees_cdc"

logger = get_logger("employee_cdc")


# ==================================================
# 2. MAIN PIPELINE FUNCTION
# ==================================================

def run_employee_cdc_pipeline():

    spark = None

    try:
        logger.info("========================================")
        logger.info("Employee CDC pipeline started")
        logger.info("========================================")

        # --------------------------------------------------
        # 3. VALIDATE INPUT FILES
        # --------------------------------------------------

        if not INITIAL_PATH.is_file():
            raise FileNotFoundError(
                f"Initial employee file not found: {INITIAL_PATH}"
            )

        if not UPDATES_PATH.is_file():
            raise FileNotFoundError(
                f"CDC updates file not found: {UPDATES_PATH}"
            )

        logger.info("Input file validation successful")

        # --------------------------------------------------
        # 4. CREATE SPARK SESSION
        # --------------------------------------------------

        spark = (
            SparkSession.builder
            .appName("Employee_CDC_SCD1")
            .master("local[*]")
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel("WARN")

        logger.info("Spark session created successfully")

        # --------------------------------------------------
        # 5. READ INITIAL EMPLOYEE DATA
        # --------------------------------------------------

        logger.info("Reading initial employee data")

        current_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(INITIAL_PATH))
        )

        logger.info("Initial employee data loaded successfully")

        # --------------------------------------------------
        # 6. READ INCOMING CDC DATA
        # --------------------------------------------------

        logger.info("Reading incoming CDC data")

        updates_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(UPDATES_PATH))
        )

        logger.info("Incoming CDC data loaded successfully")

        # --------------------------------------------------
        # 7. VALIDATE REQUIRED COLUMNS
        # --------------------------------------------------

        expected_employee_columns = {
            "employee_id",
            "name",
            "department",
            "salary"
        }

        expected_cdc_columns = expected_employee_columns | {"operation"}

        if not expected_employee_columns.issubset(set(current_df.columns)):
            raise ValueError(
                "Initial employee data is missing required columns"
            )

        if not expected_cdc_columns.issubset(set(updates_df.columns)):
            raise ValueError(
                "CDC updates data is missing required columns"
            )

        logger.info("Input schema validation successful")

        logger.info("Validating incoming CDC data")

        validate_employee_schema(updates_df)
        validate_employee_nulls(updates_df)
        validate_cdc_operations(updates_df)

        logger.info("Incoming CDC data quality validation successful")

        # --------------------------------------------------
        # 8. APPLY CDC TRANSFORMATIONS
        # --------------------------------------------------

        logger.info("Applying CDC operations")

        final_df = apply_cdc_operations(current_df, updates_df)

        logger.info("CDC transformations completed successfully")

        # --------------------------------------------------
        # 9. FINAL DATA VALIDATION
        # --------------------------------------------------

        final_count = final_df.count()

        logger.info(f"Final employee record count: {final_count}")

        validate_employee_data_quality(final_df)

        logger.info("Final employee data quality validation successful")

        # --------------------------------------------------
        # 10. WRITE FINAL DATA TO PARQUET
        # --------------------------------------------------

        logger.info(f"Writing final data to: {OUTPUT_PATH}")

        (
            final_df
            .orderBy("employee_id")
            .write
            .mode("overwrite")
            .parquet(str(OUTPUT_PATH))
        )

        logger.info("Parquet output written successfully")

        # --------------------------------------------------
        # 11. DISPLAY FINAL RESULT
        # --------------------------------------------------

        logger.info("Displaying final employee records")

        final_df.orderBy("employee_id").show()

        logger.info("========================================")
        logger.info("Employee CDC pipeline completed successfully")
        logger.info("========================================")

        return True

    except Exception:
        logger.exception("Employee CDC pipeline failed")
        return False

    finally:
        if spark is not None:
            spark.stop()
            logger.info("Spark session stopped")


# ==================================================
# 12. PIPELINE ENTRY POINT
# ==================================================

if __name__ == "__main__":

    success = run_employee_cdc_pipeline()

    if not success:
        sys.exit(1)
