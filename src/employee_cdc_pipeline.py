
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# 1. Define project paths
PROJECT_ROOT = Path(__file__).resolve().parents[1]

INITIAL_PATH = PROJECT_ROOT / "resources" / "input" / "employees_initial.csv"
UPDATES_PATH = PROJECT_ROOT / "resources" / "input" / "employees_updates.csv"
OUTPUT_PATH = PROJECT_ROOT / "resources" / "output" / "employees_cdc"

# 2. Create Spark session
spark = (
    SparkSession.builder
    .appName("Employee_CDC_SCD1")
    .master("local[*]")
    .getOrCreate()
)

try:
    # 3. Read initial employee data
    current_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(INITIAL_PATH))
    )

    # 4. Read incoming changes
    updates_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(UPDATES_PATH))
    )

    print("INITIAL EMPLOYEE DATA")
    current_df.show()

    print("INCOMING CDC DATA")
    updates_df.show()

    # 5. Separate operations
    update_df = (
        updates_df
        .filter(col("operation") == "UPDATE")
        .drop("operation")
    )

    insert_df = (
        updates_df
        .filter(col("operation") == "INSERT")
        .drop("operation")
    )

    delete_df = (
        updates_df
        .filter(col("operation") == "DELETE")
        .select("employee_id")
    )

    # 6. Remove deleted employees
    remaining_df = current_df.join(
        delete_df,
        on="employee_id",
        how="left_anti"
    )

    # 7. Remove old versions of updated employees
    unchanged_df = remaining_df.join(
        update_df.select("employee_id"),
        on="employee_id",
        how="left_anti"
    )

    # 8. Combine unchanged, updated and inserted records
    final_df = (
        unchanged_df
        .unionByName(update_df)
        .unionByName(insert_df)
    )

    # 9. Display final result
    print("FINAL EMPLOYEE DATA AFTER CDC")
    final_df.orderBy("employee_id").show()

    print("Final employee count:", final_df.count())

    # 10. Write final data as Parquet
    final_df.write.mode("overwrite").parquet(str(OUTPUT_PATH))

    print("CDC pipeline completed successfully!")

finally:
    spark.stop()
