
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


# 1. Identify project root directory
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# 2. Define input file path
input_path = PROJECT_ROOT / "resources" / "input" / "employees.csv"
print("Project root:", PROJECT_ROOT)
print("Input file:", input_path)
print("File exists:", input_path.exists())

output_path = PROJECT_ROOT / "resources" / "output" / "employees"


# 3. Create Spark session
spark = (
    SparkSession.builder
    .appName("Employee_CDC_Pipeline")
    .master("local[*]")
    .getOrCreate()
)

try:
    # 4. Read source CSV
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(input_path))
    )

    print("Original Employee Data")
    df.show()

    # 5. Filter employees with salary above 50000
    filtered_df = df.filter(col("salary") > 50000)

    print("Employees with salary above 50000")
    filtered_df.show()

    # Write transformed data to Parquet
    filtered_df.write \
        .mode("overwrite") \
        .parquet(str(output_path))

    print("Parquet file written successfully!")

    # 6. Count employees
    print("Total employee count:", df.count())

finally:
    # 7. Stop Spark
    spark.stop()

