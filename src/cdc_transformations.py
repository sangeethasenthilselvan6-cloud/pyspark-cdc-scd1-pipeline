
from pyspark.sql.functions import col


def apply_cdc_operations(current_df, updates_df):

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

    remaining_df = current_df.join(
        delete_df,
        on="employee_id",
        how="left_anti"
    )

    unchanged_df = remaining_df.join(
        update_df.select("employee_id"),
        on="employee_id",
        how="left_anti"
    )

    final_df = (
        unchanged_df
        .unionByName(update_df)
        .unionByName(insert_df)
    )

    return final_df
