# Databricks notebook source
from datetime import datetime, timedelta, timezone

target_date = (
    datetime.now(timezone.utc) - timedelta(days=1)
).date()

year = target_date.strftime("%Y")
month = target_date.strftime("%m")
day = target_date.strftime("%d")

incremental_path = (
    "s3://cfpb-complaints-lakehouse-meet/"
    "raw/complaints/incremental/"
    f"year={year}/month={month}/day={day}/"
)

print(f"Processing date: {target_date}")
print(f"Reading: {incremental_path}")

df_incremental_raw = (
    spark.read
    .option("multiLine", True)
    .json(incremental_path)
)

print(f"Incremental records: {df_incremental_raw.count()}")

# COMMAND ----------

print("INCREMENTAL API SCHEMA")
df_incremental_raw.printSchema()

print("\nEXISTING BRONZE SCHEMA")
df_bronze_existing = spark.table(
    "cfpb_lakehouse.bronze.complaints"
)

df_bronze_existing.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, lit

df_incremental_bronze = (
    df_incremental_raw
    .withColumnRenamed(
        "company_response",
        "company_response_to_consumer"
    )
    .withColumnRenamed(
        "timely",
        "timely_response"
    )
    .withColumn(
        "consumer_complaint_narrative",
        lit(None).cast("string")
    )
    .select(
        "date_received",
        "product",
        "sub_product",
        "issue",
        "sub_issue",
        "consumer_complaint_narrative",
        "company_public_response",
        "company",
        "state",
        "zip_code",
        "tags",
        "submitted_via",
        "date_sent_to_company",
        "company_response_to_consumer",
        "timely_response",
        "complaint_id"
    )
)

df_incremental_bronze.printSchema()

display(df_incremental_bronze)

# COMMAND ----------

from delta.tables import DeltaTable

bronze_table = DeltaTable.forName(
    spark,
    "cfpb_lakehouse.bronze.complaints"
)

(
    bronze_table.alias("target")
    .merge(
        df_incremental_bronze.alias("source"),
        "target.complaint_id = source.complaint_id"
    )
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------

incremental_ids = [
    row.complaint_id
    for row in df_incremental_bronze.select("complaint_id").collect()
]

display(
    spark.table("cfpb_lakehouse.bronze.complaints")
    .filter(col("complaint_id").isin(incremental_ids))
)


# COMMAND ----------

spark.table("cfpb_lakehouse.bronze.complaints") \
    .filter(col("complaint_id").isin(incremental_ids)) \
    .groupBy("complaint_id") \
    .count() \
    .show()

# COMMAND ----------

from pyspark.sql.functions import col, trim, expr
from delta.tables import DeltaTable


# ============================================================
# 1. CLEAN + STANDARDIZE INCREMENTAL DATA
# ============================================================

df_incremental_silver = (
    df_incremental_bronze

    # Convert date strings to DATE
    .withColumn(
        "date_received",
        expr("try_to_date(date_received)")
    )
    .withColumn(
        "date_sent_to_company",
        expr("try_to_date(date_sent_to_company)")
    )

    # Fill important missing values
    .fillna({
        "issue": "Unknown",
        "company_response_to_consumer": "Unknown"
    })

    # Standardize text
    .withColumn(
        "company",
        trim(col("company"))
    )

    # Data-quality check
    .withColumn(
        "date_order_valid",
        col("date_sent_to_company") >= col("date_received")
    )
)


# ============================================================
# 2. MATCH EXISTING SILVER COLUMN ORDER
# ============================================================

silver_columns = (
    spark.table("cfpb_lakehouse.silver.complaints")
    .columns
)

df_incremental_silver = (
    df_incremental_silver
    .select(*silver_columns)
)


# ============================================================
# 3. REMOVE DUPLICATES FROM INCREMENTAL BATCH
# ============================================================

df_incremental_silver = (
    df_incremental_silver
    .dropDuplicates(["complaint_id"])
)


# ============================================================
# 4. MERGE INTO SILVER
# ============================================================

silver_table = DeltaTable.forName(
    spark,
    "cfpb_lakehouse.silver.complaints"
)

(
    silver_table.alias("target")
    .merge(
        df_incremental_silver.alias("source"),
        "target.complaint_id = source.complaint_id"
    )
    .whenNotMatchedInsertAll()
    .execute()
)


# ============================================================
# 5. VERIFY
# ============================================================

incremental_ids = [
    row.complaint_id
    for row in df_incremental_silver
    .select("complaint_id")
    .collect()
]

display(
    spark.table("cfpb_lakehouse.silver.complaints")
    .filter(col("complaint_id").isin(incremental_ids))
)