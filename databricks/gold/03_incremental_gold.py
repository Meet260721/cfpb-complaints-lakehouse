# Databricks notebook source
gold_tables = [
    "complaints_by_product",
    "complaints_by_state",
    "complaints_by_company",
    "complaints_by_month",
    "complaints_by_timely_response",
    "complaints_by_issue",
    "complaints_by_submission_channel",
    "complaints_by_company_response",
    "complaints_by_product_issue"
]

for table in gold_tables:
    print(f"\n===== {table} =====")
    
    df = spark.table(
        f"cfpb_lakehouse.gold.{table}"
    )
    
    print(df.columns)

# COMMAND ----------

from pyspark.sql.functions import col, count, round, year, month


# ============================================================
# LOAD COMPLETE SILVER TABLE
# ============================================================

df_silver = spark.table(
    "cfpb_lakehouse.silver.complaints"
)

total_complaints = df_silver.count()

print(f"Total Silver complaints: {total_complaints}")


# ============================================================
# 1. COMPLAINTS BY PRODUCT
# ============================================================

(
    df_silver
    .groupBy("product")
    .agg(
        count("*").alias("complaint_count")
    )
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "cfpb_lakehouse.gold.complaints_by_product"
    )
)


# ============================================================
# 2. COMPLAINTS BY STATE
# ============================================================

(
    df_silver
    .groupBy("state")
    .agg(
        count("*").alias("complaint_count_byState")
    )
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "cfpb_lakehouse.gold.complaints_by_state"
    )
)


# ============================================================
# 3. COMPLAINTS BY COMPANY
# ============================================================

(
    df_silver
    .groupBy("company")
    .agg(
        count("*").alias("complaint_count_byCompany")
    )
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "cfpb_lakehouse.gold.complaints_by_company"
    )
)


# ============================================================
# 4. COMPLAINTS BY MONTH
# ============================================================

(
    df_silver
    .withColumn(
        "year",
        year(col("date_received"))
    )
    .withColumn(
        "month",
        month(col("date_received"))
    )
    .groupBy("year", "month")
    .agg(
        count("*").alias("complaint_count_byMonthly")
    )
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "cfpb_lakehouse.gold.complaints_by_month"
    )
)


# ============================================================
# 5. TIMELY RESPONSE
# ============================================================

df_timely = (
    df_silver
    .groupBy("timely_response")
    .agg(
        count("*").alias("complaint_count_byTimely")
    )
    .withColumn(
        "percentage",
        round(
            col("complaint_count_byTimely")
            / total_complaints * 100,
            2
        )
    )
)

(
    df_timely
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "cfpb_lakehouse.gold.complaints_by_timely_response"
    )
)


# ============================================================
# 6. COMPLAINTS BY ISSUE
# ============================================================

(
    df_silver
    .groupBy("issue")
    .agg(
        count("*").alias("complaint_count")
    )
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "cfpb_lakehouse.gold.complaints_by_issue"
    )
)


# ============================================================
# 7. COMPLAINTS BY SUBMISSION CHANNEL
# ============================================================

(
    df_silver
    .groupBy("submitted_via")
    .agg(
        count("*").alias("complaint_count")
    )
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "cfpb_lakehouse.gold.complaints_by_submission_channel"
    )
)


# ============================================================
# 8. COMPLAINTS BY COMPANY RESPONSE
# ============================================================

(
    df_silver
    .groupBy("company_response_to_consumer")
    .agg(
        count("*").alias("complaint_count")
    )
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "cfpb_lakehouse.gold.complaints_by_company_response"
    )
)


# ============================================================
# 9. COMPLAINTS BY PRODUCT + ISSUE
# ============================================================

(
    df_silver
    .groupBy(
        "product",
        "issue"
    )
    .agg(
        count("*").alias("complaint_count")
    )
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "cfpb_lakehouse.gold.complaints_by_product_issue"
    )
)


print("All 9 Gold tables refreshed successfully.")