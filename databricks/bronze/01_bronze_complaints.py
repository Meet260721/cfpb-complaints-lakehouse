# Databricks notebook source
dbutils.fs.ls("s3://cfpb-complaints-lakehouse-meet/raw/complaints/historical/")

# COMMAND ----------


raw_path = "s3://cfpb-complaints-lakehouse-meet/raw/complaints/historical/complaints.csv"

df_raw = (
    spark.read
    .option("multiLine", True)
    .option("quote", '"')
    .option("escape", '"')
    .option("header", True)
    .option("inferSchema", False)
    .csv(raw_path)
)



# COMMAND ----------

from pyspark.sql.functions import col
df_raw.filter(col("Complaint ID") == 'FCRA').show(truncate = False)

# COMMAND ----------

len(df_raw.columns)
print(df_raw.columns)


# COMMAND ----------

df_raw.show(10)


# COMMAND ----------

df_raw = df_raw.withColumnRenamed("Date received", "date_received") \
.withColumnRenamed("Product", "product") \
.withColumnRenamed("Sub-product", "sub_product") \
.withColumnRenamed("Issue", "issue") \
.withColumnRenamed("Sub-issue", "sub_issue") \
.withColumnRenamed("Consumer complaint narrative", "consumer_complaint_narrative") \
.withColumnRenamed("Company public response", "company_public_response") \
.withColumnRenamed("Company", "company") \
.withColumnRenamed("State", "state") \
.withColumnRenamed("ZIP code", "zip_code") \
.withColumnRenamed("Tags", "tags") \
.withColumnRenamed("Consumer consent provided?", "consumer_consent_provided") \
.withColumnRenamed("Submitted via", "submitted_via") \
.withColumnRenamed("Date sent to company", "date_sent_to_company") \
.withColumnRenamed("Company response to consumer", "company_response_to_consumer") \
.withColumnRenamed("Timely response?", "timely_response") \
.withColumnRenamed("Complaint ID", "complaint_id")

# COMMAND ----------

df_raw.show()

# COMMAND ----------

df_raw.write \
.format("delta") \
.mode("overwrite") \
.saveAsTable("cfpb_lakehouse.bronze.complaints")

# COMMAND ----------

df_bronze = spark.table("cfpb_lakehouse.bronze.complaints")
df_bronze.show(10)

# COMMAND ----------

df_silver = df_bronze


# COMMAND ----------

from pyspark.sql.functions import expr
df_silver = df_silver.withColumn(
    "date_received",
    expr("try_to_date(date_received, 'yyyy-MM-dd')")
)
df_silver = df_silver.withColumn(
    "date_sent_to_company",
    expr("try_to_date(date_sent_to_company, 'yyyy-MM-dd')")
)

# COMMAND ----------

df_silver.printSchema()

# COMMAND ----------

duplicates = df_silver.groupBy("complaint_id").count().filter("count>1")
duplicates.show()

# COMMAND ----------

df_bronze.filter("complaint_id = '2017-02-01'").show(truncate = False)

# COMMAND ----------

from pyspark.sql.functions import col,when,sum
df_silver.select(
    [sum(
        when(col(c).isNull(),1).otherwise(0)
        ).alias(c)
     for c in df_silver.columns
     ]
).show()



# COMMAND ----------

df_silver.filter(col("issue").isNull()).show()

# COMMAND ----------

df_silver.filter(col("company_response_to_consumer").isNull()).show()

# COMMAND ----------

df_silver = df_silver.fillna({
    "issue":"Unknown",
    "company_response_to_consumer":"Unknown"
})

# COMMAND ----------

df_silver.select("timely_response").distinct().show()

# COMMAND ----------

df_silver.select("submitted_via").distinct().show()

# COMMAND ----------

df_silver.filter(col("date_sent_to_company") < col("date_received")).show()

# COMMAND ----------

df_silver = df_silver.withColumn(
    "date_order_valid",
    col("date_sent_to_company") >= (col("date_received"))
)

# COMMAND ----------

df_silver.filter(col("date_order_valid") == False).select(
    "date_received",
    "date_sent_to_company",
    "complaint_id",
    "date_order_valid"
).show()

# COMMAND ----------

from pyspark.sql.functions import trim
df_silver = df_silver.withColumn(
    "company",
    trim(col("company"))
)

# COMMAND ----------

df_silver.write \
.format("delta") \
.mode("overwrite") \
.saveAsTable("cfpb_lakehouse.silver.complaints")

# COMMAND ----------

df_silver_saved = spark.table("cfpb_lakehouse.silver.complaints")
df_silver.printSchema()

# COMMAND ----------

df_gold_product = df_silver_saved

# COMMAND ----------

# MAGIC %md
# MAGIC First gold table :  Complaints by product. 
# MAGIC How many complaints does each financial product have?

# COMMAND ----------

df_gold_product = df_gold_product.groupBy("product").count()

# COMMAND ----------

df_gold_product = df_gold_product.orderBy('count',ascending=False)

# COMMAND ----------

df_gold_product = df_gold_product.withColumnRenamed("count", "complaint_count")

# COMMAND ----------

df_gold_product.printSchema()
df_gold_product.show()

# COMMAND ----------

df_gold_product.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("cfpb_lakehouse.gold.complaints_by_product")

# COMMAND ----------

# MAGIC %md
# MAGIC second Gold table: complaints by state.
# MAGIC Which states receive the most consumer complaints?

# COMMAND ----------

df_gold_state = df_silver_saved

# COMMAND ----------

df_gold_state = df_gold_state.groupBy("state").count()

# COMMAND ----------

df_gold_state = df_gold_state.orderBy('count',ascending=False)

# COMMAND ----------

df_gold_state = df_gold_state.withColumnRenamed("count", "complaint_count_byState")


# COMMAND ----------

df_gold_state.write \
    .format("delta").option("mergeSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("cfpb_lakehouse.gold.complaints_by_state")

# COMMAND ----------

# MAGIC %md
# MAGIC Gold table #3 — Complaints by Company.
# MAGIC Which companies have received the most complaints?
# MAGIC

# COMMAND ----------

df_gold_company = df_silver_saved

# COMMAND ----------

df_gold_company = df_gold_company.groupBy("company").count()
df_gold_company = df_gold_company.orderBy('count',ascending=False)
df_gold_company = df_gold_company.withColumnRenamed("count","complaint_count_byCompany")


# COMMAND ----------

df_gold_company.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("cfpb_lakehouse.gold.complaints_by_company")

# COMMAND ----------

# MAGIC %md
# MAGIC Gold table #4 — Complaints over time.
# MAGIC How many complaints are received each month?

# COMMAND ----------

df_gold_monthly = df_silver_saved

# COMMAND ----------

from pyspark.sql.functions import year,month

df_gold_monthly = df_gold_monthly.withColumn("year",year("date_received"))
df_gold_monthly = df_gold_monthly.withColumn("month",month("date_received"))

# COMMAND ----------

df_gold_monthly = df_gold_monthly.select("date_received", "year","month")

# COMMAND ----------

df_gold_monthly = df_gold_monthly.groupBy("year","month").count()
df_gold_monthly = df_gold_monthly.withColumnRenamed("count","complaint_count_byMonthly")
df_gold_monthly = df_gold_monthly.orderBy('year','month',ascending=True)
df_gold_monthly.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("cfpb_lakehouse.gold.complaints_by_month")

# COMMAND ----------

# MAGIC %md
# MAGIC Gold #5 — Timely response analysis.
# MAGIC What percentage of complaints received a timely response?

# COMMAND ----------

df_gold_timely = (
    df_silver_saved
    .groupBy("timely_response")
    .count()
    .withColumnRenamed("count", "complaint_count_byTimely")
)
df_gold_timely.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Gold #5 — Add timely-response percentage

# COMMAND ----------

from pyspark.sql.functions import col, sum as spark_sum, round

total = df_gold_timely.agg(
    spark_sum("complaint_count_byTimely")
).first()[0]
df_gold_timely = df_gold_timely.withColumn(
    "percentage",
    round((col("complaint_count_byTimely") / total) * 100, 2)
)

df_gold_timely.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("cfpb_lakehouse.gold.complaints_by_timely_response")

# COMMAND ----------

# MAGIC %md
# MAGIC Gold #6 — Complaints by Issue.
# MAGIC Which issues generate the most consumer complaints?

# COMMAND ----------

df_gold_issue = (
    df_silver_saved
    .groupBy("issue")
    .count()
    .withColumnRenamed("count", "complaint_count")
    .orderBy("complaint_count", ascending=False)
)

df_gold_issue.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("cfpb_lakehouse.gold.complaints_by_issue")

# COMMAND ----------

# MAGIC %md
# MAGIC Gold #7 — Complaints by Submission Channel.
# MAGIC How are consumers submitting their complaints? (Web, Phone,Email, etc.)

# COMMAND ----------

df_gold_submission = (
    df_silver_saved
    .groupBy("submitted_via")
    .count()
    .withColumnRenamed("count", "complaint_count")
    .orderBy("complaint_count", ascending=False)
)

df_gold_submission.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("cfpb_lakehouse.gold.complaints_by_submission_channel")

# COMMAND ----------

# MAGIC %md
# MAGIC Gold #8 — Complaints by Company Response.
# MAGIC How are companies responding to consumer complaints?

# COMMAND ----------

df_gold_company_response = (
    df_silver_saved
    .groupBy("company_response_to_consumer")
    .count()
    .withColumnRenamed("count", "complaint_count")
    .orderBy("complaint_count", ascending=False)
)

df_gold_company_response.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("cfpb_lakehouse.gold.complaints_by_company_response")

# COMMAND ----------

# MAGIC %md
# MAGIC Gold #9 — Complaints by Product and Issue.
# MAGIC What are the most common issues within each financial product?

# COMMAND ----------

df_gold_product_issue = (
    df_silver_saved
    .groupBy("product", "issue")
    .count()
    .withColumnRenamed("count", "complaint_count")
    .orderBy("complaint_count", ascending=False)
)

df_gold_product_issue.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("cfpb_lakehouse.gold.complaints_by_product_issue")