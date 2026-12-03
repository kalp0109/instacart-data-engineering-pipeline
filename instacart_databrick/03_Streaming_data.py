# Databricks notebook source
# Verify that Databricks can see the S3 files
streaming_path = "/Volumes/instacart/raw/instacart_raw/streaming/orders/"
files = dbutils.fs.ls(streaming_path)

display(files)

# COMMAND ----------

# Counting the number of JSON files in the directory
event_files = dbutils.fs.ls(
    streaming_path + "event_date=2026-12-02/"
)

print("Total JSON files:", len(event_files))

# COMMAND ----------

# Define paths
source_path = "/Volumes/instacart/raw/instacart_raw/streaming/orders/"

schema_path = "/Volumes/instacart/raw/instacart_raw/checkpoints/orders_schema/"

checkpoint_path = "/Volumes/instacart/raw/instacart_raw/checkpoints/orders_checkpoint/"

target_table = "instacart.bronze.streaming_orders"

# Create schema and checkpoint directories

dbutils.fs.mkdirs(schema_path)
dbutils.fs.mkdirs(checkpoint_path)

print("Schema and checkpoint folders created successfully!")

# COMMAND ----------

# Read JSON using Auto Loader

from pyspark.sql.functions import current_timestamp

orders_stream = (spark.readStream
                 .format("cloudFiles")
                 .option("cloudFiles.format", "json")
                 .option("cloudFiles.schemaLocation", schema_path)
                 .option("cloudFiles.inferColumnTypes", "true")
                 .load(source_path)
)

# COMMAND ----------

# Inspect the streaming schema
orders_stream.printSchema()

# COMMAND ----------

# Add ingestion metadata

from pyspark.sql.functions import current_timestamp, col

bronze_stream = (
    orders_stream
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", col("_metadata.file_path"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Writing to Bronze Layer

# COMMAND ----------

# Write to Bronze Delta table

query = (
    bronze_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .toTable(target_table)
)

query.awaitTermination()

print("Bronze streaming ingestion completed!")

# COMMAND ----------

# MAGIC %sql
# MAGIC ---- checking total count of records
# MAGIC
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM instacart.bronze.streaming_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC ---- checking total count of records by operation
# MAGIC SELECT
# MAGIC     operation,
# MAGIC     COUNT(*) AS event_count
# MAGIC FROM instacart.bronze.streaming_orders
# MAGIC GROUP BY operation
# MAGIC ORDER BY operation;

# COMMAND ----------

# MAGIC %sql
# MAGIC -----Create a streaming table from the bronze layer
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     operation,
# MAGIC     event_version,
# MAGIC     event_timestamp
# MAGIC FROM instacart.bronze.streaming_orders
# MAGIC ORDER BY order_id, event_version;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Implementing Silver Layer

# COMMAND ----------

# Read Bronze data

from pyspark.sql.functions import *

bronze_df = spark.table(
    "instacart.bronze.streaming_orders"
)

display(bronze_df)

# COMMAND ----------

# Data quality validation

valid_df = bronze_df.filter(
                col("event_id").isNotNull() &
                col("order_id").isNotNull() &
                upper(col("operation")).isin(
                    "INSERT", "UPDATE", "DELETE"
                ) &
                (col("event_version") > 0) &
                col("_rescued_data").isNull()
            )

invalid_df = bronze_df.subtract(valid_df)

print("Total Bronze:", bronze_df.count())
print("Valid events:", valid_df.count())
print("Invalid events:", invalid_df.count())

# COMMAND ----------

# Deduplicate events

from pyspark.sql.window import Window

dedup_window = (
                    Window
                    .partitionBy("event_id")
                    .orderBy(col("event_timestamp").desc())
                )

dedup_df = (
                    valid_df
                    .withColumn(
                        "rn",
                        row_number().over(dedup_window)
                    )
                    .filter(col("rn") == 1)
                    .drop("rn")
                )

print("Events after deduplication:", dedup_df.count())

# COMMAND ----------

# Apply CDC operations
# We need the latest event for each order, based on event_version


order_window = (
                    Window
                    .partitionBy("order_id")
                    .orderBy(
                        col("event_version").desc(),
                        col("event_timestamp").desc()
                    )
)

latest_orders = (
                    dedup_df
                    .withColumn(
                        "rn",
                        row_number().over(order_window)
                    )
                    .filter(col("rn") == 1)
                    .drop("rn")
)


# COMMAND ----------

# Now add a soft-delete flag to the data
silver_df = (
                latest_orders
                .withColumn(
                    "is_deleted",
                    when(
                        upper(col("operation")) == "DELETE",
                        True
                    ).otherwise(False)
                )
                .withColumn(
                    "silver_updated_at",
                    current_timestamp()
    )
)

# COMMAND ----------

# Write Silver Delta table
silver_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("instacart.silver.streaming_orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC ---- Validate Silver
# MAGIC SELECT
# MAGIC     operation,
# MAGIC     is_deleted,
# MAGIC     COUNT(*) AS total_orders
# MAGIC FROM instacart.silver.streaming_orders
# MAGIC GROUP BY operation, is_deleted
# MAGIC ORDER BY operation;

# COMMAND ----------

# MAGIC %sql
# MAGIC ------ Check total records
# MAGIC SELECT COUNT(*) AS silver_records
# MAGIC FROM instacart.silver.streaming_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC ------ Check duplicate order IDs
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM instacart.silver.streaming_orders
# MAGIC GROUP BY order_id
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window

gold_source_df = spark.table(
    "instacart.bronze.streaming_orders"
)

print("Total Bronze CDC events:", gold_source_df.count())

display(
    gold_source_df
    .orderBy("order_id", "event_version")
)

# COMMAND ----------

# Reordering your Silver DataFrame
silver_column_order = [
                    "user_id",
                    "order_id",
                    "order_number",
                    "eval_set",
                    "order_dow",
                    "order_hour_of_day",
                    "days_since_prior_order",
                    "event_id",
                    "operation",
                    "event_version",
                    "event_timestamp",
                    "event_date",
                    "is_deleted",
                    "ingestion_timestamp",
                    "source_file",
                    "silver_updated_at"
]

silver_df = silver_df.select(*silver_column_order)

display(silver_df)

# COMMAND ----------

## Saving silver table
silver_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("instacart.silver.streaming_orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold Layer 

# COMMAND ----------

# MAGIC %sql 
# MAGIC
# MAGIC ---- Create the Gold schema
# MAGIC CREATE SCHEMA IF NOT EXISTS instacart.gold;

# COMMAND ----------

# Read the Bronze CDC events
from pyspark.sql.functions import col

bronze_df = spark.table("instacart.bronze.streaming_orders")

display(
    bronze_df
    .select(
        "user_id",
        "order_id",
        "operation",
        "event_version",
        "event_timestamp",
        "event_date"
    )
    .orderBy("order_id", "event_version")
)

# COMMAND ----------

# Deduplicate Bronze events

from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number

# Read Bronze CDC events
bronze_df = spark.table("instacart.bronze.streaming_orders")

# Keep one record per event_id
dedup_window = (
    Window
    .partitionBy("event_id")
    .orderBy(
        col("event_version").desc(),
        col("event_timestamp").desc()
    )
)

dedup_df = (
    bronze_df
    .withColumn("rn", row_number().over(dedup_window))
    .filter(col("rn") == 1)
    .drop("rn")
)

print("Bronze records:", bronze_df.count())
print("Deduplicated records:", dedup_df.count())
print("Duplicates removed:", bronze_df.count() - dedup_df.count())

# COMMAND ----------

display(
    dedup_df
    .select(
        "user_id",
        "order_id",
        "operation",
        "event_version",
        "event_timestamp"
    )
    .orderBy("order_id", "event_version")
)

# COMMAND ----------

# Create historical validity dates

from pyspark.sql.window import Window
from pyspark.sql.functions import (
    col, lead, lit, when,
    to_timestamp, current_timestamp
)

# Order events by version
history_window = (
    Window
    .partitionBy("order_id")
    .orderBy(
        col("event_version").asc(),
        col("event_timestamp").asc()
    )
)

# Calculate validity columns
gold_df = (
    dedup_df
    .withColumn(
        "valid_from",
        to_timestamp(col("event_timestamp"))
    )
    .withColumn(
        "valid_to",
        lead(to_timestamp(col("event_timestamp"))).over(history_window)
    )
    .withColumn(
        "is_current",
        col("valid_to").isNull()
    )
    .withColumn(
        "is_deleted",
        when(col("operation") == "DELETE", True).otherwise(False)
    )
    .withColumn(
        "gold_updated_at",
        current_timestamp()
    )
)

# COMMAND ----------

display(
    gold_df
    .select(
        "user_id",
        "order_id",
        "operation",
        "event_version",
        "valid_from",
        "valid_to",
        "is_current",
        "is_deleted"
    )
    .orderBy("order_id", "event_version")
)

# COMMAND ----------

gold_column_order = [
    "user_id",
    "order_id",
    "order_number",
    "eval_set",
    "order_dow",
    "order_hour_of_day",
    "days_since_prior_order",
    "event_id",
    "operation",
    "event_version",
    "event_timestamp",
    "event_date",
    "valid_from",
    "valid_to",
    "is_current",
    "is_deleted",
    "ingestion_timestamp",
    "source_file",
    "gold_updated_at"
]

gold_df = gold_df.select(*gold_column_order)

display(gold_df.limit(10))

# COMMAND ----------

# Save the Gold table
(
    gold_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("instacart.gold.order_history")
)

print("Gold SCD Type 2 table created successfully!")

# COMMAND ----------

# MAGIC %sql
# MAGIC -----  Verify the table
# MAGIC
# MAGIC SELECT *
# MAGIC FROM instacart.gold.order_history
# MAGIC ORDER BY order_id, event_version;

# COMMAND ----------

# MAGIC %sql
# MAGIC ----- checking count
# MAGIC
# MAGIC SELECT
# MAGIC     operation,
# MAGIC     COUNT(*) AS total_records
# MAGIC FROM instacart.gold.order_history
# MAGIC GROUP BY operation;

# COMMAND ----------

# MAGIC %sql
# MAGIC ------- Validate the Gold table
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT event_id) AS unique_events,
# MAGIC     SUM(CASE WHEN operation = 'INSERT' THEN 1 ELSE 0 END) AS inserts,
# MAGIC     SUM(CASE WHEN operation = 'UPDATE' THEN 1 ELSE 0 END) AS updates,
# MAGIC     SUM(CASE WHEN operation = 'DELETE' THEN 1 ELSE 0 END) AS deletes
# MAGIC FROM instacart.gold.order_history;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     user_id,
# MAGIC     operation,
# MAGIC     event_version,
# MAGIC     valid_from,
# MAGIC     valid_to,
# MAGIC     is_current,
# MAGIC     is_deleted
# MAGIC FROM instacart.gold.order_history
# MAGIC ORDER BY order_id, event_version;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_records
# MAGIC FROM instacart.gold.order_history;

# COMMAND ----------

