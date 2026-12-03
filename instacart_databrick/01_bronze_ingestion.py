# Databricks notebook source
# MAGIC %sql
# MAGIC SHOW EXTERNAL LOCATIONS;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE EXTERNAL LOCATION instacart_raw_location;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC ---- creating new catalog instacart
# MAGIC
# MAGIC create catalog if not exists instacart;

# COMMAND ----------

# MAGIC %sql
# MAGIC ---- creating new schema instacart
# MAGIC
# MAGIC create schema if not exists instacart.raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC ---- creating external volume 
# MAGIC
# MAGIC create external volume if not exists instacart.raw.instacart_raw 
# MAGIC location 's3://instacart-kalpana/raw/';
# MAGIC

# COMMAND ----------

files = (
    dbutils.fs.ls(
        "/Volumes/instacart/raw/instacart_raw/"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer

# COMMAND ----------

# MAGIC %sql
# MAGIC ---- creating bronze schema
# MAGIC
# MAGIC create schema if not exists instacart.bronze;

# COMMAND ----------

### Creating Bronze tables
source_path = "/Volumes/instacart/raw/instacart_raw"
bronze_path = "/Volumes/instacart/bronze/"

for file in files:

    if file.name.endswith(".csv"):
        table_name = file.name.replace(".csv","")

        df = (spark.read
                    .format("csv")
                    .option('header', True)
                    .option('inferschema', True)
                    .option("quote", '"')
                        .option("escape", '"')
                        .load(file.path)
                    
                    )

        df.write.format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(f"instacart.bronze.{table_name}")

# COMMAND ----------


tables = spark.sql("show tables in instacart.bronze").collect()

for table in tables:
  table_name = table.tableName
  print(f"Table: {table_name}")
  display(spark.sql(f"""select * from instacart.bronze.{table_name}
            limit 10"""))

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

#### Checking row and column count for all the tables
tables = spark.sql("show tables in instacart.bronze").collect()
table_summary = []

for table in tables:
  table_name = table.tableName

  df = spark.table(f"instacart.bronze.{table_name}")

  row_count = df.count()
  column_count = len(df.columns)

  table_summary.append((
        table_name,
        row_count,
        column_count,
        ", ".join(df.columns)
    ))
  
summary_df = spark.createDataFrame(
    table_summary,
    ["table_name", "row_count", "column_count", "columns"]
)
  
display(summary_df)



# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer

# COMMAND ----------

# MAGIC %sql
# MAGIC ---- creating silver layer
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS instacart.silver;

# COMMAND ----------

### Checking null values in all the tables

from pyspark.sql.functions import col, sum, when, round
tables = spark.sql("SHOW TABLES IN instacart.bronze").collect()

for table in tables:
  table_name = table.tableName
  
  df = spark.table(f"instacart.bronze.`{table_name}`")

  null_counts = df.select([sum(when(col(c).isNull(), 1)).alias(c) for c in df.columns])
  print(f"\nTable: {table_name}")
 

  display(null_counts)
  




  




# COMMAND ----------

tables = spark.sql("SHOW TABLES IN instacart.bronze").collect()

for table in tables:

    table_name = table.tableName

    df = spark.table(f"instacart.bronze.`{table_name}`")

    total_rows = df.count()
    distinct_rows = df.distinct().count()

    duplicate_count = total_rows - distinct_rows

    print(
        f"Table: {table_name}\n"
        f"Total Rows: {total_rows}\n"
        f"Distinct Rows: {distinct_rows}\n"
        f"Duplicate Rows: {duplicate_count}\n"
    )

# COMMAND ----------

#### Primary Key Uniqueness validation

from pyspark.sql.functions import col, count, when

primary_keys ={
                    "aisles":["aisle_id"],
                    "departments": ["department_id"],
                    "orders": ["order_id"],
                    "order_products__prior": ["order_id", "product_id"],
                    "order_products__train": ["order_id", "product_id"],
                    "products": ["product_id"]
}

for table_name, keys in primary_keys.items():

    df = spark.table(f"instacart.bronze.{table_name}")
    total_rows = df.count()
    distinct_keys = df.select(*keys).distinct().count()
    duplicate_keys = total_rows - distinct_keys

    null_condition = None

    for key in keys:
        condition = col(key).isNull()

        null_condition = condition if null_condition is None else null_condition | condition
    
    null_key_count = df.filter(null_condition).count()

    status = "PASS" if duplicate_keys ==0 and null_key_count == 0 else "FAIL"

    print(f"""
    Table: {table_name}
    Primary Key: {keys}
    Total Rows: {total_rows}
    Distinct Keys: {distinct_keys}
    Duplicate Keys: {duplicate_keys}
    NULL Keys: {null_key_count}
    Status: {status}
    """)

# COMMAND ----------

#### Inspect data column types

tables = spark.sql("Show tables in instacart.bronze").collect()

for table in tables:
    table_name = table.tableName

    df = spark.table(f"instacart.bronze.{table_name}")

    print(f"\nTable: {table_name}")
    print("-" * 60)

    for field in df.schema.fields:
        print(f"Column: {field.name:<30} Data Type: {field.dataType}")


# COMMAND ----------

products = spark.table("instacart.bronze.products")

products.printSchema()

display(products.select(
    "product_id",
    "product_name",
    "aisle_id",
    "department_id"
).limit(20))

# COMMAND ----------

from pyspark.sql.functions import col

for c in products.columns:
    print(f"\nColumn: {c}")
    display(
        products.filter(col(c).cast("string").contains("Blunted"))
    )