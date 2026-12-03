# Databricks notebook source
spark.sql("""
CREATE SCHEMA IF NOT EXISTS instacart.silver
""")

# COMMAND ----------

# Read aisles table

from pyspark.sql.functions import col, trim

aisles_df = spark.table("instacart.bronze.aisles")

silver_aisles = aisles_df.select(
    col("aisle_id").cast("int"),
    trim(col("aisle")).alias("aisle")
)


# COMMAND ----------

# Read departments table
departments_df = spark.table("instacart.bronze.departments")

silver_departments = departments_df.select(
    col("department_id").cast("int"),
    trim(col("department")).alias("department")
)

# COMMAND ----------

# Read products table
products_df = spark.table("instacart.bronze.products")

silver_products = (
    products_df
    .withColumn("product_name", trim(col("product_name")))
    .withColumn("aisle_id", col("aisle_id").cast("int"))
    .withColumn("department_id", col("department_id").cast("int"))
)

# COMMAND ----------

# Read orders table
orders_df = spark.table("instacart.bronze.orders")

silver_orders = (
    orders_df
    .withColumn("eval_set", trim(col("eval_set")))
    .withColumn("order_id", col("order_id").cast("int"))
    .withColumn("user_id", col("user_id").cast("int"))
    .withColumn("order_number", col("order_number").cast("int"))
    .withColumn("order_dow", col("order_dow").cast("int"))
    .withColumn("order_hour_of_day", col("order_hour_of_day").cast("int"))
    .withColumn("days_since_prior_order", col("days_since_prior_order").cast("double"))
)

# COMMAND ----------

# Read prior table
prior_df = spark.table("instacart.bronze.order_products__prior")

silver_prior = (
    prior_df
    .withColumn("order_id", col("order_id").cast("int"))
    .withColumn("product_id", col("product_id").cast("int"))
    .withColumn("add_to_cart_order", col("add_to_cart_order").cast("int"))
    .withColumn("reordered", col("reordered").cast("int"))
)

# COMMAND ----------

# Read train table
train_df = spark.table("instacart.bronze.order_products__train")

silver_train = (
    train_df
    .withColumn("order_id", col("order_id").cast("int"))
    .withColumn("product_id", col("product_id").cast("int"))
    .withColumn("add_to_cart_order", col("add_to_cart_order").cast("int"))
    .withColumn("reordered", col("reordered").cast("int"))
)

# COMMAND ----------

silver_tables = spark.sql(
    "SHOW TABLES IN instacart.silver"
).collect()

for table in silver_tables:

    table_name = table.tableName

    df = spark.table(f"instacart.silver.{table_name}")

    print(f"\nTable: {table_name}")
    print(f"Rows: {df.count()}")
    print(f"Columns: {len(df.columns)}")

    df.printSchema()

# COMMAND ----------

# perform data cleaning - products table
from pyspark.sql.functions import col, trim, regexp_replace

products_df = spark.table("instacart.bronze.products")

silver_products = (
    products_df
    .withColumn("product_name", trim(col("product_name")))
    .withColumn("product_name", regexp_replace(col("product_name"), r"\s+", " "))
    .withColumn("aisle_id", col("aisle_id").cast("int"))
    .withColumn("department_id", col("department_id").cast("int"))
)

display(silver_products.limit(10))

# COMMAND ----------

# perform data cleaning - aisles table
from pyspark.sql.functions import col, trim

aisles_df = spark.table("instacart.bronze.aisles")
silver_aisles = (
    aisles_df
    .withColumn("aisle", trim(col("aisle")))
)
display(aisles_df.limit(10))

# COMMAND ----------

# perform data cleaning - departments table

from pyspark.sql.functions import col, trim

departments_df = spark.table("instacart.bronze.departments")

silver_departments = (
    departments_df
    .withColumn("department", trim(col("department")))
)

display(departments_df.limit(10))


# COMMAND ----------

# perform data cleaning - orders table

from pyspark.sql.functions import col, trim
orders_df = spark.table("instacart.bronze.orders")

silver_orders = (
    orders_df
    .withColumn("eval_set", trim(col("eval_set")))
    .withColumn("order_id", col("order_id").cast("int"))
    .withColumn("user_id", col("user_id").cast("int"))
    .withColumn("order_number", col("order_number").cast("int"))
    .withColumn("order_dow", col("order_dow").cast("int"))
    .withColumn("order_hour_of_day", col("order_hour_of_day").cast("int"))
    .withColumn("days_since_prior_order", col("days_since_prior_order").cast("double"))
)

display(orders_df.limit(10))


# COMMAND ----------

# perform data cleaning - order_products__prior table
from pyspark.sql.functions import col

order_products_prior_df = spark.table(
    "instacart.bronze.order_products__prior"
)

silver_order_products_prior = (
    order_products_prior_df
    .withColumn("order_id", col("order_id").cast("int"))
    .withColumn("product_id", col("product_id").cast("int"))
    .withColumn("add_to_cart_order", col("add_to_cart_order").cast("int"))
    .withColumn("reordered", col("reordered").cast("int"))
)

display(order_products_prior_df.limit(10))


# COMMAND ----------

# perform data cleaning - order_products__train table
from pyspark.sql.functions import col

order_products_train_df = spark.table(
    "instacart.bronze.order_products__train"
)

silver_order_products_train = (
    order_products_train_df
    .withColumn("order_id", col("order_id").cast("int"))
    .withColumn("product_id", col("product_id").cast("int"))
    .withColumn("add_to_cart_order", col("add_to_cart_order").cast("int"))
    .withColumn("reordered", col("reordered").cast("int"))
)

display(order_products_train_df.limit(10))

# COMMAND ----------

#### Joining tables to eastablish relaitonship
# Products + Aisles
from pyspark.sql.functions import col

products_df = spark.table("instacart.bronze.products")
aisles_df = spark.table("instacart.bronze.aisles")

products_aisles = products_df.join(
    aisles_df,
    products_df.aisle_id.cast("int") == aisles_df.aisle_id,
    "inner"
)

display(products_aisles.limit(10))

# COMMAND ----------

## Saving in silver schema
silver_aisles.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("instacart.silver.slv_aisles")

silver_departments.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("instacart.silver.slv_departments")

silver_products.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("instacart.silver.slv_products")

silver_orders.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("instacart.silver.slv_orders")

silver_order_products_prior.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("instacart.silver.slv_order_products_prior")

silver_order_products_train.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("instacart.silver.slv_order_products_train")

# COMMAND ----------

## Compare Bronze and Silver row counts
tables = [
    ("aisles", "slv_aisles"),
    ("departments", "slv_departments"),
    ("products", "slv_products"),
    ("orders", "slv_orders"),
    ("order_products__prior", "slv_order_products_prior"),
    ("order_products__train", "slv_order_products_train")
]

for bronze, silver in tables:
    bronze_count = spark.table(f"instacart.bronze.{bronze}").count()
    silver_count = spark.table(f"instacart.silver.{silver}").count()

    print(
        f"{silver}: Bronze = {bronze_count}, "
        f"Silver = {silver_count}, "
        f"Match = {bronze_count == silver_count}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Joining Tables

# COMMAND ----------

products_df = spark.table("instacart.silver.slv_products")
aisles_df = spark.table("instacart.silver.slv_aisles")
departments_df = spark.table("instacart.silver.slv_departments")
orders_df = spark.table("instacart.silver.slv_orders")

order_products_prior_df = spark.table(
    "instacart.silver.slv_order_products_prior"
)

order_products_train_df = spark.table(
    "instacart.silver.slv_order_products_train"
)

# COMMAND ----------

# Products + Departments
products_departments = products_df.join(
    departments_df,
    products_df.department_id == departments_df.department_id,
    "inner"
)

display(products_departments.limit(10))

# COMMAND ----------

# Products + Aisles + Departments
products_aisles = products_df.join(
    aisles_df,
    products_df.aisle_id == aisles_df.aisle_id,
    "inner"
)

products_aisles_departments = products_aisles.join(
    departments_df,
    products_aisles.department_id == departments_df.department_id,
    "inner"
)

display(products_aisles_departments.limit(10))

# COMMAND ----------

# Orders + Order Products Prior
orders_prior = orders_df.join(
    order_products_prior_df,
    orders_df.order_id == order_products_prior_df.order_id,
    "inner"
)

display(orders_prior.limit(10))

# COMMAND ----------

# Products + Order Products Prior

products_prior = products_df.join(
    order_products_prior_df,
    products_df.product_id == order_products_prior_df.product_id,
    "inner"
)

display(products_prior.limit(10))

# COMMAND ----------

# Final join: Orders + Order Products Prior + Products
orders_products = orders_prior.join(
    products_df,
    orders_prior.product_id == products_df.product_id,
    "inner"
)

display(orders_products.limit(10))

# COMMAND ----------

# Repeat for Order Products Train
orders_train = orders_df.join(
    order_products_train_df,
    orders_df.order_id == order_products_train_df.order_id,
    "inner"
)

orders_products_train = orders_train.join(
    products_df,
    orders_train.product_id == products_df.product_id,
    "inner"
)

display(orders_products_train.limit(10))

# COMMAND ----------

