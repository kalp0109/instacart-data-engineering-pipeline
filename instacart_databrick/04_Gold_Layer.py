# Databricks notebook source
# MAGIC %sql
# MAGIC SHOW TABLES IN instacart.silver;

# COMMAND ----------

silver_tables = [
    "slv_orders",
    "slv_order_products_prior",
    "slv_order_products_train",
    "slv_products",
    "slv_aisles",
    "slv_departments"
]

for table in silver_tables:
    print(f"\n========== {table} ==========")
    spark.table(f"instacart.silver.{table}").printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC #### dim_products

# COMMAND ----------

## Creating dim_products table

from pyspark.sql.functions import col, current_timestamp

products_df = spark.table("instacart.silver.slv_products")
aisles_df = spark.table("instacart.silver.slv_aisles")
departments_df = spark.table("instacart.silver.slv_departments")

dim_products = (
    products_df
    .join(aisles_df, on="aisle_id", how="left")
    .join(departments_df, on="department_id", how="left")
    .select(
        col("product_id"),
        col("product_name"),
        col("aisle_id"),
        col("aisle"),
        col("department_id"),
        col("department"),
        current_timestamp().alias("gold_created_at")
    )
)

display(dim_products.limit(10))

# COMMAND ----------

## Validate the product dimension table
print("Total products:", dim_products.count())

print(
    "Distinct product IDs:",
    dim_products.select("product_id").distinct().count()
)

print(
    "Null product IDs:",
    dim_products.filter(col("product_id").isNull()).count()
)

print(
    "Null aisle names:",
    dim_products.filter(col("aisle").isNull()).count()
)

print(
    "Null department names:",
    dim_products.filter(col("department").isNull()).count()
)

# COMMAND ----------

## Save the dimension table
(dim_products.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("instacart.gold.dim_products")
)

print("dim_products created successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC #### dim_users

# COMMAND ----------

## Read Silver orders and aggregate by user
from pyspark.sql.functions import (
    col, countDistinct, min, max,
    avg, current_timestamp, round
)

orders_df = spark.table("instacart.silver.slv_orders")

dim_users = (
    orders_df
    .groupBy("user_id")
    .agg(
        countDistinct("order_id").alias("total_orders"),
        min("order_number").alias("first_order_number"),
        max("order_number").alias("last_order_number"),
        round(avg("days_since_prior_order"),2).alias("avg_days_between_orders"),
        round(avg("order_hour_of_day"),2).alias("avg_order_hour")
    )
    .withColumn("gold_created_at", current_timestamp())
)

display(dim_users.limit(10))


# COMMAND ----------

## Validate the dimension

print("Total users:", dim_users.count())

print(
    "Distinct users:",
    dim_users.select("user_id").distinct().count()
)

print(
    "Null user IDs:",
    dim_users.filter(col("user_id").isNull()).count()
)

# COMMAND ----------

## Save the Gold table

(dim_users.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("instacart.gold.dim_users")
)

print("dim_users created successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC #### fact_orders

# COMMAND ----------

## Read and combine order-product data
from pyspark.sql.functions import (col, count, countDistinct, sum,current_timestamp)

orders_df = spark.table("instacart.silver.slv_orders")

prior_df = spark.table(
    "instacart.silver.slv_order_products_prior"
)

train_df = spark.table(
    "instacart.silver.slv_order_products_train"
)

# Combine prior and train order products
all_order_products = prior_df.unionByName(train_df)

display(all_order_products.limit(10))

# COMMAND ----------

## Aggregate products at order level

order_metrics = (all_order_products
                        .groupBy("order_id")
                        .agg(
                            count("product_id").alias("total_products"),
                            countDistinct("product_id").alias("unique_products"),
                            sum("reordered").alias("reordered_products")
                        )
                    )

display(order_metrics.limit(10))

# COMMAND ----------

## Join with orders

fact_orders = (orders_df
                    .join(order_metrics, on="order_id", how="left")
                        .select(
                            "order_id",
                            "user_id",
                            "order_number",
                            "order_dow",
                            "order_hour_of_day",
                            "days_since_prior_order",
                            "total_products",
                            "unique_products",
                            "reordered_products"
                        )
                        .withColumn("gold_created_at", current_timestamp())
)

display(fact_orders.limit(10))

# COMMAND ----------

## Validate

print("Total fact records:", fact_orders.count())

print(
    "Distinct orders:",
    fact_orders.select("order_id").distinct().count()
)

print(
    "Duplicate order IDs:",
    fact_orders.groupBy("order_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

# COMMAND ----------

## Save the Gold table

(
    fact_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("instacart.gold.fact_orders")
)

print("fact_orders created successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC #### fact_order_products

# COMMAND ----------

## Combine prior and train data
from pyspark.sql.functions import col, current_timestamp

prior_df = spark.table(
    "instacart.silver.slv_order_products_prior"
)

train_df = spark.table(
    "instacart.silver.slv_order_products_train"
)

all_order_products = prior_df.unionByName(train_df)

display(all_order_products.limit(10))

# COMMAND ----------

## Enrich with order and product details

orders_df = spark.table("instacart.silver.slv_orders")

products_df = spark.table("instacart.gold.dim_products")

fact_order_products = (all_order_products
                    .join(
                        orders_df.select("order_id", "user_id"),
                        on="order_id",
                        how="inner"
                    )
                    .join(
                        products_df.select(
                            "product_id",
                            "product_name",
                            "aisle",
                            "department"
                        ),
                        on="product_id",
                        how="left"
                    ).select(
                            "order_id",
                            "user_id",
                            "product_id",
                            "product_name",
                            "aisle",
                            "department",
                            "add_to_cart_order",
                            "reordered"
                        )
    .withColumn("gold_created_at", current_timestamp())
)

display(fact_order_products.limit(10))

# COMMAND ----------

## Validate the fact table

print("Total records:", fact_order_products.count())

print(
    "Distinct order-product combinations:",
    fact_order_products
    .select("order_id", "product_id")
    .distinct()
    .count()
)

print(
    "Duplicate order-product combinations:",
    fact_order_products
    .groupBy("order_id", "product_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

# COMMAND ----------

## Save the table

(fact_order_products.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("instacart.gold.fact_order_products")
)


print("fact_order_products created successfully!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN instacart.gold;

# COMMAND ----------

