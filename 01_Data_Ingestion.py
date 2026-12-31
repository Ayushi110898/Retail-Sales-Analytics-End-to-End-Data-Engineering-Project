# Databricks notebook source
print("Retail Sales Analytics Project")
print("Starting Data Ingestion")

# COMMAND ----------

print(spark)

# COMMAND ----------

# MAGIC %md
# MAGIC Customers dataset

# COMMAND ----------

customers_data = [
    (1, "Rahul", "Jabalpur", "rahul@gmail.com"),
    (2, "Priya", "Bhopal", "priya@gmail.com"),
    (3, "Amit", "Indore", "amit@gmail.com"),
    (4, "Neha", "Jabalpur", "neha@gmail.com"),
    (5, "Sneha", "Delhi", "sneha@gmail.com")
]

customers_columns = [
    "customer_id",
    "customer_name",
    "city",
    "email"
]

# COMMAND ----------

# MAGIC %md
# MAGIC Orders dataset

# COMMAND ----------

orders_data = [
    (101, 1, 2000, "Completed", "2026-01-05"),
    (102, 2, 3000, "Completed", "2026-01-10"),
    (103, 1, 1500, "Pending", "2026-01-15"),
    (104, 3, 4000, "Completed", "2026-02-02"),
    (105, 4, 2500, "Cancelled", "2026-02-10"),
    (106, 5, 5000, "Completed", "2026-02-15"),
    (107, 2, 3500, "Completed", "2026-03-01"),
    (108, 3, 2000, "Pending", "2026-03-05")
]

orders_columns = [
    "order_id",
    "customer_id",
    "amount",
    "status",
    "order_date"
]

# COMMAND ----------

# MAGIC %md
# MAGIC Payments dataset

# COMMAND ----------

payments_data = [
    (1001, 101, "Success", 2000),
    (1002, 102, "Success", 3000),
    (1003, 103, "Failed", 0),
    (1004, 104, "Success", 4000),
    (1005, 105, "Failed", 0),
    (1006, 106, "Success", 5000),
    (1007, 107, "Success", 3500),
    (1008, 108, "Pending", 0)
]

payments_columns = [
    "payment_id",
    "order_id",
    "payment_status",
    "payment_amount"
]

# COMMAND ----------

# MAGIC %md
# MAGIC Convert Python data into Spark DataFrames

# COMMAND ----------

customers_df = spark.createDataFrame(
    customers_data,
    customers_columns
)

orders_df = spark.createDataFrame(
    orders_data,
    orders_columns
)

payments_df = spark.createDataFrame(
    payments_data,
    payments_columns
)

# COMMAND ----------

# MAGIC %md
# MAGIC - spark.createDataFrame() converts Python data into a Spark DataFrame.
# MAGIC - customers_df, orders_df, and payments_df are now Spark DataFrames.
# MAGIC - We'll use these DataFrames for our transformations.

# COMMAND ----------

customers_df.show()
orders_df.show()
payments_df.show()

# COMMAND ----------

customers_df.printSchema()
orders_df.printSchema()
payments_df.printSchema()

# COMMAND ----------

print("Customers:", customers_df.count())
print("Orders:", orders_df.count())
print("Payments:", payments_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Display only customer_name and city from customers.

# COMMAND ----------

customers_df.select("customer_name","city").display()



# COMMAND ----------

# MAGIC %md
# MAGIC Display orders where the amount is greater than 2500.
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import col
orders_df.filter(col("amount")>2500).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Find the total number of orders.

# COMMAND ----------

# MAGIC %md
# MAGIC - count() directly returns the total number of rows as an integer.
# MAGIC - groupBy().count() creates an aggregated DataFrame containing the count.

# COMMAND ----------

orders_df.count()

# COMMAND ----------

orders_df.groupBy().count().display()

# COMMAND ----------

# MAGIC %md
# MAGIC Display only successful payments.

# COMMAND ----------

payments_df.filter(col("payment_status")=="Success").display()

# COMMAND ----------

# MAGIC %md
# MAGIC Find the total payment amount.

# COMMAND ----------

payments_df.groupBy().sum("payment_amount").display()

# COMMAND ----------

from pyspark.sql.functions import sum

payments_df.select(sum("payment_amount").alias("total_payment")).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Find the total completed order amount.

# COMMAND ----------

completed_orders = orders_df.filter(col("status")=="Completed")

completed_orders.display()

completed_orders.select(sum("amount").alias("total_amount")).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Find the number of orders for each status.

# COMMAND ----------

from pyspark.sql.functions import count

orders_df.groupBy("status").agg(count("*").alias("total_orders")).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Find total successful payment amount.

# COMMAND ----------

df_payment_status = payments_df.groupBy("payment_status").agg(sum("payment_amount").alias("total_amount"))
df_payment_status.display()
df_payment_status.filter(col("payment_status")=="Success").display()

# COMMAND ----------

payments_df.filter(col("payment_status")=="Success").agg(sum("payment_amount").alias("total_successful_payment")).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Find customers who belong to Jabalpur.

# COMMAND ----------

customers_df.filter(col("city")=="Jabalpur").display()

# COMMAND ----------

# MAGIC %md
# MAGIC Find the average order amount.

# COMMAND ----------

from pyspark.sql.functions import avg
orders_df.select(avg("amount").alias("avg_amount")).display()

# COMMAND ----------

# DBTITLE 1,Create our Bronze schema
spark.sql("""
SELECT current_catalog(), current_schema()
""").display()

# COMMAND ----------

spark.sql("""
CREATE SCHEMA IF NOT EXISTS retail_sales_analytics
""")

# COMMAND ----------

spark.sql("""
USE SCHEMA retail_sales_analytics
""")

# COMMAND ----------

# MAGIC %md
# MAGIC What is a schema?
# MAGIC
# MAGIC A schema is a logical container used to organize tables inside a catalog.

# COMMAND ----------

customers_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("bronze_customers")

# COMMAND ----------

orders_df.write.format("delta").mode("overwrite").saveAsTable("bronze_orders")

# COMMAND ----------

payments_df.write.format("delta").mode("overwrite").saveAsTable("bronze_payments")

# COMMAND ----------

# MAGIC %md
# MAGIC Instead of using the original DataFrames, let's read the data from our saved tables.

# COMMAND ----------

customers_bronze = spark.table("bronze_customers")

orders_bronze = spark.table("bronze_orders")

payments_bronze = spark.table("bronze_payments")

# COMMAND ----------

customers_bronze.display()

orders_bronze.display()

payments_bronze.display()

# COMMAND ----------

spark.sql("""
SHOW TABLES IN retail_sales_analytics
""").display()

# COMMAND ----------

print("Customers:", customers_bronze.count())
print("Orders:", orders_bronze.count())
print("Payments:", payments_bronze.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Query Delta tables using SQL
# MAGIC This is where PySpark and SQL start working together.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM bronze_customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     status,
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     SUM(amount) AS total_amount
# MAGIC FROM bronze_orders
# MAGIC GROUP BY status;