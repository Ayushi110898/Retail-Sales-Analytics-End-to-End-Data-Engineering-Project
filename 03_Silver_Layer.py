# Databricks notebook source
# MAGIC %md
# MAGIC ### Silver Layer - Data Cleaning and Transformation

# COMMAND ----------

# DBTITLE 1,Read data from Bronze
customers_bronze = spark.table(
    "retail_sales_analytics.bronze_customers"
)

orders_bronze = spark.table(
    "retail_sales_analytics.bronze_orders"
)

payments_bronze = spark.table(
    "retail_sales_analytics.bronze_payments"
)

# COMMAND ----------

customers_bronze.printSchema()
orders_bronze.printSchema()
payments_bronze.printSchema()

# COMMAND ----------

print("Customers:", customers_bronze.count())
print("Orders:", orders_bronze.count())
print("Payments:", payments_bronze.count())

# COMMAND ----------

customers_bronze.display()
orders_bronze.display()
payments_bronze.display()

# COMMAND ----------

# MAGIC %md
# MAGIC Clean the Customers dataset

# COMMAND ----------

from pyspark.sql.functions import(

    col, trim, lower, to_date, sum, count, when
)

# COMMAND ----------

customers_silver = customers_bronze.select(
    col("customer_id"),
    trim(col("customer_name")).alias("customer_name"),
    trim(col("city")).alias("city"),
    lower(trim(col("email"))).alias("email")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Remove duplicate customers

# COMMAND ----------

customers_silver = customers_silver.dropDuplicates(
    ["customer_id"]
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check NULL values

# COMMAND ----------

#This calculates the NULL count for every column.

customers_silver.select(
    *[
        count(
            when(col(c).isNull(), 1)
        ).alias(c)
        for c in customers_silver.columns
    ]
).display()

# COMMAND ----------

# MAGIC %md
# MAGIC Clean the Orders dataset

# COMMAND ----------

# MAGIC %md
# MAGIC Convert order_date into DateType

# COMMAND ----------

orders_silver = orders_bronze.withColumn("order_date",to_date(col("order_date"),"yyyy-MM-dd"))

# COMMAND ----------

# MAGIC %md
# MAGIC Convert amount into DecimalType

# COMMAND ----------

orders_silver = orders_silver.withColumn("amount",col("amount").cast("decimal(12,2)"))

# COMMAND ----------

# MAGIC %md
# MAGIC Standardize status
# MAGIC

# COMMAND ----------

orders_silver = orders_silver.withColumn("status",trim(col("status")))

# COMMAND ----------

# MAGIC %md
# MAGIC Remove duplicate order IDs

# COMMAND ----------

orders_silver = orders_silver.dropDuplicates(
    ["order_id"]
)

# COMMAND ----------

orders_silver.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Clean the Payments dataset

# COMMAND ----------

payments_silver = payments_bronze.withColumn(
    "payment_amount",
    col("payment_amount").cast("decimal(12,2)")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Standardize payment status:

# COMMAND ----------

payments_silver = payments_silver.withColumn(
    "payment_status",
    trim(col("payment_status"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC Remove duplicate payment IDs:
# MAGIC

# COMMAND ----------

payments_silver = payments_silver.dropDuplicates(
    ["payment_id"]
)

# COMMAND ----------

payments_silver.printSchema()
payments_silver.display()

# COMMAND ----------

print("Customers Bronze:", customers_bronze.count())
print("Customers Silver:", customers_silver.count())

print("Orders Bronze:", orders_bronze.count())
print("Orders Silver:", orders_silver.count())

print("Payments Bronze:", payments_bronze.count())
print("Payments Silver:", payments_silver.count())


# COMMAND ----------

# MAGIC %md
# MAGIC Save Silver tables

# COMMAND ----------

customers_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "retail_sales_analytics.silver_customers"
    )

# COMMAND ----------

orders_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "retail_sales_analytics.silver_orders"
    )

# COMMAND ----------

payments_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "retail_sales_analytics.silver_payments"
    )

# COMMAND ----------

spark.sql("""
SHOW TABLES IN retail_sales_analytics
""").display()

# COMMAND ----------

#Display customers belonging to Jabalpur from silver_customers.
customers_silver.filter(col("city")=="Jabalpur").display()

# COMMAND ----------

#Find the total number of orders for each status.
orders_silver.groupBy("status").agg(count("*").alias("total_order")).display()

# COMMAND ----------

#Calculate the total amount of Completed orders.
orders_silver.filter(col("status")=="Completed").groupBy("status").agg(sum("amount").alias("total_amount")).display()

# COMMAND ----------

#Display only successful payments.
payments_silver.filter(col("payment_status")=="Success").display()


# COMMAND ----------

#Compare the Bronze and Silver record counts.

print("Customers Bronze:", customers_bronze.count())
print("Customers Silver:", customers_silver.count())


print("Orders Bronze:", orders_bronze.count())
print("Orders Silver:", orders_silver.count())


print("Payments Bronze:", payments_bronze.count())
print("Payments Silver:", payments_silver.count())

# COMMAND ----------

