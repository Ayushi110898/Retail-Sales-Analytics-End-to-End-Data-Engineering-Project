# Databricks notebook source
spark.sql("""
USE SCHEMA retail_sales_analytics
""")

# COMMAND ----------

customers_df = spark.table(
    "retail_sales_analytics.bronze_customers"
)

orders_df = spark.table(
    "retail_sales_analytics.bronze_orders"
)

payments_df = spark.table(
    "retail_sales_analytics.bronze_payments"
)

# COMMAND ----------

print("Customers:", customers_df.count())
print("Orders:", orders_df.count())
print("Payments:", payments_df.count())

# COMMAND ----------

customers_df.printSchema()
orders_df.printSchema()
payments_df.printSchema()