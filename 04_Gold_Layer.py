# Databricks notebook source
# reading a saved Delta table back into a PySpark DataFrame
customers_silver = spark.table(
    "retail_sales_analytics.silver_customers"
)

orders_silver = spark.table(
    "retail_sales_analytics.silver_orders"
)

payments_silver = spark.table(
    "retail_sales_analytics.silver_payments"
)

# COMMAND ----------

customers_silver.display()
orders_silver.display()
payments_silver.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold_customer_summary
# MAGIC
# MAGIC ### Customer-level business metrics:

# COMMAND ----------

from pyspark.sql.functions import col, count, sum, when

customer_summary = customers_silver.join(
    orders_silver,
    on="customer_id",
    how="left"
).groupBy(
    "customer_id", "customer_name"
).agg(
    count("order_id").alias("total_orders"),

    sum(
        when(col("status") == "Completed", 1).otherwise(0)
    ).alias("completed_orders"),

    sum(
        when(col("status") == "Completed", col("amount")).otherwise(0)
    ).alias("total_spending")
)

customer_summary.display()

# COMMAND ----------

# MAGIC %md
# MAGIC DataFrame as a Delta table

# COMMAND ----------

customer_summary.write\
    .format("delta")\
        .mode("overwrite")\
            .saveAsTable("retail_sales_analytics.gold_customer_summary")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify the Gold table

# COMMAND ----------

gold_customer_summary = spark.table("retail_sales_analytics.gold_customer_summary")
gold_customer_summary.display()

# COMMAND ----------

gold_customer_summary.printSchema()

# COMMAND ----------

# Check whether the table exists
spark.catalog.tableExists(
    "retail_sales_analytics.gold_customer_summary"
)

# COMMAND ----------

gold_customer_summary.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold_sales_summary
# MAGIC ### Sales-level metrics:

# COMMAND ----------

orders_silver = spark.table("retail_sales_analytics.silver_orders")

orders_silver.display()


# COMMAND ----------

orders_silver.printSchema()

# COMMAND ----------

orders_silver.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calculate overall sales metrics
# MAGIC Calculate:
# MAGIC 1. Total orders.
# MAGIC 2. Total revenue.
# MAGIC 3. Completed revenue.

# COMMAND ----------

order_summary1 = orders_silver.groupBy().agg(
    count("order_id").alias("Total_orders"),

    sum("amount").alias("Total_revenue"),

    sum(
        when(col("status") == "Completed", col("amount")).otherwise(0)
    ).alias("Completed_revenue")
)

order_summary1.display()            

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC - groupBy()	One overall summary row
# MAGIC - groupBy(""status"")	One row per status

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calculate revenue by order status
# MAGIC Calculate:
# MAGIC 1. Order status.
# MAGIC 2. Number of orders per status.
# MAGIC 3. Revenue per status

# COMMAND ----------

order_summary2 = orders_silver.groupBy("status").agg(count("order_id").alias("Total_orders"),
                                    sum("amount").alias("Total_revenue"))


order_summary2.display()                                    

# COMMAND ----------

gold_sales_summary = order_summary1

# COMMAND ----------

gold_sales_summary.write\
    .format("delta")\
        .mode("overwrite")\
            .saveAsTable("retail_sales_analytics.gold_sales_summary")

# COMMAND ----------

gold_sales_summary = spark.table("retail_sales_analytics.gold_sales_summary")

gold_sales_summary.display()

# COMMAND ----------

gold_sales_by_status = order_summary2


# COMMAND ----------

gold_sales_by_status.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("retail_sales_analytics.gold_sales_by_status"
    )

# COMMAND ----------

gold_sales_by_status = spark.table("retail_sales_analytics.gold_sales_by_status")
gold_sales_by_status.display()

# COMMAND ----------

# MAGIC %md
# MAGIC Payment Summary

# COMMAND ----------

payments_silver = spark.table(
    "retail_sales_analytics.silver_payments"
)    

# COMMAND ----------

payments_silver.display()

# COMMAND ----------

from pyspark.sql.functions import (
    col, count, sum, when, round
)

payment_summary = payments_silver.groupBy().agg(

    count("payment_id").alias("total_payments"),

    sum(
        when(col("payment_status") == "Success", 1).otherwise(0)
    ).alias("successful_payments"),

    sum(
        when(col("payment_status") == "Failed", 1).otherwise(0)
    ).alias("failed_payments"),

    sum(
        when(col("payment_status") == "Success", col("payment_amount")).otherwise(0)
    ).alias("successful_amount"),

    sum(
        when(col("payment_status") == "Failed", col("payment_amount")).otherwise(0)
    ).alias("failed_amount"),

    round(
        when(
            count("payment_id") > 0,
            sum(when(col("payment_status") == "Success", 1).otherwise(0))
            / count("payment_id") * 100
        ).otherwise(0),
        2
    ).alias("success_percentage")

)

# COMMAND ----------

payment_summary.display()

# COMMAND ----------

payment_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "retail_sales_analytics.gold_payment_summary"
    )

# COMMAND ----------

gold_payment_summary = spark.table(
    "retail_sales_analytics.gold_payment_summary"
)
gold_payment_summary.display()

# COMMAND ----------

gold_payment_summary.printSchema()

# COMMAND ----------

gold_payment_summary.count()

# COMMAND ----------

spark.catalog.tableExists(
    "retail_sales_analytics.gold_payment_summary"
)