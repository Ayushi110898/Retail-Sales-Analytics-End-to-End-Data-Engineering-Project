# Databricks notebook source
# MAGIC %md
# MAGIC Step 1 : Check duplicate customers
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from retail_sales_analytics.silver_customers

# COMMAND ----------

# MAGIC %sql
# MAGIC select customer_id, count(*) as duplicate_count from retail_sales_analytics.silver_customers
# MAGIC group by customer_id
# MAGIC having count(*) > 1

# COMMAND ----------

# MAGIC %md
# MAGIC Why COUNT(*)?
# MAGIC
# MAGIC It counts all rows in each group, whereas COUNT(customer_id) ignores NULL values.

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 : NULL Value Validation

# COMMAND ----------

# MAGIC %md
# MAGIC Missing values can cause problems in:
# MAGIC - Business reports.
# MAGIC - Customer analysis.
# MAGIC - Joins between tables.
# MAGIC - Downstream transformations.
# MAGIC
# MAGIC "Downstream transformations are the subsequent data-processing operations that depend on the output of an earlier stage. For example, in our project, Gold-layer aggregations and Power BI reporting are downstream processes of Silver-layer data cleaning."
# MAGIC
# MAGIC
# MAGIC The Gold layer is downstream of the Silver layer.
# MAGIC
# MAGIC ###### Why?
# MAGIC - Silver layer processes and cleans the raw data.
# MAGIC - Gold layer depends on the cleaned Silver data to perform business-level aggregations.
# MAGIC - Therefore, Silver is upstream, and Gold is downstream.

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from retail_sales_analytics.silver_customers
# MAGIC where customer_name is null

# COMMAND ----------

# MAGIC %md
# MAGIC Count NULL values in one column

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS null_count
# MAGIC FROM retail_sales_analytics.silver_customers
# MAGIC WHERE customer_name IS NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC Count NULL values across multiple columns

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
# MAGIC     SUM(CASE WHEN customer_name IS NULL THEN 1 ELSE 0 END) AS null_customer_name,
# MAGIC     SUM(CASE WHEN city IS NULL THEN 1 ELSE 0 END) AS null_city
# MAGIC FROM retail_sales_analytics.silver_customers;

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3: Primary Key Validation

# COMMAND ----------

# MAGIC %md
# MAGIC What is a Primary Key?
# MAGIC
# MAGIC A Primary Key is a column (or combination of columns) that uniquely identifies each record in a table.
# MAGIC
# MAGIC A primary key must satisfy two conditions:
# MAGIC 1. Uniqueness: No duplicate values.
# MAGIC 2. NOT NULL: No missing values.
# MAGIC
# MAGIC How do we validate a primary key?
# MAGIC
# MAGIC We need two checks:
# MAGIC
# MAGIC Validation	SQL condition
# MAGIC
# MAGIC Duplicate check	GROUP BY + HAVING COUNT(*) > 1
# MAGIC
# MAGIC NULL check	WHERE customer_id IS NULL

# COMMAND ----------

# MAGIC %md
# MAGIC Step 4: Referential Integrity
# MAGIC 1. What is Referential Integrity?
# MAGIC Referential integrity ensures that relationships between tables remain valid.
# MAGIC
# MAGIC In our project:
# MAGIC - silver_customers contains customer information.
# MAGIC - silver_orders contains order information.
# MAGIC - Every order's customer_id should refer to an existing customer.

# COMMAND ----------

# MAGIC %md
# MAGIC referential integrity validation using a LEFT JOIN.
# MAGIC
# MAGIC Here,we are identifying that customer_id in orders table has the record in customer table if not then we can say that customer_id in order table has no records in customer_table

# COMMAND ----------

# MAGIC %sql
# MAGIC select o.order_id, o.customer_id from retail_sales_analytics.silver_orders o
# MAGIC left join retail_sales_analytics.silver_customers c
# MAGIC on o.customer_id = c.customer_id
# MAGIC where c.customer_id is null
# MAGIC     
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Data Reconciliation (Bronze vs Silver)
# MAGIC This is an important validation technique used in real-world ETL pipelines.
# MAGIC 1. What is Data Reconciliation?
# MAGIC Data reconciliation means comparing data between two layers or systems to ensure that data has been transferred and transformed correctly.
# MAGIC
# MAGIC In our project:
# MAGIC - Bronze contains raw customer records.
# MAGIC - Silver contains cleaned and transformed customer records.
# MAGIC We want to understand how many records were loaded and how many remain after cleaning.
# MAGIC
# MAGIC - Compare Bronze and Silver record counts.
# MAGIC - Identify missing or additional records.
# MAGIC - Validate data consistency.

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from retail_sales_analytics.bronze_customers;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from retail_sales_analytics.silver_customers;

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 – Business Rule Validation
# MAGIC
# MAGIC What is Business Rule Validation?
# MAGIC
# MAGIC It means checking whether the data follows the business requirements and rules.
# MAGIC
# MAGIC For our Retail Sales project, examples include:
# MAGIC 1. Order amount should not be negative.
# MAGIC 2. Order status should only contain valid values: Completed, Pending, or Cancelled.
# MAGIC 3. Payment amount should not be negative.
# MAGIC 4. A successful payment should have a valid payment amount.

# COMMAND ----------

# MAGIC %md
# MAGIC Find all records in silver_orders where amount is less than zero.

# COMMAND ----------

# MAGIC %sql
# MAGIC select amount from retail_sales_analytics.silver_orders
# MAGIC where amount < 0;

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Order Status

# COMMAND ----------

# MAGIC %sql
# MAGIC select order_id,status from retail_sales_analytics.silver_orders
# MAGIC where status not in ('Completed','Cancelled','Pending');

# COMMAND ----------

