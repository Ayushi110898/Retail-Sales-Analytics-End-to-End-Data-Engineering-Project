# Retail Sales Analytics – End-to-End Data Engineering Project

## Project Overview
This project focuses on building a data pipeline to process retail sales data and create a dashboard for business analysis.

The project uses the Medallion Architecture (Bronze, Silver, and Gold layers) in Databricks.

## Technologies Used
- Databricks
- PySpark
- Spark SQL
- Delta Tables
- SQL
- Databricks Dashboards

## Project Architecture

The project follows three layers:

### 1. Bronze Layer
- Stores raw customer, orders, and payment data.
- Keeps the original data for further processing.

### 2. Silver Layer
- Cleans and transforms the raw data.
- Handles duplicate and missing records.
- Performs data type conversions and data validation.

### 3. Gold Layer
- Creates summary tables for business analysis.
- Calculates total revenue, completed revenue, customer-wise revenue, and sales by order status.

## Data Pipeline

The pipeline consists of four tasks:

1. **Bronze_Load:** Loads raw data into Bronze tables.
2. **Silver_Transform:** Cleans and transforms the data.
3. **Gold_Aggregation:** Creates business summary tables.
4. **Dashboard_Refresh:** Refreshes the dashboard after data processing.

The tasks are connected using Databricks Jobs and run in sequence.

## Data Quality Checks
- Duplicate record checks
- NULL value checks
- Referential integrity validation
- Data reconciliation between layers

## Dashboard

The dashboard provides insights into retail sales performance.

Key metrics include:
- Total Revenue
- Total Orders
- Completed Revenue
- Total Customers
- Sales by Order Status
- Payment Amount by Status
- Monthly Revenue Trend
- Customer-wise Revenue

## Project Learning
Through this project, I gained practical experience in:
- Building ETL pipelines using PySpark.
- Understanding Medallion Architecture.
- Working with Delta tables.
- Performing data cleaning and validation.
- Creating Gold-layer business summaries.
- Scheduling and orchestrating Databricks jobs.
- Creating dashboards for business reporting.
