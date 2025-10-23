# Databricks notebook source
dbutils.fs.rm("dbfs:/user/hive/warehouse/dq_datasources", True)
dbutils.fs.rm("dbfs:/user/hive/warehouse/dq_tables", True)
dbutils.fs.rm("dbfs:/user/hive/warehouse/dq_columns", True)
dbutils.fs.rm("dbfs:/user/hive/warehouse/dq_expectation_suites", True)
dbutils.fs.rm("dbfs:/user/hive/warehouse/dq_expectations", True)
dbutils.fs.rm("dbfs:/user/hive/warehouse/dq_validation_results", True)

# COMMAND ----------

# DBTITLE 1,Tables DDLS
# MAGIC %sql
# MAGIC -- Create or replace dq_datasources table
# MAGIC CREATE OR REPLACE TABLE dq_datasources (
# MAGIC     datasource_id INT,
# MAGIC     datasource_name STRING,
# MAGIC     datasource_type STRING,
# MAGIC     connection_parameters STRING
# MAGIC );
# MAGIC
# MAGIC -- Create or replace dq_tables table
# MAGIC CREATE OR REPLACE TABLE dq_tables (
# MAGIC     table_id INT,
# MAGIC     datasource_id INT,
# MAGIC     table_name STRING,
# MAGIC     schema STRING
# MAGIC );
# MAGIC
# MAGIC -- Create or replace dq_columns table
# MAGIC CREATE OR REPLACE TABLE dq_columns (
# MAGIC     column_id INT,
# MAGIC     table_id INT,
# MAGIC     column_name STRING,
# MAGIC     data_type STRING,
# MAGIC     nullable BOOLEAN,
# MAGIC     other_metadata STRING
# MAGIC );
# MAGIC
# MAGIC -- Create or replace dq_expectation_suites table
# MAGIC CREATE OR REPLACE TABLE dq_expectation_suites (
# MAGIC     suite_id INT,
# MAGIC     table_id INT,
# MAGIC     suite_name STRING,
# MAGIC     created_at TIMESTAMP,
# MAGIC     updated_at TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC -- Create or replace dq_expectations table
# MAGIC CREATE OR REPLACE TABLE dq_expectations (
# MAGIC     expectation_id INT,
# MAGIC     suite_id INT,
# MAGIC     expectation_type STRING,
# MAGIC     column_name STRING,
# MAGIC     other_metadata STRING
# MAGIC );
# MAGIC
# MAGIC
# MAGIC -- Create or replace dq_validation_results table
# MAGIC CREATE OR REPLACE TABLE dq_validation_results (
# MAGIC   result_id int,
# MAGIC   success BOOLEAN,
# MAGIC   table_name STRING,
# MAGIC   expectation_type STRING,
# MAGIC   column STRING,
# MAGIC   result STRING,
# MAGIC   runtime STRING,
# MAGIC   validation_type STRING
# MAGIC );
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Data for Table : "dq_datasources"
# MAGIC %sql
# MAGIC INSERT INTO dq_datasources (datasource_id, datasource_name, datasource_type, connection_parameters)
# MAGIC VALUES
# MAGIC     (1, 'netflix_datasource', 'databricks_table', ''),
# MAGIC     (2, 'amazonprime_datasource', 'databricks_table', '');
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Data for Table : "dq_tables"
# MAGIC %sql
# MAGIC
# MAGIC INSERT INTO dq_tables (table_id, datasource_id, table_name, schema)
# MAGIC VALUES
# MAGIC     (1, 1, 'netflix', 'User_ID INT, Subscription_Type STRING, Monthly_Revenue FLOAT, Join_Date DATE, Last_Payment_Date DATE, Country STRING, Age INT, Gender STRING, Device STRING, Plan_Duration INT'),
# MAGIC     (2, 2, 'amazon_prime', 'User_ID INT, Subscription_Type STRING, Subscription_Start_Date DATE, Subscription_End_Date DATE, Plan STRING, Membership_Status STRING, Age INT, Gender STRING, Location STRING, Payment_Method STRING');
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Data for Table : "dq_columns"
# MAGIC %sql
# MAGIC -- Insert data into dq_columns table
# MAGIC INSERT INTO dq_columns (column_id, table_id, column_name, data_type, nullable, other_metadata)
# MAGIC VALUES
# MAGIC     (1, 1, 'User_ID', 'INT', false, ''),
# MAGIC     (2, 1, 'Subscription_Type', 'STRING', true, ''),
# MAGIC     (3, 1, 'Monthly_Revenue', 'FLOAT', true, ''),
# MAGIC     (4, 1, 'Join_Date', 'DATE', true, ''),
# MAGIC     (5, 1, 'Last_Payment_Date', 'DATE', true, ''),
# MAGIC     (6, 1, 'Country', 'STRING', true, ''),
# MAGIC     (7, 1, 'Age', 'INT', true, ''),
# MAGIC     (8, 1, 'Gender', 'STRING', true, ''),
# MAGIC     (9, 1, 'Device', 'STRING', true, ''),
# MAGIC     (10, 1, 'Plan_Duration', 'INT', true, ''),
# MAGIC     (11, 2, 'User_ID', 'INT', false, ''),
# MAGIC     (12, 2, 'Subscription_Type', 'STRING', true, ''),
# MAGIC     (13, 2, 'Subscription_Start_Date', 'DATE', true, ''),
# MAGIC     (14, 2, 'Subscription_End_Date', 'DATE', true, ''),
# MAGIC     (15, 2, 'Plan', 'STRING', true, ''),
# MAGIC     (16, 2, 'Membership_Status', 'STRING', true, ''),
# MAGIC     (17, 2, 'Age', 'INT', true, ''),
# MAGIC     (18, 2, 'Gender', 'STRING', true, ''),
# MAGIC     (19, 2, 'Location', 'STRING', true, ''),
# MAGIC     (20, 2, 'Payment_Method', 'STRING', true, '');
# MAGIC

# COMMAND ----------

# DBTITLE 1,Data for Table : "dq_expectation_suites"
# MAGIC %sql
# MAGIC INSERT INTO dq_expectation_suites (suite_id, table_id, suite_name, created_at, updated_at)
# MAGIC VALUES
# MAGIC     (1, 1, 'netflix_suite_1', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
# MAGIC     (2, 2, 'amazonprime_suite_1', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Insert data into dq_expectations table
# MAGIC INSERT INTO dq_expectations (expectation_id, suite_id, expectation_type, column_name, other_metadata)
# MAGIC VALUES
# MAGIC     (1, 1, 'expect_column_values_to_not_be_null', 'User_ID',''),
# MAGIC     (2, 1, 'expect_column_values_to_not_be_null', 'Subscription_Type', ''),
# MAGIC     (3, 1, 'expect_column_values_to_not_be_null', 'Monthly_Revenue', ''),
# MAGIC     (4, 1, 'expect_column_values_to_not_be_null', 'Join_Date', ''),
# MAGIC     (5, 1, 'expect_column_values_to_not_be_null', 'Last_Payment_Date', ''),
# MAGIC     (6, 1, 'expect_column_values_to_not_be_null', 'Country', ''),
# MAGIC     (7, 1, 'expect_column_values_to_not_be_null', 'Age', ''),
# MAGIC     (8, 1, 'expect_column_values_to_not_be_null', 'Gender', ''),
# MAGIC     (9, 1, 'expect_column_values_to_not_be_null', 'Device', ''),
# MAGIC     (10, 1, 'expect_column_values_to_not_be_null', 'Plan_Duration', ''),
# MAGIC     (11, 1, 'expect_column_values_to_be_unique', 'User_ID',''),
# MAGIC     (12, 2, 'expect_column_values_to_not_be_null', 'User_ID',''),
# MAGIC     (13, 2, 'expect_column_values_to_not_be_null', 'Subscription_Type', ''),
# MAGIC     (14, 2, 'expect_column_values_to_not_be_null', 'Subscription_Start_Date', ''),
# MAGIC     (15, 2, 'expect_column_values_to_not_be_null', 'Subscription_End_Date', ''),
# MAGIC     (16, 2, 'expect_column_values_to_not_be_null', 'Plan', ''),
# MAGIC     (17, 2, 'expect_column_values_to_not_be_null', 'Membership_Status', ''),
# MAGIC     (18, 2, 'expect_column_values_to_not_be_null', 'Age', ''),
# MAGIC     (19, 2, 'expect_column_values_to_not_be_null', 'Gender', ''),
# MAGIC     (20, 2, 'expect_column_values_to_not_be_null', 'Location', ''),
# MAGIC     (21, 2, 'expect_column_values_to_not_be_null', 'Payment_Method', ''),
# MAGIC     (22, 2, 'expect_column_values_to_be_unique', 'User_ID',''),
# MAGIC     (23, 1, 'expect_column_values_to_equal_to_given', 'Age', '');

# COMMAND ----------

# Step 1: Execute SQL Query
sql_query = """
SELECT
    dc.column_id,
    dc.table_id,
    dc.column_name,
    dc.data_type,
    dc.nullable,
    dc.other_metadata,
    ds.datasource_id,
    ds.datasource_name,
    ds.datasource_type,
    ds.connection_parameters,
    dt.table_name,
    dt.schema,
    des.suite_id,
    des.suite_name,
    des.created_at AS suite_created_at,
    des.updated_at AS suite_updated_at,
    dex.expectation_id,
    dex.expectation_type,
    dex.column_name AS expectation_column,
    dex.other_metadata AS expectation_metadata
FROM
    dq_tables dt
JOIN
    dq_columns dc ON dt.table_id = dc.table_id
JOIN
    dq_datasources ds ON dt.datasource_id = ds.datasource_id
JOIN
    dq_expectation_suites des ON dc.table_id = des.table_id
JOIN
    dq_expectations dex ON des.suite_id = dex.suite_id
AND
    dc.column_name=dex.column_name;
"""

meta_table_df = spark.sql(sql_query)

display(meta_table_df)

# COMMAND ----------

