-- Databricks notebook source
-- DBTITLE 1,Tables DDLS
-- Create or replace dq_datasources table
CREATE OR REPLACE TABLE dq_datasources (
    datasource_id INT,
    datasource_name STRING,
    datasource_type STRING,
    connection_parameters STRING
);

-- Create or replace dq_tables table
CREATE OR REPLACE TABLE dq_tables (
    table_id INT,
    datasource_id INT,
    table_name STRING,
    schema STRING
);

-- Create or replace dq_columns table
CREATE OR REPLACE TABLE dq_columns (
    column_id INT,
    table_id INT,
    column_name STRING,
    data_type STRING,
    nullable BOOLEAN,
    other_metadata STRING
);

-- Create or replace dq_expectation_suites table
CREATE OR REPLACE TABLE dq_expectation_suites (
    suite_id INT,
    table_id INT,
    suite_name STRING,
    created_at TIMESTAMP,
    updated_at TIMESTAMP
);

-- Create or replace dq_expectations table
CREATE OR REPLACE TABLE dq_expectations (
    expectation_id INT,
    suite_id INT,
    expectation_type STRING,
    column_name STRING,
    other_metadata STRING
);

-- Create or replace dq_validation_runs table
CREATE OR REPLACE TABLE dq_validation_runs (
    run_id INT,
    table_id INT,
    suite_id INT,
    run_timestamp TIMESTAMP,
    status STRING,
    other_metadata STRING
);

-- Create or replace dq_validation_results table
CREATE OR REPLACE TABLE dq_validation_results (
    result_id INT,
    run_id INT,
    expectation_id INT,
    success BOOLEAN,
    other_metadata STRING
);


-- COMMAND ----------

-- DBTITLE 1,Data for Table : "dq_datasources"
INSERT INTO dq_datasources (datasource_id, datasource_name, datasource_type, connection_parameters)
VALUES
    (1, 'netflix_datasource', 'databricks_table', '');



-- COMMAND ----------

-- DBTITLE 1,Data for Table : "dq_tables"
INSERT INTO dq_tables (table_id, datasource_id, table_name, schema)
VALUES
    (1, 1, 'netflix', 'User_ID INT, Subscription_Type STRING, Monthly_Revenue FLOAT, Join_Date DATE, Last_Payment_Date DATE, Country STRING, Age INT, Gender STRING, Device STRING, Plan_Duration INT');

-- COMMAND ----------

-- DBTITLE 1,Data for Table : "dq_columns"
-- Insert data into dq_columns table
INSERT INTO dq_columns (column_id, table_id, column_name, data_type, nullable, other_metadata)
VALUES
    (1, 1, 'User_ID', 'INT', false, ''),
    (2, 1, 'Subscription_Type', 'STRING', true, ''),
    (3, 1, 'Monthly_Revenue', 'FLOAT', true, ''),
    (4, 1, 'Join_Date', 'DATE', true, ''),
    (5, 1, 'Last_Payment_Date', 'DATE', true, ''),
    (6, 1, 'Country', 'STRING', true, ''),
    (7, 1, 'Age', 'INT', true, ''),
    (8, 1, 'Gender', 'STRING', true, ''),
    (9, 1, 'Device', 'STRING', true, ''),
    (10, 1, 'Plan_Duration', 'INT', true, '');


-- COMMAND ----------

-- DBTITLE 1,Data for Table : "dq_expectation_suites"
INSERT INTO dq_expectation_suites (suite_id, table_id, suite_name, created_at, updated_at)
VALUES
    (1, 1, 'netflix_suite_1', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)

-- COMMAND ----------

-- Insert data into dq_expectations table
INSERT INTO dq_expectations (expectation_id, suite_id, expectation_type, column_name, other_metadata)
VALUES
    (1, 1, 'expect_column_values_to_not_be_null', 'User_ID',''),
    (2, 1, 'expect_column_values_to_not_be_null', 'Subscription_Type', ''),
    (3, 1, 'expect_column_values_to_not_be_null', 'Monthly_Revenue', ''),
    (4, 1, 'expect_column_values_to_not_be_null', 'Join_Date', ''),
    (5, 1, 'expect_column_values_to_not_be_null', 'Last_Payment_Date', ''),
    (6, 1, 'expect_column_values_to_not_be_null', 'Country', ''),
    (7, 1, 'expect_column_values_to_not_be_null', 'Age', ''),
    (8, 1, 'expect_column_values_to_not_be_null', 'Gender', ''),
    (9, 1, 'expect_column_values_to_not_be_null', 'Device', ''),
    (10, 1, 'expect_column_values_to_not_be_null', 'Plan_Duration', '');

-- COMMAND ----------

INSERT INTO dq_expectations (expectation_id, suite_id, expectation_type, column_name, other_metadata)
VALUES
    (11, 1, 'expect_column_values_to_be_unique', 'User_ID','')

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Step 1: Execute SQL Query
-- MAGIC sql_query = """
-- MAGIC SELECT
-- MAGIC     dc.column_id,
-- MAGIC     dc.table_id,
-- MAGIC     dc.column_name,
-- MAGIC     dc.data_type,
-- MAGIC     dc.nullable,
-- MAGIC     dc.other_metadata,
-- MAGIC     ds.datasource_id,
-- MAGIC     ds.datasource_name,
-- MAGIC     ds.datasource_type,
-- MAGIC     ds.connection_parameters,
-- MAGIC     dt.table_name,
-- MAGIC     dt.schema,
-- MAGIC     des.suite_id,
-- MAGIC     des.suite_name,
-- MAGIC     des.created_at AS suite_created_at,
-- MAGIC     des.updated_at AS suite_updated_at,
-- MAGIC     dex.expectation_id,
-- MAGIC     dex.expectation_type,
-- MAGIC     dex.column_name AS expectation_column,
-- MAGIC     dex.other_metadata AS expectation_metadata
-- MAGIC FROM
-- MAGIC     dq_tables dt
-- MAGIC JOIN
-- MAGIC     dq_columns dc ON dt.table_id = dc.table_id
-- MAGIC JOIN
-- MAGIC     dq_datasources ds ON dt.datasource_id = ds.datasource_id
-- MAGIC JOIN
-- MAGIC     dq_expectation_suites des ON dc.table_id = des.table_id
-- MAGIC JOIN
-- MAGIC     dq_expectations dex ON des.suite_id = dex.suite_id
-- MAGIC AND
-- MAGIC     dc.column_name=dex.column_name;
-- MAGIC """
-- MAGIC
-- MAGIC meta_table_df = spark.sql(sql_query)
-- MAGIC
-- MAGIC display(meta_table_df)

-- COMMAND ----------

