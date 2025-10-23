# Databricks notebook source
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

meta_table_df=meta_table_df.collect()

# COMMAND ----------

import pyspark as ps
import datetime
import great_expectations as gx
import pandas as pd
import matplotlib.pyplot as plt


# COMMAND ----------

def init_data_context(root_dir: str) -> gx.DataContext:
    '''
    Initializes the Great Expectations data context using a file system backend.

    :param root_dir: Root path, where Great Expectations' objects are persisted 
    :return: Data context
    '''
    # Define config
    data_context_config = gx.data_context.types.base.DataContextConfig(
        store_backend_defaults=gx.data_context.types.base.FilesystemStoreBackendDefaults(
            root_directory=root_dir
        )
    )
    # Init context
    context = gx.get_context(project_config=data_context_config)

    return context

context = init_data_context(root_dir="/dbfs/great_expectations/")



def register_spark_data_source(context: gx.DataContext, datasource_name: str):
    '''
    Registers a Spark data source used to process Spark data frames with Great Expectations.
    The data source is available as 'spark_data_source' and defines a connector 'spark_data_source_connector'.
    It defines a 'timestamp' batch identifier.

    :param context: Data context
    :param datasource_name: Name of the data source
    '''
    source = gx.datasource.Datasource(
        name=datasource_name,
        execution_engine={
            "module_name": "great_expectations.execution_engine",
            "class_name": "SparkDFExecutionEngine"
        },
        data_connectors={
            f"spark_data_source_connector": {
                "class_name": "RuntimeDataConnector",
                "batch_identifiers": ["timestamp"]
            }
        }
    )
    
    context.add_or_update_datasource(datasource=source)

def create_batch_request(df: ps.sql.DataFrame, df_name: str, timestamp: str, datasource_name: str) -> gx.core.batch.RuntimeBatchRequest:
    '''
    Creates a batch request from a Spark data frame.
    :param df: Spark data frame
    :param df_name: Name of the spark data frame e.g. table name
    :param timestamp: Timestamp string to be passed as a batch identifier 
    :param datasource_name: Name of the data source
    :return: Batch request
    '''
    runtime_batch_request = gx.core.batch.RuntimeBatchRequest(
        datasource_name=datasource_name,
        data_connector_name="spark_data_source_connector",
        data_asset_name="spark_batch_{}_{}".format(df_name, timestamp),
        runtime_parameters={"batch_data": df},
        batch_identifiers={
            "timestamp": timestamp,
        }
    )
    return runtime_batch_request


def current_timestamp() -> str:
    '''
    Returns the current timestamp.

    :return: Timestamp string in ISO 8601 format
    '''
    return datetime.datetime.utcnow().isoformat()


def create_expectation_configuration(column_name):
    column_name_ex=column_name
    if expectation_type_ex=='expect_column_values_to_not_be_null':
        expectation_configuration = gx.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={
            "column": column_name_ex,
        },
        meta={
            "notes": {
                "format": "markdown",
                "content": f"Null Check for{column_name_ex}",
            }
        },
        )
    if expectation_type_ex=='expect_column_values_to_be_unique':
        expectation_configuration = gx.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_unique",
        kwargs={
            "column": column_name_ex,
        },
        meta={
            "notes": {
                "format": "markdown",
                "content": f"Null Check for{column_name_ex}",
            }
        },
        )
    suite.add_expectation(expectation_configuration=expectation_configuration)
    
def create_checkpoint(name,suite_name):
    context.add_or_update_checkpoint(
    name = checkpoint_name,
    config_version = 1,
    class_name = "SimpleCheckpoint",
    validations = [{"expectation_suite_name": suite_name}]
    )

def display_checkpoint_results(context: gx.DataContext, result: gx.checkpoint.types.checkpoint_result.CheckpointResult):
    '''
    Displays the docs generated by performing a checkpoint in a Databricks notebook.

    :param context: Data context
    :param result: Checkpoint result
    '''
    result_ids = result.list_validation_result_identifiers()
    # Iterate validations results
    for result_id in result_ids:
        docs = context.get_docs_sites_urls(resource_identifier=result_id)
        # Iterate and display docs
        for doc in docs:
            path = doc["site_url"]
            # Remove the file:// prefix from the URL
            if path.startswith("file://"):
                path = path[len("file://"):]
            # Display the HTML in the Databricks notebook
            with open(path, "r") as f:
                displayHTML(f.read())

def plot_success_failure_pie_chart(df):
    # Convert 'Success' column to boolean for calculation
    df['Success'] = df['Success'].astype(bool)

    # Group by 'Success' column and calculate counts
    success_failure_counts = df['Success'].value_counts()

    # Calculate percentages
    success_percentage = success_failure_counts[True] / len(df) * 100
    failure_percentage = success_failure_counts[False] / len(df) * 100

    # Plotting the pie chart
    labels = ['Success', 'Failure']
    sizes = [success_percentage, failure_percentage]
    colors = ['lightgreen', 'lightcoral']
    explode = (0.1, 0)  # explode the 1st slice (Success)

    plt.figure(figsize=(8, 6))
    plt.pie(sizes, explode=explode, labels=labels, colors=colors, autopct='%1.1f%%', shadow=True, startangle=140)
    plt.axis('equal')  # Equal aspect ratio ensures that pie is drawn as a circle.
    plt.title('Success vs Failure Percentage')
    plt.show()

def plot_success_failure_bar_chart(df):
    column_name='Column'
    # Filter out rows where 'Success' is False
    success_df = df[df['Success'] == True]

    # Group by 'Column' and calculate success counts
    success_counts = success_df[column_name].value_counts()

    # Filter out rows where 'Success' is False
    failure_df = df[df['Success'] == False]

    # Group by 'Column' and calculate failure counts
    failure_counts = failure_df[column_name].value_counts()

    # Combine success and failure counts into a single DataFrame
    combined_counts = pd.concat([success_counts, failure_counts], axis=1)
    combined_counts.columns = ['Success', 'Failure']

    # Fill NaN values with 0
    combined_counts.fillna(0, inplace=True)

    # Plotting the bar chart
    combined_counts.plot(kind='bar', figsize=(12, 6))
    plt.title('Success and Failure Counts by ' + column_name)
    plt.xlabel(column_name)
    plt.ylabel('Counts')
    plt.xticks(rotation=45)
    plt.legend(title='Result')
    plt.show()



# COMMAND ----------

def init_data_context(root_dir: str) -> gx.DataContext:
    '''
    Initializes the Great Expectations data context using a file system backend.

    :param root_dir: Root path, where Great Expectations' objects are persisted 
    :return: Data context
    '''
    # Define config
    data_context_config = gx.data_context.types.base.DataContextConfig(
        store_backend_defaults=gx.data_context.types.base.FilesystemStoreBackendDefaults(
            root_directory=root_dir
        )
    )
    # Init context
    context = gx.get_context(project_config=data_context_config)

    return context


context = init_data_context(root_dir="/dbfs/great_expectations/")

# COMMAND ----------

for row in meta_table_df:
    column_id_ex = row["column_id"]
    table_id_ex = row["table_id"]
    column_name_ex = row["column_name"]
    data_type_ex = row["data_type"]
    nullable_ex = row["nullable"]
    other_metadata_ex = row["other_metadata"]
    datasource_id_ex = row["datasource_id"]
    datasource_name_ex = row["datasource_name"]
    datasource_type_ex = row["datasource_type"]
    connection_parameters_ex = row["connection_parameters"]
    table_name_ex = row["table_name"]
    schema_ex = row["schema"]
    suite_id_ex = row["suite_id"]
    suite_name_ex = row["suite_name"]
    suite_created_at_ex = row["suite_created_at"]
    suite_updated_at_ex = row["suite_updated_at"]
    expectation_id_ex = row["expectation_id"]
    expectation_type_ex = row["expectation_type"]
    expectation_column_ex = row["expectation_column"]
    expectation_metadata_ex = row["expectation_metadata"]

    # Now you can call the function with the desired datasource_name


    # Cache table for faster runtime
    #
    # NOTE
    # If there is a timestamp column, you may add a filter for a specific time frame.
    # This allows to rerun the checks later using the timestamp from the batch.
    #
    # table = "netflix_6_csv"
    # spark.sql(f"CACHE TABLE data AS SELECT * FROM {table}")

    # # Get data frame
    # df = spark.sql("SELECT * FROM data")

    # Create batch request
    list=context.list_expectation_suite_names()
    try:
        index = list.index(suite_name_ex)
        suite_exists=True
    except ValueError:
        suite_exists=False

    if suite_exists==True:
        suite = context.get_expectation_suite(suite_name_ex)
    else:
        suite = context.add_expectation_suite(expectation_suite_name=suite_name_ex)

    create_expectation_configuration(column_name=column_name_ex)
    context.add_or_update_expectation_suite(expectation_suite=suite)


register_spark_data_source(context, datasource_name="netflix_datasource")
spark = ps.sql.SparkSession.builder.appName("netflix_expectations_checks").getOrCreate()
df = spark.sql("select * from netflix_userbase_20240203_csv")
timestamp = current_timestamp()
batch_request = create_batch_request(df=df, df_name=table_name_ex, timestamp=timestamp,datasource_name=datasource_name_ex)

checkpoint_name=f"{table_name_ex}_{column_name_ex}checkpoint"
create_checkpoint(name=checkpoint_name,suite_name=suite_name_ex)
checkpoint_result = context.run_checkpoint(
    checkpoint_name=checkpoint_name,
    batch_request=batch_request
)



# COMMAND ----------

print(batch_request)

# COMMAND ----------

print(checkpoint_result)

# COMMAND ----------

import json
import pandas as pd
import uuid


json_data = str(checkpoint_result)

# Parse JSON data
data = json.loads(json_data)

# Initialize lists to store extracted data
success_list = []
expectation_type_list = []
column_list = []
result_list = []
runtime_list = []
batch_id_list = []
primary_key_list = []


# Get the keys of 'run_results' dictionary
run_results_keys = data["run_results"].keys()

# Iterate over the keys to find the one containing 'ValidationResultIdentifier'
validation_id = None
for key in run_results_keys:
    if "ValidationResultIdentifier" in key:
        validation_id = key
        break

# Extract data from JSON
results = data["run_results"][f"{validation_id}"]["validation_result"]["results"]
for idx, result in enumerate(results):
    success_list.append(result["success"])
    expectation_type_list.append(result["expectation_config"]["expectation_type"])
    column_list.append(result["expectation_config"]["kwargs"]["column"])
    result_list.append(result["result"])
    runtime_list.append(data["run_id"]["run_time"])
    batch_id_list.append(result["expectation_config"]["kwargs"]["batch_id"])
    primary_key_list.append(uuid.uuid4().hex[:16])  # Generate a unique primary key


# Create DataFrame
df = pd.DataFrame({
    "Result_id": primary_key_list,
    "Success": success_list,
    "Expectation_Type": expectation_type_list,
    "Column": column_list,
    "Result": result_list,
    "Runtime": runtime_list 
})

# Display DataFrame
display(df)



# COMMAND ----------

plot_success_failure_pie_chart(df) 

# COMMAND ----------

plot_success_failure_bar_chart(df) 

# COMMAND ----------

suite.show_expectations_by_expectation_type()

# COMMAND ----------

display_checkpoint_results(context, checkpoint_result)