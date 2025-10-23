# Databricks notebook source
# MAGIC %run /Users/hitesh09parab@gmail.com/DataQuality/DataQuality/Data_quality

# COMMAND ----------

validation_type="pre"
root_dir = "/dbfs/great_expectations/"
manager = DataQualityManager(root_dir)
if validation_type=="pre":
# Initialize the DataQualityManager with the root directory
    # Example DataFrame (replace this with your actual DataFrame)
    # This is just a placeholder. You would typically load your actual DataFrame here.
    df = spark.createDataFrame([(1, "Alice"), (2, "Bob")], ["id", "name"])
    #table_name="demo"
    # Define expectations (example format, replace with your actual expectations)
    expectations = [
        {
            "expectation": "expect_column_values_to_be_unique",
            "args": ["id"],
            "kwargs": {}
        },
        {
            "expectation": "expect_column_values_to_not_be_null",
            "args": ["name"],
            "kwargs": {}
        }
    ]

    # Use the manager to process the DataFrame
    manager.process_table(table_name=table_name, validation_type="pre", df=df, expectations=expectations)
elif validation_type=="post":
    manager.main()
else:
    print("Invalid Validation type")



# COMMAND ----------

# MAGIC %sql
# MAGIC select * from dq_validation_results

# COMMAND ----------

x = 1   
print(1)