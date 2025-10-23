# Databricks notebook source
# MAGIC %pip install great_expectations

# COMMAND ----------



# COMMAND ----------

# df = pandas.read_csv("./data/yellow_tripdata_sample_2019-01.csv")
# df = spark.read.format('csv').options(header='true').load('./data/yellow_tripdata_sample_2019.csv').toPandas()
df = spark.read.format("csv").option("header", "true").load("dbfs:/FileStore/shared_uploads/yashdholam04@gmail.com/yellow_tripdata_sample_2019_01.csv").toPandas()
validator = context.sources.add_pandas("taxi_datasource_1").read_dataframe(
    df,
    asset_name="taxi_frame",
    batch_metadata={"year": "2019", "month": "01"},
)
validator.save_expectation_suite()  # this allows the checkpoint to reference the expectation suite

checkpoint = context.add_or_update_checkpoint(
    name="my_taxi_validator_checkpoint", validator=validator
)

checkpoint_result = checkpoint.run()


# COMMAND ----------

print(checkpoint_result)