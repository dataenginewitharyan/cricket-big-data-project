# Databricks notebook source
# DBTITLE 1,Import the Required Library
import requests
import json
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,Create Catalog , Schema and Volume
# MAGIC %sql
# MAGIC USE CATALOG workspace;
# MAGIC CREATE SCHEMA IF NOT EXISTS `default`;
# MAGIC USE SCHEMA `default`;
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.`default`.cricket_api_project;

# COMMAND ----------

base_path = "/Volumes/workspace/default/cricket_api_project"

# COMMAND ----------

# DBTITLE 1,Calling cricket API
API_KEY = '22596a81-c06f-4250-8545-b638a59bf498'

url =f"https://api.cricapi.com/v1/countries?apikey={API_KEY}&offset=0"

response = requests.get(url)

response.raise_for_status()

data=response.json()
print(data.keys())

print(json.dumps(data,indent=4)[0:10000])



# COMMAND ----------

# DBTITLE 1,Save Raw API response in.the volume
raw_file_path=f'{base_path}/current_matches_raw.json'

with open(raw_file_path,'w') as file:
    json.dump(data,file)

print("RAW API data is saved at the:",raw_file_path)



# COMMAND ----------

# DBTITLE 1,Create Bronze Layer DF or Table
bronze_data = [{
    "source_api":url,
    "raw_json":json.dumps(data),
    "ingestion_time":None
}]

bronze_schema=StructType([
    StructField("source_api",StringType(),True),
    StructField("raw_json",StringType(),True),
    StructField("ingestion_time",TimestampType(),True)
])

bronze_df = spark.createDataFrame(bronze_data,bronze_schema)\
    .withColumn("ingestion_time",current_timestamp())

display(bronze_df)

# COMMAND ----------

# DBTITLE 1,Save the bronze Table
bronze_df.write\
    .format('delta')\
    .mode('overwrite')\
    .saveAsTable('workspace.default.cricket_bronze')


print('Bronze table created successfully')

display(spark.read.table('workspace.default.cricket_bronze'))

# COMMAND ----------

