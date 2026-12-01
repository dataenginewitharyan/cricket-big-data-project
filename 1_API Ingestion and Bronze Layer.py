# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import requests, json
from pyspark.sql.functions import current_timestamp

API_KEY = "22596a81-c06f-4250-8545-b638a59bf498"   
url = f"https://api.cricapi.com/v1/currentMatches?apikey={API_KEY}&offset=0"

response = requests.get(url)
data = response.json()

bronze_df = spark.createDataFrame([(json.dumps(data),)], ["raw_json"]) \
    .withColumn("ingestion_time", current_timestamp())

bronze_df.write.mode("overwrite").saveAsTable("workspace.default.cricket_bronze")

# COMMAND ----------

