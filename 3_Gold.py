# Databricks notebook source
from pyspark.sql.functions import count

silver_df = spark.table("workspace.default.cricket_silver")

# matches per match type
gold_type = silver_df.groupBy("match_type").agg(count("*").alias("total_matches"))
gold_type.write.mode("overwrite").saveAsTable("workspace.default.cricket_gold_match_type")
display(gold_type)

# matches per venue
gold_venue = silver_df.groupBy("venue").agg(count("*").alias("total_matches"))
gold_venue.write.mode("overwrite").saveAsTable("workspace.default.cricket_gold_venue")
display(gold_venue)

# COMMAND ----------

