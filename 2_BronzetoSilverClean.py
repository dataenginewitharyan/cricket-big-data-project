# Databricks notebook source
# DBTITLE 1,Read the bronze table
import json

bronze_df = spark.table("workspace.default.cricket_bronze")
raw_json = bronze_df.collect()[0]["raw_json"]
matches = json.loads(raw_json)["data"]

rows = []
for m in matches:
    teams = m.get("teams", [])
    rows.append((
        m.get("id"),
        m.get("name"),
        m.get("matchType"),
        m.get("status"),
        m.get("venue"),
        teams[0] if len(teams) > 0 else None,
        teams[1] if len(teams) > 1 else None,
    ))

silver_df = spark.createDataFrame(
    rows, ["match_id", "match_name", "match_type", "status", "venue", "team_1", "team_2"]
)

silver_df.write.mode("overwrite").saveAsTable("workspace.default.cricket_silver")
display(silver_df)

# COMMAND ----------

