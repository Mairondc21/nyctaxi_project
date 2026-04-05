# Databricks notebook source
# MAGIC %md
# MAGIC ### Which vendor makes the most revenue?

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

df = spark.read.table("nyctaxi.02_silver.yellow_trips_enriched")
display(df)

# COMMAND ----------

df_final = df.\
            groupBy(df.vendor).\
            agg(round(sum(df.total_amount),2).alias("sum_amount")).\
            orderBy(sum(df.total_amount).desc())
df_final.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### What is the most popular pickup borough?

# COMMAND ----------

df.groupBy("pu_borough").\
    agg(count("*").alias("contador")).\
    orderBy("contador",ascending=False).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### What is the most common journey (borough to borough)?

# COMMAND ----------

df.groupBy("pu_borough","do_borough").\
    agg(count("*").alias("contador")).\
    orderBy("contador",ascending=False).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create a time series chart showing the number of trips and total revenue per day

# COMMAND ----------

df_2 = spark.read.table("nyctaxi.03_gold.daily_trip_summary")

# COMMAND ----------

