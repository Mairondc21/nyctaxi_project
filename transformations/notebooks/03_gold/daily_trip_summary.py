# Databricks notebook source
from datetime import date
from dateutil.relativedelta import relativedelta
from pyspark.sql.functions import count, max, min, avg, sum, round

# COMMAND ----------

two_months_ago = date.today() - relativedelta(months=9)
formatted_date = two_months_ago.strftime("%Y-%m")
dir_path = f"/Volumes/nyctaxi/00_landing/data_sources/nyctaxi_yellow/{formatted_date}"

# Define the full path for the downloaded file
local_path = f"{dir_path}/yellow_tripdata_{formatted_date}.parquet"
print(local_path)

# COMMAND ----------

two_months_ago_start = date.today().replace(day=1) - relativedelta(months=7)

# COMMAND ----------

df = spark.read.table("nyctaxi.02_silver.yellow_trips_enriched").filter(f"t_pep_pickup_datetime > '{two_months_ago_start}'")


# COMMAND ----------

df = df.\
        groupBy(df.tpep_pickup_datetime.cast("date").alias("pickup_date")).\
        agg(count("*").alias("total_trips"),
            round(avg("passenger_count"),1).alias("average_passengers"),
            round(avg("trip_distance"),1).alias("average_distance"),
            round(avg("fare_amount"),2).alias("average_fare_per_trip"),
            max("fare_amount").alias("max_fare"),
            min("fare_amount").alias("min_fare"),
            round(sum("total_amount"),2).alias("total_revenue")
            )

# COMMAND ----------

df.write.mode("append").saveAsTable("nyctaxi.03_gold.daily_trip_summary")