import sys
import os
# Go two levels up to reach the project root
project_root = os.path.abspath(os.path.join(os.getcwd(), "../.."))

if project_root not in sys.path:
    sys.path.append(project_root)

# Databricks notebook source
from pyspark.sql.functions import current_timestamp
from datetime import date, datetime, timezone
from dateutil.relativedelta import relativedelta
from modules.utils.date_utils import get_target_yyyymm
from modules.transformations.metadata import add_processed_timestamp

# COMMAND ----------

formatted_date = get_target_yyyymm(9)

# Define the local directory for this date's data
df = spark.read.format("parquet").load(f"/Volumes/nyctaxi/00_landing/data_sources/nyctaxi_yellow/{formatted_date}")

# COMMAND ----------

df = add_processed_timestamp(df)

# COMMAND ----------

df.write.mode("append").saveAsTable("nyctaxi.01_bronze.yellow_trips_raw")