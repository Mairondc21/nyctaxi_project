# Databricks notebook source
from datetime import datetime
from pyspark.sql.functions import current_timestamp, lit, col
from delta.tables import DeltaTable
from pyspark.sql.types import TimestampType, IntegerType

# COMMAND ----------

df = spark.read.format("csv").option("header", True).load("/Volumes/nyctaxi/00_landing/data_sources/lookup/taxi_zone_lookup.csv")

# COMMAND ----------

end_timestamp = datetime.now()

dt = DeltaTable.forName(spark, "nyctaxi.02_silver.taxi_zone_lookup")

# COMMAND ----------

dt.alias("t")\
    .merge(
        df.alias("s"),
        "t.location_id = s.LocationID AND t.end_date IS NULL AND (t.borough != s.Borough OR t.zone != s.Zone OR t.service_zone != s.service_zone)"
    )\
    .whenMatchedUpdate(
        set= { "t.end_date": lit(end_timestamp).cast(TimestampType()) }
    ).execute()

# COMMAND ----------

insert_id_list = [row.location_id for row in dt.toDF().filter(f"end_date = '{end_timestamp}'").select("location_id").collect()]

if len(insert_id_list) == 0:
    print("any updates here")
else:
    dt.alias("t")\
        .merge(
            df.alias("s"),
            f"s.location_id not in {', '.join(map(str,insert_id_list))}"
        ).\
        whenMatchedUpdate(
            values = { "t.location_id": "s.location_id",
                    "t.borough": "s.borough",
                    "t.zone": "s.zone",
                    "t.service_zone": "s.service_zone",
                    "t.effective_date": current_timestamp(),
                    "t.end_date": lit(None).cast(TimestampType()) }
        ).\
        execute()

# COMMAND ----------

dt.alias("t").\
    merge(
        source    = df.alias("s"),
        condition = "t.location_id = s.LocationID"
    ).\
    whenNotMatchedInsert(
        values = { "t.location_id": "s.LocationID",
                "t.borough": "s.Borough",
                "t.zone": "s.Zone",
                "t.service_zone": "s.service_zone",
                "t.effective_date": current_timestamp(),
                "t.end_date": lit(None).cast(TimestampType()) }
    ).\
    execute()

# COMMAND ----------

df = df.select(
    col("LocationID").cast(IntegerType()).alias("location_id"),
    col("Borough").alias("borough"),
    col("Zone").alias("zone"),
    col("service_zone"),
    current_timestamp().alias("effective_date"),
    lit(None).cast(TimestampType()).alias("end_date")
    )


# COMMAND ----------

df.write.mode("overwrite").saveAsTable("nyctaxi.02_silver.taxi_zone_lookup")