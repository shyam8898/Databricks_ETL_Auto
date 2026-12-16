"""Silver streaming: SCD Type 1 — current order state, overwritten in place.

No manual dedup needed — Auto CDC upserts by keys, resolving multiple
changes per key within a microbatch via sequence_by.
"""

from pyspark.sql.functions import to_date,col

TABLE_NAME = "customer_scd4"
SCHEMA = "silver"
TYPE = "streaming"
SCD_TYPE = 4
KEYS = ["customer_id"]
SEQUENCE_BY = "_ingested_at"
AUDIT_COLUMNS = ["_rescued_data", "_metadata"]


def transform(spark):

    customers = spark.readStream.table("etl_demo.bronze.bronze_customer")\
    .withColumn("signup_date", to_date("signup_date", "yyyy-MM-dd"))\
        .withColumn("lifetime_value_inr", col("lifetime_value_inr").cast("double"))\
            .select("customer_id","customer_name","email","phone","city","state",
                    "country","signup_date","customer_segment","status",
                    "lifetime_value_inr","_rescued_data","_metadata","_ingested_at")

    return customers
