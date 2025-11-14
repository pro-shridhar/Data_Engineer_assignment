from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    unix_timestamp,
    sum as _sum,
    date_format,
    when
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
)
import json
import os
from great_expectations.core.batch import Batch
from great_expectations.validator.validator import Validator
from great_expectations.execution_engine.sparkdf_execution_engine import SparkDFExecutionEngine
import great_expectations as gx

# Create a SparkSession
spark = SparkSession.builder.appName("BikeRideDuration").getOrCreate()

# Define the schema based on the provided CSV structure
schema = StructType([
    StructField("ride_id", StringType(), True),
    StructField("rideable_type", StringType(), True),
    StructField("started_at", StringType(), True),
    StructField("ended_at", StringType(), True),
    StructField("start_station_name", StringType(), True),
    StructField("start_station_id", StringType(), True),
    StructField("end_station_name", StringType(), True),
    StructField("end_station_id", StringType(), True),
    StructField("start_lat", DoubleType(), True),
    StructField("start_lng", DoubleType(), True),
    StructField("end_lat", DoubleType(), True),
    StructField("end_lng", DoubleType(), True),
    StructField("member_casual", StringType(), True),
])

input_csv_path = "data/202306-divvy-tripdata.csv"

df = spark.read.csv(
    input_csv_path,
    header=True,
    schema=schema,
    mode="DROPMALFORMED"
)

df = df.withColumn(
    "started_at", to_timestamp(col("started_at"), "yyyy-MM-dd HH:mm:ss")
).withColumn(
    "ended_at", to_timestamp(col("ended_at"), "yyyy-MM-dd HH:mm:ss")
)

df = df.withColumn(
    "duration_seconds",
    unix_timestamp(col("ended_at")) - unix_timestamp(col("started_at"))
)

df = df.withColumn(
    "date", date_format(col("started_at"), "yyyy-MM-dd")
)

daily_durations = df.groupBy("date").agg(
    _sum("duration_seconds").alias("total_duration_seconds")
)

output_parquet_path = "results/output_file.parquet"

daily_durations.show()

max_duration = 24*60**2

update_df = daily_durations.withColumn('bound_duration_seconds', 
                                       when(col("total_duration_seconds") > max_duration, max_duration).otherwise(col('total_duration_seconds')))

update_df.show()
update_df.write.mode("overwrite").parquet(output_parquet_path)

context = gx.get_context(mode="ephemeral")
execution_engine = SparkDFExecutionEngine(spark)
batch = Batch(data=update_df)
validator = Validator(execution_engine=execution_engine, batches=[batch])

validator.expect_column_values_to_not_be_null("date")
validator.expect_column_values_to_be_between(
    "total_duration_seconds",
    min_value=0,
    max_value=24*60*60
)

os.makedirs("expectations", exist_ok=True)

result = validator.validate()

result_dict = result.to_json_dict() 

# Now you can use standard Python to save this dictionary anywhere you want
with open("expectations/daily_duration_suite.json", "w") as f:
    json.dump(result_dict, f, indent=2)
print(result)
