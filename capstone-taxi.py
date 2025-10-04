from pyspark.sql import SparkSession, functions as F # type: ignore
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType, TimestampType # type: ignore

spark = SparkSession.builder.appName("capstone").getOrCreate()

schema = StructType([
    StructField("tpep_pickup_datetime", StringType(), True),
    StructField("tpep_dropoff_datetime", StringType(), True),
    StructField("passenger_count", StringType(), True),
    StructField("trip_distance", StringType(), True),
    StructField("PULocationID", IntegerType(), True),
    StructField("DOLocationID", IntegerType(), True),
    StructField("payment_type", IntegerType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("extra", DoubleType(), True),
    StructField("mta_tax", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("tolls_amount", DoubleType(), True),
    StructField("total_amount", DoubleType(), True)
])

df = spark.read.option("header", "true").schema(schema).csv("raw_data/trip_data.csv")

df = (df.withColumn("pickup_ts", F.to_timestamp("tpep_pickup_datetime"))
        .withColumn("dropoff_ts", F.to_timestamp("tpep_dropoff_datetime"))
        .filter(F.col("pickup_ts").isNotNull())
        .filter(F.col("trip_distance") > 0)
        .withColumn("year", F.year("pickup_ts"))
        .withColumn("month", F.month("pickup_ts"))
      )

agg = (df.withColumn("pickup_date", F.to_date("pickup_ts"))
        .groupBy("pickup_date", "PULocationID")
        .avg(F.count("*").alias("trips"), F.avg("total_amount").alias("avg_fare"))
       )

agg.write.mode("overwrite").partitionBy("year", "month").parquet("output/taxi_summary")
spark.stop()
