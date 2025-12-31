from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("Fraud Detection") \
    .master("local[2]") \
    .config("spark.driver.memory", "1g") \
    .config("spark.executor.memory", "1g") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("=" * 70)
print("🏦 DÉTECTION DE FRAUDE - TEMPS RÉEL")
print("=" * 70)

schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("user_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("merchant", StringType()),
    StructField("country", StringType()),
    StructField("city", StringType()),
    StructField("card_type", StringType()),
    StructField("is_fraud", BooleanType()),
    StructField("fraud_type", StringType()),
    StructField("hour", IntegerType()),
    StructField("account_age_days", IntegerType()),
    StructField("distance_from_home_km", IntegerType())
])

print("📡 Lecture depuis Kafka...")

stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "latest") \
    .load() \
    .selectExpr("CAST(value AS STRING) as json") \
    .select(from_json(col("json"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("event_time", to_timestamp("timestamp"))

print("✅ Stream connecté")

detected = stream \
    .withColumn("fraud_score",
        when(col("amount") > 5000, 100).otherwise(0) +
        when(col("country").isin("Russia", "Nigeria", "Unknown"), 80).otherwise(0) +
        when(col("distance_from_home_km") > 5000, 60).otherwise(0)) \
    .withColumn("alert_level",
        when(col("fraud_score") >= 150, "CRITICAL")
        .when(col("fraud_score") >= 100, "HIGH")
        .when(col("fraud_score") >= 50, "MEDIUM")
        .otherwise("LOW")) \
    .withColumn("predicted_fraud", when(col("fraud_score") >= 100, True).otherwise(False))

detected.select("transaction_id", "user_id", "amount", "country", 
                "is_fraud", "fraud_score", "alert_level", "predicted_fraud") \
    .writeStream \
    .format("parquet") \
    .option("path", "hdfs://hadoop-master:9000/fraud/data") \
    .option("checkpointLocation", "hdfs://hadoop-master:9000/fraud/checkpoint") \
    .start()

detected.filter(col("alert_level").isin("CRITICAL", "HIGH")) \
    .writeStream.format("console").outputMode("append").start()

detected.withWatermark("event_time", "2 minutes") \
    .groupBy(window("event_time", "1 minute")) \
    .agg(count("*").alias("total"),
         sum(when(col("is_fraud"), 1).otherwise(0)).alias("actual_frauds"),
         sum(when(col("predicted_fraud"), 1).otherwise(0)).alias("predicted_frauds")) \
    .writeStream.format("console").outputMode("complete").start()

print("✅ Streams démarrés")

spark.streams.awaitAnyTermination()
