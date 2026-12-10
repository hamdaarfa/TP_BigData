"""Lecture Kafka pour Spark (remplace .json(inp) de streaming.py) - NON EXÉCUTÉ ici.
spark-submit --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 streaming.py
"""
from pyspark.sql import functions as F
from common import SCHEMA

def read_kafka(spark):
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", "smartcity.sensors").option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", 50000).option("failOnDataLoss", "false").load())
    return raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")
