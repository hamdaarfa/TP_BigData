"""Partie 4 : Structured Streaming (source fichiers JSON = export du topic Kafka, voir README).

Usage : streaming.py <dossier_entrée> <dossier_sortie> [max_files]
Fenêtres 5 min (tumbling) et 2 min/pas 1 min (sliding), watermark 3 min sur event_time,
mode append, checkpoint persistant. Détection de hausse de trafic dans foreachBatch.
"""
import sys, os, json
from pyspark.sql import functions as F
from common import SCHEMA, get_spark, validate

inp, out = sys.argv[1], sys.argv[2]
spark = get_spark("streaming", cores=2, shuffle_partitions=8)
spark.sparkContext.setLogLevel("ERROR")

stream = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(inp)
ok, bad = validate(stream)
ev = ok.withWatermark("event_ts", "3 minutes").dropDuplicatesWithinWatermark(["event_id"])

tumbling = ev.groupBy(F.window("event_ts", "5 minutes"), "zone").agg(
    F.round(F.avg("temperature"), 3).alias("avg_temp"), F.count("*").alias("nb_events"),
    F.round(F.avg("traffic_density"), 3).alias("avg_traffic"))
sliding = ev.groupBy(F.window("event_ts", "2 minutes", "1 minute"), "zone").agg(
    F.round(F.avg("temperature"), 3).alias("avg_temp"), F.count("*").alias("nb_events"))


def surge_detect(batch_df, batch_id):
    """Compare chaque fenêtre close à la précédente de la même zone (> +50 %)."""
    path = f"{out}/tumbling"
    prev = spark.read.parquet(path) if os.path.exists(path) else None
    flat = batch_df.select(F.col("window.start").alias("w_start"), "zone", "avg_temp", "nb_events", "avg_traffic")
    if prev is not None:
        allw = flat.unionByName(prev.select(F.col("window.start").alias("w_start"), "zone", "avg_temp",
                                            "nb_events", "avg_traffic")).dropDuplicates(["w_start", "zone"])
    else:
        allw = flat
    from pyspark.sql.window import Window
    w = Window.partitionBy("zone").orderBy("w_start")
    alerts = (allw.withColumn("prev_traffic", F.lag("avg_traffic").over(w))
                  .withColumn("prev_start", F.lag("w_start").over(w))
                  .filter("prev_traffic IS NOT NULL AND avg_traffic > 1.5 * prev_traffic "
                          "AND w_start - prev_start = INTERVAL 5 MINUTES")
                  .join(flat.select("w_start", "zone"), ["w_start", "zone"]))
    alerts.write.mode("append").parquet(f"{out}/surge_alerts")
    batch_df.write.mode("append").parquet(path)


q1 = (tumbling.writeStream.outputMode("append").foreachBatch(surge_detect)
      .option("checkpointLocation", f"{out}/ckpt_tumbling").trigger(availableNow=True).start())
q2 = (sliding.writeStream.outputMode("append").format("parquet").option("path", f"{out}/sliding")
      .option("checkpointLocation", f"{out}/ckpt_sliding").trigger(availableNow=True).start())
q1.awaitTermination(); q2.awaitTermination()
print("batchs q1:", [(p["batchId"], p["numInputRows"]) for p in q1.recentProgress])
print("watermark q1:", q1.lastProgress["eventTime"] if q1.lastProgress else None)
spark.stop()
