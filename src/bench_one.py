"""Un essai de benchmark : bench_one.py <fichier> <coeurs> <shuffle_partitions> <strategie> -> JSON sur stdout.
strategie : default (partitions de lecture) | by_event_id (repartition(N,'event_id') avant dedup)
Pipeline mesuré : lecture JSON + typage + validation + dedup + agrégats par zone + écriture Parquet silver."""
import sys, time, json, shutil, tempfile
from pyspark.sql import functions as F
from common import SCHEMA, get_spark, validate

path, cores, shuf, strat = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
spark = get_spark("bench", cores, shuf)
spark.sparkContext.setLogLevel("ERROR")
spark.range(1000).count()  # amorçage JVM/exécuteurs, hors mesure
out = tempfile.mkdtemp(prefix="bench_")
t0 = time.perf_counter()
raw = spark.read.schema(SCHEMA).json(path)
in_parts = raw.rdd.getNumPartitions()
ok, bad = validate(raw)
if strat == "by_event_id":
    ok = ok.repartition(shuf, "event_id")
silver = ok.dropDuplicatesWithinWatermark if False else ok.dropDuplicates(["event_id"])
silver.write.mode("overwrite").parquet(f"{out}/silver")
s = spark.read.parquet(f"{out}/silver")
agg = s.groupBy("zone").agg(F.avg("temperature"), F.max("traffic_density"), F.avg("pollution_index"), F.count("*").alias("n")).collect()
dt = time.perf_counter() - t0
n_silver = sum(r["n"] for r in agg)
print("RESULT " + json.dumps({"file": path, "cores": cores, "shuffle_partitions": shuf, "strategy": strat,
                              "input_partitions": in_parts, "silver_rows": n_silver, "seconds": round(dt, 2)}))
shutil.rmtree(out, ignore_errors=True)
spark.stop()
