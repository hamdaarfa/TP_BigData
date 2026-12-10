"""Partie 3 + 6 : traitement batch Spark, couches Bronze/Silver/Gold, DataFrame vs SQL."""
import sys, time, json, io, contextlib
from pyspark.sql import functions as F
from common import SCHEMA, get_spark, validate

src, out = sys.argv[1], sys.argv[2]
spark = get_spark("batch", cores=2)
spark.sparkContext.setLogLevel("ERROR")
res = {}

# ---- BRONZE : brut + métadonnées d'ingestion
raw = spark.read.schema(SCHEMA).json(src)
bronze = (raw.withColumn("ingest_ts", F.current_timestamp())
             .withColumn("source_file", F.input_file_name()))
bronze.write.mode("overwrite").parquet(f"{out}/bronze")
bronze = spark.read.parquet(f"{out}/bronze")
res["bronze_rows"] = bronze.count()

# ---- SILVER : typé, validé, dédupliqué ; rejets conservés (quarantaine)
ok, bad = validate(bronze)
bad.write.mode("overwrite").parquet(f"{out}/quarantine")
res["rejected_rows"] = bad.count()
res["reject_reasons"] = {r["reject_reason"]: r["count"] for r in bad.groupBy("reject_reason").count().collect()}
n_ok = ok.count()
silver = ok.dropDuplicates(["event_id"]).withColumn("has_missing", F.greatest(
    *[F.col(c).isNull() for c in ["temperature", "humidity", "traffic_density",
                                  "pollution_index", "energy_consumption"]]))
silver = silver.withColumn("event_date", F.to_date("event_ts"))
silver.write.mode("overwrite").partitionBy("event_date").parquet(f"{out}/silver")
silver = spark.read.parquet(f"{out}/silver")
res["valid_rows_before_dedup"] = n_ok
res["silver_rows"] = silver.count()
res["duplicates_removed"] = n_ok - res["silver_rows"]
res["silver_rows_with_missing"] = silver.filter("has_missing").count()

# ---- GOLD : agrégats par zone, DataFrame API puis Spark SQL
def df_api(s):
    return s.groupBy("zone").agg(F.round(F.avg("temperature"), 3).alias("avg_temp"),
                                 F.max("traffic_density").alias("max_traffic"),
                                 F.round(F.avg("pollution_index"), 3).alias("avg_pollution"),
                                 F.count("*").alias("nb_events"))
silver.createOrReplaceTempView("silver")
SQL = """SELECT zone, ROUND(AVG(temperature),3) AS avg_temp, MAX(traffic_density) AS max_traffic,
         ROUND(AVG(pollution_index),3) AS avg_pollution, COUNT(*) AS nb_events
         FROM silver GROUP BY zone"""
def timeit(fn, n=5):
    ts = []
    for _ in range(n):
        t = time.perf_counter(); r = fn(); ts.append(time.perf_counter() - t)
    return sorted(ts)[len(ts)//2], ts, r
t_df, ts_df, r_df = timeit(lambda: df_api(silver).orderBy("zone").collect())
t_sql, ts_sql, r_sql = timeit(lambda: spark.sql(SQL).orderBy("zone").collect())
res["df_equals_sql"] = [tuple(r) for r in r_df] == [tuple(r) for r in r_sql]
res["time_df_median_s"], res["time_sql_median_s"] = round(t_df, 3), round(t_sql, 3)
res["times_df"], res["times_sql"] = [round(x, 3) for x in ts_df], [round(x, 3) for x in ts_sql]

def plan(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain("formatted")
    return buf.getvalue()
p_df, p_sql = plan(df_api(silver)), plan(spark.sql(SQL))
open(f"{out}/plan_dataframe.txt", "w").write(p_df)
open(f"{out}/plan_sql.txt", "w").write(p_sql)
res["plans_identical_after_normalisation"] = (
    [l.split("#")[0] for l in p_df.splitlines()] == [l.split("#")[0] for l in p_sql.splitlines()])

gold = df_api(silver)
gold.write.mode("overwrite").parquet(f"{out}/gold_zone_stats")
# seuils illustratifs documentés : temp. moyenne > 22.03, pollution moyenne > 80.1 ou trafic max > 178
thr = (df_api(silver).filter((F.col("avg_temp") > 22.03) | (F.col("avg_pollution") > 80.1) |
                             (F.col("max_traffic") > 178)))
thr.write.mode("overwrite").parquet(f"{out}/gold_zones_over_threshold")
res["zones_over_threshold"] = thr.count()
res["gold"] = [r.asDict() for r in gold.orderBy("zone").collect()]

# cache / persist : effet mesuré
def agg_twice(s):
    df_api(s).collect(); df_api(s).collect()
t0 = time.perf_counter(); agg_twice(spark.read.parquet(f"{out}/silver")); res["two_aggs_no_cache_s"] = round(time.perf_counter() - t0, 3)
sc = spark.read.parquet(f"{out}/silver").cache(); sc.count()
t0 = time.perf_counter(); agg_twice(sc); res["two_aggs_with_cache_s"] = round(time.perf_counter() - t0, 3)
sc.unpersist()
res["silver_partitions"] = spark.read.parquet(f"{out}/silver").rdd.getNumPartitions()
json.dump(res, open(f"{out}/batch_results.json", "w"), indent=2, default=str)
print(json.dumps({k: v for k, v in res.items() if k != "gold"}, indent=2, default=str))
for r in res["gold"]: print(r)
spark.stop()
