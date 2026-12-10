"""Compare le résultat streaming à la vérité batch en event time -> quantifie les événements tardifs écartés."""
import sys, json
from pyspark.sql import functions as F
from common import SCHEMA, get_spark, validate
spark = get_spark("an", 2, 8); spark.sparkContext.setLogLevel("ERROR")
out = "../results/stream"
st = spark.read.parquet(f"{out}/tumbling")
ok, _ = validate(spark.read.schema(SCHEMA).json("../data/stream_in"))
truth = ok.dropDuplicates(["event_id"]).groupBy(F.window("event_ts", "5 minutes"), "zone").agg(F.count("*").alias("truth_events"))
j = st.join(truth, ["window", "zone"], "full")
truth_closed = truth.join(st.select("window","zone"), ["window","zone"], "inner")
r = {"windows_streaming": st.count(), "windows_distinct": st.select("window","zone").distinct().count(),
     "events_streaming": st.agg(F.sum("nb_events")).first()[0],
     "events_truth_batch_closed_windows": truth_closed.agg(F.sum("truth_events")).first()[0],
     "events_truth_batch_all": truth.agg(F.sum("truth_events")).first()[0]}
r["late_events_dropped"] = r["events_truth_batch_closed_windows"] - r["events_streaming"]
r["windows_missing_in_stream_(still_open_or_dropped)"] = j.filter("nb_events IS NULL").count()
r["pct_dropped"] = round(100 * r["late_events_dropped"] / r["events_truth_batch_closed_windows"], 3)
al = spark.read.parquet(f"{out}/surge_alerts")
r["surge_alerts"] = [x.asDict() for x in al.select(F.date_format("w_start","yyyy-MM-dd HH:mm:ss").alias("w_start_utc"),"zone","avg_traffic","prev_traffic").collect()]
sl = spark.read.parquet(f"{out}/sliding"); r["sliding_rows"] = sl.count()
print(json.dumps(r, indent=2, default=str)); json.dump(r, open(f"{out}/stream_analysis.json","w"), indent=2, default=str)
