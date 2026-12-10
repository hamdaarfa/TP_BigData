"""Référence séquentielle (pandas, 1 thread) : même logique que le pipeline Spark, sans écriture."""
import sys, time, json
import pandas as pd
path = sys.argv[1]
t0 = time.perf_counter()
df = pd.read_json(path, lines=True, dtype={"traffic_density": "float64"})
ts = pd.to_datetime(df["event_time"], errors="coerce", utc=True)
dom = {"temperature": (-20, 60), "humidity": (0, 100), "traffic_density": (0, 500),
       "pollution_index": (0, 500), "energy_consumption": (0, 2000)}
bad = df[["event_id", "sensor_id", "zone"]].isna().any(axis=1) | ts.isna()
for k, (lo, hi) in dom.items():
    bad |= df[k].notna() & ((df[k] < lo) | (df[k] > hi))
s = df[~bad].drop_duplicates("event_id")
agg = s.groupby("zone").agg(avg_t=("temperature", "mean"), mx=("traffic_density", "max"),
                            avg_p=("pollution_index", "mean"), n=("event_id", "size"))
dt = time.perf_counter() - t0
print("RESULT " + json.dumps({"file": path, "engine": "pandas_1thread", "silver_rows": int(agg.n.sum()), "seconds": round(dt, 2)}))
