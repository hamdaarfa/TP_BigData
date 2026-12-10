"""Partie 5 : score Z par (zone, mesure) + extension Isolation Forest.
Référence : 25 % premiers du temps (aucune donnée évaluée n'est utilisée pour mu/sigma => pas de fuite).
"""
import sys, json
import numpy as np, pandas as pd
from pyspark.sql import functions as F
from common import get_spark, METRICS

silver_path, labels_path, out = sys.argv[1], sys.argv[2], sys.argv[3]
spark = get_spark("anom", 2, 8)
spark.sparkContext.setLogLevel("ERROR")
s = spark.read.parquet(silver_path)
tmin, tmax = s.agg(F.min("event_ts"), F.max("event_ts")).first()
cut = tmin + (tmax - tmin) * 0.25
ref = s.filter(F.col("event_ts") < F.lit(cut))
ev = s.filter(F.col("event_ts") >= F.lit(cut))

# 1. statistiques de référence par zone et par mesure (stat. de la période de référence uniquement)
stats = ref.groupBy("zone").agg(*[x for m in METRICS for x in (F.avg(m).alias(f"{m}_mu"), F.stddev(m).alias(f"{m}_sd"))])
stats.write.mode("overwrite").parquet(f"{out}/ref_stats")
ev = ev.join(F.broadcast(stats), "zone")

# 2. détection |Z| > 3 sur 4 mesures (humidité exclue de l'étiquetage)
MET = ["temperature", "pollution_index", "traffic_density", "energy_consumption"]
parts = []
for m in MET:
    parts.append(ev.filter(F.col(m).isNotNull()).select(
        "event_id", "sensor_id", "zone", "event_ts", F.lit(m).alias("metric"), F.col(m).cast("double").alias("value"),
        ((F.col(m) - F.col(f"{m}_mu")) / F.col(f"{m}_sd")).alias("z")))
z = parts[0]
for p in parts[1:]: z = z.unionByName(p)
alerts = (z.filter(F.abs("z") > 3).withColumn("severity", F.abs("z"))
           .withColumn("rule", F.lit("|Z|>3 (ref. 25% premiers du temps, par zone)")))
alerts.write.mode("overwrite").parquet(f"{out}/anomalies")
al = spark.read.parquet(f"{out}/anomalies")

# 3. classement des capteurs : nombre et gravité cumulée
rank = (al.groupBy("sensor_id", "zone").agg(F.count("*").alias("nb_alerts"), F.round(F.sum("severity"), 2).alias("sum_severity"),
                                            F.round(F.max("severity"), 2).alias("max_severity"))
          .orderBy(F.desc("nb_alerts"), F.desc("sum_severity")))
rank.write.mode("overwrite").parquet(f"{out}/sensor_ranking")
top = rank.limit(10).toPandas()

# 5. évaluation sur étiquettes connues (niveau événement)
lab = pd.read_csv(labels_path)
lab_ids = set(lab.event_id)
evp = ev.select("event_id").toPandas()
evaluated_ids = set(evp.event_id)
truth = lab_ids & evaluated_ids
pred = set(r.event_id for r in al.select("event_id").distinct().collect())
tp = len(truth & pred); fp = len(pred - truth); fn = len(truth - pred)
prec, rec = tp / (tp + fp), tp / (tp + fn)
res = {"ref_cut": str(cut), "ref_rows": ref.count(), "eval_rows": len(evaluated_ids),
       "anomalies_labelled_in_eval": len(truth), "zscore": {"tp": tp, "fp": fp, "fn": fn,
       "precision": round(prec, 4), "recall": round(rec, 4), "f1": round(2*prec*rec/(prec+rec), 4)}}
# faux positifs théoriques : P(|Z|>3) gaussien = 0.27 % par mesure
res["theoretical_fp_rate_per_metric"] = 0.0027
res["top_sensors"] = top.to_dict("records")

# 6. extension : Isolation Forest (non supervisé) sur un échantillon de la période évaluée
from sklearn.ensemble import IsolationForest
from sklearn.metrics import precision_score, recall_score, f1_score
pdf = ev.select("event_id", *MET).dropna().toPandas()
if len(pdf) > 200_000: pdf = pdf.sample(200_000, random_state=42)
y = pdf.event_id.isin(truth).astype(int).values
X = pdf[MET].values
for name, cont in [("contamination=auto", "auto"), ("contamination=taux_connu", float(y.mean()))]:
    f = IsolationForest(n_estimators=100, contamination=cont, random_state=42, n_jobs=2).fit(X)
    yhat = (f.predict(X) == -1).astype(int)
    res.setdefault("isolation_forest", {})[name] = {"sample": len(pdf), "precision": round(precision_score(y, yhat), 4),
        "recall": round(recall_score(y, yhat), 4), "f1": round(f1_score(y, yhat), 4), "flagged": int(yhat.sum())}
# Z-score sur le même échantillon, pour comparaison équitable
zp = set(r.event_id for r in al.select("event_id").distinct().collect())
yz = pdf.event_id.isin(zp).astype(int).values
res["zscore_same_sample"] = {"precision": round(precision_score(y, yz), 4), "recall": round(recall_score(y, yz), 4),
                             "f1": round(f1_score(y, yz), 4), "flagged": int(yz.sum())}
json.dump(res, open(f"{out}/anomaly_results.json", "w"), indent=2, default=str)
print(json.dumps(res, indent=2, default=str)); spark.stop()
