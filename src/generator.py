"""Générateur d'événements Smart City (graine fixe => reproductible).

Défauts de qualité injectés : valeurs manquantes, doublons, hors domaine,
événements tardifs (via l'ordre d'arrivée), pics brusques (anomalies étiquetées).
Sortie : JSON Lines ordonné par date d'ARRIVÉE (pas par event_time) + fichier de labels.
"""
import argparse, json, os
import numpy as np
import pandas as pd

ZONES = ["TUNIS_CENTRE", "LAC_1", "LAC_2", "ARIANA", "BEN_AROUS", "MANOUBA",
         "CARTHAGE", "LA_MARSA", "BARDO", "RADES", "EL_MENZAH", "MEGRINE"]
# (moyenne, écart-type) de référence par mesure
BASE = {"temperature": (22.0, 3.0), "humidity": (55.0, 10.0), "traffic_density": (60.0, 15.0),
        "pollution_index": (80.0, 20.0), "energy_consumption": (400.0, 60.0)}
DOMAIN = {"temperature": (-20, 60), "humidity": (0, 100), "traffic_density": (0, 500),
          "pollution_index": (0, 500), "energy_consumption": (0, 2000)}
ANOM_METRICS = ["temperature", "pollution_index", "traffic_density", "energy_consumption"]


def generate(n, seed=42, n_zones=10, n_sensors=200, rate_anom=0.01, rate_missing=0.02,
             rate_dup=0.01, rate_ood=0.01, rate_late=0.03, span_hours=24.0, zone_skew=0.0,
             surge=False, t0="2026-12-09T00:00:00Z"):
    rng = np.random.default_rng(seed)
    zones = ZONES[:n_zones]
    sensor_zone = np.array([zones[i % n_zones] for i in range(n_sensors)])
    # répartition géographique : zone_skew=0 => uniforme ; >0 => loi de type Zipf
    w = 1.0 / np.arange(1, n_zones + 1) ** zone_skew
    w /= w.sum()
    zone_idx = rng.choice(n_zones, size=n, p=w)
    sensor_idx = np.empty(n, dtype=int)
    for z in range(n_zones):
        m = zone_idx == z
        cand = np.where(sensor_zone == zones[z])[0]
        sensor_idx[m] = rng.choice(cand, size=m.sum())
    t0 = pd.Timestamp(t0)
    secs = np.sort(rng.uniform(0, span_hours * 3600, n))
    event_time = t0 + pd.to_timedelta(np.floor(secs), unit="s")

    df = pd.DataFrame({"event_id": [f"EVT{i:07d}" for i in range(n)],
                       "sensor_id": [f"SENSOR_{i:03d}" for i in sensor_idx],
                       "zone": np.array(zones)[zone_idx], "event_time": event_time})
    for k, (mu, sd) in BASE.items():
        v = rng.normal(mu, sd, n)
        lo, hi = DOMAIN[k]
        df[k] = np.clip(v, lo + 1, hi - 1)
    df["traffic_density"] = df["traffic_density"].round().astype(int)
    for k in ("temperature", "humidity", "pollution_index", "energy_consumption"):
        df[k] = df[k].round(1)

    label = np.full(n, "", dtype=object)
    if surge:  # hausse brutale du trafic : 10 min dans la zone 0, x2.5
        s0 = t0 + pd.Timedelta(hours=span_hours * 0.5)
        m = (df.zone == zones[0]) & (df.event_time >= s0) & (df.event_time < s0 + pd.Timedelta(minutes=10))
        df.loc[m, "traffic_density"] = (df.loc[m, "traffic_density"] * 2.5).round().astype(int)
    # anomalies statistiques étiquetées (pics de 5 à 8 sigma, restent dans le domaine)
    ia = rng.choice(n, size=int(n * rate_anom), replace=False)
    for i in ia:
        k = ANOM_METRICS[rng.integers(len(ANOM_METRICS))]
        mu, sd = BASE[k]
        val = mu + rng.choice([-1, 1]) * rng.uniform(5, 8) * sd
        lo, hi = DOMAIN[k]
        val = min(max(val, lo + 1), hi - 1)
        df.iat[i, df.columns.get_loc(k)] = int(round(val)) if k == "traffic_density" else round(val, 1)
        label[i] = k
    df["_label"] = label
    # hors domaine
    io = rng.choice(n, size=int(n * rate_ood), replace=False)
    for i in io:
        k = list(BASE)[rng.integers(5)]
        df.iat[i, df.columns.get_loc(k)] = DOMAIN[k][1] * 3 if rng.random() < .5 else -DOMAIN[k][1]
        df.iat[i, df.columns.get_loc("_label")] = ""
    # valeurs manquantes (mesures)  + quelques identifiants manquants
    df = df.astype({k: "float64" for k in BASE})
    im = rng.choice(n, size=int(n * rate_missing), replace=False)
    for i in im:
        k = list(BASE)[rng.integers(5)]
        df.iat[i, df.columns.get_loc(k)] = np.nan
    # ordre d'arrivée : retard normal 0-60 s ; 3 % d'événements TARDIFS de 5 à 20 min
    delay = rng.uniform(0, 60, n)
    late = rng.random(n) < rate_late
    delay[late] = rng.uniform(300, 1200, late.sum())
    df["_arrival"] = df["event_time"] + pd.to_timedelta(delay, unit="s")
    # doublons (même event_id, ré-émis plus tard)
    idup = rng.choice(n, size=int(n * rate_dup), replace=False)
    dups = df.iloc[idup].copy()
    dups["_arrival"] = dups["_arrival"] + pd.to_timedelta(rng.uniform(1, 120, len(dups)), unit="s")
    df = pd.concat([df, dups]).sort_values("_arrival", kind="stable").reset_index(drop=True)
    df["event_time"] = df["event_time"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return df


def write_jsonl(df, path):
    cols = ["event_id", "sensor_id", "zone", "event_time", "temperature", "humidity",
            "traffic_density", "pollution_index", "energy_consumption"]
    out = df[cols].copy()
    out["traffic_density"] = out["traffic_density"].astype("Int64")
    out.to_json(path, orient="records", lines=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=100_000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--zones", type=int, default=10)
    ap.add_argument("--anom", type=float, default=0.01)
    ap.add_argument("--span-hours", type=float, default=24.0)
    ap.add_argument("--zone-skew", type=float, default=0.0)
    ap.add_argument("--surge", action="store_true")
    ap.add_argument("--out", required=True)
    ap.add_argument("--chunks", type=int, default=1, help="découper en N fichiers (simule un flux)")
    a = ap.parse_args()
    df = generate(a.n, a.seed, a.zones, rate_anom=a.anom, span_hours=a.span_hours,
                  zone_skew=a.zone_skew, surge=a.surge)
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    if a.chunks == 1:
        write_jsonl(df, a.out)
    else:
        os.makedirs(a.out, exist_ok=True)
        for i, idx in enumerate(np.array_split(np.arange(len(df)), a.chunks)):
            write_jsonl(df.iloc[idx], f"{a.out}/part-{i:04d}.json")
    lab = df.loc[df["_label"] != "", ["event_id", "_label"]].drop_duplicates("event_id")
    lab.rename(columns={"_label": "anomaly_metric"}).to_csv(
        (a.out if a.chunks == 1 else a.out.rstrip("/")) + ".labels.csv", index=False)
    print(f"{len(df)} lignes écrites (dont doublons), {len(lab)} anomalies étiquetées")
