"""Partie 2 : producteur Kafka configurable (NON EXÉCUTÉ ici : pas de broker disponible).
Usage : python producer_kafka.py --n 100000 --rate 5000 --zones 10 --anom 0.01 --key zone|sensor_id|event_id
Prérequis : pip install kafka-python ; broker sur localhost:9092 (docker compose up -d).
"""
import argparse, json, time
from kafka import KafkaProducer
from generator import generate, write_jsonl  # même générateur que les autres parties

ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=100_000)
ap.add_argument("--rate", type=int, default=5000, help="événements/s (0 = sans limite)")
ap.add_argument("--zones", type=int, default=10)
ap.add_argument("--anom", type=float, default=0.01)
ap.add_argument("--seed", type=int, default=42)
ap.add_argument("--key", default="sensor_id", choices=["zone", "sensor_id", "event_id"])
ap.add_argument("--topic", default="smartcity.sensors")
ap.add_argument("--bootstrap", default="localhost:9092")
a = ap.parse_args()

df = generate(a.n, a.seed, a.zones, rate_anom=a.anom)
cols = ["event_id", "sensor_id", "zone", "event_time", "temperature", "humidity",
        "traffic_density", "pollution_index", "energy_consumption"]
records = json.loads(df[cols].to_json(orient="records"))  # NaN -> null

prod = KafkaProducer(bootstrap_servers=a.bootstrap, acks="all", enable_idempotence=True,
                     linger_ms=20, batch_size=64 * 1024, compression_type="gzip",
                     key_serializer=str.encode, value_serializer=lambda v: json.dumps(v).encode())
t0, sent = time.perf_counter(), 0
for r in records:
    prod.send(a.topic, key=r[a.key], value=r)
    sent += 1
    if a.rate and sent % a.rate == 0:  # régulation du débit : 1 seconde par tranche de `rate`
        wait = sent / a.rate - (time.perf_counter() - t0)
        if wait > 0: time.sleep(wait)
prod.flush()
dt = time.perf_counter() - t0
print(f"publiés={sent}  durée={dt:.2f}s  débit={sent/dt:.0f} evt/s")
