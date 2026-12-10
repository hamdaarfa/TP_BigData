from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType, LongType)

SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("sensor_id", StringType()),
    StructField("zone", StringType()), StructField("event_time", StringType()),
    StructField("temperature", DoubleType()), StructField("humidity", DoubleType()),
    StructField("traffic_density", LongType()), StructField("pollution_index", DoubleType()),
    StructField("energy_consumption", DoubleType())])

DOMAIN = {"temperature": (-20, 60), "humidity": (0, 100), "traffic_density": (0, 500),
          "pollution_index": (0, 500), "energy_consumption": (0, 2000)}
METRICS = list(DOMAIN)


def get_spark(name, cores=2, shuffle_partitions=200, mem="3g"):
    return (SparkSession.builder.master(f"local[{cores}]").appName(name)
            .config("spark.driver.memory", mem)
            .config("spark.sql.shuffle.partitions", shuffle_partitions)
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def validate(df):
    """Retourne (silver_valide, rejets_avec_raison). Aucun enregistrement n'est perdu."""
    d = df.withColumn("event_ts", F.to_timestamp("event_time"))
    cond_id = (F.col("event_id").isNull() | F.col("sensor_id").isNull() |
               F.col("zone").isNull() | F.col("event_ts").isNull())
    cond_ood = F.lit(False)
    for k, (lo, hi) in DOMAIN.items():
        cond_ood = cond_ood | (F.col(k).isNotNull() & ((F.col(k) < lo) | (F.col(k) > hi)))
    d = d.withColumn("reject_reason",
                     F.when(cond_id, "IDENTIFIANT_OU_DATE_INVALIDE")
                      .when(cond_ood, "HORS_DOMAINE"))
    ok = d.filter("reject_reason IS NULL").drop("reject_reason")
    bad = d.filter("reject_reason IS NOT NULL")
    return ok, bad
