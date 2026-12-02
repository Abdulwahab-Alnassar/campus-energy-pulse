"""PySpark and Delta operations for the pipeline's Silver, Gold and feature tables."""

import hashlib
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.request import urlopen
from datetime import datetime, time, timedelta

from delta import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

from energy.generate import RIYADH, utc_text

READING_SCHEMA = (
    "meter_id string, interval_start string, received_at string, available_at string, "
    "kwh double, revision long, event_id string, batch_id string, source_line long"
)
QUARANTINE_SCHEMA = "batch_id string, source_line long, event_id string, reason string"
REGISTRY_SCHEMA = "meter_id string, building_id string, building_type string, high_kwh_threshold double"
SCHEDULE_SCHEMA = "building_id string, weekday int, open_local string, close_local string"
READING_KEY = ("meter_id", "interval_start")
REVISION_KEY = (*READING_KEY, "revision")
DAY_KEY = ("building_id", "local_date")
DELTA_VERSION = "4.0.0"
DELTA_ARTIFACTS = {
    "delta-spark_2.13": "538511702aae0ef6973a6a70af3d4543c9009f8edbed786a00737e2d3cd7f04e",
    "delta-storage": "9bdb9fb450f1e119eba53feb427f331b0d09072d26485b8273883ad72c9a2e1d",
}


def delta_jars():
    supplied = os.environ.get("CAMPUS_ENERGY_DELTA_JARS")
    if supplied:
        return supplied
    cache = Path.home() / ".cache" / "campus-energy-pulse"
    cache.mkdir(parents=True, exist_ok=True)
    files = []
    for artifact, digest in DELTA_ARTIFACTS.items():
        filename = f"{artifact}-{DELTA_VERSION}.jar"
        path = cache / filename
        if not path.exists() or hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            url = f"https://repo.maven.apache.org/maven2/io/delta/{artifact}/{DELTA_VERSION}/{filename}"
            with urlopen(url, timeout=60) as response:
                contents = response.read()
            if hashlib.sha256(contents).hexdigest() != digest:
                raise RuntimeError(f"Delta JAR checksum mismatch: {filename}")
            with NamedTemporaryFile(dir=cache, delete=False) as temporary:
                temporary.write(contents)
            os.replace(temporary.name, path)
        files.append(str(path))
    return ",".join(files)


def spark_session():
    builder = (
        SparkSession.builder.appName("Campus Energy Pulse").master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.jars", delta_jars())
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_delta(spark, path):
    return spark.read.format("delta").load(str(path))


def exists(path):
    return (path / "_delta_log").is_dir()


def upsert(spark, path, incoming, keys, *, update=False, update_condition=None):
    if not exists(path):
        incoming.write.format("delta").mode("errorifexists").save(str(path))
        return
    target = DeltaTable.forPath(spark, str(path))
    match = " AND ".join(f"target.{key} = source.{key}" for key in keys)
    merge = target.alias("target").merge(incoming.alias("source"), match)
    if update:
        merge = merge.whenMatchedUpdateAll(condition=update_condition)
    merge.whenNotMatchedInsertAll().execute()


def reading_frame(spark, rows):
    frame = spark.createDataFrame(rows, READING_SCHEMA)
    for field in ("interval_start", "received_at", "available_at"):
        frame = frame.withColumn(field, F.to_timestamp(field))
    return frame


def previous_revisions(spark, path, keys):
    if not keys or not exists(path):
        return []
    requested = spark.createDataFrame(sorted(keys), "meter_id string, interval_start string")
    requested = requested.withColumn("interval_start", F.to_timestamp("interval_start"))
    prior = read_delta(spark, path).join(F.broadcast(requested), list(READING_KEY), "inner")
    prior = prior.withColumn("interval_start", F.date_format("interval_start", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    return [row.asDict() for row in prior.collect()]


def utc_columns(frame):
    """Format timestamps explicitly before collecting them outside Spark."""
    for field in frame.schema.fields:
        if isinstance(field.dataType, TimestampType):
            frame = frame.withColumn(field.name, F.date_format(field.name, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"))
    return frame


def local_date(column):
    return F.to_date(F.from_utc_timestamp(column, str(RIYADH)))


def daily_grid(spark, registry, start, days):
    dates = spark.createDataFrame([(start + timedelta(days=offset),) for offset in range(days)], "local_date date")
    return registry.select("building_id", "building_type").distinct().crossJoin(dates)


def daily_report(current, registry, grid):
    valid = current.join(registry, "meter_id").withColumn("local_date", local_date("interval_start"))
    scoped = valid.join(F.broadcast(grid.select(*DAY_KEY)), list(DAY_KEY), "inner")
    totals = scoped.groupBy(*DAY_KEY).agg(
        F.round(F.sum("kwh"), 6).alias("total_kwh"),
        F.count("*").alias("accepted_intervals"),
        F.sum(F.when(F.col("kwh") > F.col("high_kwh_threshold"), 1).otherwise(0)).alias("spike_intervals"),
    )
    daily = grid.join(totals, list(DAY_KEY), "left").fillna(0, ["accepted_intervals", "spike_intervals"])
    return (
        daily.withColumn("expected_intervals", F.lit(96))
        .withColumn("coverage_pct", F.round(F.col("accepted_intervals") * 100 / F.col("expected_intervals"), 4))
        .withColumn("is_partial", F.col("accepted_intervals") < F.col("expected_intervals"))
        .withColumn(
            "coverage_status",
            F.when(F.col("accepted_intervals") == 0, "no_readings")
            .when(F.col("is_partial"), "partial")
            .otherwise("complete"),
        )
    )


def prediction_grid(spark, start, days):
    midnight = datetime.combine(start, time.min, RIYADH)
    times = [(utc_text(midnight + timedelta(hours=hour)),) for hour in range(24 * days)]
    return spark.createDataFrame(times, "prediction_at string").withColumn("prediction_at", F.to_timestamp("prediction_at"))


def energy_features(history, registry, schedule, predictions):
    anchors = registry.select("meter_id", "building_id").crossJoin(predictions)
    eligible = anchors.alias("p").join(
        history.alias("h"),
        (F.col("p.meter_id") == F.col("h.meter_id"))
        & (F.col("h.interval_start") + F.expr("INTERVAL 15 MINUTES") <= F.col("p.prediction_at"))
        & (F.col("h.available_at") <= F.col("p.prediction_at")),
        "left",
    ).select("p.*", "h.interval_start", "h.kwh", "h.revision")
    order = Window.partitionBy("meter_id", "prediction_at", "interval_start").orderBy(F.desc("revision"))
    known = eligible.withColumn("rank", F.row_number().over(order)).where("rank = 1")
    recent = F.col("interval_start") >= F.col("prediction_at") - F.expr("INTERVAL 1 HOUR")
    rollup = known.groupBy("meter_id", "building_id", "prediction_at").agg(
        F.max_by("kwh", "interval_start").alias("last_known_kwh"),
        F.max("interval_start").alias("last_known_interval_start"),
        F.round(F.avg(F.when(recent, F.col("kwh"))), 6).alias("four_interval_avg_kwh"),
        F.count(F.when(recent, F.col("kwh"))).alias("four_interval_readings"),
    )
    local = F.from_utc_timestamp("prediction_at", str(RIYADH))
    rollup = rollup.withColumn("weekday", F.pmod(F.dayofweek(local) + 5, F.lit(7)))
    clock = F.date_format(local, "HH:mm")
    return (
        rollup.join(schedule, ["building_id", "weekday"], "left")
        .withColumn("is_operating_hours", F.coalesce((clock >= F.col("open_local")) & (clock < F.col("close_local")), F.lit(False)))
        .drop("weekday", "open_local", "close_local")
    )
