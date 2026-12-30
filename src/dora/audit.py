"""Contrôles par jour et résumé d'exécution."""
import json

from pyspark.sql import functions as F


def daily_controls(flagged, min_daily_events):
    """Volumes lus, valides et rejetés pour chaque jour."""
    is_valid = F.size("rejection_reasons") == 0
    return (
        flagged.groupBy("partition_date")
        .agg(
            F.count("*").alias("raw_count"),
            F.sum(is_valid.cast("long")).alias("valid_count"),
            F.sum((~is_valid).cast("long")).alias("rejected_count"),
            F.countDistinct("app_id").alias("app_count"),
            F.countDistinct("source_file").alias("file_count"),
        )
        .withColumn("reject_rate", F.col("rejected_count") / F.col("raw_count"))
        .withColumn("volume_ok", F.col("raw_count") >= min_daily_events)
        .orderBy("partition_date")
    )


def count_codes(df, column):
    """Compte les lignes par code. Une ligne peut porter plusieurs codes."""
    rows = df.select(F.explode(column).alias("code")).groupBy("code").count().collect()
    return {r["code"]: r["count"] for r in sorted(rows, key=lambda r: (-r["count"], r["code"]))}


def write_summary(spark, summary, base_path):
    """Écrit le résumé JSON (une ligne) dans audit/runs/run_id=.../."""
    line = json.dumps(summary, ensure_ascii=False)
    (
        spark.createDataFrame([(line,)], ["value"]).coalesce(1)
        .write.mode("overwrite").text(f"{base_path}/audit/runs/run_id={summary['run_id']}")
    )
