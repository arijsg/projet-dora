"""Job 1 : raw + reference -> processed/events + audit."""
import argparse
import sys
from datetime import date, datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dora.audit import count_codes, daily_controls, write_summary
from dora.io import read_raw_logs, read_references, write_audit, write_events
from dora.quality import flag_rejections, split_logs
from dora.transforms import cast_logs, enrich_logs


def iso_date(value):
    return date.fromisoformat(value).isoformat()


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-path", required=True, help="ex. /user/hadoop/datalake")
    parser.add_argument("--start-date", type=iso_date, help="AAAA-MM-JJ, inclus")
    parser.add_argument("--end-date", type=iso_date, help="AAAA-MM-JJ, inclus")
    parser.add_argument("--max-reject-rate", type=float, default=0.05,
                        help="au-delà, processed n'est pas mis à jour (défaut 0.05)")
    parser.add_argument("--min-daily-events", type=int, default=10000)
    return parser.parse_args()


def run(spark, args, summary):
    base = args.base_path.rstrip("/")
    events_path = f"{base}/processed/events"

    refs = read_references(spark, base)
    raw = read_raw_logs(spark, base, args.start_date, args.end_date)
    # Réutilisé par les contrôles, les rejets et l'écriture : calculé une seule fois.
    flagged = flag_rejections(raw, refs["applications"]).persist(StorageLevel.MEMORY_AND_DISK)

    controls = daily_controls(flagged, args.min_daily_events).cache()
    days = controls.collect()
    if not days:
        raise ValueError("Aucun log trouvé pour la période demandée")
    raw_count = sum(d["raw_count"] for d in days)
    valid_count = sum(d["valid_count"] for d in days)
    rejected_count = sum(d["rejected_count"] for d in days)

    valid, rejected = split_logs(flagged)
    summary.update({
        "first_day": str(days[0]["partition_date"]),
        "last_day": str(days[-1]["partition_date"]),
        "day_count": len(days),
        "raw_count": raw_count,
        "valid_count": valid_count,
        "rejected_count": rejected_count,
        "reject_rate": round(rejected_count / raw_count, 6),
        "low_volume_days": [str(d["partition_date"]) for d in days if not d["volume_ok"]],
        "rejections_by_reason": count_codes(rejected, "rejection_reasons"),
    })
    # L'audit est écrit avant la décision : un échec reste explicable.
    write_audit(controls, f"{base}/audit/daily_controls", args.run_id)
    write_audit(rejected, f"{base}/audit/rejected_logs", args.run_id)

    if rejected_count / raw_count > args.max_reject_rate:
        raise ValueError(
            f"Taux de rejet {rejected_count / raw_count:.2%} supérieur au seuil "
            f"{args.max_reject_rate:.2%} : processed n'a pas été modifié"
        )

    events = (
        enrich_logs(cast_logs(valid), refs)
        .withColumn("run_id", F.lit(args.run_id))
    )
    write_events(events, events_path)

    # Relecture : ce qui est sur HDFS doit correspondre à ce qui a été validé.
    written = spark.read.parquet(events_path).filter(F.col("run_id") == args.run_id)
    summary["written_count"] = written.count()
    summary["warnings_by_type"] = count_codes(written, "quality_warnings")
    summary["events_path"] = events_path
    if summary["written_count"] != valid_count:
        raise ValueError(f"{summary['written_count']} lignes écrites pour {valid_count} valides")


def main():
    args = parse_args()
    started = datetime.now(timezone.utc)
    args.run_id = started.strftime("%Y%m%dT%H%M%SZ")
    spark = (
        SparkSession.builder.appName("dora-build-events")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    summary = {
        "run_id": args.run_id,
        "job": "build_events",
        "spark_application_id": spark.sparkContext.applicationId,
        "parameters": {k: v for k, v in vars(args).items() if k != "run_id"},
        "status": "SUCCESS",
        "error": None,
        "started_at": started.isoformat(timespec="seconds"),
    }
    try:
        run(spark, args, summary)
    except Exception as error:
        summary["status"] = "FAILED"
        summary["error"] = str(error)[:1000]
    finished = datetime.now(timezone.utc)
    summary["duration_seconds"] = round((finished - started).total_seconds(), 1)
    write_summary(spark, summary, args.base_path.rstrip("/"))

    print("\n===== RÉSUMÉ D'EXÉCUTION =====")
    for key, value in summary.items():
        print(f"{key:<22}: {value}")
    spark.stop()
    return 0 if summary["status"] == "SUCCESS" else 1


if __name__ == "__main__":
    sys.exit(main())
