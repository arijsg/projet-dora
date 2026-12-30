"""Lectures et écritures dans le Data Lake."""
from pyspark.sql import functions as F

from dora.schemas import (
    CORRUPT_COLUMN, RAW_LOG_SCHEMA, REFERENCE_KEYS, REFERENCE_SCHEMAS,
)


def read_raw_logs(spark, base_path, start_date=None, end_date=None):
    """Lit raw/application_logs, en ne parcourant que les jours demandés."""
    logs = (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
        .schema(RAW_LOG_SCHEMA)
        .csv(f"{base_path}/raw/application_logs")
    )
    # Le filtre ne porte que sur year/month/day : Spark élimine donc les
    # dossiers hors période sans ouvrir leurs fichiers (partition pruning).
    partition_date = F.make_date("year", "month", "day")
    if start_date:
        logs = logs.filter(partition_date >= F.lit(start_date).cast("date"))
    if end_date:
        logs = logs.filter(partition_date <= F.lit(end_date).cast("date"))
    return (
        logs
        .withColumn("partition_date", partition_date)
        .withColumn("source_file", F.input_file_name())
        .drop("year", "month", "day")
    )


def read_references(spark, base_path):
    """Lit les référentiels ; échoue si l'un est vide ou a une clé dupliquée."""
    references = {}
    for name, schema in REFERENCE_SCHEMAS.items():
        df = (
            spark.read
            .option("header", True)
            .option("mode", "FAILFAST")
            .schema(schema)
            .csv(f"{base_path}/reference/{name}")
            .cache()
        )
        total = df.count()
        distinct = df.select(*REFERENCE_KEYS[name]).distinct().count()
        if total == 0:
            raise ValueError(f"Référentiel vide : {name}")
        if total != distinct:
            raise ValueError(f"Clé dupliquée dans le référentiel : {name}")
        references[name] = df
    return references


def write_events(events, path):
    """Écrit les logs enrichis : Parquet, un dossier et un fichier par jour.

    En mode dynamique (réglé dans le job), overwrite ne remplace que les jours
    présents dans `events` : relancer une période ne touche pas aux autres.
    """
    (
        events
        .repartition("event_date")
        .sortWithinPartitions("event_date", "app_id", "event_ts")
        .write.mode("overwrite")
        .partitionBy("event_date")
        .parquet(path)
    )


def write_audit(df, path, run_id):
    """Écrit un jeu d'audit dans le dossier propre à l'exécution."""
    df.coalesce(1).write.mode("overwrite").parquet(f"{path}/run_id={run_id}")
