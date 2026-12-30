"""Typage des logs valides et enrichissement avec les référentiels."""
from pyspark.sql import functions as F

from dora.quality import INTEGER_COLUMNS, TS_FORMAT, add_warnings


def cast_logs(valid_logs):
    """Convertit les colonnes texte ; quality.py a déjà garanti leur validité."""
    typed = (
        valid_logs
        .withColumn("event_ts", F.to_timestamp("event_ts", TS_FORMAT))
        .withColumn("event_date", F.to_date("event_date"))
        .withColumn("event_hour", F.col("event_hour").cast("int"))
        .withColumn("status_code", F.col("status_code").cast("int"))
        .withColumn("is_sla_breach", F.col("is_sla_breach").cast("boolean"))
    )
    for name in INTEGER_COLUMNS:
        typed = typed.withColumn(name, F.col(name).cast("int"))
    return typed


def enrich_logs(logs, refs):
    """Joint les référentiels et ajoute les colonnes dérivées.

    Jointures left : un log n'est jamais perdu à cause d'un référentiel incomplet.
    Broadcast : 48 lignes au maximum par référentiel, donc pas de shuffle des logs.
    team_budgets n'est pas joint ici : un budget est annuel et par équipe, le
    répéter sur chaque log fausserait toute somme.
    """
    apps = refs["applications"].select(
        "app_id", "app_name", F.col("team_id").alias("ref_team_id"),
        F.col("criticality").alias("app_criticality"), "runtime", "tier", "primary_region",
    )
    teams = refs["teams"].select(
        "team_id", "team_name", F.col("domain").alias("team_domain"),
        F.col("location").alias("team_location"),
    )
    services = refs["services"].select(
        "service_name", F.col("app_id").alias("ref_service_app_id"),
        F.col("endpoint").alias("ref_endpoint"), F.col("audience").alias("service_audience"),
    )
    deployments = refs["deployments"].select(
        "deployment_id", F.col("app_id").alias("ref_deployment_app_id"),
        F.col("build_version").alias("ref_build_version"), "deployed_at",
        F.col("strategy").alias("deployment_strategy"),
    )
    joined = (
        logs
        .join(F.broadcast(apps), "app_id", "left")
        .join(F.broadcast(teams), "team_id", "left")
        .join(F.broadcast(services), "service_name", "left")
        .join(F.broadcast(refs["sla_contracts"]), "app_id", "left")
        .join(F.broadcast(deployments), "deployment_id", "left")
    )
    derived = (
        joined
        .withColumn("is_error", F.col("severity") == "ERROR")
        .withColumn("is_warning", F.col("severity") == "WARN")
        # Dépassement recalculé avec le contrat, à comparer au drapeau source.
        .withColumn("sla_breached", F.col("response_time_ms") > F.col("sla_ms"))
        .withColumn("sla_overrun_ms", F.greatest(
            F.col("response_time_ms") - F.col("sla_ms"), F.lit(0)))
        .withColumn("is_primary_region", F.col("region") == F.col("primary_region"))
    )
    checked = add_warnings(derived)
    return checked.drop(*[c for c in checked.columns if c.startswith("ref_")], "partition_date")
