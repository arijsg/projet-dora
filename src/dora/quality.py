"""Contrôles de qualité.

Règle bloquante : la ligne part dans audit/rejected_logs avec ses motifs.
Avertissement   : la ligne est conservée, l'anomalie est notée dans quality_warnings.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from dora.schemas import CORRUPT_COLUMN

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"
REQUIRED = ["event_id", "request_id", "app_id", "team_id", "service_name", "environment"]
SEVERITIES = ["INFO", "WARN", "ERROR"]
INTEGER_COLUMNS = ["response_time_ms", "bytes_in", "bytes_out", "retry_count"]


def _is_blank(name):
    return F.col(name).isNull() | (F.trim(name) == "")


def _not_true(condition):
    """Vrai si la condition est fausse OU inconnue (NULL)."""
    return ~F.coalesce(condition, F.lit(False))


def _is_positive_int(name):
    # La regex évite que cast("int") accepte « 12.5 » en le tronquant à 12.
    return F.col(name).rlike(r"^\d+$") & F.col(name).cast("int").isNotNull()


def _collect(rules):
    """Transforme {code: condition} en tableau des codes déclenchés."""
    return F.array_compact(F.array(*[
        F.when(condition, F.lit(code)) for code, condition in rules.items()
    ]))


def blocking_rules():
    ts = F.to_timestamp("event_ts", TS_FORMAT)
    rules = {"MALFORMED_ROW": F.col(CORRUPT_COLUMN).isNotNull()}
    rules.update({f"MISSING_{c.upper()}": _is_blank(c) for c in REQUIRED})
    rules["INVALID_EVENT_TS"] = ts.isNull()
    # La date doit être la même dans event_ts, event_date et le dossier HDFS.
    rules["DATE_MISMATCH"] = ts.isNotNull() & _not_true(
        (F.to_date(ts) == F.col("partition_date"))
        & (F.col("event_date") == F.col("partition_date").cast("string"))
    )
    rules["HOUR_MISMATCH"] = ts.isNotNull() & _not_true(
        F.hour(ts) == F.col("event_hour").cast("int")
    )
    rules["INVALID_SEVERITY"] = _not_true(F.col("severity").isin(SEVERITIES))
    rules["INVALID_STATUS_CODE"] = _not_true(F.col("status_code").rlike(r"^[1-5]\d{2}$"))
    rules.update({
        f"INVALID_{c.upper()}": _not_true(_is_positive_int(c)) for c in INTEGER_COLUMNS
    })
    rules["INVALID_IS_SLA_BREACH"] = _not_true(
        F.col("is_sla_breach").isin("true", "false")
    )
    return rules


def flag_rejections(raw_logs, applications):
    """Ajoute rejection_reasons (tableau vide = ligne valide)."""
    known_apps = F.broadcast(
        applications.select("app_id", F.lit(True).alias("_known_app"))
    )
    checked = raw_logs.join(known_apps, "app_id", "left")
    rules = blocking_rules()
    rules["UNKNOWN_APP_ID"] = ~_is_blank("app_id") & F.col("_known_app").isNull()
    checked = checked.withColumn("rejection_reasons", _collect(rules))

    # Doublons : on garde une occurrence, de préférence une ligne valide.
    window = Window.partitionBy("event_id").orderBy(
        F.size("rejection_reasons"), "event_ts", "source_file", "request_id"
    )
    is_duplicate = ~_is_blank("event_id") & (F.row_number().over(window) > 1)
    return (
        checked
        .withColumn("_duplicate", is_duplicate)
        .withColumn("rejection_reasons", F.when(
            F.col("_duplicate"),
            F.concat("rejection_reasons", F.array(F.lit("DUPLICATE_EVENT_ID"))),
        ).otherwise(F.col("rejection_reasons")))
        .drop("_known_app", "_duplicate")
    )


def split_logs(flagged):
    """Sépare les lignes (valides, rejetées)."""
    is_valid = F.size("rejection_reasons") == 0
    valid = flagged.filter(is_valid).drop("rejection_reasons", CORRUPT_COLUMN)
    return valid, flagged.filter(~is_valid)


def add_warnings(events):
    """Contrôles de cohérence non bloquants, après jointure aux référentiels."""
    return events.withColumn("quality_warnings", _collect({
        "TEAM_MISMATCH": _not_true(F.col("team_id") == F.col("ref_team_id")),
        "SERVICE_MISMATCH": _not_true(
            (F.col("app_id") == F.col("ref_service_app_id"))
            & (F.col("endpoint") == F.col("ref_endpoint"))
        ),
        "DEPLOYMENT_MISMATCH": _not_true(
            (F.col("app_id") == F.col("ref_deployment_app_id"))
            & (F.col("build_version") == F.col("ref_build_version"))
        ),
        "EVENT_BEFORE_DEPLOYMENT": F.col("event_ts") < F.col("deployed_at"),
        "MISSING_SLA": F.col("sla_ms").isNull(),
        "SLA_FLAG_MISMATCH": F.col("is_sla_breach") != F.col("sla_breached"),
        "ERROR_WITHOUT_CODE": F.col("is_error") & F.col("error_code").isNull(),
    }))
