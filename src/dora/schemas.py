"""Schémas explicites : logs bruts et référentiels."""
from pyspark.sql.types import (
    DecimalType, DoubleType, IntegerType, LongType, StringType,
    StructField, StructType, TimestampType,
)

CORRUPT_COLUMN = "_corrupt_record"

# Ordre identique à l'en-tête des CSV.
LOG_COLUMNS = [
    "event_id", "event_ts", "event_date", "event_hour", "app_id", "team_id",
    "service_name", "environment", "region", "endpoint", "event_type", "severity",
    "status_code", "response_time_ms", "bytes_in", "bytes_out", "request_id",
    "trace_id", "session_id", "user_type", "channel", "dependency",
    "deployment_id", "build_version", "host", "pod_name", "retry_count",
    "error_code", "is_sla_breach", "message",
]

# Les logs sont lus en texte puis convertis dans transforms.py : une valeur
# illisible reste ainsi visible dans les rejets au lieu de devenir NULL.
RAW_LOG_SCHEMA = StructType(
    [StructField(name, StringType()) for name in LOG_COLUMNS]
    + [StructField(CORRUPT_COLUMN, StringType())]
    # Colonnes de partition, déduites des dossiers year=/month=/day=
    + [StructField(name, IntegerType()) for name in ("year", "month", "day")]
)


def _schema(**columns):
    return StructType([StructField(name, dtype) for name, dtype in columns.items()])


REFERENCE_SCHEMAS = {
    "applications": _schema(
        app_id=StringType(), app_name=StringType(), team_id=StringType(),
        criticality=StringType(), runtime=StringType(), tier=StringType(),
        primary_region=StringType(),
    ),
    "teams": _schema(
        team_id=StringType(), team_name=StringType(), domain=StringType(),
        location=StringType(),
    ),
    "team_budgets": _schema(
        team_id=StringType(), budget_year=IntegerType(), currency=StringType(),
        annual_budget=LongType(), cloud_budget=LongType(), run_budget=LongType(),
        compliance_budget=LongType(), run_budget_ratio=DecimalType(6, 4),
        budget_domain=StringType(),
    ),
    "services": _schema(
        service_name=StringType(), app_id=StringType(), endpoint=StringType(),
        audience=StringType(), criticality=StringType(),
    ),
    "sla_contracts": _schema(
        app_id=StringType(), sla_ms=IntegerType(), availability_target=DoubleType(),
        rto_minutes=IntegerType(), rpo_minutes=IntegerType(),
    ),
    "deployments": _schema(
        deployment_id=StringType(), app_id=StringType(), build_version=StringType(),
        deployed_at=TimestampType(), strategy=StringType(),
    ),
}

# Clé unique de chaque référentiel : un doublon multiplierait les logs à la jointure.
REFERENCE_KEYS = {
    "applications": ["app_id"],
    "teams": ["team_id"],
    "team_budgets": ["team_id", "budget_year"],
    "services": ["service_name"],
    "sla_contracts": ["app_id"],
    "deployments": ["deployment_id"],
}
