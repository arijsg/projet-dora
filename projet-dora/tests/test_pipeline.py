"""Tests sur un mini Data Lake contenant des lignes volontairement fausses.

Le jeu fourni ne contient aucune ligne invalide : c'est ici que l'on prouve
que chaque règle fonctionne.
"""
import csv
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from dora.io import read_raw_logs, read_references, write_events  # noqa: E402
from dora.quality import flag_rejections, split_logs  # noqa: E402
from dora.schemas import LOG_COLUMNS  # noqa: E402
from dora.transforms import cast_logs, enrich_logs  # noqa: E402

GOOD = dict(
    event_id="ok", event_ts="2026-01-10T08:00:00", event_date="2026-01-10",
    event_hour="08", app_id="payment-api", team_id="team_payments",
    service_name="checkout", environment="prod", region="eu-central-1",
    endpoint="/checkout", event_type="http_request", severity="INFO",
    status_code="200", response_time_ms="100", bytes_in="1", bytes_out="1",
    request_id="r", trace_id="t", session_id="s", user_type="customer",
    channel="web", dependency="none", deployment_id="dep-1", build_version="v1",
    host="h", pod_name="p", retry_count="0", error_code="", is_sla_breach="false",
    message="m",
)

REFERENCES = {
    "applications": "app_id,app_name,team_id,criticality,runtime,tier,primary_region\n"
                    "payment-api,Payment API,team_payments,critical,java,tier_1,eu-central-1\n",
    "teams": "team_id,team_name,domain,location\nteam_payments,Payments,finance,Paris\n",
    "team_budgets": "team_id,budget_year,currency,annual_budget,cloud_budget,run_budget,"
                    "compliance_budget,run_budget_ratio,budget_domain\n"
                    "team_payments,2026,EUR,100,10,20,5,0.2,finance\n",
    "services": "service_name,app_id,endpoint,audience,criticality\n"
                "checkout,payment-api,/checkout,customer,critical\n",
    "sla_contracts": "app_id,sla_ms,availability_target,rto_minutes,rpo_minutes\n"
                     "payment-api,250,99.5,60,15\n",
    "deployments": "deployment_id,app_id,build_version,deployed_at,strategy\n"
                   "dep-1,payment-api,v1,2026-01-05T09:00:00,canary\n",
}

# identifiant de la ligne -> (valeurs modifiées, motif attendu)
BAD = {
    "no-request": ({"request_id": ""}, "MISSING_REQUEST_ID"),
    "bad-ts": ({"event_ts": "hier"}, "INVALID_EVENT_TS"),
    "bad-date": ({"event_ts": "2026-01-11T08:00:00"}, "DATE_MISMATCH"),
    "bad-hour": ({"event_hour": "09"}, "HOUR_MISMATCH"),
    "bad-severity": ({"severity": "FATAL"}, "INVALID_SEVERITY"),
    "bad-status": ({"status_code": "abc"}, "INVALID_STATUS_CODE"),
    "negative-time": ({"response_time_ms": "-5"}, "INVALID_RESPONSE_TIME_MS"),
    "decimal-time": ({"response_time_ms": "12.5"}, "INVALID_RESPONSE_TIME_MS"),
    "no-bytes": ({"bytes_in": ""}, "INVALID_BYTES_IN"),
    "bad-flag": ({"is_sla_breach": "oui"}, "INVALID_IS_SLA_BREACH"),
    "bad-app": ({"app_id": "inconnue"}, "UNKNOWN_APP_ID"),
}


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]").appName("tests-dora")
        .config("spark.ui.enabled", False)
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    yield session
    session.stop()


def write_day(base, day, rows, extra=""):
    folder = base / f"raw/application_logs/year=2026/month=01/day={day}"
    folder.mkdir(parents=True)
    with open(folder / "application_logs.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, LOG_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
        f.write(extra)


@pytest.fixture(scope="session")
def lake(tmp_path_factory):
    base = tmp_path_factory.mktemp("datalake")
    rows = [
        GOOD,
        {**GOOD, "event_id": "slow", "response_time_ms": "400", "is_sla_breach": "true"},
        {**GOOD, "event_id": "lying-flag", "response_time_ms": "400"},
        {**GOOD, "event_id": "no-code", "severity": "ERROR", "status_code": "500"},
        {**GOOD, "event_id": "wrong-team", "team_id": "team_x"},
        # Doublon dont une seule occurrence est valide : c'est elle qu'on garde.
        {**GOOD, "event_id": "dup", "status_code": "abc"},
        {**GOOD, "event_id": "dup"},
        {**GOOD, "event_id": "dup"},
    ] + [{**GOOD, "event_id": key, **changes} for key, (changes, _) in BAD.items()]
    write_day(base, "10", rows, extra="truncated,2026-01-10T08:00:00,2026-01-10\n")
    write_day(base, "02", [{
        **GOOD, "event_id": "early", "event_ts": "2026-01-02T08:00:00",
        "event_date": "2026-01-02",
    }])
    for name, content in REFERENCES.items():
        folder = base / "reference" / name
        folder.mkdir(parents=True)
        (folder / f"{name}.csv").write_text(content)
    return str(base)


@pytest.fixture(scope="session")
def result(spark, lake):
    refs = read_references(spark, lake)
    flagged = flag_rejections(read_raw_logs(spark, lake), refs["applications"]).cache()
    valid, rejected = split_logs(flagged)
    events = enrich_logs(cast_logs(valid), refs)
    return (
        flagged.count(),
        {r["event_id"]: r for r in events.collect()},
        rejected.collect(),
        events,
    )


def test_no_line_is_lost(result):
    total, events, rejected, _ = result
    assert total == 21
    assert len(events) + len(rejected) == total


def test_only_valid_lines_are_kept(result):
    assert set(result[1]) == {
        "ok", "slow", "lying-flag", "no-code", "wrong-team", "dup", "early"}


@pytest.mark.parametrize("event_id", BAD)
def test_blocking_rule(result, event_id):
    reasons = [r["rejection_reasons"] for r in result[2] if r["event_id"] == event_id]
    assert reasons == [[BAD[event_id][1]]]


def test_truncated_line_is_malformed_and_traceable(result):
    row = next(r for r in result[2] if r["event_id"] == "truncated")
    assert "MALFORMED_ROW" in row["rejection_reasons"]
    assert row["_corrupt_record"].startswith("truncated,")
    assert row["source_file"].endswith("application_logs.csv")


def test_duplicates_keep_the_valid_occurrence(result):
    reasons = [r["rejection_reasons"] for r in result[2] if r["event_id"] == "dup"]
    assert sorted(reasons) == [
        ["DUPLICATE_EVENT_ID"], ["INVALID_STATUS_CODE", "DUPLICATE_EVENT_ID"]]


def test_enrichment_and_sla(result):
    ok, slow = result[1]["ok"], result[1]["slow"]
    assert (ok["app_name"], ok["team_name"], ok["sla_ms"]) == ("Payment API", "Payments", 250)
    assert (ok["sla_breached"], ok["sla_overrun_ms"]) == (False, 0)
    assert (slow["sla_breached"], slow["sla_overrun_ms"]) == (True, 150)


def test_warnings_do_not_reject(result):
    events = result[1]
    assert events["ok"]["quality_warnings"] == []
    assert events["lying-flag"]["quality_warnings"] == ["SLA_FLAG_MISMATCH"]
    assert events["no-code"]["quality_warnings"] == ["ERROR_WITHOUT_CODE"]
    assert events["wrong-team"]["quality_warnings"] == ["TEAM_MISMATCH"]
    assert events["early"]["quality_warnings"] == ["EVENT_BEFORE_DEPLOYMENT"]


def test_date_filter(spark, lake):
    logs = read_raw_logs(spark, lake, "2026-01-01", "2026-01-05")
    assert [r["event_id"] for r in logs.collect()] == ["early"]


def test_rewriting_one_day_keeps_the_others(spark, result, tmp_path):
    events, path = result[3], str(tmp_path / "events")
    write_events(events, path)
    write_events(events.filter("event_date = '2026-01-10'").limit(1), path)
    counts = {str(r["event_date"]): r["count"]
              for r in spark.read.parquet(path).groupBy("event_date").count().collect()}
    assert counts == {"2026-01-02": 1, "2026-01-10": 1}


def test_duplicate_reference_key_stops_the_job(spark, lake, tmp_path):
    import shutil
    base = tmp_path / "lake"
    shutil.copytree(lake, base)
    with open(base / "reference/teams/teams.csv", "a") as f:
        f.write("team_payments,Autre,finance,Lyon\n")
    with pytest.raises(ValueError, match="teams"):
        read_references(spark, str(base))
