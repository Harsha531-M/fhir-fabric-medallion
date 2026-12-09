"""
Local unit tests for shared_library/fhir_utils.py (plain PySpark, no Fabric needed).

    pip install pyspark==3.5.* requests pytest
    pytest -q tests/

Delta MERGE (scd2_merge) needs the Delta jars and is validated in Fabric with
notebooks/NB_FHIR_99_VALIDATION queries instead.
"""
import json
import os
import sys
from datetime import date, datetime, timezone

import time

import pytest

os.environ["TZ"] = "UTC"  # collect() renders timestamps in the local zone
time.tzset()

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "shared_library"))
import fhir_utils as fu  # noqa: E402

FIX = os.path.join(HERE, "fixtures")


def fixture(name):
    with open(os.path.join(FIX, name), encoding="utf-8") as fh:
        return fh.read()


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[1]").appName("fhir-tests")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())
    fu.configure_spark(s)
    fu.register_on_executors(s, fu.__file__)
    yield s
    s.stop()


# ---------------------------------------------------------------- windows / urls
def test_first_run_window_backfills_lookback_days():
    now = datetime(2026, 12, 9, 18, 30, 45, tzinfo=timezone.utc)
    start, end = fu.resolve_extract_window(None, 3, 15, now)
    assert start == datetime(2026, 12, 6, tzinfo=timezone.utc)
    assert end == datetime(2026, 12, 9, 18, 30, tzinfo=timezone.utc)
    windows = fu.build_day_windows(start, end)
    assert [w[0].day for w in windows] == [6, 7, 8, 9]
    assert windows[-1][1] == end


def test_incremental_window_uses_watermark_minus_overlap():
    now = datetime(2026, 12, 10, 18, 0, tzinfo=timezone.utc)
    start, _ = fu.resolve_extract_window(datetime(2026, 12, 9, 18, 30), 3, 15, now)
    assert start == datetime(2026, 12, 9, 18, 15, tzinfo=timezone.utc)


def test_search_url():
    url = fu.build_search_url("https://hapi.fhir.org/baseR4/", "Patient",
                              datetime(2026, 12, 7, tzinfo=timezone.utc), datetime(2026, 12, 8, tzinfo=timezone.utc),
                              100, "json", "_elements=id,meta&_total=accurate")
    assert url.startswith("https://hapi.fhir.org/baseR4/Patient?")
    assert "_lastUpdated=ge2026-12-07T00%3A00%3A00Z" in url
    assert "_lastUpdated=lt2026-12-08T00%3A00%3A00Z" in url
    assert "_count=100" in url and "_total=accurate" in url


def test_next_url_is_upgraded_to_https():
    nxt = fu.normalize_next_url("http://hapi.fhir.org/baseR4?_getpages=abc", "https://hapi.fhir.org/baseR4")
    assert nxt == "https://hapi.fhir.org/baseR4?_getpages=abc"


# ---------------------------------------------------------------- pagination
class FakeResp:
    def __init__(self, text, status=200):
        self.text, self.status_code = text, status


class FakeSession:
    def __init__(self, pages):
        self.pages, self.calls = pages, []

    def get(self, url, headers=None, timeout=None):
        self.calls.append(url)
        if "_getpages" in url:
            return FakeResp(self.pages[1])
        return FakeResp(self.pages[0])


def test_pagination_follows_next_link():
    sess = FakeSession([fixture("patient_page1.json"), fixture("patient_page2.json")])
    pages = list(fu.iter_bundle_pages(sess, "https://hapi.fhir.org/baseR4/Patient?x=1",
                                      "https://hapi.fhir.org/baseR4"))
    assert [p.page_number for p in pages] == [1, 2]
    assert sess.calls[1].startswith("https://")
    assert pages[0].entry_count == 2 and pages[1].entry_count == 3
    assert pages[1].next_url is None


def test_extract_to_raw_logs_every_page_and_flags_truncation():
    sess = FakeSession([fixture("patient_page1.json"), fixture("patient_page2.json")])
    env = fu.FhirEnv(WORKSPACE_NAME="ws", LAKEHOUSE_NAME="lh_fhir")
    written = {}
    cfg = {"RESOURCE_NAME": "Patient", "PAGE_SIZE": 2, "MAX_PAGES_PER_WINDOW": 1, "EXTRA_SEARCH_PARAMS": None}
    log = fu.extract_resource_to_raw(
        env, cfg, "RUN1", "PIPE1",
        datetime(2026, 12, 7, tzinfo=timezone.utc), datetime(2026, 12, 8, 12, tzinfo=timezone.utc),
        session=sess, writer=lambda rel, body: written.setdefault(rel, body),
    )
    assert len(log) == 1  # truncated in the first day bucket -> stop, resume next run
    assert log[0]["IS_TRUNCATED"]
    assert list(written)[0] == "Files/RAW/FHIR/Patient/2026/12/07/RUN1/PAGE_00001.json"
    assert written[list(written)[0]] == fixture("patient_page1.json")  # stored as-is
    assert log[0]["API_URL_OR_PARAMS"].startswith("https://hapi.fhir.org/baseR4/Patient?")


def test_extract_to_raw_buckets_by_day():
    one_page = json.dumps({"resourceType": "Bundle", "entry": []})
    sess = FakeSession([one_page, one_page])
    env = fu.FhirEnv(WORKSPACE_NAME="ws", LAKEHOUSE_NAME="lh_fhir")
    written = {}
    cfg = {"RESOURCE_NAME": "Encounter", "PAGE_SIZE": 2, "MAX_PAGES_PER_WINDOW": 5, "EXTRA_SEARCH_PARAMS": None}
    log = fu.extract_resource_to_raw(env, cfg, "RUN1", "P", datetime(2026, 12, 6, tzinfo=timezone.utc),
                                     datetime(2026, 12, 8, 12, tzinfo=timezone.utc), session=sess,
                                     writer=lambda rel, body: written.setdefault(rel, body))
    assert [r["WINDOW_DATE"] for r in log] == [date(2026, 12, 6), date(2026, 12, 7), date(2026, 12, 8)]
    assert list(written)[2] == "Files/RAW/FHIR/Encounter/2026/12/08/RUN1/PAGE_00003.json"
    assert not any(r["IS_TRUNCATED"] for r in log)
    assert log[0]["API_URL_OR_PARAMS"].startswith("https://hapi.fhir.org/baseR4/Encounter?")


def test_api_error_keeps_partial_log():
    class Boom(FakeSession):
        def get(self, url, headers=None, timeout=None):
            if "_getpages" in url:
                return FakeResp("throttled", 429)
            return FakeResp(fixture("patient_page1.json"))

    env = fu.FhirEnv(WORKSPACE_NAME="ws", LAKEHOUSE_NAME="lh_fhir")
    cfg = {"RESOURCE_NAME": "Patient", "PAGE_SIZE": 2, "MAX_PAGES_PER_WINDOW": 10, "EXTRA_SEARCH_PARAMS": None}
    with pytest.raises(fu.FhirApiError) as exc:
        fu.extract_resource_to_raw(env, cfg, "R", "P", datetime(2026, 12, 7, tzinfo=timezone.utc),
                                   datetime(2026, 12, 7, 6, tzinfo=timezone.utc),
                                   session=Boom([]), writer=lambda r, b: r)
    assert len(exc.value.api_log) == 1


# ---------------------------------------------------------------- XML
def test_xml_bundle_to_json():
    b = fu.fhir_xml_to_dict(fixture("patient_page1.xml"))
    assert b["resourceType"] == "Bundle" and b["total"] == 1
    assert fu.get_next_link(b).startswith("http://hapi.fhir.org/baseR4?_getpages=xyz")
    p = b["entry"][0]["resource"]
    assert p["resourceType"] == "Patient" and p["id"] == "p1"
    assert p["active"] is True
    assert p["name"][0]["given"] == ["Robert", "J"]
    assert p["identifier"][0]["value"] == "00123"  # leading zeros kept
    assert p["extension"][0]["url"] == "http://example.org/race"
    assert p["address"][0]["line"] == ["1 Main St"]
    assert "<b>Robert Smith</b>" in p["text"]["div"]


# ---------------------------------------------------------------- BRONZE + SILVER
def _api_log_df(spark, files):
    rows = []
    for i, f in enumerate(files, start=1):
        rows.append({
            "RUN_ID": "RUN1", "PIPELINE_RUN_ID": "P", "RESOURCE_NAME": "x", "WINDOW_DATE": date(2026, 12, 7),
            "WINDOW_START_TS": datetime(2026, 12, 7), "WINDOW_END_TS": datetime(2026, 12, 8), "PAGE_NUMBER": i,
            "API_URL_OR_PARAMS": f"https://hapi/{f}", "HTTP_STATUS": 200, "ENTRY_COUNT": 1, "BUNDLE_TOTAL": None,
            "NEXT_PAGE_URL": None, "EXTRACTION_TIMESTAMP": datetime(2026, 12, 9, 18), "API_CALL_TIMESTAMP": datetime(2026, 12, 9, 18, 0, i),
            "RESPONSE_SAVED_TIMESTAMP": datetime(2026, 12, 9, 18, 0, i), "DURATION_MS": 10, "RAW_FILE_PATH": f"Files/RAW/FHIR/{f}",
            "RESPONSE_FORMAT": f.rsplit(".", 1)[1], "IS_TRUNCATED": False, "ERROR_MESSAGE": None,
        })
    return fu.rows_to_df(spark, rows, fu.control_schemas()[fu.TBL_API_CALL_LOG])


def _pages_df(spark, files):
    return spark.createDataFrame([(fixture(f), f"Files/RAW/FHIR/{f}") for f in files], "BODY STRING, RAW_FILE_PATH STRING")


def _bronze(spark, resource, files, fmt="json"):
    return fu.bronze_from_pages(_pages_df(spark, files), resource, _api_log_df(spark, files), fmt)


def test_bronze_explodes_dedups_and_keeps_raw_json(spark):
    b = _bronze(spark, "Patient", ["patient_page1.json", "patient_page2.json"])
    rows = {r["RESOURCE_ID"]: r for r in b.collect()}
    assert set(rows) == {"p1", "p2", "p3"}  # OperationOutcome dropped, p2 deduped
    assert rows["p2"]["SOURCE_VERSION_ID"] == "3"
    assert json.loads(rows["p1"]["RESOURCE_JSON"])["name"][1]["family"] == "Smith"
    assert rows["p1"]["API_URL_OR_PARAMS"] == "https://hapi/patient_page1.json"
    assert rows["p1"]["EXTRACTION_TIMESTAMP"] == datetime(2026, 12, 9, 18)
    assert len(rows["p1"]["RECORD_HASH"]) == 64


def test_silver_patient(spark):
    s = fu.build_silver_df(_bronze(spark, "Patient", ["patient_page1.json", "patient_page2.json"]), "Patient")
    r = {x["PATIENT_ID"]: x for x in s.collect()}
    p1 = r["p1"]
    assert (p1["FULL_NAME"], p1["GIVEN_NAME"], p1["FAMILY_NAME"], p1["NAME_PREFIX"]) == ("Robert J Smith", "Robert J", "Smith", "Mr.")
    assert (p1["GENDER"], p1["BIRTH_DATE"], p1["IS_ACTIVE"]) == ("male", date(1980, 4, 12), True)
    assert (p1["PHONE"], p1["EMAIL"], p1["CITY"], p1["STATE"], p1["COUNTRY"]) == ("555-0100", "bob@x.com", "Boston", "MA", "US")
    assert p1["ADDRESS_LINE"] == "1 Main St, Apt 2" and p1["MARITAL_STATUS"] == "Married" and p1["PREFERRED_LANGUAGE"] == "English"
    assert p1["IDENTIFIER_VALUE"] == "00123" and p1["DQ_ISSUES"] is None
    p2 = r["p2"]
    assert p2["FULL_NAME"] == "Jane Q Doe" and p2["GENDER"] == "female" and p2["BIRTH_DATE"] == date(1975, 1, 1)
    assert p2["IS_DECEASED"] is True and p2["DECEASED_DATETIME"] == datetime(2026, 1, 1, 21, 34, 5)
    p3 = r["p3"]
    assert p3["GENDER"] == "unknown" and p3["BIRTH_DATE"] is None and p3["IS_ACTIVE"] is True
    assert "MISSING_OR_INVALID_BIRTH_DATE" in p3["DQ_ISSUES"]


def test_silver_hash_ignores_lineage(spark):
    b = _bronze(spark, "Patient", ["patient_page1.json"])
    h1 = {r["PATIENT_ID"]: r["RECORD_HASH"] for r in fu.build_silver_df(b, "Patient").collect()}
    from pyspark.sql import functions as F
    b2 = b.withColumn("API_URL_OR_PARAMS", F.lit("other")).withColumn("SOURCE_VERSION_ID", F.lit("99"))
    h2 = {r["PATIENT_ID"]: r["RECORD_HASH"] for r in fu.build_silver_df(b2, "Patient").collect()}
    assert h1 == h2


def test_silver_encounter(spark):
    r = {x["ENCOUNTER_ID"]: x for x in fu.build_silver_df(_bronze(spark, "Encounter", ["encounter_page1.json"]), "Encounter").collect()}
    e1 = r["e1"]
    assert (e1["PATIENT_ID"], e1["CLASS_CODE"], e1["TYPE_CODE"], e1["LENGTH_MINUTES"]) == ("p1", "AMB", "185349003", 45)
    assert e1["PRIMARY_DIAGNOSIS_CONDITION_ID"] == "c1" and e1["REASON_DISPLAY"] == "Viral sinusitis"
    assert e1["PRACTITIONER_REF"] == "Practitioner/pr1"
    e2 = r["e2"]
    assert e2["PATIENT_ID"] == "p9" and e2["PERIOD_START_TS"] == datetime(2026, 12, 7) and e2["LENGTH_MINUTES"] is None


def test_silver_observation(spark):
    r = {x["OBSERVATION_ID"]: x for x in fu.build_silver_df(_bronze(spark, "Observation", ["observation_page1.json"]), "Observation").collect()}
    o1 = r["o1"]
    assert (o1["VALUE_TYPE"], o1["VALUE_NUMERIC"], o1["VALUE_UNIT"], o1["ENCOUNTER_ID"]) == ("Quantity", 72.0, "/min", "e1")
    assert (o1["REF_RANGE_LOW"], o1["REF_RANGE_HIGH"], o1["CATEGORY_CODE"]) == (60.0, 100.0, "vital-signs")
    o2 = r["o2"]
    assert o2["VALUE_TYPE"] == "Component" and o2["COMPONENT_COUNT"] == 2
    assert o2["COMPONENT_SUMMARY"] == "Systolic=120 mm[Hg] | Diastolic=80 mm[Hg]"
    assert o2["EFFECTIVE_TS"] == datetime(2026, 12, 7, 9, 12)
    o3 = r["o3"]
    assert o3["PATIENT_ID"] is None and o3["VALUE_NUMERIC"] is None and o3["CODE_DISPLAY"] == "Smoking status"
    assert o3["VALUE_TEXT"] == "Never smoker" and "NO_PATIENT_SUBJECT" in o3["DQ_ISSUES"]


def test_silver_condition(spark):
    r = {x["CONDITION_ID"]: x for x in fu.build_silver_df(_bronze(spark, "Condition", ["condition_page1.json"]), "Condition").collect()}
    c1 = r["c1"]
    assert (c1["CLINICAL_STATUS"], c1["IS_ACTIVE"], c1["SEVERITY_DISPLAY"], c1["ENCOUNTER_ID"]) == ("active", True, "Severe", "e1")
    assert c1["ONSET_TS"] == datetime(2026, 12, 1) and c1["RECORDED_DATE"] == date(2026, 12, 7)
    c2 = r["c2"]
    assert c2["IS_ACTIVE"] is False and c2["CODE_DISPLAY"] == "Headache" and c2["ABATEMENT_TS"] == datetime(2026, 12, 5)


def test_xml_bronze_and_silver_match_json(spark):
    bx = _bronze(spark, "Patient", ["patient_page1.xml"], "xml")
    sx = fu.build_silver_df(bx, "Patient").collect()[0]
    assert (sx["PATIENT_ID"], sx["FULL_NAME"], sx["BIRTH_DATE"], sx["CITY"], sx["IS_ACTIVE"]) == \
        ("p1", "Robert J Smith", date(1980, 4, 12), "Boston", True)


def test_empty_layer_schemas_match_real_loads(spark):
    from pyspark.sql import functions as F
    b = _bronze(spark, "Patient", ["patient_page1.json"]).withColumn("BRONZE_LOAD_TIMESTAMP", F.current_timestamp())
    empty_b = spark.createDataFrame([], fu.BRONZE_TABLE_DDL)
    assert [(f.name, f.dataType) for f in b.schema] == [(f.name, f.dataType) for f in empty_b.schema]
    for res in fu.RESOURCE_REGISTRY:
        eb, es = fu.empty_layer_dfs(spark, res)
        assert es.count() == 0 and "RECORD_HASH" in es.columns and "IS_CURRENT" in es.columns
        assert fu.RESOURCE_REGISTRY[res]["KEY"] in es.columns
