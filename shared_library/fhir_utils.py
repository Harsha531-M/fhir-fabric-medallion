"""
fhir_utils.py - shared library for the FHIR medallion notebooks.

Deployed to the lakehouse at  Files/SharedLibrary/fhir_utils.py  (same pattern as edw_utils)
and imported by every notebook:

    sys.path.insert(0, "/lakehouse/default/Files/SharedLibrary")
    import fhir_utils as fu

Layout of this module
    1. Constants / environment (Variable Library VL_FHIR)
    2. Extract window + URL building
    3. HTTP + pagination (FHIR Bundle 'next' links)
    4. FHIR XML -> FHIR JSON converter (optional XML extension)
    5. RAW layer  (as-is API responses, bucketed by date)
    6. BRONZE layer (Bundle -> one row per resource, raw JSON kept)
    7. SILVER layer (per-resource PySpark flatten + clean)
    8. Generic SCD Type 2 MERGE (RECORD_HASH / BEGIN_EFFECTIVE_DATE / END_EFFECTIVE_DATE / IS_CURRENT)
    9. Control / logging tables

Everything that touches Fabric-only APIs (notebookutils) is imported lazily so the pure
functions can be unit tested locally with plain PySpark (see tests/).
"""

from __future__ import annotations

import json
import re
import time as _time
import uuid
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field, fields
from datetime import date, datetime, timedelta, timezone
from typing import Callable, Dict, Iterator, List, Optional, Tuple
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

# =====================================================================================
# 1. CONSTANTS / ENVIRONMENT
# =====================================================================================

SCD_END_DATE = "9999-12-31 00:00:00"
FHIR_NS = "http://hl7.org/fhir"
XHTML_NS = "http://www.w3.org/1999/xhtml"

CONTROL_SCHEMA = "CONTROL"
BRONZE_SCHEMA = "BRONZE"
SILVER_SCHEMA = "SILVER"

TBL_RESOURCE_CONFIG = "FHIR_RESOURCE_CONFIG"
TBL_API_CALL_LOG = "FHIR_API_CALL_LOG"
TBL_LOAD_LOG = "FHIR_LOAD_LOG"

# Metadata columns carried from BRONZE into SILVER (lineage)
LINEAGE_COLUMNS = [
    "RUN_ID",
    "EXTRACTION_TIMESTAMP",
    "API_CALL_TIMESTAMP",
    "API_URL_OR_PARAMS",
    "RAW_FILE_PATH",
]

# SCD2 / audit columns - never part of a RECORD_HASH
SCD_COLUMNS = ["RECORD_HASH", "BEGIN_EFFECTIVE_DATE", "END_EFFECTIVE_DATE", "IS_CURRENT"]


@dataclass
class FhirEnv:
    """Environment values. In Fabric they come from the Variable Library VL_FHIR."""

    WORKSPACE_NAME: str
    LAKEHOUSE_NAME: str
    FHIR_BASE_URL: str = "https://hapi.fhir.org/baseR4"
    RESPONSE_FORMAT: str = "json"  # json | xml
    HTTP_TIMEOUT_SEC: int = 60
    HTTP_MAX_RETRIES: int = 5
    HTTP_BACKOFF_SEC: float = 2.0
    RAW_ROOT: str = "Files/RAW/FHIR"

    def __post_init__(self):
        self.FHIR_BASE_URL = self.FHIR_BASE_URL.rstrip("/")
        self.RESPONSE_FORMAT = (self.RESPONSE_FORMAT or "json").lower()
        if self.RESPONSE_FORMAT not in ("json", "xml"):
            raise ValueError(f"RESPONSE_FORMAT must be json or xml, got {self.RESPONSE_FORMAT}")
        self.HTTP_TIMEOUT_SEC = int(self.HTTP_TIMEOUT_SEC)
        self.HTTP_MAX_RETRIES = int(self.HTTP_MAX_RETRIES)
        self.HTTP_BACKOFF_SEC = float(self.HTTP_BACKOFF_SEC)

    # --- OneLake paths (work with names or GUIDs) ---------------------------------
    @property
    def lakehouse_root(self) -> str:
        lh = self.LAKEHOUSE_NAME
        lh_part = lh if _is_guid(lh) else f"{lh}.Lakehouse"
        return f"abfss://{self.WORKSPACE_NAME}@onelake.dfs.fabric.microsoft.com/{lh_part}"

    def table_path(self, schema: str, table: str) -> str:
        return f"{self.lakehouse_root}/Tables/{schema}/{table}"

    def files_path(self, relative_path: str) -> str:
        return f"{self.lakehouse_root}/{relative_path.lstrip('/')}"


def _is_guid(value: str) -> bool:
    return bool(re.fullmatch(r"[0-9a-fA-F]{8}-([0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}", value or ""))


def load_env(library_name: str = "VL_FHIR", overrides: Optional[dict] = None) -> FhirEnv:
    """Read every FhirEnv field from the Fabric Variable Library (missing ones keep defaults)."""
    import notebookutils  # Fabric runtime only

    lib = notebookutils.variableLibrary.getLibrary(library_name)
    values = {}
    for f in fields(FhirEnv):
        try:
            values[f.name] = getattr(lib, f.name)
        except Exception:
            pass
    values.update(overrides or {})
    return FhirEnv(**values)


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def new_run_id(now: Optional[datetime] = None) -> str:
    now = now or utc_now()
    return f"{now:%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:8]}"


# =====================================================================================
# 2. EXTRACT WINDOW + URL BUILDING
# =====================================================================================

def fhir_instant(ts: datetime) -> str:
    """FHIR search format for a UTC instant e.g. 2026-12-07T00:00:00Z"""
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def resolve_extract_window(
    last_watermark: Optional[datetime],
    lookback_days: int,
    overlap_minutes: int,
    now: Optional[datetime] = None,
) -> Tuple[datetime, datetime]:
    """
    First run  : midnight UTC of (today - lookback_days)  ->  now      (2-3 day backfill)
    Daily runs : last_watermark - overlap_minutes          ->  now      (incremental)
    The overlap re-reads a few minutes to absorb server commit lag; SCD2 hashing makes it idempotent.
    """
    now = (now or utc_now()).replace(second=0, microsecond=0)
    if last_watermark is None:
        start_day = (now - timedelta(days=int(lookback_days))).date()
        start = datetime(start_day.year, start_day.month, start_day.day, tzinfo=timezone.utc)
    else:
        if last_watermark.tzinfo is None:
            last_watermark = last_watermark.replace(tzinfo=timezone.utc)
        start = last_watermark - timedelta(minutes=int(overlap_minutes))
    if start >= now:
        start = now - timedelta(minutes=int(overlap_minutes) or 1)
    return start, now


def build_day_windows(start: datetime, end: datetime) -> List[Tuple[datetime, datetime]]:
    """Split [start, end) into calendar-day (UTC) windows -> one RAW date bucket per day."""
    windows = []
    cur = start
    while cur < end:
        next_midnight = datetime(cur.year, cur.month, cur.day, tzinfo=timezone.utc) + timedelta(days=1)
        nxt = min(next_midnight, end)
        windows.append((cur, nxt))
        cur = nxt
    return windows


def build_search_url(
    base_url: str,
    resource_name: str,
    window_start: datetime,
    window_end: datetime,
    page_size: int,
    response_format: str = "json",
    extra_search_params: Optional[str] = None,
) -> str:
    params = [
        ("_lastUpdated", f"ge{fhir_instant(window_start)}"),
        ("_lastUpdated", f"lt{fhir_instant(window_end)}"),
        ("_count", str(int(page_size))),
        ("_sort", "_lastUpdated"),
        ("_format", response_format),
    ]
    if extra_search_params:
        params.extend(parse_qsl(extra_search_params.lstrip("?&"), keep_blank_values=False))
    return f"{base_url.rstrip('/')}/{resource_name}?{urlencode(params)}"


def normalize_next_url(next_url: Optional[str], base_url: str) -> Optional[str]:
    """
    HAPI returns 'next' links with the scheme it sees internally (often http://).
    Re-point them at the configured base URL's scheme so we never downgrade to plain HTTP.
    """
    if not next_url:
        return None
    nxt, base = urlparse(next_url), urlparse(base_url)
    if nxt.netloc == base.netloc and nxt.scheme != base.scheme:
        nxt = nxt._replace(scheme=base.scheme)
    return urlunparse(nxt)


# =====================================================================================
# 3. HTTP + PAGINATION
# =====================================================================================

class FhirApiError(RuntimeError):
    def __init__(self, url: str, status: int, body: str):
        super().__init__(f"FHIR API call failed [{status}] {url} :: {body[:500]}")
        self.url, self.status, self.body = url, status, body


@dataclass
class PageResult:
    page_number: int
    url: str
    api_call_timestamp: datetime
    http_status: int
    body: str
    entry_count: int
    bundle_total: Optional[int]
    next_url: Optional[str]
    duration_ms: int


def build_http_session(max_retries: int = 5, backoff_sec: float = 2.0):
    """requests session with retry/backoff on 429 + 5xx (public HAPI throttles and times out)."""
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry

    retry = Retry(
        total=max_retries,
        connect=max_retries,
        read=max_retries,
        backoff_factor=backoff_sec,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET"]),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def accept_header(response_format: str) -> Dict[str, str]:
    return {"Accept": "application/fhir+xml" if response_format == "xml" else "application/fhir+json"}


def parse_bundle(body: str, response_format: str) -> dict:
    """Parse a Bundle body into a FHIR-JSON-shaped dict (XML is converted)."""
    if response_format == "xml":
        return fhir_xml_to_dict(body)
    return json.loads(body)


def get_next_link(bundle: dict) -> Optional[str]:
    for link in bundle.get("link", []) or []:
        if link.get("relation") == "next":
            return link.get("url")
    return None


def iter_bundle_pages(
    session,
    first_url: str,
    base_url: str,
    response_format: str = "json",
    timeout_sec: int = 60,
    max_pages: int = 100,
) -> Iterator[PageResult]:
    """
    Follow Bundle.link[relation=next] until there is no next page or max_pages is reached.
    The caller checks the last PageResult.next_url to know if the window was truncated.
    """
    url = first_url
    page = 0
    headers = accept_header(response_format)
    while url and page < int(max_pages):
        page += 1
        call_ts = utc_now()
        t0 = _time.monotonic()
        resp = session.get(url, headers=headers, timeout=timeout_sec)
        duration_ms = int((_time.monotonic() - t0) * 1000)
        body = resp.text
        if resp.status_code != 200:
            raise FhirApiError(url, resp.status_code, body)
        bundle = parse_bundle(body, response_format)
        if bundle.get("resourceType") != "Bundle":
            raise FhirApiError(url, resp.status_code, f"Expected Bundle, got {bundle.get('resourceType')}")
        entries = bundle.get("entry", []) or []
        next_url = normalize_next_url(get_next_link(bundle), base_url)
        yield PageResult(
            page_number=page,
            url=url,
            api_call_timestamp=call_ts,
            http_status=resp.status_code,
            body=body,
            entry_count=len(entries),
            bundle_total=bundle.get("total"),
            next_url=next_url,
            duration_ms=duration_ms,
        )
        url = next_url


# =====================================================================================
# 4. FHIR XML -> FHIR JSON (optional XML extension)
# =====================================================================================
# FHIR XML puts primitives in a 'value' attribute and has no array markers, so the
# converter needs to know which elements repeat (0..*) in the 4 resources we ingest.

ARRAY_ELEMENTS = {
    "entry", "link", "extension", "modifierExtension", "identifier", "name", "given", "prefix",
    "suffix", "telecom", "address", "line", "contact", "communication", "generalPractitioner",
    "coding", "category", "performer", "participant", "type", "reasonCode", "reasonReference",
    "diagnosis", "location", "statusHistory", "classHistory", "episodeOfCare", "basedOn",
    "partOf", "account", "component", "interpretation", "note", "referenceRange", "hasMember",
    "derivedFrom", "focus", "bodySite", "stage", "evidence", "assessment", "code_list",
    "serviceType_list", "security", "tag", "profile", "specialArrangement", "dietPreference",
    "appliesTo", "detail", "individual_list", "contained",
}
# 'value' children that are numbers (Quantity.value etc.) - everything else stays a string
NUMERIC_VALUE_PARENTS = {
    "valueQuantity", "low", "high", "quantity", "valueAge", "valueDuration", "onsetAge",
    "abatementAge", "length", "Quantity", "valueSimpleQuantity",
}
NUMERIC_ELEMENTS = {"total", "valueInteger", "valueDecimal", "multipleBirthInteger", "rank"}
BOOLEAN_ELEMENTS = {
    "active", "deceasedBoolean", "multipleBirthBoolean", "preferred", "valueBoolean",
    "userSelected", "abatementBoolean",
}


def _local(tag: str) -> str:
    return tag.split("}", 1)[1] if "}" in tag else tag


def _convert_primitive(name: str, parent: str, raw: str):
    if name in BOOLEAN_ELEMENTS:
        return raw.lower() == "true"
    if name in NUMERIC_ELEMENTS or (name == "value" and parent in NUMERIC_VALUE_PARENTS):
        try:
            return int(raw) if re.fullmatch(r"-?\d+", raw) else float(raw)
        except ValueError:
            return raw
    return raw


def _xml_element_to_json(elem: ET.Element, parent_name: str = ""):
    name = _local(elem.tag)
    children = list(elem)

    # Narrative xhtml -> keep as string
    if elem.tag == f"{{{XHTML_NS}}}div":
        ET.register_namespace("", XHTML_NS)
        return ET.tostring(elem, encoding="unicode")

    if not children and "value" in elem.attrib:
        value = _convert_primitive(name, parent_name, elem.attrib["value"])
        if len(elem.attrib) == 1:
            return value
    obj: dict = {}
    for attr, val in elem.attrib.items():
        if attr == "value":
            obj["value"] = _convert_primitive(name, parent_name, val)
        else:  # id, url (extension)
            obj[attr] = val

    for child in children:
        cname = _local(child.tag)
        # A capitalised FHIR element is a resource: <resource><Patient>..</Patient></resource>
        if cname[:1].isupper() and child.tag.startswith(f"{{{FHIR_NS}}}"):
            converted = _xml_element_to_json(child, cname)
            converted = {"resourceType": cname, **(converted if isinstance(converted, dict) else {})}
            if name == "contained":
                return converted
            return {**obj, **converted} if obj else converted
        converted = _xml_element_to_json(child, name)
        if cname in ARRAY_ELEMENTS:
            obj.setdefault(cname, []).append(converted)
        elif cname in obj:  # unexpected repeat -> promote to list
            if not isinstance(obj[cname], list):
                obj[cname] = [obj[cname]]
            obj[cname].append(converted)
        else:
            obj[cname] = converted
    return obj


def fhir_xml_to_dict(xml_text: str) -> dict:
    root = ET.fromstring(xml_text.encode("utf-8") if isinstance(xml_text, str) else xml_text)
    body = _xml_element_to_json(root, "")
    body = body if isinstance(body, dict) else {}
    return {"resourceType": _local(root.tag), **body}


def fhir_xml_to_json_text(xml_text: str) -> Optional[str]:
    """Spark UDF friendly wrapper: XML Bundle text -> JSON Bundle text (None if unparsable)."""
    if xml_text is None:
        return None
    try:
        return json.dumps(fhir_xml_to_dict(xml_text), separators=(",", ":"))
    except ET.ParseError:
        return None


# =====================================================================================
# 5. RAW LAYER  (as-is responses, bucketed by date, folder per API object)
# =====================================================================================

def raw_relative_path(raw_root: str, resource_name: str, window_start: datetime, run_id: str,
                      page_number: int, response_format: str) -> str:
    """Files/RAW/FHIR/<Resource>/<yyyy>/<MM>/<dd>/<RUN_ID>/PAGE_00001.json"""
    return (
        f"{raw_root.rstrip('/')}/{resource_name}/{window_start:%Y/%m/%d}/{run_id}/"
        f"PAGE_{int(page_number):05d}.{response_format}"
    )


def write_raw_file(env: FhirEnv, relative_path: str, body: str) -> str:
    import notebookutils

    full_path = env.files_path(relative_path)
    notebookutils.fs.put(full_path, body, True)
    return full_path


def extract_resource_to_raw(
    env: FhirEnv,
    cfg: dict,
    run_id: str,
    pipeline_run_id: str,
    window_start: datetime,
    window_end: datetime,
    session=None,
    writer: Optional[Callable[[str, str], str]] = None,
) -> List[dict]:
    """
    Call the API for every day bucket in [window_start, window_end), follow pagination, write each
    page as-is to RAW and return one API-call log record per page (CONTROL.FHIR_API_CALL_LOG).
    On failure the log records collected so far are attached to the exception (exc.api_log).
    """
    session = session or build_http_session(env.HTTP_MAX_RETRIES, env.HTTP_BACKOFF_SEC)
    writer = writer or (lambda rel, body: write_raw_file(env, rel, body))
    resource = cfg["RESOURCE_NAME"]
    log: List[dict] = []
    extraction_ts = utc_now()

    try:
        for w_start, w_end in build_day_windows(window_start, window_end):
            first_url = build_search_url(
                env.FHIR_BASE_URL, resource, w_start, w_end, cfg["PAGE_SIZE"],
                env.RESPONSE_FORMAT, cfg.get("EXTRA_SEARCH_PARAMS"),
            )
            last_page = None
            for page in iter_bundle_pages(
                session, first_url, env.FHIR_BASE_URL, env.RESPONSE_FORMAT,
                env.HTTP_TIMEOUT_SEC, cfg["MAX_PAGES_PER_WINDOW"],
            ):
                rel_path = raw_relative_path(env.RAW_ROOT, resource, w_start, run_id,
                                             len(log) + 1, env.RESPONSE_FORMAT)
                writer(rel_path, page.body)
                log.append({
                    "RUN_ID": run_id,
                    "PIPELINE_RUN_ID": pipeline_run_id,
                    "RESOURCE_NAME": resource,
                    "WINDOW_DATE": w_start.date(),
                    "WINDOW_START_TS": w_start,
                    "WINDOW_END_TS": w_end,
                    "PAGE_NUMBER": page.page_number,
                    "API_URL_OR_PARAMS": page.url,
                    "HTTP_STATUS": page.http_status,
                    "ENTRY_COUNT": page.entry_count,
                    "BUNDLE_TOTAL": page.bundle_total,
                    "NEXT_PAGE_URL": page.next_url,
                    "EXTRACTION_TIMESTAMP": extraction_ts,
                    "API_CALL_TIMESTAMP": page.api_call_timestamp,
                    "RESPONSE_SAVED_TIMESTAMP": utc_now(),
                    "DURATION_MS": page.duration_ms,
                    "RAW_FILE_PATH": rel_path,
                    "RESPONSE_FORMAT": env.RESPONSE_FORMAT,
                    "IS_TRUNCATED": False,
                    "ERROR_MESSAGE": None,
                })
                last_page = page
            if last_page is not None and last_page.next_url:
                # MAX_PAGES_PER_WINDOW hit. Results are sorted by _lastUpdated, so stop here: the caller
                # moves the watermark only to the newest record actually loaded and the next run resumes.
                log[-1]["IS_TRUNCATED"] = True
                break
    except Exception as exc:  # keep partial log for the caller
        exc.api_log = log  # type: ignore[attr-defined]
        raise
    return log


# =====================================================================================
# 6. BRONZE LAYER
# =====================================================================================

BUNDLE_SCHEMA = (
    "STRUCT<resourceType: STRING, total: BIGINT, "
    "entry: ARRAY<STRUCT<fullUrl: STRING, resource: STRING, search: STRUCT<mode: STRING>>>>"
)


def register_on_executors(spark, module_file: str):
    """Ship this module to executors (needed by the XML UDF) - call once per session."""
    spark.sparkContext.addPyFile(module_file)


def configure_spark(spark):
    """Session settings every notebook applies first."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")


_ISO_TS = r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?$"


def parse_fhir_ts(col):
    """
    FHIR instant / dateTime / date / partial date (yyyy, yyyy-MM) -> timestamp (UTC).
    Dispatches on the shape first so bad values become null instead of failing (ANSI-safe).
    """
    from pyspark.sql import functions as F

    c = F.trim(col)
    return (
        F.when(c.rlike(_ISO_TS), c.cast("timestamp"))
        .when(c.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_timestamp(c, "yyyy-MM-dd"))
        .when(c.rlike(r"^\d{4}-\d{2}$"), F.to_timestamp(c, "yyyy-MM"))
        .when(c.rlike(r"^\d{4}$"), F.to_timestamp(c, "yyyy"))
    )


def try_cast_double(col):
    from pyspark.sql import functions as F

    c = F.trim(col)
    return F.when(c.rlike(r"^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$"), c.cast("double"))


def try_cast_boolean(col):
    from pyspark.sql import functions as F

    c = F.lower(F.trim(col))
    return F.when(c == "true", True).when(c == "false", False)


def try_cast_bigint(col):
    from pyspark.sql import functions as F

    c = F.trim(col)
    return F.when(c.rlike(r"^[+-]?\d{1,18}$"), c.cast("bigint"))


def build_bronze_df(spark, env: FhirEnv, resource_name: str, api_log_df):
    """
    RAW page files of one run -> one row per resource entry.
    RESOURCE_JSON keeps the resource exactly as returned (JSON) / converted (XML).
    """
    from pyspark.sql import functions as F, types as T

    log_rows = api_log_df.select("RAW_FILE_PATH").distinct().collect()
    paths = [env.files_path(r["RAW_FILE_PATH"]) for r in log_rows]
    if not paths:
        return None

    pages = (
        spark.read.text(paths, wholetext=True)
        .select(F.col("value").alias("BODY"), F.col("_metadata.file_path").alias("_FULL_PATH"))
        .withColumn("RAW_FILE_PATH", F.regexp_extract("_FULL_PATH", r"(Files/RAW/.*)$", 1))
    )
    return bronze_from_pages(pages, resource_name, api_log_df, env.RESPONSE_FORMAT)


def bronze_from_pages(pages_df, resource_name: str, api_log_df, response_format: str = "json"):
    """Pure transformation (unit tested): pages(BODY, RAW_FILE_PATH) + api log -> bronze rows."""
    from pyspark.sql import functions as F, types as T, Window

    if response_format == "xml":
        to_json = F.udf(fhir_xml_to_json_text, T.StringType())
        pages_df = pages_df.withColumn("BODY", to_json("BODY"))

    log_cols = api_log_df.select(
        "RAW_FILE_PATH", "RUN_ID", "WINDOW_DATE", "PAGE_NUMBER", "API_URL_OR_PARAMS",
        "EXTRACTION_TIMESTAMP", "API_CALL_TIMESTAMP", "RESPONSE_SAVED_TIMESTAMP", "RESPONSE_FORMAT",
    )
    entries = (
        pages_df.withColumn("BUNDLE", F.from_json("BODY", BUNDLE_SCHEMA))
        .select("RAW_FILE_PATH", F.explode("BUNDLE.entry").alias("E"))
        .select("RAW_FILE_PATH", F.col("E.fullUrl").alias("FULL_URL"), F.col("E.resource").alias("RESOURCE_JSON"))
        .where(F.get_json_object("RESOURCE_JSON", "$.resourceType") == F.lit(resource_name))  # drop OperationOutcome etc.
        .withColumn("RESOURCE_ID", F.get_json_object("RESOURCE_JSON", "$.id"))
        .withColumn("SOURCE_VERSION_ID", F.get_json_object("RESOURCE_JSON", "$.meta.versionId"))
        .withColumn("SOURCE_LAST_UPDATED", parse_fhir_ts(F.get_json_object("RESOURCE_JSON", "$.meta.lastUpdated")))
        .withColumn("RESOURCE_TYPE", F.lit(resource_name))
        .where(F.col("RESOURCE_ID").isNotNull())
        .join(log_cols, "RAW_FILE_PATH", "left")
        .withColumn("RECORD_HASH", F.sha2("RESOURCE_JSON", 256))
    )
    # Same resource can come back on two pages / overlapping windows -> keep the newest version
    w = Window.partitionBy("RESOURCE_ID").orderBy(
        F.col("SOURCE_LAST_UPDATED").desc_nulls_last(),
        try_cast_bigint(F.col("SOURCE_VERSION_ID")).desc_nulls_last(),
        F.col("API_CALL_TIMESTAMP").desc_nulls_last(),
    )
    return (
        entries.withColumn("_RN", F.row_number().over(w)).where("_RN = 1").drop("_RN")
        .select(
            "RESOURCE_ID", "RESOURCE_TYPE", "SOURCE_VERSION_ID", "SOURCE_LAST_UPDATED", "FULL_URL",
            "RESOURCE_JSON", "RECORD_HASH", "RUN_ID", "WINDOW_DATE", "PAGE_NUMBER", "API_URL_OR_PARAMS",
            "EXTRACTION_TIMESTAMP", "API_CALL_TIMESTAMP", "RESPONSE_SAVED_TIMESTAMP", "RESPONSE_FORMAT",
            "RAW_FILE_PATH",
        )
    )


# =====================================================================================
# 7. SILVER LAYER - per-resource PySpark transforms
# =====================================================================================
# Primitives are declared STRING and cast afterwards with try_cast: public HAPI data is messy
# (numbers as strings, partial dates...) and a type mismatch must not null the whole record.

_CODING = "STRUCT<system: STRING, code: STRING, display: STRING>"
_CC = f"STRUCT<coding: ARRAY<{_CODING}>, text: STRING>"
_REF = "STRUCT<reference: STRING, display: STRING>"
_PERIOD = "STRUCT<start: STRING, `end`: STRING>"
_QTY = "STRUCT<value: STRING, unit: STRING, system: STRING, code: STRING>"
_META = "STRUCT<versionId: STRING, lastUpdated: STRING>"

PATIENT_SCHEMA = f"""STRUCT<
  id: STRING, meta: {_META}, active: STRING,
  identifier: ARRAY<STRUCT<use: STRING, system: STRING, value: STRING>>,
  name: ARRAY<STRUCT<use: STRING, text: STRING, family: STRING, given: ARRAY<STRING>, prefix: ARRAY<STRING>>>,
  telecom: ARRAY<STRUCT<system: STRING, value: STRING, use: STRING>>,
  gender: STRING, birthDate: STRING, deceasedBoolean: STRING, deceasedDateTime: STRING,
  address: ARRAY<STRUCT<use: STRING, text: STRING, line: ARRAY<STRING>, city: STRING, district: STRING,
                        state: STRING, postalCode: STRING, country: STRING>>,
  maritalStatus: {_CC},
  communication: ARRAY<STRUCT<language: {_CC}, preferred: STRING>>,
  generalPractitioner: ARRAY<{_REF}>, managingOrganization: {_REF}
>"""

ENCOUNTER_SCHEMA = f"""STRUCT<
  id: STRING, meta: {_META}, status: STRING, class: {_CODING},
  type: ARRAY<{_CC}>, serviceType: {_CC}, priority: {_CC},
  subject: {_REF},
  participant: ARRAY<STRUCT<type: ARRAY<{_CC}>, individual: {_REF}>>,
  period: {_PERIOD},
  length: {_QTY},
  reasonCode: ARRAY<{_CC}>,
  diagnosis: ARRAY<STRUCT<condition: {_REF}, rank: STRING>>,
  hospitalization: STRUCT<admitSource: {_CC}, dischargeDisposition: {_CC}>,
  location: ARRAY<STRUCT<location: {_REF}>>,
  serviceProvider: {_REF}
>"""

OBSERVATION_SCHEMA = f"""STRUCT<
  id: STRING, meta: {_META}, status: STRING,
  category: ARRAY<{_CC}>, code: {_CC},
  subject: {_REF}, encounter: {_REF},
  effectiveDateTime: STRING, effectivePeriod: {_PERIOD}, effectiveInstant: STRING, issued: STRING,
  valueQuantity: {_QTY}, valueCodeableConcept: {_CC}, valueString: STRING, valueBoolean: STRING,
  valueInteger: STRING, dataAbsentReason: {_CC},
  interpretation: ARRAY<{_CC}>,
  referenceRange: ARRAY<STRUCT<low: {_QTY}, high: {_QTY}, text: STRING>>,
  component: ARRAY<STRUCT<code: {_CC}, valueQuantity: {_QTY}, valueCodeableConcept: {_CC}, valueString: STRING>>
>"""

CONDITION_SCHEMA = f"""STRUCT<
  id: STRING, meta: {_META},
  clinicalStatus: {_CC}, verificationStatus: {_CC},
  category: ARRAY<{_CC}>, severity: {_CC}, code: {_CC},
  subject: {_REF}, encounter: {_REF},
  onsetDateTime: STRING, onsetPeriod: {_PERIOD}, onsetString: STRING,
  abatementDateTime: STRING, abatementPeriod: {_PERIOD}, abatementString: STRING,
  recordedDate: STRING, recorder: {_REF}, asserter: {_REF}
>"""


# ---- small column helpers --------------------------------------------------------------

def _clean(col):
    """trim + empty string -> null"""
    from pyspark.sql import functions as F

    t = F.trim(col)
    return F.when(t == "", None).otherwise(t)


def _first(arr_col):
    """First array element, null when array is null/empty (F.get never throws, ANSI-safe)."""
    from pyspark.sql import functions as F

    return F.get(arr_col, 0)


def _ref_id(ref_col, resource_type: str):
    """'Patient/123', 'https://x/baseR4/Patient/123/_history/2' -> '123' ; other types -> null"""
    from pyspark.sql import functions as F

    rid = F.regexp_extract(ref_col, rf"(?:^|/){resource_type}/([^/]+?)(?:/_history/.*)?$", 1)
    return F.when(rid == "", None).otherwise(rid)


def _cc_first_coding(cc_col):
    return _first(cc_col.getField("coding"))


def _try_cast(col, sql_type: str):
    return {"DOUBLE": try_cast_double, "BOOLEAN": try_cast_boolean, "BIGINT": try_cast_bigint}[sql_type](col)


def _parsed(bronze_df, schema: str):
    from pyspark.sql import functions as F

    return bronze_df.withColumn("R", F.from_json("RESOURCE_JSON", schema))


def _common(r_id_alias: str):
    """Columns every silver table starts with."""
    from pyspark.sql import functions as F

    return [
        F.col("RESOURCE_ID").alias(r_id_alias),
        F.col("SOURCE_VERSION_ID"),
        F.col("SOURCE_LAST_UPDATED"),
    ]


def transform_patient(bronze_df):
    from pyspark.sql import functions as F

    df = _parsed(bronze_df, PATIENT_SCHEMA)
    official_name = F.coalesce(
        _first(F.filter("R.name", lambda n: n["use"] == "official")), _first(F.col("R.name"))
    )
    home_addr = F.coalesce(
        _first(F.filter("R.address", lambda a: a["use"] == "home")), _first(F.col("R.address"))
    )
    phone = _first(F.filter("R.telecom", lambda t: t["system"] == "phone"))
    email = _first(F.filter("R.telecom", lambda t: t["system"] == "email"))
    mrn = _first(F.col("R.identifier"))
    given = F.array_join(official_name["given"], " ")
    gender = F.lower(_clean(F.col("R.gender")))
    birth_date = F.to_date(parse_fhir_ts(F.col("R.birthDate")))
    deceased_ts = parse_fhir_ts(F.col("R.deceasedDateTime"))
    language = _first(F.col("R.communication"))

    out = df.select(
        *_common("PATIENT_ID"),
        _clean(mrn["system"]).alias("IDENTIFIER_SYSTEM"),
        _clean(mrn["value"]).alias("IDENTIFIER_VALUE"),
        _try_cast(F.col("R.active"), "BOOLEAN").alias("IS_ACTIVE"),
        _clean(F.array_join(official_name["prefix"], " ")).alias("NAME_PREFIX"),
        _clean(given).alias("GIVEN_NAME"),
        _clean(official_name["family"]).alias("FAMILY_NAME"),
        _clean(F.coalesce(_clean(official_name["text"]), F.concat_ws(" ", given, official_name["family"]))).alias("FULL_NAME"),
        F.when(gender.isin("male", "female", "other", "unknown"), gender)
         .when(gender.isNull(), None).otherwise("unknown").alias("GENDER"),
        F.when(birth_date <= F.current_date(), birth_date).alias("BIRTH_DATE"),
        F.coalesce(_try_cast(F.col("R.deceasedBoolean"), "BOOLEAN"), deceased_ts.isNotNull()).alias("IS_DECEASED"),
        deceased_ts.alias("DECEASED_DATETIME"),
        _clean(phone["value"]).alias("PHONE"),
        F.lower(_clean(email["value"])).alias("EMAIL"),
        _clean(F.array_join(home_addr["line"], ", ")).alias("ADDRESS_LINE"),
        F.initcap(_clean(home_addr["city"])).alias("CITY"),
        F.upper(_clean(home_addr["state"])).alias("STATE"),
        _clean(home_addr["postalCode"]).alias("POSTAL_CODE"),
        F.upper(_clean(home_addr["country"])).alias("COUNTRY"),
        _clean(_cc_first_coding(F.col("R.maritalStatus"))["code"]).alias("MARITAL_STATUS_CODE"),
        _clean(F.coalesce(_cc_first_coding(F.col("R.maritalStatus"))["display"], F.col("R.maritalStatus.text"))).alias("MARITAL_STATUS"),
        _clean(F.coalesce(_cc_first_coding(language["language"])["display"], language["language"]["text"],
                          _cc_first_coding(language["language"])["code"])).alias("PREFERRED_LANGUAGE"),
        _clean(_first(F.col("R.generalPractitioner"))["reference"]).alias("GENERAL_PRACTITIONER_REF"),
        _clean(F.col("R.managingOrganization.reference")).alias("MANAGING_ORGANIZATION_REF"),
        F.when(F.col("R").isNull(), True).otherwise(False).alias("IS_PARSE_ERROR"),
        *LINEAGE_COLUMNS,
    )
    dq = F.concat_ws(
        ";",
        F.when(F.col("BIRTH_DATE").isNull(), F.lit("MISSING_OR_INVALID_BIRTH_DATE")),
        F.when(F.col("GENDER").isNull(), F.lit("MISSING_GENDER")),
        F.when(F.col("FULL_NAME").isNull(), F.lit("MISSING_NAME")),
    )
    return out.withColumn("DQ_ISSUES", F.when(dq == "", None).otherwise(dq))


def transform_encounter(bronze_df):
    from pyspark.sql import functions as F

    df = _parsed(bronze_df, ENCOUNTER_SCHEMA)
    start_ts = parse_fhir_ts(F.col("R.period.start"))
    end_ts = parse_fhir_ts(F.col("R.period.end"))
    etype = _cc_first_coding(_first(F.col("R.type")))
    reason = _first(F.col("R.reasonCode"))
    out = df.select(
        *_common("ENCOUNTER_ID"),
        F.lower(_clean(F.col("R.status"))).alias("STATUS"),
        _clean(F.col("R.class.code")).alias("CLASS_CODE"),
        _clean(F.col("R.class.display")).alias("CLASS_DISPLAY"),
        _clean(etype["code"]).alias("TYPE_CODE"),
        _clean(F.coalesce(etype["display"], _first(F.col("R.type"))["text"])).alias("TYPE_DISPLAY"),
        _clean(F.coalesce(_cc_first_coding(F.col("R.serviceType"))["display"], F.col("R.serviceType.text"))).alias("SERVICE_TYPE"),
        _clean(_cc_first_coding(F.col("R.priority"))["code"]).alias("PRIORITY_CODE"),
        _ref_id(F.col("R.subject.reference"), "Patient").alias("PATIENT_ID"),
        _clean(F.col("R.subject.reference")).alias("SUBJECT_REFERENCE"),
        _clean(_first(F.col("R.participant"))["individual"]["reference"]).alias("PRACTITIONER_REF"),
        start_ts.alias("PERIOD_START_TS"),
        end_ts.alias("PERIOD_END_TS"),
        F.when(end_ts >= start_ts,
               ((F.unix_timestamp(end_ts) - F.unix_timestamp(start_ts)) / 60).cast("int")).alias("LENGTH_MINUTES"),
        _clean(_cc_first_coding(reason)["code"]).alias("REASON_CODE"),
        _clean(F.coalesce(_cc_first_coding(reason)["display"], reason["text"])).alias("REASON_DISPLAY"),
        _ref_id(_first(F.col("R.diagnosis"))["condition"]["reference"], "Condition").alias("PRIMARY_DIAGNOSIS_CONDITION_ID"),
        _clean(F.coalesce(_cc_first_coding(F.col("R.hospitalization.dischargeDisposition"))["display"],
                          F.col("R.hospitalization.dischargeDisposition.text"))).alias("DISCHARGE_DISPOSITION"),
        _clean(_first(F.col("R.location"))["location"]["reference"]).alias("LOCATION_REF"),
        _clean(F.col("R.serviceProvider.reference")).alias("SERVICE_PROVIDER_REF"),
        F.when(F.col("R").isNull(), True).otherwise(False).alias("IS_PARSE_ERROR"),
        *LINEAGE_COLUMNS,
    )
    dq = F.concat_ws(
        ";",
        F.when(F.col("PATIENT_ID").isNull(), F.lit("NO_PATIENT_SUBJECT")),
        F.when(F.col("PERIOD_START_TS").isNull(), F.lit("MISSING_PERIOD_START")),
        F.when(F.col("PERIOD_END_TS") < F.col("PERIOD_START_TS"), F.lit("END_BEFORE_START")),
    )
    return out.withColumn("DQ_ISSUES", F.when(dq == "", None).otherwise(dq))


def transform_observation(bronze_df):
    from pyspark.sql import functions as F

    df = _parsed(bronze_df, OBSERVATION_SCHEMA)
    code = _cc_first_coding(F.col("R.code"))
    category = _cc_first_coding(_first(F.col("R.category")))
    vcc = _cc_first_coding(F.col("R.valueCodeableConcept"))
    ref_range = _first(F.col("R.referenceRange"))
    value_num = F.coalesce(_try_cast(F.col("R.valueQuantity.value"), "DOUBLE"),
                           _try_cast(F.col("R.valueInteger"), "DOUBLE"))
    # "8480-6 Systolic=120 mm[Hg] | 8462-4 Diastolic=80 mm[Hg]"  (blood pressure etc.)
    component_summary = F.array_join(
        F.transform(
            "R.component",
            lambda c: F.concat_ws(
                "=",
                F.coalesce(_first(c["code"]["coding"])["display"], c["code"]["text"], _first(c["code"]["coding"])["code"]),
                F.coalesce(F.concat_ws(" ", c["valueQuantity"]["value"], c["valueQuantity"]["unit"]),
                           _first(c["valueCodeableConcept"]["coding"])["display"], c["valueString"]),
            ),
        ),
        " | ",
    )
    value_type = (
        F.when(F.col("R.valueQuantity").isNotNull(), "Quantity")
        .when(F.col("R.valueCodeableConcept").isNotNull(), "CodeableConcept")
        .when(F.col("R.valueString").isNotNull(), "String")
        .when(F.col("R.valueBoolean").isNotNull(), "Boolean")
        .when(F.col("R.valueInteger").isNotNull(), "Integer")
        .when(F.size("R.component") > 0, "Component")
        .when(F.col("R.dataAbsentReason").isNotNull(), "DataAbsent")
    )
    out = df.select(
        *_common("OBSERVATION_ID"),
        F.lower(_clean(F.col("R.status"))).alias("STATUS"),
        _clean(category["code"]).alias("CATEGORY_CODE"),
        _clean(F.coalesce(category["display"], category["code"])).alias("CATEGORY_DISPLAY"),
        _clean(code["system"]).alias("CODE_SYSTEM"),
        _clean(code["code"]).alias("CODE"),
        _clean(F.coalesce(code["display"], F.col("R.code.text"))).alias("CODE_DISPLAY"),
        _ref_id(F.col("R.subject.reference"), "Patient").alias("PATIENT_ID"),
        _clean(F.col("R.subject.reference")).alias("SUBJECT_REFERENCE"),
        _ref_id(F.col("R.encounter.reference"), "Encounter").alias("ENCOUNTER_ID"),
        parse_fhir_ts(F.coalesce(F.col("R.effectiveDateTime"), F.col("R.effectivePeriod.start"),
                                 F.col("R.effectiveInstant"))).alias("EFFECTIVE_TS"),
        parse_fhir_ts(F.col("R.issued")).alias("ISSUED_TS"),
        value_type.alias("VALUE_TYPE"),
        value_num.alias("VALUE_NUMERIC"),
        _clean(F.coalesce(F.col("R.valueQuantity.unit"), F.col("R.valueQuantity.code"))).alias("VALUE_UNIT"),
        _clean(F.coalesce(F.col("R.valueString"), vcc["display"], F.col("R.valueCodeableConcept.text"),
                          F.col("R.valueBoolean"))).alias("VALUE_TEXT"),
        _clean(vcc["code"]).alias("VALUE_CODE"),
        _clean(_cc_first_coding(_first(F.col("R.interpretation")))["code"]).alias("INTERPRETATION_CODE"),
        _try_cast(ref_range["low"]["value"], "DOUBLE").alias("REF_RANGE_LOW"),
        _try_cast(ref_range["high"]["value"], "DOUBLE").alias("REF_RANGE_HIGH"),
        F.coalesce(F.size("R.component"), F.lit(0)).alias("COMPONENT_COUNT"),
        _clean(component_summary).alias("COMPONENT_SUMMARY"),
        F.when(F.col("R").isNull(), True).otherwise(False).alias("IS_PARSE_ERROR"),
        *LINEAGE_COLUMNS,
    )
    out = out.withColumn("COMPONENT_COUNT", F.greatest(F.col("COMPONENT_COUNT"), F.lit(0)))
    dq = F.concat_ws(
        ";",
        F.when(F.col("PATIENT_ID").isNull(), F.lit("NO_PATIENT_SUBJECT")),
        F.when(F.col("CODE").isNull(), F.lit("MISSING_CODE")),
        F.when(F.col("EFFECTIVE_TS").isNull(), F.lit("MISSING_EFFECTIVE_TS")),
    )
    return out.withColumn("DQ_ISSUES", F.when(dq == "", None).otherwise(dq))


def transform_condition(bronze_df):
    from pyspark.sql import functions as F

    df = _parsed(bronze_df, CONDITION_SCHEMA)
    code = _cc_first_coding(F.col("R.code"))
    category = _cc_first_coding(_first(F.col("R.category")))
    severity = _cc_first_coding(F.col("R.severity"))
    clinical = F.lower(_clean(_cc_first_coding(F.col("R.clinicalStatus"))["code"]))
    out = df.select(
        *_common("CONDITION_ID"),
        clinical.alias("CLINICAL_STATUS"),
        F.lower(_clean(_cc_first_coding(F.col("R.verificationStatus"))["code"])).alias("VERIFICATION_STATUS"),
        clinical.isin("active", "recurrence", "relapse").alias("IS_ACTIVE"),
        _clean(category["code"]).alias("CATEGORY_CODE"),
        _clean(F.coalesce(category["display"], category["code"])).alias("CATEGORY_DISPLAY"),
        _clean(severity["code"]).alias("SEVERITY_CODE"),
        _clean(F.coalesce(severity["display"], F.col("R.severity.text"))).alias("SEVERITY_DISPLAY"),
        _clean(code["system"]).alias("CODE_SYSTEM"),
        _clean(code["code"]).alias("CODE"),
        _clean(F.coalesce(code["display"], F.col("R.code.text"))).alias("CODE_DISPLAY"),
        _ref_id(F.col("R.subject.reference"), "Patient").alias("PATIENT_ID"),
        _clean(F.col("R.subject.reference")).alias("SUBJECT_REFERENCE"),
        _ref_id(F.col("R.encounter.reference"), "Encounter").alias("ENCOUNTER_ID"),
        parse_fhir_ts(F.coalesce(F.col("R.onsetDateTime"), F.col("R.onsetPeriod.start"))).alias("ONSET_TS"),
        parse_fhir_ts(F.coalesce(F.col("R.abatementDateTime"), F.col("R.abatementPeriod.start"))).alias("ABATEMENT_TS"),
        F.to_date(parse_fhir_ts(F.col("R.recordedDate"))).alias("RECORDED_DATE"),
        _clean(F.col("R.recorder.reference")).alias("RECORDER_REF"),
        _clean(F.col("R.asserter.reference")).alias("ASSERTER_REF"),
        F.when(F.col("R").isNull(), True).otherwise(False).alias("IS_PARSE_ERROR"),
        *LINEAGE_COLUMNS,
    )
    dq = F.concat_ws(
        ";",
        F.when(F.col("PATIENT_ID").isNull(), F.lit("NO_PATIENT_SUBJECT")),
        F.when(F.col("CODE").isNull(), F.lit("MISSING_CODE")),
    )
    return out.withColumn("DQ_ISSUES", F.when(dq == "", None).otherwise(dq))


# Code-level registry: resource -> silver table, business key, transform.
# Operational settings (page size, lookback, order...) live in CONTROL.FHIR_RESOURCE_CONFIG.
RESOURCE_REGISTRY: Dict[str, dict] = {
    "Patient":     {"TABLE": "PATIENT",     "KEY": "PATIENT_ID",     "TRANSFORM": transform_patient},
    "Encounter":   {"TABLE": "ENCOUNTER",   "KEY": "ENCOUNTER_ID",   "TRANSFORM": transform_encounter},
    "Observation": {"TABLE": "OBSERVATION", "KEY": "OBSERVATION_ID", "TRANSFORM": transform_observation},
    "Condition":   {"TABLE": "CONDITION",   "KEY": "CONDITION_ID",   "TRANSFORM": transform_condition},
}

# Columns excluded from the SILVER business hash: lineage, version bookkeeping, SCD columns
NON_HASH_COLUMNS = set(LINEAGE_COLUMNS) | set(SCD_COLUMNS) | {
    "SOURCE_VERSION_ID", "SOURCE_LAST_UPDATED", "SILVER_LOAD_TIMESTAMP",
}


def latest_per_key(df, key_col: str):
    """Deduplicate: newest SOURCE_LAST_UPDATED, then highest version, then latest API call."""
    from pyspark.sql import functions as F, Window

    w = Window.partitionBy(key_col).orderBy(
        F.col("SOURCE_LAST_UPDATED").desc_nulls_last(),
        try_cast_bigint(F.col("SOURCE_VERSION_ID")).desc_nulls_last(),
        F.col("API_CALL_TIMESTAMP").desc_nulls_last(),
    )
    return df.withColumn("_RN", F.row_number().over(w)).where("_RN = 1").drop("_RN")


def add_record_hash(df, exclude: Optional[set] = None, hash_col: str = "RECORD_HASH"):
    """sha2-256 over the business columns (sorted for a stable order)."""
    from pyspark.sql import functions as F

    exclude = set(exclude or NON_HASH_COLUMNS) | {hash_col}
    cols = sorted(c for c in df.columns if c not in exclude)
    return df.withColumn(
        hash_col,
        F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in cols]), 256),
    )


def build_silver_df(bronze_increment_df, resource_name: str):
    reg = RESOURCE_REGISTRY[resource_name]
    deduped = latest_per_key(bronze_increment_df, "RESOURCE_ID")
    return add_record_hash(reg["TRANSFORM"](deduped))


# =====================================================================================
# 8. GENERIC SCD TYPE 2 MERGE
# =====================================================================================

def scd2_merge(
    spark,
    target_path: str,
    src_df,
    key_cols: List[str],
    load_ts: datetime,
    hash_col: str = "RECORD_HASH",
    order_col: Optional[str] = "SOURCE_LAST_UPDATED",
) -> dict:
    """
    SCD2 on Delta (team DIM pattern):
      new key                      -> insert (IS_CURRENT = 1)
      same key, same RECORD_HASH   -> no-op
      same key, new RECORD_HASH    -> expire current row (END_EFFECTIVE_DATE = load_ts, IS_CURRENT = 0)
                                      + insert new version
      incoming older than current  -> ignored (out-of-order guard on order_col)
    Table is created on first load. New source columns are added via schema auto-merge.
    """
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    load_ts_lit = F.lit(load_ts.replace(tzinfo=None) if load_ts.tzinfo else load_ts).cast("timestamp")
    src = (
        src_df.withColumn("BEGIN_EFFECTIVE_DATE", load_ts_lit)
        .withColumn("END_EFFECTIVE_DATE", F.lit(SCD_END_DATE).cast("timestamp"))
        .withColumn("IS_CURRENT", F.lit(True))
    )
    src_count = src.count()

    if not DeltaTable.isDeltaTable(spark, target_path):
        src.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target_path)
        return {"SOURCE_ROWS": src_count, "ROWS_INSERTED": src_count, "ROWS_EXPIRED": 0,
                "ROWS_UNCHANGED": 0, "FIRST_LOAD": True}

    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
    target = DeltaTable.forPath(spark, target_path)

    mk = F.concat_ws("||", *[F.col(k).cast("string") for k in key_cols])
    cur_cols = [F.col(hash_col).alias("_T_HASH")]
    if order_col:
        cur_cols.append(F.col(order_col).alias("_T_ORDER"))
    current = target.toDF().where("IS_CURRENT = true").select(mk.alias("_MK"), *cur_cols)

    joined = src.withColumn("_MK", mk).join(current, "_MK", "left")
    is_new = F.col("_T_HASH").isNull()
    is_changed = F.col("_T_HASH").isNotNull() & (F.col(hash_col) != F.col("_T_HASH"))
    if order_col:
        is_changed = is_changed & (F.col("_T_ORDER").isNull() | F.col(order_col).isNull()
                                   | (F.col(order_col) >= F.col("_T_ORDER")))

    drop_cols = ["_T_HASH"] + (["_T_ORDER"] if order_col else [])
    actionable = joined.where(is_new | is_changed).drop(*drop_cols).cache()
    changed_only = actionable.join(current.select("_MK"), "_MK", "left_semi")

    staged = actionable.unionByName(changed_only.withColumn("_MK", F.lit(None).cast("string")))
    insert_values = {c: f"s.`{c}`" for c in src.columns}
    t_mk = " || '||' || ".join([f"CAST(t.`{k}` AS STRING)" for k in key_cols]) if len(key_cols) > 1 \
        else f"CAST(t.`{key_cols[0]}` AS STRING)"

    (
        target.alias("t")
        .merge(staged.alias("s"), f"{t_mk} = s._MK AND t.IS_CURRENT = true")
        .whenMatchedUpdate(set={"IS_CURRENT": "false", "END_EFFECTIVE_DATE": "s.BEGIN_EFFECTIVE_DATE"})
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )
    actionable.unpersist()

    metrics = target.history(1).select("operationMetrics").collect()[0]["operationMetrics"] or {}
    inserted = int(metrics.get("numTargetRowsInserted", 0))
    expired = int(metrics.get("numTargetRowsUpdated", 0))
    return {"SOURCE_ROWS": src_count, "ROWS_INSERTED": inserted, "ROWS_EXPIRED": expired,
            "ROWS_UNCHANGED": max(src_count - inserted, 0), "FIRST_LOAD": False}


# =====================================================================================
# 9. CONTROL / LOGGING TABLES
# =====================================================================================

def control_schemas():
    from pyspark.sql import types as T

    resource_config = T.StructType([
        T.StructField("RESOURCE_NAME", T.StringType(), False),
        T.StructField("LOAD_ORDER", T.IntegerType(), False),
        T.StructField("IS_ACTIVE", T.BooleanType(), False),
        T.StructField("PAGE_SIZE", T.IntegerType(), False),
        T.StructField("MAX_PAGES_PER_WINDOW", T.IntegerType(), False),
        T.StructField("LOOKBACK_DAYS", T.IntegerType(), False),
        T.StructField("OVERLAP_MINUTES", T.IntegerType(), False),
        T.StructField("EXTRA_SEARCH_PARAMS", T.StringType(), True),
        T.StructField("LAST_EXTRACT_WATERMARK", T.TimestampType(), True),
        T.StructField("LAST_SILVER_WATERMARK", T.TimestampType(), True),
        T.StructField("LAST_RUN_ID", T.StringType(), True),
        T.StructField("LAST_RUN_STATUS", T.StringType(), True),
        T.StructField("UPDATED_TIMESTAMP", T.TimestampType(), True),
    ])
    api_call_log = T.StructType([
        T.StructField("RUN_ID", T.StringType(), False),
        T.StructField("PIPELINE_RUN_ID", T.StringType(), True),
        T.StructField("RESOURCE_NAME", T.StringType(), False),
        T.StructField("WINDOW_DATE", T.DateType(), True),
        T.StructField("WINDOW_START_TS", T.TimestampType(), True),
        T.StructField("WINDOW_END_TS", T.TimestampType(), True),
        T.StructField("PAGE_NUMBER", T.IntegerType(), True),
        T.StructField("API_URL_OR_PARAMS", T.StringType(), True),
        T.StructField("HTTP_STATUS", T.IntegerType(), True),
        T.StructField("ENTRY_COUNT", T.IntegerType(), True),
        T.StructField("BUNDLE_TOTAL", T.LongType(), True),
        T.StructField("NEXT_PAGE_URL", T.StringType(), True),
        T.StructField("EXTRACTION_TIMESTAMP", T.TimestampType(), True),
        T.StructField("API_CALL_TIMESTAMP", T.TimestampType(), True),
        T.StructField("RESPONSE_SAVED_TIMESTAMP", T.TimestampType(), True),
        T.StructField("DURATION_MS", T.LongType(), True),
        T.StructField("RAW_FILE_PATH", T.StringType(), True),
        T.StructField("RESPONSE_FORMAT", T.StringType(), True),
        T.StructField("IS_TRUNCATED", T.BooleanType(), True),
        T.StructField("ERROR_MESSAGE", T.StringType(), True),
    ])
    load_log = T.StructType([
        T.StructField("RUN_ID", T.StringType(), False),
        T.StructField("PIPELINE_RUN_ID", T.StringType(), True),
        T.StructField("RESOURCE_NAME", T.StringType(), False),
        T.StructField("LAYER", T.StringType(), False),
        T.StructField("TARGET_TABLE", T.StringType(), False),
        T.StructField("SOURCE_ROWS", T.LongType(), True),
        T.StructField("ROWS_INSERTED", T.LongType(), True),
        T.StructField("ROWS_EXPIRED", T.LongType(), True),
        T.StructField("ROWS_UNCHANGED", T.LongType(), True),
        T.StructField("START_TIMESTAMP", T.TimestampType(), True),
        T.StructField("END_TIMESTAMP", T.TimestampType(), True),
        T.StructField("STATUS", T.StringType(), False),
        T.StructField("ERROR_MESSAGE", T.StringType(), True),
    ])
    return {TBL_RESOURCE_CONFIG: resource_config, TBL_API_CALL_LOG: api_call_log, TBL_LOAD_LOG: load_log}


def _naive(ts):
    """Spark TimestampType wants naive UTC datetimes."""
    if isinstance(ts, datetime) and ts.tzinfo is not None:
        return ts.astimezone(timezone.utc).replace(tzinfo=None)
    return ts


def rows_to_df(spark, rows: List[dict], schema):
    clean = [{k: _naive(v) for k, v in r.items()} for r in rows]
    return spark.createDataFrame([tuple(r.get(f.name) for f in schema.fields) for r in clean], schema)


def append_rows(spark, env: FhirEnv, table: str, rows: List[dict]):
    if not rows:
        return
    schema = control_schemas()[table]
    rows_to_df(spark, rows, schema).write.format("delta").mode("append").save(
        env.table_path(CONTROL_SCHEMA, table))


def get_resource_config(spark, env: FhirEnv, resource_name: str) -> dict:
    from pyspark.sql import functions as F

    rows = (
        spark.read.format("delta").load(env.table_path(CONTROL_SCHEMA, TBL_RESOURCE_CONFIG))
        .where(F.col("RESOURCE_NAME") == resource_name).collect()
    )
    if not rows:
        raise ValueError(f"{resource_name} not found in CONTROL.{TBL_RESOURCE_CONFIG} - run NB_FHIR_00_SETUP")
    cfg = rows[0].asDict()
    if not cfg["IS_ACTIVE"]:
        raise ValueError(f"{resource_name} is inactive in CONTROL.{TBL_RESOURCE_CONFIG}")
    if resource_name not in RESOURCE_REGISTRY:
        raise ValueError(f"No transform registered for {resource_name}")
    return cfg


def update_resource_config(spark, env: FhirEnv, resource_name: str, updates: dict):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    tbl = DeltaTable.forPath(spark, env.table_path(CONTROL_SCHEMA, TBL_RESOURCE_CONFIG))
    set_expr = {k: (F.lit(_naive(v)) if v is not None else F.lit(None)) for k, v in updates.items()}
    set_expr["UPDATED_TIMESTAMP"] = F.current_timestamp()
    tbl.update(condition=F.col("RESOURCE_NAME") == resource_name, set=set_expr)


BRONZE_TABLE_DDL = (
    "RESOURCE_ID STRING, RESOURCE_TYPE STRING, SOURCE_VERSION_ID STRING, SOURCE_LAST_UPDATED TIMESTAMP, "
    "FULL_URL STRING, RESOURCE_JSON STRING, RECORD_HASH STRING, RUN_ID STRING, WINDOW_DATE DATE, PAGE_NUMBER INT, "
    "API_URL_OR_PARAMS STRING, EXTRACTION_TIMESTAMP TIMESTAMP, API_CALL_TIMESTAMP TIMESTAMP, "
    "RESPONSE_SAVED_TIMESTAMP TIMESTAMP, RESPONSE_FORMAT STRING, RAW_FILE_PATH STRING, BRONZE_LOAD_TIMESTAMP TIMESTAMP"
)


def _with_scd_columns(df):
    from pyspark.sql import functions as F

    return (df.withColumn("BEGIN_EFFECTIVE_DATE", F.lit(None).cast("timestamp"))
              .withColumn("END_EFFECTIVE_DATE", F.lit(None).cast("timestamp"))
              .withColumn("IS_CURRENT", F.lit(None).cast("boolean")))


def empty_layer_dfs(spark, resource_name: str):
    """Empty BRONZE / SILVER DataFrames with the exact schemas the loads produce."""
    from pyspark.sql import functions as F

    bronze = spark.createDataFrame([], BRONZE_TABLE_DDL)
    silver = build_silver_df(bronze, resource_name).withColumn(
        "SILVER_LOAD_TIMESTAMP", F.lit(None).cast("timestamp"))
    return _with_scd_columns(bronze), _with_scd_columns(silver)


def ensure_layer_tables(spark, env: FhirEnv):
    """Create empty BRONZE/SILVER Delta tables so warehouse STG views can be deployed before the first load."""
    from delta.tables import DeltaTable

    for resource, reg in RESOURCE_REGISTRY.items():
        bronze, silver = empty_layer_dfs(spark, resource)
        for schema, df in ((BRONZE_SCHEMA, bronze), (SILVER_SCHEMA, silver)):
            path = env.table_path(schema, reg["TABLE"])
            if not DeltaTable.isDeltaTable(spark, path):
                df.write.format("delta").save(path)


def ensure_control_tables(spark, env: FhirEnv):
    from delta.tables import DeltaTable

    for table, schema in control_schemas().items():
        path = env.table_path(CONTROL_SCHEMA, table)
        if not DeltaTable.isDeltaTable(spark, path):
            spark.createDataFrame([], schema).write.format("delta").save(path)


def seed_resource_config(spark, env: FhirEnv, config_rows: List[dict]):
    """Upsert static settings; never resets watermarks of existing rows."""
    from delta.tables import DeltaTable

    schema = control_schemas()[TBL_RESOURCE_CONFIG]
    src = rows_to_df(spark, config_rows, schema)
    static_cols = ["LOAD_ORDER", "IS_ACTIVE", "PAGE_SIZE", "MAX_PAGES_PER_WINDOW", "LOOKBACK_DAYS",
                   "OVERLAP_MINUTES", "EXTRA_SEARCH_PARAMS"]
    (
        DeltaTable.forPath(spark, env.table_path(CONTROL_SCHEMA, TBL_RESOURCE_CONFIG)).alias("t")
        .merge(src.alias("s"), "t.RESOURCE_NAME = s.RESOURCE_NAME")
        .whenMatchedUpdate(set={c: f"s.{c}" for c in static_cols})
        .whenNotMatchedInsertAll()
        .execute()
    )
