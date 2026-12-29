#!/usr/bin/env python3
"""Download a small, rate-limited batch from the TUNAGU-data catalog,
score it with Harunobu (AI disabled), and append summary Parquet parts.

Parquet files are stored base64-encoded (*.parquet.b64) because the
available GitHub write path accepts UTF-8 text snapshots only.  The
decoded bytes are ordinary Parquet; see docs/operations.md.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

os.environ.setdefault("HARUNOBU_AI_DISABLED", "1")

import pyarrow as pa
import pyarrow.parquet as pq

JST = timezone(timedelta(hours=9))
REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CATALOG_DIR = Path.home() / "workspace/work/tunagu/repo/resource/org"
USER_AGENT = (
    "estat-machine-readability/0.1 "
    "(+https://github.com/tsutomu-nagano/estat-machine-readability; "
    "rate-limited machine-readability evaluation)"
)
STOP_HTTP_CODES = {403, 429, 503}
CATALOG_COLUMNS = [
    "STATCODE", "STATNAME", "KIKANCODE", "KIKANNAME", "SURVEY_DATE",
    "LANDING_PAGE", "TABLE_NO", "TABLE_NAME", "@id", "URL", "FORMAT",
]

FILE_SCHEMA = pa.schema([
    ("statcode", pa.string()), ("statname", pa.string()),
    ("kikancode", pa.string()), ("kikanname", pa.string()),
    ("resource_id", pa.string()), ("stat_inf_id", pa.string()),
    ("file_kind", pa.string()), ("table_no", pa.string()),
    ("table_name", pa.string()), ("survey_date", pa.string()),
    ("landing_page", pa.string()), ("download_url", pa.string()),
    ("catalog_format", pa.string()), ("original_format", pa.string()),
    ("converted", pa.bool_()), ("status", pa.string()),
    ("error", pa.string()), ("attempts", pa.int64()),
    ("source_size", pa.int64()), ("source_sha256", pa.string()),
    ("sheet_count", pa.int64()), ("area_count", pa.int64()),
    ("l1_score", pa.int64()), ("l1_passed", pa.int64()), ("l1_total", pa.int64()),
    ("l1_forced_zero", pa.bool_()),
    ("l2_score", pa.int64()), ("l2_passed", pa.int64()), ("l2_total", pa.int64()),
    ("l2_forced_zero", pa.bool_()),
    ("l3_score", pa.int64()), ("l3_passed", pa.int64()), ("l3_total", pa.int64()),
    ("l3_forced_zero", pa.bool_()),
    ("failed_rules", pa.list_(pa.string())),
    ("forced_zero_rules", pa.list_(pa.string())),
    ("harunobu_version", pa.string()), ("harunobu_mode", pa.string()),
    ("ai_disabled", pa.bool_()), ("converter", pa.string()),
    ("evaluated_at", pa.string()),
])

RULE_SCHEMA = pa.schema([
    ("statcode", pa.string()), ("resource_id", pa.string()),
    ("stat_inf_id", pa.string()), ("rule_id", pa.string()),
    ("level", pa.int64()), ("severity", pa.string()),
    ("applicable_area_count", pa.int64()), ("passed_area_count", pa.int64()),
    ("failed_area_count", pa.int64()), ("skipped_area_count", pa.int64()),
    ("violation_count", pa.int64()),
    ("message_examples", pa.list_(pa.string())),
    ("violation_examples", pa.list_(pa.string())),
])

SURVEY_SCHEMA = pa.schema([
    ("statcode", pa.string()), ("statname", pa.string()),
    ("kikancode", pa.string()), ("kikanname", pa.string()),
    ("target_count", pa.int64()), ("target_count_excluding_rep", pa.int64()),
    ("attempted_count", pa.int64()),
    ("succeeded_count", pa.int64()), ("failed_count", pa.int64()),
    ("coverage", pa.float64()),
    ("l1_mean", pa.float64()), ("l1_median", pa.float64()),
    ("l2_mean", pa.float64()), ("l2_median", pa.float64()),
    ("l3_mean", pa.float64()), ("l3_median", pa.float64()),
    ("forced_zero_rate", pa.float64()), ("converted_count", pa.int64()),
    ("original_xls_count", pa.int64()), ("original_xlsx_count", pa.int64()),
    ("latest_survey_date", pa.string()),
])


def now_iso() -> str:
    return datetime.now(JST).isoformat(timespec="seconds")


def clean(value) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def parse_stat_inf_id(url: str | None) -> tuple[str | None, str | None]:
    if not url:
        return None, None
    query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    stat_inf_id = (query.get("statInfId") or [None])[0]
    file_kind = (query.get("fileKind") or [None])[0]
    return stat_inf_id, file_kind


def detect_format(path: Path) -> str | None:
    with path.open("rb") as fh:
        head = fh.read(8)
    if head.startswith(b"\xd0\xcf\x11\xe0"):
        return "xls"
    if head.startswith(b"PK"):
        try:
            with zipfile.ZipFile(path) as zf:
                names = set(zf.namelist())
            if "xl/workbook.xml" not in names:
                return None
            # Macro-enabled workbooks carry vbaProject.bin.
            return "xlsm" if "xl/vbaProject.bin" in names else "xlsx"
        except zipfile.BadZipFile:
            return None
    return None


def parquet_bytes(rows: list[dict], schema: pa.Schema) -> bytes:
    table = pa.Table.from_pylist(rows, schema=schema)
    sink = io.BytesIO()
    pq.write_table(table, sink, compression="zstd")
    return sink.getvalue()


def write_b64_parquet(path: Path, rows: list[dict], schema: pa.Schema) -> dict:
    raw = parquet_bytes(rows, schema)
    encoded = base64.encodebytes(raw).decode("ascii")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(encoded, encoding="ascii")
    tmp.replace(path)
    return {
        "path": str(path.relative_to(REPO_ROOT)),
        "rows": len(rows),
        "parquet_bytes": len(raw),
        "encoded_bytes": len(encoded.encode("ascii")),
        "sha256": hashlib.sha256(raw).hexdigest(),
    }


def read_b64_parquet(path: Path) -> list[dict]:
    raw = base64.b64decode(path.read_text(encoding="ascii"))
    return pq.read_table(io.BytesIO(raw)).to_pylist()


def existing_parts(kind: str) -> list[Path]:
    return sorted((REPO_ROOT / "data" / kind).glob("statcode=*/part-*.parquet.b64"))


def load_existing_files() -> list[dict]:
    rows: list[dict] = []
    for part in existing_parts("files"):
        rows.extend(read_b64_parquet(part))
    return rows


def next_part_number(kind: str, statcode: str) -> int:
    directory = REPO_ROOT / "data" / kind / f"statcode={statcode}"
    numbers = []
    for path in directory.glob("part-*.parquet.b64"):
        match = re.match(r"part-(\d+)\.parquet\.b64$", path.name)
        if match:
            numbers.append(int(match.group(1)))
    return max(numbers, default=0) + 1


def load_catalog(catalog_dir: Path) -> tuple[list[dict], list[dict]]:
    """Return (excel resources in statcode order, survey metadata)."""
    resources: list[dict] = []
    surveys: list[dict] = []
    for path in sorted(catalog_dir.glob("*_catalog.parquet")):
        table = pq.read_table(path, columns=CATALOG_COLUMNS)
        rows = table.to_pylist()
        excel = [r for r in rows if clean(r.get("FORMAT")) in ("XLS", "XLS_REP")]
        if not excel:
            continue
        first = excel[0]
        surveys.append({
            "statcode": clean(first.get("STATCODE")),
            "statname": clean(first.get("STATNAME")),
            "kikancode": clean(first.get("KIKANCODE")),
            "kikanname": clean(first.get("KIKANNAME")),
            "target_count": len(excel),
            "target_count_excluding_rep": sum(
                1 for r in excel if clean(r.get("FORMAT")) == "XLS"
            ),
            "latest_survey_date": max(
                (clean(r.get("SURVEY_DATE")) or "" for r in excel), default=""
            ) or None,
        })
        resources.extend(excel)
    surveys.sort(key=lambda s: s["statcode"] or "")
    return resources, surveys


class StopBatch(Exception):
    pass


def download(url: str, dest: Path, timeout: float, max_bytes: int) -> tuple[int, str]:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != "https" or parsed.hostname != "www.e-stat.go.jp":
        raise ValueError(f"unexpected download host: {parsed.hostname}")
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    digest = hashlib.sha256()
    total = 0
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            length = response.headers.get("Content-Length")
            if length and int(length) > max_bytes:
                raise ValueError(f"too_large: content-length {length}")
            with dest.open("wb") as fh:
                while True:
                    chunk = response.read(1024 * 256)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > max_bytes:
                        raise ValueError(f"too_large: exceeded {max_bytes} bytes")
                    digest.update(chunk)
                    fh.write(chunk)
    except urllib.error.HTTPError as exc:
        if exc.code in STOP_HTTP_CODES:
            raise StopBatch(f"HTTP {exc.code}; stopping batch to avoid load") from exc
        raise ValueError(f"HTTP {exc.code}") from exc
    return total, digest.hexdigest()


def convert_xls(path: Path, workdir: Path, timeout: float) -> Path:
    outdir = workdir / "converted"
    outdir.mkdir(parents=True, exist_ok=True)
    profile = workdir / "lo-profile"
    command = [
        "soffice", "--headless", "--norestore",
        f"-env:UserInstallation=file://{profile}",
        "--convert-to", "xlsx", "--outdir", str(outdir), str(path),
    ]
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
    converted = outdir / (path.stem + ".xlsx")
    if result.returncode != 0 or not converted.exists():
        detail = (result.stderr or result.stdout or "").strip()[:400]
        raise RuntimeError(f"LibreOffice conversion failed: {detail}")
    return converted


SEVERITY_RANK = {"info": 0, "minor": 1, "major": 2, "critical": 3, "fatal": 4}


def analyze_one(path: str) -> dict:
    """Run Harunobu in this process (invoked as a subprocess per file)."""
    os.environ["HARUNOBU_AI_DISABLED"] = "1"
    # 巨大ファイルでメモリを使い切ってランナーごと落とされないよう、
    # 解析プロセス自身に上限を付ける。超えたファイルは失敗として記録される。
    try:
        import resource
        limit = int(os.environ.get("HARUNOBU_MEMORY_GB", "6")) * 1024 * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_DATA, (limit, limit))
    except Exception:
        pass
    import threading
    threading.stack_size(2 * 1024 * 1024)
    import harunobu
    from harunobu.core.scorer import LevelScorer

    result = harunobu.analyze(path, harunobu.Config(mode="thorough"))
    scoring = LevelScorer().score_analysis(result)
    levels = {}
    for level in (1, 2, 3):
        score = scoring.per_level[level]
        levels[str(level)] = {
            "score": score.score,
            "passed": score.passed,
            "total": score.total,
            "forced_zero": score.forced_zero,
            "failed_rules": sorted({f.rule_id for f in score.failed_rules}),
            "forced_zero_rules": sorted({f.rule_id for f in score.forced_zero_rules}),
        }
    rules: dict[str, dict] = {}
    area_count = 0
    for sheet in result.sheets:
        for table in sheet.tables:
            area_count += 1
            for level_dict in (table.mr_result.level1, table.mr_result.level2, table.mr_result.level3):
                for rule_id, check in level_dict.items():
                    entry = rules.setdefault(rule_id, {
                        "rule_id": rule_id,
                        "level": int(rule_id[1]),
                        "severity": None,
                        "applicable_area_count": 0,
                        "passed_area_count": 0,
                        "failed_area_count": 0,
                        "skipped_area_count": 0,
                        "violation_count": 0,
                        "message_examples": [],
                        "violation_examples": [],
                    })
                    severity = check.effective_severity.value
                    if entry["severity"] is None or SEVERITY_RANK.get(severity, 0) > SEVERITY_RANK.get(entry["severity"], 0):
                        entry["severity"] = severity
                    if check.confidence == 0:
                        entry["skipped_area_count"] += 1
                        continue
                    entry["applicable_area_count"] += 1
                    if check.passed:
                        entry["passed_area_count"] += 1
                    else:
                        entry["failed_area_count"] += 1
                    entry["violation_count"] += len(check.violations)
                    message = (check.message or "").strip()
                    if message and message not in entry["message_examples"] and len(entry["message_examples"]) < 3:
                        entry["message_examples"].append(message[:500])
                    for violation in check.violations:
                        example = f"{violation.sheet}!{violation.cell_range}: {violation.description}"[:500]
                        if example not in entry["violation_examples"] and len(entry["violation_examples"]) < 3:
                            entry["violation_examples"].append(example)
    return {
        "harunobu_version": harunobu.__version__,
        "sheet_count": result.file_meta.sheet_count,
        "area_count": area_count,
        "levels": levels,
        "rules": [rules[key] for key in sorted(rules)],
    }


def run_analyze_subprocess(path: Path, timeout: float, large: bool = False) -> dict:
    # Large files run alone (see AnalysisGate), so they may use most of
    # the runner's memory; small files keep the tighter cap.
    env = dict(os.environ, HARUNOBU_AI_DISABLED="1",
               HARUNOBU_MEMORY_GB="14" if large else "6")
    result = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), "--analyze-one", str(path)],
        capture_output=True, text=True, timeout=timeout, env=env,
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()[-500:]
        raise RuntimeError(f"Harunobu failed: {detail}")
    return json.loads(result.stdout)


def base_row(resource: dict, attempts: int = 1) -> dict:
    url = clean(resource.get("URL"))
    stat_inf_id, file_kind = parse_stat_inf_id(url)
    return {
        "statcode": clean(resource.get("STATCODE")),
        "statname": clean(resource.get("STATNAME")),
        "kikancode": clean(resource.get("KIKANCODE")),
        "kikanname": clean(resource.get("KIKANNAME")),
        "resource_id": clean(resource.get("@id")),
        "stat_inf_id": stat_inf_id,
        "file_kind": file_kind,
        "table_no": clean(resource.get("TABLE_NO")),
        "table_name": clean(resource.get("TABLE_NAME")),
        "survey_date": clean(resource.get("SURVEY_DATE")),
        "landing_page": clean(resource.get("LANDING_PAGE")),
        "download_url": url,
        "catalog_format": clean(resource.get("FORMAT")),
        "original_format": None,
        "converted": False,
        "status": "failed",
        "error": None,
        "attempts": attempts,
        "source_size": None,
        "source_sha256": None,
        "sheet_count": None,
        "area_count": None,
        "l1_score": None, "l1_passed": None, "l1_total": None, "l1_forced_zero": None,
        "l2_score": None, "l2_passed": None, "l2_total": None, "l2_forced_zero": None,
        "l3_score": None, "l3_passed": None, "l3_total": None, "l3_forced_zero": None,
        "failed_rules": [],
        "forced_zero_rules": [],
        "harunobu_version": None,
        "harunobu_mode": "thorough",
        "ai_disabled": True,
        "converter": None,
        "evaluated_at": now_iso(),
    }


def download_resource(resource: dict, args, attempts: int = 1):
    """Download one file (called sequentially from the main thread).

    Returns (row, workdir, target, original_format, timings, started, early)
    where early is a finished (row, rule_rows, timings) for failures that
    need no analysis, else None.  The caller owns workdir cleanup when
    early is None (finish_resource cleans up).
    """
    row = base_row(resource, attempts)
    timings: dict[str, float | None] = {"download_sec": None, "convert_sec": None, "analyze_sec": None}
    process_started = time.monotonic()
    workdir = Path(tempfile.mkdtemp(prefix="estat-mr-"))
    downloaded = workdir / "download.bin"
    try:
        phase_started = time.monotonic()
        try:
            size, digest = download(row["download_url"], downloaded, args.download_timeout, args.max_bytes)
        finally:
            timings["download_sec"] = round(time.monotonic() - phase_started, 3)
    except StopBatch:
        shutil.rmtree(workdir, ignore_errors=True)
        raise
    except Exception as exc:
        early = failure_result(row, exc, timings, process_started)
        shutil.rmtree(workdir, ignore_errors=True)
        return row, None, None, None, timings, process_started, early
    row["source_size"] = size
    row["source_sha256"] = digest
    original_format = detect_format(downloaded)
    if original_format is None:
        row["status"] = "bad_content"
        row["error"] = "downloaded content is not XLS/XLSX/XLSM"
        timings["total_sec"] = round(time.monotonic() - process_started, 3)
        shutil.rmtree(workdir, ignore_errors=True)
        return row, None, None, None, timings, process_started, (row, [], timings)
    row["original_format"] = original_format
    target = workdir / f"input.{original_format}"
    downloaded.replace(target)
    return row, workdir, target, original_format, timings, process_started, None


def failure_result(row: dict, exc: Exception, timings: dict, process_started: float):
    if isinstance(exc, subprocess.TimeoutExpired):
        row["status"] = "timeout"
        row["error"] = f"{exc.cmd[0]} timed out after {exc.timeout}s"[:500]
    else:
        message = str(exc)
        if message.startswith("too_large"):
            row["status"] = "too_large"
        elif re.fullmatch(r"HTTP \d{3}", message):
            code = int(message.removeprefix("HTTP "))
            # Transient server errors are retryable; other HTTP errors
            # (for example a removed file) are treated as permanent.
            row["status"] = "failed" if code in {408, 425, 500, 502, 504} else f"http_{code}"
        else:
            row["status"] = "failed"
        row["error"] = f"{type(exc).__name__}: {exc}"[:500]
    timings["total_sec"] = round(time.monotonic() - process_started, 3)
    return row, [], timings


LARGE_FILE_BYTES = 15 * 1024 * 1024


class AnalysisGate:
    """Small files run in parallel; a large file runs alone.

    Large files are not skipped or deferred: the downloaded file stays in
    its temp dir and waits for the gate, so nothing needs to be kept
    beyond the batch.  A waiting large file blocks new small files so it
    cannot starve.
    """

    def __init__(self):
        self._cond = threading.Condition()
        self._active = 0
        self._large_active = False
        self._large_waiting = 0

    def acquire(self, large: bool):
        with self._cond:
            if large:
                self._large_waiting += 1
                try:
                    while self._active > 0 or self._large_active:
                        self._cond.wait()
                finally:
                    self._large_waiting -= 1
                self._large_active = True
            else:
                while self._large_active or self._large_waiting > 0:
                    self._cond.wait()
            self._active += 1

    def release(self, large: bool):
        with self._cond:
            self._active -= 1
            if large:
                self._large_active = False
            self._cond.notify_all()


def finish_resource(row: dict, workdir: Path, target: Path, original_format: str,
                    args, timings: dict, process_started: float) -> tuple[dict, list[dict], dict]:
    """Convert + analyze one downloaded file (worker thread; subprocesses)."""
    rule_rows: list[dict] = []
    try:
        try:
            if original_format == "xls":
                phase_started = time.monotonic()
                try:
                    target = convert_xls(target, workdir, args.convert_timeout)
                finally:
                    timings["convert_sec"] = round(time.monotonic() - phase_started, 3)
                row["converted"] = True
                row["converter"] = "LibreOffice headless (XLS to XLSX)"
            phase_started = time.monotonic()
            try:
                analysis = run_analyze_subprocess(target, args.analyze_timeout, large=(row.get("source_size") or 0) >= LARGE_FILE_BYTES)
            finally:
                timings["analyze_sec"] = round(time.monotonic() - phase_started, 3)
        except Exception as exc:  # per-file failures are recorded, not fatal
            return failure_result(row, exc, timings, process_started)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    row["status"] = "succeeded"
    row["harunobu_version"] = analysis["harunobu_version"]
    row["sheet_count"] = analysis["sheet_count"]
    row["area_count"] = analysis["area_count"]
    failed: set[str] = set()
    forced: set[str] = set()
    for level in (1, 2, 3):
        values = analysis["levels"][str(level)]
        row[f"l{level}_score"] = values["score"]
        row[f"l{level}_passed"] = values["passed"]
        row[f"l{level}_total"] = values["total"]
        row[f"l{level}_forced_zero"] = values["forced_zero"]
        failed.update(values["failed_rules"])
        forced.update(values["forced_zero_rules"])
    row["failed_rules"] = sorted(failed)
    row["forced_zero_rules"] = sorted(forced)
    for rule in analysis["rules"]:
        rule_rows.append({
            "statcode": row["statcode"],
            "resource_id": row["resource_id"],
            "stat_inf_id": row["stat_inf_id"],
            **rule,
        })
    timings["total_sec"] = round(time.monotonic() - process_started, 3)
    return row, rule_rows, timings


def latest_rows(rows: list[dict]) -> list[dict]:
    """Collapse appended retry history to the newest row per resource."""
    latest: dict[str, dict] = {}
    for row in rows:
        resource_id = row["resource_id"]
        previous = latest.get(resource_id)
        if previous is None or (row.get("evaluated_at") or "") >= (previous.get("evaluated_at") or ""):
            latest[resource_id] = row
    return list(latest.values())


def is_retryable(row: dict) -> bool:
    if row.get("status") not in ("failed", "timeout"):
        return False
    if (row.get("attempts") or 1) >= 3:
        return False
    evaluated_at = row.get("evaluated_at")
    if not evaluated_at:
        return True
    try:
        last = datetime.fromisoformat(evaluated_at)
    except ValueError:
        return True
    return datetime.now(JST) - last >= timedelta(days=1)


def survey_rows(surveys: list[dict], file_rows: list[dict]) -> list[dict]:
    by_statcode: dict[str, list[dict]] = defaultdict(list)
    for row in file_rows:
        by_statcode[row["statcode"]].append(row)
    output = []
    for survey in surveys:
        rows = by_statcode.get(survey["statcode"], [])
        succeeded = [r for r in rows if r["status"] == "succeeded"]

        def mean_median(key):
            values = [r[key] for r in succeeded if r.get(key) is not None]
            if not values:
                return None, None
            return round(statistics.fmean(values), 3), float(statistics.median(values))

        l1_mean, l1_median = mean_median("l1_score")
        l2_mean, l2_median = mean_median("l2_score")
        l3_mean, l3_median = mean_median("l3_score")
        forced = sum(
            1 for r in succeeded
            if r.get("l1_forced_zero") or r.get("l2_forced_zero") or r.get("l3_forced_zero")
        )
        output.append({
            **survey,
            "attempted_count": len(rows),
            "succeeded_count": len(succeeded),
            "failed_count": len(rows) - len(succeeded),
            "coverage": round(len(rows) / survey["target_count"], 6) if survey["target_count"] else None,
            "l1_mean": l1_mean, "l1_median": l1_median,
            "l2_mean": l2_mean, "l2_median": l2_median,
            "l3_mean": l3_mean, "l3_median": l3_median,
            "forced_zero_rate": round(forced / len(succeeded), 6) if succeeded else None,
            "converted_count": sum(1 for r in rows if r.get("converted")),
            "original_xls_count": sum(1 for r in rows if r.get("original_format") == "xls"),
            "original_xlsx_count": sum(1 for r in rows if r.get("original_format") in ("xlsx", "xlsm")),
        })
    return output


def write_manifest(surveys: list[dict], file_rows: list[dict], args, stopped_reason: str | None, archived_attempted_total: int = 0) -> Path:
    parts = []
    for kind in ("files", "rule_results"):
        for part in existing_parts(kind):
            raw = base64.b64decode(part.read_text(encoding="ascii"))
            rows = pq.read_metadata(io.BytesIO(raw)).num_rows
            parts.append({
                "kind": kind,
                "statcode": part.parent.name.removeprefix("statcode="),
                "path": str(part.relative_to(REPO_ROOT)),
                "rows": rows,
                "parquet_bytes": len(raw),
                "encoded_bytes": part.stat().st_size,
                "sha256": hashlib.sha256(raw).hexdigest(),
            })
    statuses = Counter(r["status"] for r in file_rows)
    manifest = {
        "schema_version": 1,
        "updated_at": now_iso(),
        "catalog_source": "tsutomu-nagano/TUNAGU-data resource/org",
        "catalog_snapshot": args.catalog_snapshot,
        "target_total": sum(s["target_count"] for s in surveys),
        "target_total_excluding_rep": sum(
            s.get("target_count_excluding_rep") or 0 for s in surveys
        ),
        "attempted_total": len(file_rows),
        "archived_attempted_total": archived_attempted_total,
        "status_counts": dict(sorted(statuses.items())),
        "harunobu_mode": "thorough",
        "ai_disabled": True,
        "download_policy": {
            "concurrency": 1,
            "min_interval_seconds": args.min_interval,
            "max_bytes_per_file": args.max_bytes,
            "stop_http_codes": sorted(STOP_HTTP_CODES),
        },
        "last_batch_stopped_reason": stopped_reason,
        "encoding": "Parquet bytes base64-encoded as *.parquet.b64",
        "parts": parts,
    }
    path = REPO_ROOT / "data" / "manifest.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)
    return path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog-dir", type=Path, default=Path(os.environ.get("ESTAT_CATALOG_DIR", DEFAULT_CATALOG_DIR)))
    parser.add_argument("--catalog-snapshot", default="2026-08-13")
    parser.add_argument("--limit", type=int, default=500)
    parser.add_argument("--min-interval", type=float, default=2.0,
                        help="minimum seconds between download starts")
    parser.add_argument("--max-bytes", type=int, default=50 * 1024 * 1024)
    parser.add_argument("--download-timeout", type=float, default=60)
    parser.add_argument("--convert-timeout", type=float, default=180)
    parser.add_argument("--analyze-timeout", type=float, default=300)
    parser.add_argument("--analyze-workers", type=int, default=2,
                        help="parallel convert/analyze workers; downloads stay sequential")
    parser.add_argument("--changed-out", type=Path)
    parser.add_argument("--analyze-one", metavar="PATH")
    parser.add_argument("--retry-failed", action="store_true",
                        help="also reprocess previously failed/timeout files (off by default)")
    parser.add_argument("--aggregate-only", action="store_true",
                        help="regenerate surveys/manifest from existing parts without downloading")
    args = parser.parse_args()

    if args.analyze_one:
        print(json.dumps(analyze_one(args.analyze_one), ensure_ascii=False))
        return 0

    if args.limit < 1:
        parser.error("--limit must be positive")
    if args.min_interval < 0:
        parser.error("--min-interval must not be negative")

    resources, surveys = load_catalog(args.catalog_dir)
    existing = latest_rows(load_existing_files())
    existing_by_id = {r["resource_id"]: r for r in existing}
    pending = [
        r for r in resources
        if clean(r.get("@id")) not in existing_by_id
        or (args.retry_failed and is_retryable(existing_by_id[clean(r.get("@id"))]))
    ]
    batch = [] if args.aggregate_only else pending[:args.limit]
    print(json.dumps({
        "target_total": len(resources),
        "already_attempted": len(existing),
        "pending": len(pending),
        "batch": len(batch),
        "min_interval_seconds": args.min_interval,
    }, ensure_ascii=False), flush=True)

    new_files: list[dict] = []
    new_rules: list[dict] = []
    stopped_reason = None
    last_start = 0.0

    def collect(index: int, started_at: str, result) -> None:
        row, rule_rows, timings = result
        new_files.append(row)
        new_rules.extend(rule_rows)
        print(json.dumps({
            "time": started_at,
            "i": index, "of": len(batch), "statcode": row["statcode"],
            "resource_id": row["resource_id"], "status": row["status"],
            "original_format": row["original_format"], "converted": row["converted"],
            "scores": [row["l1_score"], row["l2_score"], row["l3_score"]],
            "download_sec": timings["download_sec"],
            "convert_sec": timings["convert_sec"],
            "analyze_sec": timings["analyze_sec"],
            "total_sec": timings["total_sec"],
            "error": row["error"],
        }, ensure_ascii=False), flush=True)

    # Downloads stay sequential with the min start interval; conversion and
    # Harunobu analysis (subprocesses) run in parallel workers.  In-flight
    # files are capped to bound disk/memory.
    workers = max(1, args.analyze_workers)
    in_flight_cap = threading.Semaphore(workers + 2)
    gate = AnalysisGate()
    futures: dict = {}
    with ThreadPoolExecutor(max_workers=workers) as executor:
        for index, resource in enumerate(batch, start=1):
            in_flight_cap.acquire()
            wait = args.min_interval - (time.monotonic() - last_start)
            if last_start and wait > 0:
                time.sleep(wait)
            last_start = time.monotonic()
            started_at = now_iso()
            try:
                previous = existing_by_id.get(clean(resource.get("@id")))
                row, workdir, target, original_format, timings, started, early = download_resource(
                    resource, args, (previous.get("attempts") or 0) + 1 if previous else 1)
            except StopBatch as exc:
                in_flight_cap.release()
                stopped_reason = str(exc)
                print(f"STOP: {stopped_reason}", flush=True)
                break
            if early is not None:
                in_flight_cap.release()
                collect(index, started_at, early)
            else:
                def job(row=row, workdir=workdir, target=target,
                        original_format=original_format, timings=timings, started=started):
                    large = (row.get("source_size") or 0) >= LARGE_FILE_BYTES
                    gate.acquire(large)
                    try:
                        return finish_resource(row, workdir, target, original_format, args, timings, started)
                    finally:
                        gate.release(large)
                        in_flight_cap.release()
                futures[executor.submit(job)] = (index, started_at)
            for future in [f for f in futures if f.done()]:
                collect(*futures.pop(future), future.result())
        for future, (index, started_at) in futures.items():
            collect(index, started_at, future.result())

    changed: list[str] = []
    if new_files:
        files_by_statcode: dict[str, list[dict]] = defaultdict(list)
        rules_by_statcode: dict[str, list[dict]] = defaultdict(list)
        for row in new_files:
            files_by_statcode[row["statcode"]].append(row)
        for row in new_rules:
            rules_by_statcode[row["statcode"]].append(row)
        for statcode, rows in sorted(files_by_statcode.items()):
            part = next_part_number("files", statcode)
            path = REPO_ROOT / "data/files" / f"statcode={statcode}" / f"part-{part:06d}.parquet.b64"
            changed.append(write_b64_parquet(path, rows, FILE_SCHEMA)["path"])
        for statcode, rows in sorted(rules_by_statcode.items()):
            part = next_part_number("rule_results", statcode)
            path = REPO_ROOT / "data/rule_results" / f"statcode={statcode}" / f"part-{part:06d}.parquet.b64"
            changed.append(write_b64_parquet(path, rows, RULE_SCHEMA)["path"])

    all_files = latest_rows(existing + new_files)
    # 集計は現在カタログに掲載中のファイルだけで行う。カタログから消えた
    # 評価済みファイル（掲載終了分）は part に履歴として残し、件数だけ別に記録する。
    current_ids = {clean(r.get("@id")) for r in resources}
    current_files = [r for r in all_files if r["resource_id"] in current_ids]
    archived_attempted_total = len(all_files) - len(current_files)
    surveys_path = REPO_ROOT / "data" / "surveys.parquet.b64"
    changed.append(write_b64_parquet(surveys_path, survey_rows(surveys, current_files), SURVEY_SCHEMA)["path"])
    manifest_path = write_manifest(surveys, current_files, args, stopped_reason, archived_attempted_total)
    changed.append(str(manifest_path.relative_to(REPO_ROOT)))
    archived_path = REPO_ROOT / "data" / "archived_ids.json"
    archived_path.write_text(
        json.dumps(sorted(r["resource_id"] for r in all_files if r["resource_id"] not in current_ids)) + "\n",
        encoding="utf-8",
    )
    changed.append(str(archived_path.relative_to(REPO_ROOT)))

    summary = {
        "attempted_this_batch": len(new_files),
        "status_counts_this_batch": dict(sorted(Counter(r["status"] for r in new_files).items())),
        "attempted_total": len(current_files),
        "archived_attempted_total": archived_attempted_total,
        "target_total": len(resources),
        "remaining": len(resources) - len(current_files),
        "stopped_reason": stopped_reason,
        "changed_paths": changed,
    }
    print("SUMMARY " + json.dumps(summary, ensure_ascii=False), flush=True)
    if args.changed_out:
        args.changed_out.write_text("\n".join(changed) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
