#!/usr/bin/env python3
"""Build the static Harunobu results site into dist/.

The repository stores Parquet payloads base64-encoded.  This script decodes
them, consolidates append-only parts, and writes browser-readable Parquet plus
small JSON aggregates for the overview page.
"""

from __future__ import annotations

import base64
import collections
import io
import json
import shutil
import statistics
import subprocess
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
SITE = ROOT / "site"
DIST = ROOT / "dist"


def read_b64_parquet(path: Path) -> pa.Table:
    return pq.read_table(io.BytesIO(base64.b64decode(path.read_bytes())))


def write_parquet(table: pa.Table, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path, compression="zstd")


def latest_rows(parts: list[Path], key_fields: tuple[str, ...]) -> list[dict]:
    """Return the last row for each key, preserving first-seen key order."""
    rows: dict[tuple, dict] = {}
    order: list[tuple] = []
    for part in parts:
        for row in read_b64_parquet(part).to_pylist():
            key = tuple(row.get(field) for field in key_fields)
            if key not in rows:
                order.append(key)
            rows[key] = row
    return [rows[key] for key in order]


def write_latest_rules(parts, archived_ids, out_path):
    """Consolidate rule parts without holding every row as a Python dict.

    Duplicates (retries) stay within one statcode, so dedup per statcode
    group and stream each group to the Parquet writer.
    """
    groups: dict[str, list[Path]] = collections.defaultdict(list)
    for part in parts:
        groups[part.parent.name].append(part)
    writer = None
    total = 0
    try:
        for name in sorted(groups):
            tables = [read_b64_parquet(part) for part in groups[name]]
            table = pa.concat_tables(tables) if len(tables) > 1 else tables[0]
            resource_ids = table.column("resource_id").to_pylist()
            rule_ids = table.column("rule_id").to_pylist()
            last_index: dict[tuple, int] = {}
            for i, key in enumerate(zip(resource_ids, rule_ids)):
                last_index[key] = i
            keep = sorted(
                i for key, i in last_index.items() if key[0] not in archived_ids
            )
            table = table.take(pa.array(keep, type=pa.int64()))
            order = pc.sort_indices(table, sort_keys=[
                ("stat_inf_id", "ascending"), ("rule_id", "ascending"),
            ])
            table = table.take(order)
            if writer is None:
                out_path.parent.mkdir(parents=True, exist_ok=True)
                writer = pq.ParquetWriter(out_path, table.schema, compression="zstd")
            writer.write_table(table)
            total += table.num_rows
    finally:
        if writer is not None:
            writer.close()
    return total


def score_summary(rows: list[dict], field: str) -> dict:
    values = [row[field] for row in rows if row.get(field) is not None]
    buckets = [0] * 10
    for value in values:
        buckets[min(9, max(0, int(value) // 10))] += 1
    return {
        "count": len(values),
        "mean": round(statistics.fmean(values), 2) if values else None,
        "median": statistics.median(values) if values else None,
        "buckets": buckets,
    }


def ministry_summary(surveys: list[dict], files: list[dict]) -> list[dict]:
    by_ministry: dict[tuple[str | None, str | None], dict] = {}
    for survey in surveys:
        key = (survey.get("kikancode"), survey.get("kikanname"))
        item = by_ministry.setdefault(key, {
            "kikancode": key[0], "kikanname": key[1],
            "survey_count": 0, "target_count": 0, "attempted_count": 0,
            "succeeded_count": 0, "failed_count": 0,
        })
        item["survey_count"] += 1
        for field in ("target_count", "attempted_count", "succeeded_count", "failed_count"):
            item[field] += survey.get(field) or 0
    succeeded_by_ministry: dict[tuple[str | None, str | None], list[dict]] = collections.defaultdict(list)
    for row in files:
        if row.get("status") == "succeeded":
            succeeded_by_ministry[(row.get("kikancode"), row.get("kikanname"))].append(row)
    output = []
    for key, item in by_ministry.items():
        succeeded = succeeded_by_ministry.get(key, [])
        means = {}
        for level in ("l1", "l2", "l3"):
            values = [r[f"{level}_score"] for r in succeeded if r.get(f"{level}_score") is not None]
            means[f"{level}_mean"] = round(statistics.fmean(values), 2) if values else None
        forced = sum(
            1 for r in succeeded
            if r.get("l1_forced_zero") or r.get("l2_forced_zero") or r.get("l3_forced_zero")
        )
        output.append({
            **item, **means,
            "coverage": round(item["attempted_count"] / item["target_count"], 6)
            if item["target_count"] else None,
            "forced_zero_rate": round(forced / len(succeeded), 6) if succeeded else None,
        })
    return sorted(output, key=lambda r: (-r["attempted_count"], r["kikancode"] or ""))


def survey_aggregate(surveys: list[dict], files: list[dict], exclude_rep: bool) -> list[dict]:
    by_statcode: dict[str, list[dict]] = collections.defaultdict(list)
    for row in files:
        if exclude_rep and row.get("catalog_format") == "XLS_REP":
            continue
        by_statcode[row["statcode"]].append(row)
    output = []
    for survey in surveys:
        target = survey.get("target_count_excluding_rep") if exclude_rep else survey.get("target_count")
        if exclude_rep and not target:
            continue
        rows = by_statcode.get(survey["statcode"], [])
        succeeded = [r for r in rows if r["status"] == "succeeded"]
        item = dict(survey)
        item["target_count"] = target
        item["attempted_count"] = len(rows)
        item["succeeded_count"] = len(succeeded)
        item["failed_count"] = len(rows) - len(succeeded)
        item["coverage"] = round(len(rows) / target, 6) if target else None
        for level in ("l1", "l2", "l3"):
            values = [r[f"{level}_score"] for r in succeeded if r.get(f"{level}_score") is not None]
            item[f"{level}_mean"] = round(statistics.fmean(values), 3) if values else None
            item[f"{level}_median"] = float(statistics.median(values)) if values else None
        forced = sum(1 for r in succeeded if r.get("l1_forced_zero") or r.get("l2_forced_zero") or r.get("l3_forced_zero"))
        item["forced_zero_rate"] = round(forced / len(succeeded), 6) if succeeded else None
        item["converted_count"] = sum(1 for r in rows if r.get("converted"))
        item["original_xls_count"] = sum(1 for r in rows if r.get("original_format") == "xls")
        item["original_xlsx_count"] = sum(1 for r in rows if r.get("original_format") in ("xlsx", "xlsm"))
        output.append(item)
    return output


def overview_payload(source_manifest, surveys_rows, files, exclude_rep):
    scoped = [r for r in files if not (exclude_rep and r.get("catalog_format") == "XLS_REP")]
    succeeded = [r for r in scoped if r.get("status") == "succeeded"]
    failed_rules: collections.Counter[str] = collections.Counter()
    for row in succeeded:
        failed_rules.update(row.get("failed_rules") or [])
    target_total = (
        source_manifest.get("target_total_excluding_rep")
        or sum(s.get("target_count") or 0 for s in surveys_rows)
    ) if exclude_rep else source_manifest.get("target_total")
    return {
        "updated_at": source_manifest.get("updated_at"),
        "catalog_snapshot": source_manifest.get("catalog_snapshot"),
        "exclude_rep": exclude_rep,
        "target_total": target_total,
        "attempted_total": len(scoped),
        "archived_attempted_total": source_manifest.get("archived_attempted_total", 0),
        "succeeded_total": len(succeeded),
        "failed_total": len(scoped) - len(succeeded),
        "coverage": (len(scoped) / target_total) if target_total else None,
        "survey_total": len(surveys_rows),
        "survey_attempted": sum(1 for r in surveys_rows if r.get("attempted_count")),
        "original_format_counts": dict(collections.Counter(r.get("original_format") or "unknown" for r in scoped)),
        "converted_total": sum(1 for r in scoped if r.get("converted")),
        "scores": {level: score_summary(succeeded, f"{level}_score") for level in ("l1", "l2", "l3")},
        "scores_excluding_forced_zero": {
            level: score_summary(
                [r for r in succeeded if not r.get(f"{level}_forced_zero")],
                f"{level}_score",
            )
            for level in ("l1", "l2", "l3")
        },
        "forced_zero": {
            level: sum(1 for r in succeeded if r.get(f"{level}_forced_zero"))
            for level in ("l1", "l2", "l3")
        },
        "ministries": ministry_summary(surveys_rows, scoped),
        "failed_rule_ranking": [
            {"rule_id": rule_id, "count": count}
            for rule_id, count in failed_rules.most_common()
        ],
    }


def main() -> None:
    if DIST.exists():
        shutil.rmtree(DIST)
    shutil.copytree(SITE, DIST, ignore=shutil.ignore_patterns("README.md"))
    vendor_source = ROOT / "node_modules" / "@duckdb" / "duckdb-wasm" / "dist"
    vendor_files = [
        "duckdb-browser-mvp.worker.js",
        "duckdb-mvp.wasm",
    ]
    vendor_dest = DIST / "vendor" / "duckdb"
    vendor_dest.mkdir(parents=True)
    for name in vendor_files:
        source = vendor_source / name
        if not source.exists():
            raise FileNotFoundError(
                f"{source} がありません。先に npm install を実行してください。"
            )
        shutil.copy2(source, vendor_dest / name)
    (DIST / "duckdb-entry.js").unlink(missing_ok=True)
    build_version = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    for name in ("index.html", "app.js"):
        path = DIST / name
        path.write_text(
            path.read_text(encoding="utf-8").replace("__BUILD_VERSION__", build_version),
            encoding="utf-8",
        )
    font_source = ROOT / "node_modules" / "@fontsource-variable" / "noto-sans-jp"
    font_dest = DIST / "vendor" / "noto-sans-jp"
    if not (font_source / "index.css").exists():
        raise FileNotFoundError(
            f"{font_source} がありません。先に npm install を実行してください。"
        )
    shutil.copytree(font_source / "files", font_dest / "files")
    shutil.copy2(font_source / "index.css", font_dest / "index.css")
    shutil.copy2(font_source / "LICENSE", font_dest / "LICENSE")
    esbuild = ROOT / "node_modules" / ".bin" / "esbuild"
    if not esbuild.exists():
        raise FileNotFoundError(f"{esbuild} がありません。先に npm install を実行してください。")
    subprocess.run(
        [
            str(esbuild),
            str(SITE / "duckdb-entry.js"),
            "--bundle",
            "--format=esm",
            "--platform=browser",
            f"--outfile={vendor_dest / 'duckdb-browser.bundle.mjs'}",
        ],
        check=True,
        cwd=ROOT,
    )
    extension_dest = DIST / f"duckdb-extensions-{build_version}" / "v1.1.1" / "wasm_mvp"
    extension_dest.mkdir(parents=True)
    extension_url = (
        "https://extensions.duckdb.org/v1.1.1/wasm_mvp/"
        "parquet.duckdb_extension.wasm"
    )
    request = urllib.request.Request(
        extension_url,
        headers={"User-Agent": "Mozilla/5.0 estat-machine-readability site build"},
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        (extension_dest / "parquet.duckdb_extension.wasm").write_bytes(response.read())
    out_data = DIST / "data"
    out_data.mkdir(parents=True)

    source_manifest = json.loads((DATA / "manifest.json").read_text(encoding="utf-8"))
    parts = source_manifest.get("parts", [])
    file_parts = [ROOT / p["path"] for p in parts if p.get("kind") == "files"]
    rule_parts = [ROOT / p["path"] for p in parts if p.get("kind") == "rule_results"]
    if not file_parts:
        file_parts = sorted(DATA.glob("files/**/part-*.parquet.b64"))
    if not rule_parts:
        rule_parts = sorted(DATA.glob("rule_results/**/part-*.parquet.b64"))

    surveys = read_b64_parquet(DATA / "surveys.parquet.b64")
    write_parquet(surveys, out_data / "surveys.parquet")

    # 掲載終了分（カタログから消えた評価済みファイル）は集計・一覧から除く
    archived_ids_path = DATA / "archived_ids.json"
    archived_ids = set(json.loads(archived_ids_path.read_text(encoding="utf-8"))) if archived_ids_path.exists() else set()
    files = [r for r in latest_rows(file_parts, ("resource_id",)) if r.get("resource_id") not in archived_ids]
    files.sort(key=lambda r: (r.get("statcode") or "", r.get("survey_date") or "", r.get("resource_id") or ""))
    file_schema = read_b64_parquet(file_parts[0]).schema if file_parts else pa.schema([])
    write_parquet(pa.Table.from_pylist(files, schema=file_schema), out_data / "files.parquet")

    rules_rows = write_latest_rules(rule_parts, archived_ids, out_data / "rule_results.parquet") if rule_parts else 0

    index_rows = [
        {
            "stat_inf_id": row.get("stat_inf_id"),
            "resource_id": row.get("resource_id"),
            "statcode": row.get("statcode"),
        }
        for row in files
    ]
    write_parquet(pa.Table.from_pylist(index_rows), out_data / "file_index.parquet")

    surveys_rows = surveys.to_pylist()
    surveys_excluding_rep = survey_aggregate(surveys_rows, files, exclude_rep=True)
    if surveys_excluding_rep:
        write_parquet(
            pa.Table.from_pylist(surveys_excluding_rep, schema=surveys.schema),
            out_data / "surveys_excluding_rep.parquet",
        )
    for exclude_rep, filename, rows in (
        (False, "overview.json", surveys_rows),
        (True, "overview_excluding_rep.json", surveys_excluding_rep),
    ):
        (out_data / filename).write_text(
            json.dumps(
                overview_payload(source_manifest, rows, files, exclude_rep),
                ensure_ascii=False, indent=2,
            ) + "\n",
            encoding="utf-8",
        )
    manifest = {
        **source_manifest,
        "site_data": {
            "files_rows": len(files),
            "rule_results_rows": rules_rows,
            "surveys_rows": surveys.num_rows,
        },
    }
    (out_data / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(f"Built {DIST}: {len(files)} files, {rules_rows} rule results, {surveys.num_rows} surveys")


if __name__ == "__main__":
    main()
