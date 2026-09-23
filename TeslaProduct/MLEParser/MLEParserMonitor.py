"""MLE ETL 实时运维：队列监控、worker 保活，以及 JSON 新字段/新格式检测。"""

from __future__ import annotations

import argparse
import html
import json
import logging
import os
import re
import signal
import smtplib
import socket
import sqlite3
import subprocess
import sys
import time
import traceback
from collections import defaultdict
from datetime import date, datetime, timedelta
from email.message import EmailMessage
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

import Common

DEFAULT_PYTHON = "/home/tesla_product/.pyenv/versions/tesla_env_3.10/bin/python3"

# --- JSON 新字段/新格式检测（通用模块，供入库 observe 调用） ---
DETECT_MAIL_TO = "ctian@nvidia.com"
DASHBOARD_HTML = Common.HERE / "MLEParserMonitor-dashboard.html"
DETECT_MAIL_FROM = "tesla-phm@nvidia.com"
DETECT_SMTP_HOST = "mailgw.nvidia.com"
DETECT_SMTP_PORT = 25
DETECT_LOG = Common.HERE / "etl_detect.log"
DETECT_VALUE_ABBREV = 180
DETECT_OBJECT_PROBE = 8
DETECT_MAX_ALERTS = 40
DETECT_MAX_BODY = 180_000
DETECT_SERIES_CONTAINERS = frozenset({
    "SensorData", "SensorSummary", "SensorInfo",
    "NvLinkLinkInfo", "NvLinkErrorCounterInfo", "PerLinkInfo",
    "CounterData", "Units",
})
_detectLogger: logging.Logger | None = None



def redactSensitive(value: Any) -> str:
    text = str(value)
    text = re.sub(
        r"(?i)(password|passwd|pwd)([\"']?\s*[:=]\s*[\"']?)[^,\s}\"']+",
        r"\1\2<redacted>",
        text,
    )
    return re.sub(r"([a-zA-Z][a-zA-Z0-9+.-]*://[^:/\s]+:)[^@\s]+@", r"\1<redacted>@", text)


def detectLogger() -> logging.Logger:
    global _detectLogger
    if _detectLogger is not None:
        return _detectLogger
    log = logging.getLogger("mle.etlDetect")
    log.setLevel(logging.INFO)
    log.propagate = False
    if not log.handlers:
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
        handle = RotatingFileHandler(str(DETECT_LOG), maxBytes=20 * 1024 * 1024, backupCount=8, encoding="utf-8")
        handle.setFormatter(fmt)
        log.addHandler(handle)
        stream = logging.StreamHandler()
        stream.setFormatter(fmt)
        log.addHandler(stream)
    _detectLogger = log
    return log


def _detectListKind(values: Any) -> str | None:
    if not isinstance(values, list):
        return None
    if not values:
        return "empty"
    probe = [item for item in values[:40] if item is not None]
    if not probe:
        return "nullSeries"
    if all(isinstance(item, dict) for item in probe):
        return "objectArray"
    if all(isinstance(item, list) for item in probe):
        return "nestedList"
    if all(isinstance(item, (int, float)) and not isinstance(item, bool) for item in probe):
        return "numberSeries"
    return "mixed"


def detectSeriesStats(values: list[Any]) -> dict[str, Any]:
    nums = [float(item) for item in values if isinstance(item, (int, float)) and not isinstance(item, bool)]
    sample = []
    for item in values:
        if isinstance(item, (int, float)) and not isinstance(item, bool):
            sample.append(item)
        if len(sample) >= 3:
            break
    return {
        "kind": "series",
        "points": len(values),
        "nonNull": len(nums),
        "min": min(nums) if nums else None,
        "max": max(nums) if nums else None,
        "sample": sample,
    }


def detectAbbreviate(value: Any, depth: int = 0) -> Any:
    """Keep every key; shorten long scalar/series values only."""
    if depth > 5:
        return "..."
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        if len(value) <= DETECT_VALUE_ABBREV:
            return value
        return f"{value[:DETECT_VALUE_ABBREV]}...({len(value)} chars)"
    kind = _detectListKind(value) if isinstance(value, list) else None
    if kind in {"numberSeries", "nullSeries"}:
        return detectSeriesStats(value)
    if kind == "objectArray":
        sample = value[0] if value and isinstance(value[0], dict) else {}
        return {
            "kind": "objectArray",
            "count": len(value),
            "keys": _detectObjectArrayKeys(value),
            "sample": detectAbbreviate(sample, depth + 1),
        }
    if isinstance(value, list):
        head = [detectAbbreviate(item, depth + 1) for item in value[:5]]
        if len(value) > 5:
            head.append(f"...({len(value)} items)")
        return head
    if isinstance(value, dict):
        return {str(key): detectAbbreviate(item, depth + 1) for key, item in value.items()}
    text = str(value)
    return text if len(text) <= DETECT_VALUE_ABBREV else f"{text[:DETECT_VALUE_ABBREV]}...({len(text)} chars)"


def _detectObjectArrayKeys(values: list[Any]) -> list[str]:
    keys: list[str] = []
    seen: set[str] = set()
    for item in values[:DETECT_OBJECT_PROBE]:
        if not isinstance(item, dict):
            continue
        for key in item:
            name = str(key)
            if name not in seen:
                seen.add(name)
                keys.append(name)
    return keys


def _detectChildHint(value: Any) -> Any:
    if isinstance(value, dict):
        return {"kind": "object", "nKeys": len(value), "keys": [str(key) for key in value.keys()]}
    return detectAbbreviate(value)


def _detectShapeKey(rec: dict[str, Any]) -> str:
    kind = rec.get("valueKind") or "unknown"
    if kind in {"series", "nullSeries"}:
        return "series"
    if kind in {"object", "eavObject", "objectArray"}:
        return f"{kind}|{','.join(rec.get('keys') or [])}"
    if kind == "scalar":
        return f"scalar|{rec.get('sampleType') or ''}"
    return str(kind)


def _detectLeaf(path: str, parent: str, field: str, value: Any) -> dict[str, Any]:
    listKind = _detectListKind(value)
    if listKind in {"numberSeries", "nullSeries"}:
        stats = detectSeriesStats(value)
        return {
            "jsonPath": path, "parentPath": parent, "fieldName": field,
            "valueKind": "series", "sampleType": "float" if stats["nonNull"] else "null",
            "maxStrLen": 0, "keys": [], "pointCount": stats["points"],
            "nonNullCount": stats["nonNull"], "shapeText": "series", "snapshot": stats,
        }
    if listKind == "objectArray":
        keys = _detectObjectArrayKeys(value)
        return {
            "jsonPath": path, "parentPath": parent, "fieldName": field,
            "valueKind": "objectArray", "sampleType": "list", "maxStrLen": 0, "keys": keys,
            "pointCount": len(value),
            "nonNullCount": sum(1 for item in value if isinstance(item, dict)),
            "shapeText": f"objectArray|{','.join(keys)}",
            "snapshot": detectAbbreviate(value),
        }
    kind, sample, slen = Common._jsonValueKind(value) if hasattr(Common, "_jsonValueKind") else (
        ("object", "dict", 0) if isinstance(value, dict) else
        ("array", "list", 0) if isinstance(value, list) else
        ("scalar", type(value).__name__, len(str(value)) if isinstance(value, str) else 0)
    )
    keys = [str(key) for key in value.keys()] if isinstance(value, dict) else []
    rec = {
        "jsonPath": path, "parentPath": parent, "fieldName": field,
        "valueKind": kind, "sampleType": sample, "maxStrLen": slen, "keys": keys,
        "pointCount": len(value) if isinstance(value, (list, dict)) else 0,
        "nonNullCount": 0, "shapeText": "",
        "snapshot": {str(key): _detectChildHint(item) for key, item in value.items()} if isinstance(value, dict) else detectAbbreviate(value),
    }
    rec["shapeText"] = _detectShapeKey(rec)
    return rec


def _detectMerge(seen: dict[str, dict[str, Any]], rec: dict[str, Any]) -> None:
    prev = seen.get(rec["jsonPath"])
    if prev is None:
        seen[rec["jsonPath"]] = rec
        return
    prev["maxStrLen"] = max(int(prev.get("maxStrLen") or 0), int(rec.get("maxStrLen") or 0))
    if prev.get("sampleType") in (None, "null") and rec.get("sampleType") not in (None, "null"):
        prev["sampleType"] = rec.get("sampleType")
    prev["pointCount"] = max(int(prev.get("pointCount") or 0), int(rec.get("pointCount") or 0))
    prev["nonNullCount"] = max(int(prev.get("nonNullCount") or 0), int(rec.get("nonNullCount") or 0))
    if rec.get("keys"):
        merged = list(prev.get("keys") or [])
        have = set(merged)
        for key in rec["keys"]:
            if key not in have:
                have.add(key)
                merged.append(key)
        prev["keys"] = merged
        prev["shapeText"] = _detectShapeKey(prev)
    if rec.get("snapshot") and (not prev.get("snapshot") or len(str(rec.get("snapshot"))) > len(str(prev.get("snapshot")))):
        prev["snapshot"] = rec.get("snapshot")


def detectWalk(report: dict[str, Any]) -> dict[str, dict[str, Any]]:
    seen: dict[str, dict[str, Any]] = {}
    _detectWalk(report, "$", seen, 0)
    return seen


def _detectWalk(obj: Any, path: str, seen: dict[str, dict[str, Any]], depth: int) -> None:
    if depth > 10:
        return
    field = path.rsplit(".", 1)[-1] if path != "$" else "$"
    parent = path.rsplit(".", 1)[0] if "." in path else "$"
    if path.endswith("[]") and path != "$":
        parent = path[:-2]
        field = parent.rsplit(".", 1)[-1] + "[]"
    _detectMerge(seen, _detectLeaf(path, parent if path != "$" else "", field, obj))
    if isinstance(obj, dict):
        container = path.rstrip("[]").rsplit(".", 1)[-1]
        if container in DETECT_SERIES_CONTAINERS:
            keys = [str(key) for key in obj.keys()]
            _detectMerge(seen, {
                "jsonPath": path, "parentPath": parent, "fieldName": container,
                "valueKind": "eavObject", "sampleType": "dict", "maxStrLen": 0, "keys": keys,
                "pointCount": len(obj), "nonNullCount": len(obj),
                "shapeText": f"eavObject|{','.join(keys)}",
                "snapshot": {
                    "kind": "eavObject", "nKeys": len(keys), "keys": keys,
                    "series": {
                        str(key): detectAbbreviate(val) for key, val in obj.items()
                        if _detectListKind(val) in {"numberSeries", "nullSeries"}
                    },
                    "nested": {
                        str(key): detectAbbreviate(val) for key, val in obj.items()
                        if _detectListKind(val) not in {"numberSeries", "nullSeries"}
                    },
                },
            })
            nested = obj.get("Dies")
            if isinstance(nested, list):
                _detectWalk(nested, f"{path}.Dies", seen, depth + 1)
            return
        for key, value in obj.items():
            child = f"{path}.{key}" if path != "$" else f"$.{key}"
            _detectWalk(value, child, seen, depth + 1)
        return
    if isinstance(obj, list):
        kind = _detectListKind(obj)
        if kind in {"numberSeries", "nullSeries", "empty"}:
            return
        child = path if path.endswith("[]") else path + "[]"
        probe = obj[:DETECT_OBJECT_PROBE]
        if kind == "objectArray":
            probe = [item for item in probe if isinstance(item, dict)]
        for item in probe:
            _detectWalk(item, child, seen, depth + 1)


def _detectSpecForPath(specs: Any, path: str) -> Any | None:
    for spec in specs or ():
        suffix = getattr(spec, "pathSuffix", None)
        if suffix and (path == suffix or path.endswith(suffix)):
            return spec
    return None


def _detectClassify(rec: dict[str, Any], spec: Any | None) -> tuple[str, str | None, str | None]:
    mappedTable = getattr(spec, "table", None) if spec is not None else None
    mappedColumn = None
    skipKeys = getattr(spec, "skipKeys", frozenset()) if spec is not None else frozenset()
    keyMap = getattr(spec, "keyMap", {}) if spec is not None else {}
    mode = getattr(spec, "mode", None) if spec is not None else None
    status = "catalog"
    if spec is not None and rec.get("fieldName") in skipKeys:
        status = "skipped_nested"
    elif spec is not None and mode == "eav":
        status = "eav"
    elif spec is not None and mode == "scalar_columns" and rec.get("valueKind") == "scalar":
        mappedColumn = keyMap.get(rec["fieldName"]) or Common.jsonKeyToColumn(rec["fieldName"])
        status = "mapped_scalar" if rec["fieldName"] in keyMap else "pending_column"
    elif spec is None and rec.get("valueKind") in {"object", "array", "objectArray", "eavObject", "series"}:
        status = "new_object"
    elif spec is None and rec.get("valueKind") == "scalar":
        status = "unmapped_scalar"
    return status, mappedTable, mappedColumn


def _createDetectTables(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS etlJsonField (
          product TEXT NOT NULL,
          jsonPath TEXT NOT NULL,
          parentPath TEXT NOT NULL,
          fieldName TEXT NOT NULL,
          valueKind TEXT NOT NULL,
          sampleType TEXT,
          maxStrLen INTEGER,
          mappedTable TEXT,
          mappedColumn TEXT,
          status TEXT NOT NULL,
          firstSeen TEXT NOT NULL,
          lastSeen TEXT NOT NULL,
          seenCount INTEGER NOT NULL DEFAULT 1,
          shapeText TEXT,
          pointCount INTEGER,
          nonNullCount INTEGER,
          sourceZip TEXT,
          sourceMle TEXT,
          sourceName TEXT,
          PRIMARY KEY (product, jsonPath)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS etlDetectAlert (
          product TEXT NOT NULL,
          jsonPath TEXT NOT NULL,
          shapeText TEXT NOT NULL,
          fieldName TEXT,
          kind TEXT NOT NULL,
          addedKeys TEXT,
          firstSeen TEXT NOT NULL,
          emailedAt TEXT,
          sourceZip TEXT,
          sourceMle TEXT,
          sourceName TEXT,
          pointCount INTEGER,
          nonNullCount INTEGER,
          PRIMARY KEY (product, jsonPath, shapeText)
        )
        """
    )


def _migrateDetectTable(
    conn: sqlite3.Connection,
    table: str,
    requiredPk: tuple[str, ...],
) -> None:
    info = list(conn.execute(f"PRAGMA table_info({table})"))
    if not info:
        return
    columns = {str(row[1]) for row in info}
    pk = tuple(str(row[1]) for row in sorted((row for row in info if row[5]), key=lambda row: row[5]))
    if "product" in columns and pk == requiredPk:
        return
    legacy = table + "Legacy"
    conn.execute(f"DROP TABLE IF EXISTS {legacy}")
    conn.execute(f"ALTER TABLE {table} RENAME TO {legacy}")
    _createDetectTables(conn)
    targetInfo = list(conn.execute(f"PRAGMA table_info({table})"))
    targets = [str(row[1]) for row in targetInfo if str(row[1]) in columns or str(row[1]) == "product"]
    expressions = []
    for name in targets:
        if name == "product":
            expressions.append(
                f"COALESCE({Common.quoteIdent(name)}, '')" if name in columns else "''"
            )
        else:
            expressions.append(Common.quoteIdent(name))
    if targets:
        conn.execute(
            f"INSERT OR IGNORE INTO {table} ({', '.join(Common.quoteIdent(x) for x in targets)}) "
            f"SELECT {', '.join(expressions)} FROM {legacy}"
        )
    conn.execute(f"DROP TABLE {legacy}")


def _detectEnsureCatalog(queueDb: Path) -> None:
    conn = sqlite3.connect(str(queueDb), timeout=30)
    try:
        conn.execute("BEGIN IMMEDIATE")
        _migrateDetectTable(conn, "etlJsonField", ("product", "jsonPath"))
        _migrateDetectTable(conn, "etlDetectAlert", ("product", "jsonPath", "shapeText"))
        _createDetectTables(conn)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def detectSyncCatalog(
    queueDb: Path,
    seen: dict[str, dict[str, Any]],
    specs: Any = None,
    *,
    product: str | None = None,
    sourceZip: str | None = None,
    sourceMle: str | None = None,
    sourceName: str | None = None,
) -> list[dict[str, Any]]:
    _detectEnsureCatalog(queueDb)
    stamp = Common.nowIso()
    productKey = str(product or "UNKNOWN")
    alerts: list[dict[str, Any]] = []
    conn = sqlite3.connect(str(queueDb), timeout=30)
    try:
        for rec in seen.values():
            spec = _detectSpecForPath(specs, rec.get("parentPath") or "")
            status, mappedTable, mappedColumn = _detectClassify(rec, spec)
            rec["status"] = status
            rec["mappedTable"] = mappedTable
            rec["mappedColumn"] = mappedColumn
            skipNoise = (
                rec.get("jsonPath") in {"$", "$.ModsRuns", "$.ModsRuns[]"}
                or (status == "mapped_scalar" and rec.get("valueKind") == "scalar")
            )
            prev = conn.execute(
                "SELECT shapeText FROM etlJsonField WHERE product=? AND jsonPath=?",
                (productKey, rec["jsonPath"]),
            ).fetchone()
            alert: dict[str, Any] | None = None
            if prev is None:
                if not skipNoise:
                    alert = {
                        "kind": "new_field",
                        "product": productKey,
                        "jsonPath": rec["jsonPath"],
                        "parentPath": rec.get("parentPath"),
                        "fieldName": rec.get("fieldName"),
                        "status": status,
                        "shapeText": rec.get("shapeText") or "",
                        "pointCount": rec.get("pointCount"),
                        "nonNullCount": rec.get("nonNullCount"),
                        "keys": rec.get("keys") or [],
                        "addedKeys": rec.get("keys") or [],
                        "snapshot": rec.get("snapshot"),
                        "firstSeen": stamp,
                        "sourceZip": sourceZip,
                        "sourceMle": sourceMle,
                        "sourceName": sourceName,
                    }
            else:
                oldShape = prev[0] or ""
                newShape = rec.get("shapeText") or ""
                if oldShape and newShape and oldShape != newShape:
                    oldKeys = set(oldShape.split("|", 1)[-1].split(",")) - {""} if "|" in oldShape else set()
                    addedKeys = [key for key in (rec.get("keys") or []) if key not in oldKeys]
                    if addedKeys or oldShape.split("|", 1)[0] != newShape.split("|", 1)[0]:
                        alert = {
                            "kind": "format_change",
                            "product": productKey,
                            "jsonPath": rec["jsonPath"],
                            "parentPath": rec.get("parentPath"),
                            "fieldName": rec.get("fieldName"),
                            "status": status,
                            "shapeText": newShape,
                            "prevShapeText": oldShape,
                            "pointCount": rec.get("pointCount"),
                            "nonNullCount": rec.get("nonNullCount"),
                            "keys": rec.get("keys") or [],
                            "addedKeys": addedKeys,
                            "snapshot": rec.get("snapshot"),
                            "firstSeen": stamp,
                            "sourceZip": sourceZip,
                            "sourceMle": sourceMle,
                            "sourceName": sourceName,
                        }
            conn.execute(
                """
                INSERT INTO etlJsonField (
                  product, jsonPath, parentPath, fieldName, valueKind, sampleType, maxStrLen,
                  mappedTable, mappedColumn, status, firstSeen, lastSeen, seenCount,
                  shapeText, pointCount, nonNullCount, sourceZip, sourceMle, sourceName
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(product, jsonPath) DO UPDATE SET
                  sampleType=excluded.sampleType,
                  maxStrLen=MAX(etlJsonField.maxStrLen, excluded.maxStrLen),
                  mappedTable=COALESCE(excluded.mappedTable, etlJsonField.mappedTable),
                  mappedColumn=COALESCE(excluded.mappedColumn, etlJsonField.mappedColumn),
                  status=excluded.status,
                  lastSeen=excluded.lastSeen,
                  seenCount=etlJsonField.seenCount + 1,
                  shapeText=excluded.shapeText,
                  pointCount=MAX(COALESCE(etlJsonField.pointCount, 0), COALESCE(excluded.pointCount, 0)),
                  nonNullCount=MAX(COALESCE(etlJsonField.nonNullCount, 0), COALESCE(excluded.nonNullCount, 0))
                """,
                (
                    productKey, rec["jsonPath"], rec.get("parentPath") or "",
                    rec.get("fieldName") or "", rec.get("valueKind") or "",
                    rec.get("sampleType"), rec.get("maxStrLen") or 0,
                    mappedTable, mappedColumn, status, stamp, stamp,
                    rec.get("shapeText"), rec.get("pointCount"), rec.get("nonNullCount"),
                    sourceZip, sourceMle, sourceName,
                ),
            )
            if alert is not None:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO etlDetectAlert (
                      product, jsonPath, shapeText, fieldName, kind, addedKeys, firstSeen,
                      sourceZip, sourceMle, sourceName, pointCount, nonNullCount
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        productKey, alert["jsonPath"], alert["shapeText"],
                        alert.get("fieldName"), alert["kind"],
                        json.dumps(alert.get("addedKeys") or [], ensure_ascii=False),
                        stamp, sourceZip, sourceMle, sourceName,
                        alert.get("pointCount"), alert.get("nonNullCount"),
                    ),
                )
                if int(cur.rowcount or 0):
                    alerts.append(alert)
        conn.commit()
    finally:
        conn.close()
    return alerts


def observeJsonDetect(
    report: dict[str, Any],
    specs: Any = None,
    queueDb: Path | None = None,
    *,
    product: str | None = None,
    sourceZip: str | None = None,
    sourceMle: str | None = None,
    sourceName: str | None = None,
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    db = queueDb or Common.QUEUE_DB
    seen = detectWalk(report)
    alerts = detectSyncCatalog(
        db,
        seen,
        specs,
        product=product,
        sourceZip=sourceZip,
        sourceMle=sourceMle,
        sourceName=sourceName,
    )
    return seen, alerts


def _detectFreshAlerts(queueDb: Path, alerts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    _detectEnsureCatalog(queueDb)
    stamp = Common.nowIso()
    fresh: list[dict[str, Any]] = []
    conn = sqlite3.connect(str(queueDb), timeout=30)
    try:
        for alert in alerts:
            product = str(alert.get("product") or "UNKNOWN")
            path = str(alert.get("jsonPath") or "")
            shape = str(alert.get("shapeText") or "")
            if not path:
                continue
            row = conn.execute(
                "SELECT emailedAt FROM etlDetectAlert "
                "WHERE product=? AND jsonPath=? AND shapeText=?",
                (product, path, shape),
            ).fetchone()
            if row is None:
                conn.execute(
                    """
                    INSERT INTO etlDetectAlert (
                      product, jsonPath, shapeText, fieldName, kind, addedKeys, firstSeen,
                      sourceZip, sourceMle, sourceName, pointCount, nonNullCount
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        product, path, shape, alert.get("fieldName"),
                        str(alert.get("kind") or ""), json.dumps(alert.get("addedKeys") or []),
                        alert.get("firstSeen") or stamp, alert.get("sourceZip"),
                        alert.get("sourceMle"), alert.get("sourceName"),
                        alert.get("pointCount"), alert.get("nonNullCount"),
                    ),
                )
                fresh.append(alert)
            elif row[0] is None:
                fresh.append(alert)
        conn.commit()
    finally:
        conn.close()
    return fresh


def _detectMarkEmailed(queueDb: Path, alerts: list[dict[str, Any]], *, product: str | None, sourceName: str | None) -> None:
    stamp = Common.nowIso()
    conn = sqlite3.connect(str(queueDb), timeout=30)
    try:
        for alert in alerts:
            productKey = str(alert.get("product") or product or "UNKNOWN")
            conn.execute(
                """
                UPDATE etlDetectAlert
                SET emailedAt=?, sourceName=COALESCE(sourceName, ?)
                WHERE product=? AND jsonPath=? AND shapeText=?
                """,
                (
                    stamp, sourceName, productKey,
                    str(alert.get("jsonPath") or ""), str(alert.get("shapeText") or ""),
                ),
            )
        conn.commit()
    finally:
        conn.close()


def _detectRenderAlert(alert: dict[str, Any]) -> str:
    keys = alert.get("keys") or []
    added = alert.get("addedKeys") or []
    snapshot = json.dumps(alert.get("snapshot"), ensure_ascii=False, indent=2, default=str)
    lines = [
        f"kind: {alert.get('kind')}",
        f"product: {alert.get('product')}",
        f"sourceZip: {alert.get('sourceZip')}",
        f"sourceMle: {alert.get('sourceMle')}",
        f"sourceName: {alert.get('sourceName')}",
        f"jsonPath: {alert.get('jsonPath')}",
        f"parentPath: {alert.get('parentPath')}",
        f"fieldName: {alert.get('fieldName')}",
        f"catalogStatus: {alert.get('status')}",
        f"shape: {alert.get('shapeText')}",
    ]
    if alert.get("prevShapeText"):
        lines.append(f"prevShape: {alert.get('prevShapeText')}")
    lines.append(f"points: {alert.get('pointCount')}  nonNull: {alert.get('nonNullCount')}")
    lines.append(f"keys({len(keys)}): {', '.join(str(key) for key in keys)}")
    if added:
        lines.append(f"addedKeys({len(added)}): {', '.join(str(key) for key in added)}")
    lines.append("snapshot:")
    lines.append(snapshot)
    return "\n".join(lines)


def notifyDetectAlerts(
    alerts: list[dict[str, Any]],
    *,
    product: str | None = None,
    sourceName: str | None = None,
    queueDb: Path | None = None,
) -> int:
    log = detectLogger()
    if not alerts:
        return 0
    db = queueDb or Common.QUEUE_DB
    for alert in alerts:
        alert.setdefault("product", product or "UNKNOWN")
        alert.setdefault("sourceName", sourceName)
        alert.setdefault("firstSeen", Common.nowIso())
    fresh = _detectFreshAlerts(db, alerts)
    for alert in fresh:
        log.info(
            "detect %s path=%s field=%s points=%s nonNull=%s added=%s",
            alert.get("kind"), alert.get("jsonPath"), alert.get("fieldName"),
            alert.get("pointCount"), alert.get("nonNullCount"),
            ",".join(str(key) for key in (alert.get("addedKeys") or [])[:20]),
        )
        log.info(
            "detect snapshot %s %s",
            alert.get("jsonPath"),
            json.dumps(alert.get("snapshot"), ensure_ascii=False, default=str)[:4000],
        )
    if not fresh:
        return 0
    chunks = [_detectRenderAlert(item) for item in fresh[:DETECT_MAX_ALERTS]]
    if len(fresh) > DETECT_MAX_ALERTS:
        chunks.append(f"... {len(fresh) - DETECT_MAX_ALERTS} more alerts truncated")
    body = (
        "MLE ETL detected new JSON objects/fields or a format shape change.\n"
        "Long values are abbreviated; field names are not dropped.\n"
        f"product: {product or '-'}\nsource: {sourceName or '-'}\nalerts: {len(fresh)}\n\n"
        + "\n\n----\n\n".join(chunks)
    )
    if len(body) > DETECT_MAX_BODY:
        body = body[:DETECT_MAX_BODY] + f"\n...({len(body)} chars total, truncated for mail)"
    subject = f"[MLE ETL] {len(fresh)} new JSON field/format product={product or '-'} source={sourceName or '-'}"
    try:
        msg = EmailMessage()
        msg["From"] = DETECT_MAIL_FROM
        msg["To"] = DETECT_MAIL_TO
        msg["Subject"] = subject
        msg.set_content(body)
        with smtplib.SMTP(DETECT_SMTP_HOST, DETECT_SMTP_PORT, timeout=15) as smtp:
            smtp.send_message(msg)
        _detectMarkEmailed(db, fresh, product=product, sourceName=sourceName)
        log.info("detect email sent to %s n=%s product=%s source=%s", DETECT_MAIL_TO, len(fresh), product, sourceName)
    except Exception:
        log.exception("detect email failed")
    return len(fresh)


DEFAULT_WORKER_ARGV = ["--since", "2026-09-08", "--all-factories"]
PRODUCTION_HISTORY_SINCE = date(2026, 9, 8)
WATCH_NAMES = ("Common.py", "MLEParser.py", "MLEParserMonitor.py")
MONITOR_TABLE = "DailyMLEParserMonitor"
UPSERT_BATCH = 400
ZIP_DATE_RE = re.compile(r"/(\d{4})/(\d{2})/(\d{2})/")
MONITOR_DDL = f"""
CREATE TABLE IF NOT EXISTS {MONITOR_TABLE} (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  workDate DATE NOT NULL,
  etlJobId INT NOT NULL,
  kind VARCHAR(16) NOT NULL,
  zipPath VARCHAR(512) NOT NULL,
  zipName VARCHAR(255),
  factory VARCHAR(64),
  mleLogicalPath VARCHAR(512),
  mleName VARCHAR(255),
  stage VARCHAR(32) NOT NULL,
  status VARCHAR(32) NOT NULL,
  error VARCHAR(512),
  spoolPath VARCHAR(512),
  mleTotal INT,
  mlePending INT,
  mleRunning INT,
  mleStored INT,
  mleFailed INT,
  workerPid INT,
  queuedAt DATETIME,
  jobUpdatedAt DATETIME,
  processedAt DATETIME,
  syncedAt DATETIME NOT NULL,
  UNIQUE KEY uk_day_job (workDate, kind, etlJobId),
  KEY idx_zip (workDate, zipPath, kind, status),
  KEY idx_stage (workDate, stage, status),
  KEY idx_processed (workDate, processedAt)
)
"""
MONITOR_COLS = [
    "workDate", "etlJobId", "kind", "zipPath", "zipName", "factory",
    "mleLogicalPath", "mleName", "stage", "status", "error", "spoolPath",
    "mleTotal", "mlePending", "mleRunning", "mleStored", "mleFailed",
    "workerPid", "queuedAt", "jobUpdatedAt", "processedAt", "syncedAt",
]
ZIP_STAGE = {
    Common.STATUS_TO_UNPACK: "ingest",
    Common.STATUS_RUNNING: "unpack",
    Common.STATUS_STORED: "unpackDone",
    Common.STATUS_FAILED: "unpackFailed",
}
MLE_STAGE = {
    Common.STATUS_PENDING: "pendingStore",
    Common.STATUS_RUNNING: "store",
    Common.STATUS_STORED: "stored",
    Common.STATUS_FAILED: "failed",
}
_schemaReady = False


def watchPaths() -> list[Path]:
    return [Common.HERE / name for name in WATCH_NAMES]


def sourceMtimes() -> dict[str, float]:
    stamps: dict[str, float] = {}
    for path in watchPaths():
        try:
            stamps[str(path)] = path.stat().st_mtime
        except OSError:
            stamps[str(path)] = 0.0
    return stamps


def changedNames(before: dict[str, float], after: dict[str, float]) -> list[str]:
    names = []
    for path in watchPaths():
        key = str(path)
        if before.get(key) != after.get(key):
            names.append(path.name)
    return names


def pythonBin() -> str:
    return DEFAULT_PYTHON if Path(DEFAULT_PYTHON).exists() else sys.executable


def acquireMonitorLock() -> None:
    pids = Common.findScriptPids("MLEParserMonitor.py", excludePid=os.getpid())
    if pids:
        raise SystemExit(f"monitor already running pid={pids[0]}")


def toMysqlDt(stamp: str | None) -> str | None:
    value = Common.parseIso(stamp)
    if value is None:
        return None
    return value.astimezone(Common.TZ_SHANGHAI).replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S")


def zipMeta(sourcePath: str, createdAt: str | None = None) -> dict[str, Any]:
    text = sourcePath.replace("\\", "/")
    factory = None
    zipName = Path(text).name if text else None
    parts = [p for p in text.split("/") if p]
    try:
        idx = parts.index("HDZipPackage")
        if idx + 1 < len(parts):
            factory = parts[idx + 1]
            if factory.endswith("_1h_zip"):
                factory = factory[: -len("_1h_zip")]
    except ValueError:
        pass
    workDate = None
    match = ZIP_DATE_RE.search("/" + text if not text.startswith("/") else text)
    if match:
        workDate = date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
    if workDate is None:
        parsed = Common.parseIso(createdAt)
        workDate = (
            parsed.astimezone(Common.TZ_SHANGHAI).date()
            if parsed
            else datetime.now(Common.TZ_SHANGHAI).date()
        )
    return {
        "zipPath": sourcePath or "",
        "zipName": zipName,
        "factory": factory,
        "workDate": workDate.isoformat(),
    }


def jobStage(kind: str, status: str) -> str:
    if kind == "zip":
        return ZIP_STAGE.get(status, status)
    return MLE_STAGE.get(status, status)


def mleCountsByZip(
    scheduler: Common.EtlScheduler,
    sourcePaths: set[str] | None = None,
) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}

    def add(sourcePath: str, status: str, count: int) -> None:
        bucket = out.setdefault(
            sourcePath,
            {"total": 0, "pending": 0, "running": 0, "stored": 0, "failed": 0},
        )
        bucket["total"] += count
        if status in bucket:
            bucket[status] += count

    if sourcePaths is not None and not sourcePaths:
        return out
    batches: list[list[str] | None] = [None]
    if sourcePaths is not None:
        batches = list(Common.chunked(sorted(sourcePaths), 800))
    hasRefs = _tableExists(scheduler.conn, "etlJobRef")
    for batch in batches:
        params: list[Any] = list(batch or [])
        where = ""
        if batch:
            where = " AND r.sourcePath IN (" + ",".join(["?"] * len(batch)) + ")"
        if hasRefs:
            for row in scheduler.conn.execute(
                "SELECT r.sourcePath, j.status, COUNT(*) AS n "
                "FROM etlJobRef r JOIN etlJob j ON j.id=r.mleJobId "
                "WHERE 1=1" + where + " GROUP BY r.sourcePath, j.status",
                params,
            ):
                add(str(row["sourcePath"]), str(row["status"] or ""), int(row["n"]))
            fallbackSql = (
                "SELECT j.sourcePath, j.status, COUNT(*) AS n FROM etlJob j "
                "WHERE j.kind IN ('mle','json') "
                "AND NOT EXISTS (SELECT 1 FROM etlJobRef r WHERE r.mleJobId=j.id)"
            )
        else:
            fallbackSql = (
                "SELECT j.sourcePath, j.status, COUNT(*) AS n FROM etlJob j "
                "WHERE j.kind IN ('mle','json')"
            )
        fallbackParams: list[Any] = []
        if batch:
            fallbackSql += " AND j.sourcePath IN (" + ",".join(["?"] * len(batch)) + ")"
            fallbackParams = list(batch)
        fallbackSql += " GROUP BY j.sourcePath, j.status"
        for row in scheduler.conn.execute(fallbackSql, fallbackParams):
            add(str(row["sourcePath"]), str(row["status"] or ""), int(row["n"]))
    return out


def monitorRow(job: Any, counts: dict[str, dict[str, int]], workerPid: int | None, syncedAt: str) -> dict[str, Any]:
    kind = str(job["kind"] or "")
    status = str(job["status"] or "")
    source = str(job["sourcePath"] or "")
    logical = Common.normalizeNestedPath(job["logicalPath"] or "") or None
    meta = zipMeta(source, job["createdAt"])
    tally = counts.get(source) or {}
    isZip = kind == "zip"
    err = (job["error"] or "").replace("\n", " ")[:512] if job["error"] else None
    return {
        "workDate": meta["workDate"],
        "etlJobId": int(job["id"]),
        "kind": kind,
        "zipPath": meta["zipPath"][:512],
        "zipName": (meta["zipName"] or "")[:255] or None,
        "factory": meta["factory"],
        "mleLogicalPath": None if isZip else (logical or "")[:512] or None,
        "mleName": None if isZip else (Path(logical).name if logical else None),
        "stage": jobStage(kind, status),
        "status": status,
        "error": err,
        "spoolPath": (str(job["spoolPath"])[:512] if job["spoolPath"] else None),
        "mleTotal": tally.get("total", 0) if isZip else None,
        "mlePending": tally.get("pending", 0) if isZip else None,
        "mleRunning": tally.get("running", 0) if isZip else None,
        "mleStored": tally.get("stored", 0) if isZip else None,
        "mleFailed": tally.get("failed", 0) if isZip else None,
        "workerPid": workerPid if status == Common.STATUS_RUNNING else None,
        "queuedAt": toMysqlDt(job["createdAt"]),
        "jobUpdatedAt": toMysqlDt(job["updatedAt"]),
        "processedAt": toMysqlDt(job["updatedAt"]) if status == Common.STATUS_STORED else None,
        "syncedAt": syncedAt,
    }


def fetchJobs(scheduler: Common.EtlScheduler, sinceIso: str | None) -> list[Any]:
    if sinceIso:
        return list(
            scheduler.conn.execute(
                "SELECT * FROM etlJob WHERE updatedAt>=? OR status=? OR kind='zip' ORDER BY id",
                (sinceIso, Common.STATUS_RUNNING),
            )
        )
    return list(scheduler.conn.execute("SELECT * FROM etlJob ORDER BY id"))


def upsertMonitorRows(cur, rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0
    affected = 0
    colSql = ", ".join(Common.quoteIdent(c) for c in MONITOR_COLS)
    assign = ", ".join(
        (
            f"{Common.quoteIdent(c)}=COALESCE(VALUES({Common.quoteIdent(c)}), {Common.quoteIdent(c)})"
            if c == "processedAt"
            else f"{Common.quoteIdent(c)}=VALUES({Common.quoteIdent(c)})"
        )
        for c in MONITOR_COLS
    )
    placeholders = "(" + ", ".join(["%s"] * len(MONITOR_COLS)) + ")"
    table = Common.quoteIdent(MONITOR_TABLE)
    for offset in range(0, len(rows), UPSERT_BATCH):
        chunk = rows[offset : offset + UPSERT_BATCH]
        sql = (
            f"INSERT INTO {table} ({colSql}) VALUES {', '.join([placeholders] * len(chunk))} "
            f"ON DUPLICATE KEY UPDATE {assign}"
        )
        args: list[Any] = []
        for row in chunk:
            args.extend(row.get(c) for c in MONITOR_COLS)
        cur.execute(sql, args)

        affected += int(cur.rowcount or 0)
    return affected

def rewriteStoredBangPaths() -> dict[str, int]:
    """把已入库 sourceFileName / mleLogicalPath 里的 ! 改成 /。"""
    conn = Common.mysqlConnect()
    stats: dict[str, int] = {}
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT TABLE_NAME, COLUMN_NAME
                FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE()
                  AND COLUMN_NAME IN ('sourceFileName', 'mleLogicalPath')
                ORDER BY TABLE_NAME, COLUMN_NAME
                """
            )
            targets = list(cur.fetchall())
            for table, col in targets:
                tableSql = Common.quoteIdent(table)
                colSql = Common.quoteIdent(col)
                cur.execute(
                    f"SELECT COUNT(*) FROM {tableSql} WHERE {colSql} LIKE %s",
                    ("%!%",),
                )
                n = int(cur.fetchone()[0])
                if not n:
                    continue
                cur.execute(
                    f"UPDATE {tableSql} SET {colSql}=REPLACE({colSql}, '!', '/') "
                    f"WHERE {colSql} LIKE %s",
                    ("%!%",),
                )
                stats[f"{table}.{col}"] = int(cur.rowcount)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return stats


def ensureMonitorTable() -> None:
    global _schemaReady
    if _schemaReady:
        return
    Common.ensureSchema(MONITOR_DDL)
    conn = Common.mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME='processedAt'",
                (MONITOR_TABLE,),
            )
            if not int(cur.fetchone()[0]):
                cur.execute(
                    f"ALTER TABLE {Common.quoteIdent(MONITOR_TABLE)} "
                    f"ADD COLUMN processedAt DATETIME NULL AFTER jobUpdatedAt"
                )
                print(f"[monitor] {MONITOR_TABLE}: add processedAt", flush=True)
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.STATISTICS "
                "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND INDEX_NAME='idx_processed'",
                (MONITOR_TABLE,),
            )
            if not int(cur.fetchone()[0]):
                cur.execute(
                    f"ALTER TABLE {Common.quoteIdent(MONITOR_TABLE)} "
                    f"ADD KEY idx_processed (workDate, processedAt)"
                )
        conn.commit()
    finally:
        conn.close()
    _schemaReady = True


def syncDailyMonitor(scheduler: Common.EtlScheduler, sinceIso: str | None) -> tuple[int, str | None]:
    ensureMonitorTable()
    jobs = fetchJobs(scheduler, sinceIso)
    if not jobs:
        return 0, sinceIso
    counts = mleCountsByZip(
        scheduler,
        {str(job["sourcePath"] or "") for job in jobs if job["kind"] == "zip"},
    )
    workerPid = Common.workerPidAlive()
    syncedAt = datetime.now(Common.TZ_SHANGHAI).strftime("%Y-%m-%d %H:%M:%S")
    rows = [monitorRow(job, counts, workerPid, syncedAt) for job in jobs]
    conn = Common.mysqlConnect()
    try:
        with conn.cursor() as cur:
            affected = upsertMonitorRows(cur, rows)
        conn.commit()
    finally:
        conn.close()
    newest = max((str(job["updatedAt"] or "") for job in jobs), default=sinceIso)
    return affected, newest or sinceIso


def workerProc(pid: int | None) -> dict[str, Any]:
    if not pid or not Path(f"/proc/{pid}").exists():
        return {"alive": False, "pid": pid}
    info: dict[str, Any] = {"alive": True, "pid": pid}
    try:
        stat = Path(f"/proc/{pid}/stat").read_text().split()
        startTicks = int(stat[21])
        hz = os.sysconf("SC_CLK_TCK") or 100
        uptime = float(Path("/proc/uptime").read_text().split()[0])
        info["elapsedSec"] = max(0.0, uptime - startTicks / hz)
        info["elapsed"] = Common.formatDuration(info["elapsedSec"])
        info["state"] = stat[2]
    except (OSError, IndexError, ValueError):
        info["elapsed"] = "-"
        info["elapsedSec"] = None
        info["state"] = "?"
    try:
        ioMap = {}
        for line in Path(f"/proc/{pid}/io").read_text().splitlines():
            key, value = line.split(":")
            ioMap[key] = int(value.strip())
        info["readBytes"] = ioMap.get("read_bytes", 0)
        info["writeBytes"] = ioMap.get("write_bytes", 0)
        info["readChars"] = ioMap.get("rchar", 0)
        info["writeChars"] = ioMap.get("wchar", 0)
        info["readGB"] = round(info["readBytes"] / 1024 / 1024 / 1024, 2)
        info["writeGB"] = round(info["writeBytes"] / 1024 / 1024 / 1024, 2)
    except (OSError, ValueError):
        info["readBytes"] = None
        info["writeBytes"] = None
        info["readGB"] = None
        info["writeGB"] = None
    openZips = []
    try:
        for entry in Path(f"/proc/{pid}/fd").iterdir():
            try:
                target = os.readlink(entry)
            except OSError:
                continue
            if target.endswith(".zip") and "/mnt/" in target:
                openZips.append(target)
    except OSError:
        pass
    info["openZips"] = openZips
    info["openZip"] = openZips[0] if openZips else None
    try:
        progress = json.loads(Common.PROGRESS_JSON.read_text(encoding="utf-8"))
        if isinstance(progress, dict):
            info["progress"] = {
                key: progress.get(key)
                for key in ("updatedAt", "stage", "current", "workerPid", "totals")
                if key in progress
            }
    except (OSError, ValueError, TypeError):
        info["progress"] = None
    try:
        with Common.WORKER_LOG.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            handle.seek(max(0, size - 64 * 1024))
            tail = handle.read().decode("utf-8", "replace")
        lines = tail.splitlines()
        info["logTail"] = [redactSensitive(line)[-800:] for line in lines[-12:]]
    except OSError:
        info["logTail"] = []
    return info


def inferStage(scheduler: Common.EtlScheduler, proc: dict[str, Any]) -> dict[str, Any]:
    zipRow = scheduler.conn.execute(
        "SELECT * FROM etlJob WHERE status=? AND kind='zip' ORDER BY id LIMIT 1",
        (Common.STATUS_RUNNING,),
    ).fetchone()
    mleRow = scheduler.conn.execute(
        "SELECT * FROM etlJob WHERE status=? AND kind IN ('mle','json') ORDER BY id LIMIT 1",
        (Common.STATUS_RUNNING,),
    ).fetchone()
    unpackRow = scheduler.conn.execute(
        "SELECT sourcePath, createdAt FROM etlJob WHERE status=? AND kind='zip' ORDER BY id LIMIT 1",
        (Common.STATUS_TO_UNPACK,),
    ).fetchone()
    pendingRow = scheduler.conn.execute(
        "SELECT id FROM etlJob WHERE status=? AND kind='mle' ORDER BY id LIMIT 1",
        (Common.STATUS_PENDING,),
    ).fetchone()
    zipRun = dict(zipRow) if zipRow else None
    mleRun = dict(mleRow) if mleRow else None
    if zipRun:
        return {
            "stage": "unpack",
            "detail": zipRun.get("sourcePath"),
            "startedAt": zipRun.get("updatedAt"),
        }
    if mleRun:
        monitor = (_jsonObject(mleRun.get("extra")).get("monitor") or {})
        return {
            "stage": monitor.get("stage") or "store",
            "detail": mleRun.get("logicalPath") or mleRun.get("sourcePath"),
            "startedAt": mleRun.get("updatedAt"),
        }
    if proc.get("alive") and proc.get("openZip"):
        return {"stage": "ingest", "detail": proc.get("openZip"), "startedAt": None}
    if proc.get("alive") and unpackRow:
        return {
            "stage": "ingest",
            "detail": unpackRow["sourcePath"],
            "startedAt": unpackRow["createdAt"],
        }
    if proc.get("alive") and pendingRow:
        return {"stage": "store", "detail": "pending mle", "startedAt": None}
    if proc.get("alive"):
        return {"stage": "scan", "detail": None, "startedAt": None}
    totals = (scheduler.snapshot().get("totals") or {})
    if int(totals.get("active") or 0):
        return {"stage": "idle", "detail": "worker down, queue active", "startedAt": None}
    return {"stage": "idle", "detail": None, "startedAt": None}


def jobTimings(scheduler: Common.EtlScheduler) -> list[str]:
    rows = list(
        scheduler.conn.execute(
            "SELECT id, kind, status, sourcePath, logicalPath, createdAt, updatedAt "
            "FROM etlJob ORDER BY id DESC LIMIT 8"
        )
    )
    lines = []
    for row in rows:
        age = Common.formatDuration(Common.durationSec(row["createdAt"]))
        wait = Common.formatDuration(Common.durationSec(row["updatedAt"]))
        name = Path(row["logicalPath"] or row["sourcePath"] or "").name
        lines.append(
            f"  job {row['id']} {row['kind']}.{row['status']} inQueue={age} sinceUpdate={wait} {name}"
        )
    return lines


def renderDashboard(
    scheduler: Common.EtlScheduler,
    *,
    syncCount: int | None = None,
    watermark: str | None = None,
    syncError: str | None = None,
) -> str:
    pid = Common.workerPidAlive()
    proc = workerProc(pid)
    snap = scheduler.snapshot()
    stage = inferStage(scheduler, proc)
    stage["elapsed"] = (
        Common.formatDuration(Common.durationSec(stage.get("startedAt")))
        if stage.get("startedAt")
        else proc.get("elapsed") or "-"
    )
    host = socket.gethostname()
    now = datetime.now(Common.TZ_SHANGHAI).strftime("%Y-%m-%d %H:%M:%S %z")
    totals = snap.get("totals") or {}
    kindStatus = " ".join(
        f"{row['kind']}.{row['status']}={row['count']}" for row in snap.get("byKindStatus") or []
    )
    detail = stage.get("detail") or "-"
    if syncError:
        syncLine = f"[monitor] DailyMLEParserMonitor sync error: {syncError}"
    else:
        syncLine = (
            f"[monitor] DailyMLEParserMonitor upsert={syncCount if syncCount is not None else '-'} "
            f"watermark={watermark or '-'}"
        )
    lines = [
        f"=== MLEParserMonitor {now} host={host} ===",
        (
            f"worker={'ALIVE' if proc.get('alive') else 'DOWN'} pid={pid or '-'} "
            f"elapsed={proc.get('elapsed', '-')} state={proc.get('state', '-')} "
            f"read={proc.get('readGB') if proc.get('readGB') is not None else '-'}GB"
        ),
        f"stage {stage.get('stage')} elapsed={stage.get('elapsed')} {detail}",
        (
            f"queue {kindStatus or '(empty)'} jobs={totals.get('jobs', 0)} "
            f"active={totals.get('active', 0)} stored={totals.get('done', 0)} failed={totals.get('failed', 0)}"
        ),
        syncLine,
    ]
    timings = jobTimings(scheduler)
    if timings:
        lines.append("recent jobs:")
        lines.extend(timings)
    for item in (snap.get("failedRecent") or [])[:3]:
        err = redactSensitive(item.get("error") or "").replace("\n", " ")[:160]
        name = item.get("logicalPath") or item.get("sourcePath")
        lines.append(f"failed {item.get('kind')} id={item.get('id')} {name} {err}")
    return "\n".join(lines)




def _jsonObject(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if not raw:
        return {}
    try:
        value = json.loads(str(raw))
        return value if isinstance(value, dict) else {}
    except (TypeError, ValueError):
        return {}


def _tableExists(conn: sqlite3.Connection, name: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone() is not None


def _sumValues(value: Any) -> int:
    if isinstance(value, dict):
        return sum(_sumValues(item) for item in value.values())
    if isinstance(value, list):
        return sum(_sumValues(item) for item in value)
    return int(value or 0) if isinstance(value, (int, float)) else 0


def _zipWindow(path: str) -> dict[str, str | None]:
    name = Path(path).name
    candidates = [name]
    lower = name.lower()
    if lower.endswith(".part"):
        candidates.append(name[:-5])
    elif ".part." in lower:
        index = lower.index(".part.")
        candidates.append(name[:index] + name[index + 5:])
    match = next((Common.L1_HOURLY.match(item) for item in candidates if Common.L1_HOURLY.match(item)), None)
    data = match.groupdict() if match else {}
    return {
        "windowStart": data.get("windowStart"),
        "windowEnd": data.get("windowEnd"),
        "logType": data.get("logType"),
    }


def scanDiskInventory(
    since: date,
    queueByPath: dict[str, dict[str, Any]],
    *,
    countDiskMles: bool = False,
) -> tuple[list[dict[str, Any]], list[str]]:
    rows: list[dict[str, Any]] = []
    errors: list[str] = []
    day = since
    today = datetime.now(Common.TZ_SHANGHAI).date()
    while day <= today:
        rel = Path(f"{day:%Y}") / f"{day:%m}" / f"{day:%d}"
        for factoryFolder in Common.FACTORY_FOLDERS:
            folder = Common.ZIP_PACKAGE_ROOT / factoryFolder / rel
            if not folder.is_dir():
                continue
            try:
                entries = sorted(folder.iterdir())
            except OSError as exc:
                errors.append(f"{folder}: {exc}")
                continue
            for path in entries:
                try:
                    if not path.is_file():
                        continue
                    size = path.stat().st_size
                except OSError as exc:
                    errors.append(f"{path}: {exc}")
                    continue
                name = path.name
                match = Common.L1_HOURLY.match(name)
                lower = name.lower()
                if lower.endswith(".lftp-pget-status"):
                    continue
                if ".part." in lower or lower.endswith(".part"):
                    diskStatus = "part"
                elif match is None:
                    if not Common.isArchiveFileName(name):
                        continue
                    diskStatus = "invalidName"
                else:
                    if size <= 0:
                        diskStatus = "empty"
                    else:
                        diskStatus = "complete"
                source = str(path)
                queued = queueByPath.get(source)
                row = {
                    "factory": factoryFolder.removesuffix("_1h_zip"),
                    "factoryFolder": factoryFolder,
                    "workDate": day.isoformat(),
                    "path": source,
                    "name": name,
                    "size": size,
                    "diskStatus": diskStatus,
                    "queueId": queued.get("id") if queued else None,
                    "queueStatus": queued.get("status") if queued else "notQueued",
                    **_zipWindow(source),
                }
                if diskStatus == "complete" and countDiskMles and not queued:
                    started = time.monotonic()
                    try:
                        row["diskPhysicalMles"] = sum(1 for _ in Common.unpackZip(path))
                    except Exception as exc:
                        row["diskCountError"] = str(exc)[:1000]
                    row["diskCountElapsedSec"] = round(time.monotonic() - started, 6)
                rows.append(row)
        day += timedelta(days=1)
    return rows, errors


def collectProductionHistory(scheduler: Common.EtlScheduler, since: date) -> list[dict[str, Any]]:
    """Build a compact daily ledger without loading historical job details."""
    zipJobs = [
        dict(row) for row in scheduler.conn.execute(
            "SELECT id, sourcePath, createdAt, status FROM etlJob WHERE kind='zip'"
        )
    ]
    queueByPath = {str(row.get("sourcePath") or ""): row for row in zipJobs}
    diskRows, _ = scanDiskInventory(since, queueByPath, countDiskMles=False)
    mleCounts: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for row in scheduler.conn.execute(
        "SELECT sourcePath, status, COUNT(*) AS n FROM etlJob "
        "WHERE kind IN ('mle','json') GROUP BY sourcePath, status"
    ):
        mleCounts[str(row["sourcePath"] or "")][str(row["status"] or "unknown")] += int(row["n"] or 0)

    dailyMap: dict[tuple[str, str], dict[str, Any]] = {}

    def daily(factory: Any, workDate: Any) -> dict[str, Any]:
        key = (str(factory or "-"), str(workDate or "-"))
        return dailyMap.setdefault(key, {
            "factory": key[0], "date": key[1], "isTotal": False,
            "landedFiles": 0, "completeZips": 0, "partFiles": 0,
            "nonTargetFiles": 0, "emptyFiles": 0, "physicalMles": 0,
            "queuedMles": 0, "storedMles": 0, "runningMles": 0,
            "pendingMles": 0, "failedMles": 0, "sharedMles": 0,
            "dedupeDropped": 0, "affectedRows": 0, "sqlNull": 0,
        })

    dayCursor = since
    today = Common.shanghaiToday()
    while dayCursor <= today:
        for factoryFolder in Common.FACTORY_FOLDERS:
            daily(factoryFolder.removesuffix("_1h_zip"), dayCursor.isoformat())
        dayCursor += timedelta(days=1)
    for row in diskRows:
        item = daily(row.get("factory"), row.get("workDate"))
        item["landedFiles"] += 1
        diskStatus = str(row.get("diskStatus") or "unknown")
        if diskStatus == "complete":
            item["completeZips"] += 1
        elif diskStatus == "part":
            item["partFiles"] += 1
        elif diskStatus in {"ict", "nonTarget", "invalidName"}:
            item["nonTargetFiles"] += 1
        elif diskStatus == "empty":
            item["emptyFiles"] += 1
    for job in zipJobs:
        meta = zipMeta(str(job.get("sourcePath") or ""), job.get("createdAt"))
        if str(meta.get("workDate") or "") < since.isoformat():
            continue
        item = daily(meta.get("factory"), meta.get("workDate"))
        counts = mleCounts.get(str(job.get("sourcePath") or ""), {})
        total = sum(int(value or 0) for value in counts.values())
        item["physicalMles"] += total
        item["queuedMles"] += total
        item["storedMles"] += int(counts.get(Common.STATUS_STORED, 0))
        item["runningMles"] += int(counts.get(Common.STATUS_RUNNING, 0))
        item["pendingMles"] += int(counts.get(Common.STATUS_PENDING, 0))
        item["failedMles"] += int(counts.get(Common.STATUS_FAILED, 0))

    rows = list(dailyMap.values())
    for item in rows:
        queued = int(item["queuedMles"])
        stored = int(item["storedMles"])
        item["unaccountedMles"] = max(
            0, queued - stored - int(item["runningMles"])
            - int(item["pendingMles"]) - int(item["failedMles"]),
        )
        item["completionRate"] = round(stored / queued * 100.0, 1) if queued else 0.0
    output = list(rows)
    for workDate in sorted({str(row["date"]) for row in rows}, reverse=True):
        rowsForDate = [row for row in rows if row["date"] == workDate]
        total = daily("全部工厂", workDate).copy()
        total["isTotal"] = True
        for key in (
            "landedFiles", "completeZips", "partFiles", "nonTargetFiles", "emptyFiles",
            "physicalMles", "queuedMles", "storedMles", "runningMles", "pendingMles",
            "failedMles", "sharedMles", "dedupeDropped", "affectedRows", "sqlNull",
            "unaccountedMles",
        ):
            total[key] = sum(int(row.get(key) or 0) for row in rowsForDate)
        total["completionRate"] = round(
            total["storedMles"] / total["queuedMles"] * 100.0, 1
        ) if total["queuedMles"] else 0.0
        output.append(total)
    output.sort(key=lambda item: (item["date"], bool(item.get("isTotal")), item["factory"]), reverse=True)
    return output


def collectDashboardData(
    scheduler: Common.EtlScheduler,
    *,
    since: date,
    countDiskMles: bool,
    mleLimit: int,
    syncCount: int | None,
    watermark: str | None,
    syncError: str | None,
    noSync: bool,
) -> dict[str, Any]:
    sinceLocal = datetime.combine(since, datetime.min.time(), tzinfo=Common.TZ_SHANGHAI)
    sinceIso = sinceLocal.astimezone(Common.timezone.utc).isoformat()
    candidateJobs = [
        dict(row) for row in scheduler.conn.execute(
            "SELECT * FROM etlJob WHERE createdAt>=? OR updatedAt>=? OR status=? ORDER BY id",
            (sinceIso, sinceIso, Common.STATUS_RUNNING),
        )
    ]
    jobs = [
        job for job in candidateJobs
        if zipMeta(str(job.get("sourcePath") or ""), job.get("createdAt"))["workDate"] >= since.isoformat()
    ]
    zipJobs = [job for job in jobs if job.get("kind") == "zip"]
    mleJobs = [job for job in jobs if job.get("kind") in {"mle", "json"}]
    zipById = {int(job["id"]): job for job in zipJobs}
    queueByPath = {str(job.get("sourcePath") or ""): job for job in zipJobs}
    diskScanStartedAt = Common.nowIso()
    diskScanClock = time.monotonic()
    diskRows, diskErrors = scanDiskInventory(
        since, queueByPath, countDiskMles=countDiskMles
    )
    diskScanCompletedAt = Common.nowIso()
    diskScanElapsedSec = round(time.monotonic() - diskScanClock, 6)
    for diskRow in diskRows:
        diskRow["scannedAt"] = diskScanCompletedAt

    refs: list[dict[str, Any]] = []
    if zipById and _tableExists(scheduler.conn, "etlJobRef"):
        for zipIds in Common.chunked(list(zipById), 800):
            marks = ",".join(["?"] * len(zipIds))
            refs.extend(
                dict(row) for row in scheduler.conn.execute(
                    f"SELECT * FROM etlJobRef WHERE zipJobId IN ({marks}) ORDER BY id",
                    zipIds,
                )
            )
    refsByZip: dict[int, list[dict[str, Any]]] = defaultdict(list)
    refsByMle: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for ref in refs:
        refsByZip[int(ref["zipJobId"])].append(ref)
        refsByMle[int(ref["mleJobId"])].append(ref)

    zipIdByPath = {str(job.get("sourcePath") or ""): int(job["id"]) for job in zipJobs}
    for job in mleJobs:
        jid = int(job["id"])
        if refsByMle.get(jid):
            continue
        zid = zipIdByPath.get(str(job.get("sourcePath") or ""))
        if zid:
            fallback = {
                "zipJobId": zid, "mleJobId": jid,
                "sourcePath": job.get("sourcePath"),
                "logicalPath": job.get("logicalPath"),
                "sha256": job.get("sha256"), "shared": 0,
                "createdAt": job.get("createdAt"),
            }
            refsByZip[zid].append(fallback)
            refsByMle[jid].append(fallback)

    displayMleJobs = list(mleJobs)
    knownMleIds = {int(job["id"]) for job in displayMleJobs}
    missingMleIds = sorted({int(ref["mleJobId"]) for ref in refs} - knownMleIds)
    for mleIds in Common.chunked(missingMleIds, 800):
        marks = ",".join(["?"] * len(mleIds))
        displayMleJobs.extend(
            dict(row) for row in scheduler.conn.execute(
                f"SELECT * FROM etlJob WHERE id IN ({marks})", mleIds
            )
        )
    mleById = {int(job["id"]): job for job in displayMleJobs}
    diskByPath = {row["path"]: row for row in diskRows}
    zipRows: list[dict[str, Any]] = []
    for job in zipJobs:
        jid = int(job["id"])
        monitor = _jsonObject(job.get("extra")).get("monitor") or {}
        jobRefs = refsByZip.get(jid, [])
        statuses = defaultdict(int)
        dedupeDropped = 0
        affected = 0
        sqlNull = 0
        products: dict[str, int] = defaultdict(int)
        for ref in jobRefs:
            mle = mleById.get(int(ref["mleJobId"]))
            if not mle:
                continue
            statuses[str(mle.get("status") or "unknown")] += 1
            mon = _jsonObject(mle.get("extra")).get("monitor") or {}
            quality = ((mon.get("extract") or {}).get("quality") or {})
            dedupeDropped += sum(
                int(item.get("dedupeDropped") or 0)
                for item in (quality.get("tables") or {}).values()
                if isinstance(item, dict)
            )
            if not int(ref.get("shared") or 0):
                sql = mon.get("sql") or {}
                affected += int(sql.get("affectedRows") or 0)
                sqlNull += sum(
                    _sumValues((table or {}).get("nullCells") or {})
                    for table in (sql.get("tables") or {}).values()
                    if isinstance(table, dict)
                )
                product = str(mon.get("product") or sql.get("product") or "UNKNOWN")
                products[product] += int(sql.get("affectedRows") or 0)
        meta = zipMeta(str(job.get("sourcePath") or ""), job.get("createdAt"))
        window = _zipWindow(str(job.get("sourcePath") or ""))
        disk = diskByPath.get(str(job.get("sourcePath") or ""), {})
        zipRows.append({
            "id": jid,
            "factory": meta.get("factory"),
            "workDate": meta.get("workDate"),
            **window,
            "name": Path(str(job.get("sourcePath") or "")).name,
            "path": job.get("sourcePath"),
            "diskStatus": disk.get("diskStatus", monitor.get("diskStatus") or "queueOnly"),
            "queueStatus": job.get("status"),
            "unpackStage": monitor.get("stage"),
            "physicalMles": monitor.get("physicalMleCount", len(jobRefs)),
            "queueMles": len(jobRefs),
            "pending": statuses.get(Common.STATUS_PENDING, 0),
            "running": statuses.get(Common.STATUS_RUNNING, 0),
            "stored": statuses.get(Common.STATUS_STORED, 0),
            "failed": statuses.get(Common.STATUS_FAILED, 0),
            "shared": sum(int(ref.get("shared") or 0) for ref in jobRefs),
            "dedupeDropped": dedupeDropped,
            "affectedRows": affected,
            "sqlNull": sqlNull,
            "productAffected": dict(products),
            "queuedAt": job.get("createdAt"),
            "completedAt": job.get("updatedAt") if job.get("status") in {Common.STATUS_STORED, Common.STATUS_FAILED} else None,
            "elapsedSec": Common.durationSec(
                job.get("createdAt"),
                job.get("updatedAt") if job.get("status") in {Common.STATUS_STORED, Common.STATUS_FAILED} else None,
            ),
            "error": job.get("error") or monitor.get("error"),
        })

    mleRows: list[dict[str, Any]] = []
    for job in sorted(displayMleJobs, key=lambda item: int(item["id"]), reverse=True):
        jid = int(job["id"])
        monitor = _jsonObject(job.get("extra")).get("monitor") or {}
        jobRefs = refsByMle.get(jid) or [{
            "zipJobId": None, "sourcePath": job.get("sourcePath"),
            "logicalPath": job.get("logicalPath"), "shared": 0,
        }]
        spool = str(job.get("spoolPath") or "")
        try:
            spoolSize = Path(spool).stat().st_size if spool else None
        except OSError:
            spoolSize = None
        for ref in jobRefs:
            parent = zipById.get(int(ref["zipJobId"])) if ref.get("zipJobId") else None
            sourcePath = str(ref.get("sourcePath") or job.get("sourcePath") or "")
            mleRows.append({
                "id": jid,
                "parentZipId": ref.get("zipJobId"),
                "parentZip": Path(sourcePath).name,
                "window": _zipWindow(sourcePath).get("windowStart"),
                "logicalPath": Common.normalizeNestedPath(ref.get("logicalPath") or job.get("logicalPath") or ""),
                "sourceName": Path(str(ref.get("logicalPath") or job.get("logicalPath") or "")).name,
                "spoolPath": spool,
                "spoolSize": spoolSize,
                "sha256": job.get("sha256") or ref.get("sha256"),
                "shared": bool(ref.get("shared")),
                "status": job.get("status"),
                "stage": monitor.get("stage") or jobStage(str(job.get("kind")), str(job.get("status"))),
                "product": monitor.get("product"),
                "error": job.get("error") or monitor.get("error"),
                "decode": monitor.get("decode") or {},
                "extract": monitor.get("extract") or {},
                "sql": monitor.get("sql") or {},
                "decodeSec": (monitor.get("decode") or {}).get("elapsedSec"),
                "extractSec": (monitor.get("extract") or {}).get("elapsedSec"),
                "dedupeSec": (((monitor.get("extract") or {}).get("quality") or {}).get("dedupeElapsedSec")),
                "mysqlSec": monitor.get("mysqlElapsedSec"),
                "elapsedSec": monitor.get("processingElapsedSec") or Common.durationSec(
                    job.get("createdAt"),
                    job.get("updatedAt") if job.get("status") in {Common.STATUS_STORED, Common.STATUS_FAILED} else None,
                ),
                "queuedAt": job.get("createdAt"),
                "updatedAt": job.get("updatedAt"),
                "originalSource": job.get("sourcePath"),
                "originalLogical": job.get("logicalPath"),
                "parentStatus": parent.get("status") if parent else None,
            })
            if len(mleRows) >= max(1, mleLimit):
                break
        if len(mleRows) >= max(1, mleLimit):
            break

    productStats: dict[str, dict[str, Any]] = {}
    for job in mleJobs:
        monitor = _jsonObject(job.get("extra")).get("monitor") or {}
        sql = monitor.get("sql") or {}
        product = str(monitor.get("product") or sql.get("product") or "UNKNOWN")
        row = productStats.setdefault(product, {
            "product": product, "mleJobs": 0, "affectedRows": 0, "sqlNull": 0,
            "fkSkips": 0, "drop": 0, "dedupeDropped": 0, "retries": 0,
            "stored": 0, "failed": 0,
        })
        row["mleJobs"] += 1
        row["stored"] += int(job.get("status") == Common.STATUS_STORED)
        row["failed"] += int(job.get("status") == Common.STATUS_FAILED)
        row["affectedRows"] += int(sql.get("affectedRows") or 0)
        row["sqlNull"] += sum(
            _sumValues((table or {}).get("nullCells") or {})
            for table in (sql.get("tables") or {}).values() if isinstance(table, dict)
        )
        row["fkSkips"] += _sumValues(sql.get("foreignKeySkips") or {})
        row["retries"] += int(sql.get("retryCount") or 0)
        quality = ((monitor.get("extract") or {}).get("quality") or {})
        row["drop"] += sum(
            _sumValues((quality.get(kind) or {}).get("dropReasons") or {})
            for kind in ("sensor", "nvlink", "die")
        )
        row["dedupeDropped"] += sum(
            int(item.get("dedupeDropped") or 0)
            for item in (quality.get("tables") or {}).values() if isinstance(item, dict)
        )

    fieldEvents: list[dict[str, Any]] = []
    fieldError = None
    try:
        if _tableExists(scheduler.conn, "etlDetectAlert"):
            cols = {row[1] for row in scheduler.conn.execute("PRAGMA table_info(etlDetectAlert)")}
            if {"product", "sourceZip", "sourceMle", "addedKeys"}.issubset(cols):
                for row in scheduler.conn.execute(
                    "SELECT * FROM etlDetectAlert WHERE firstSeen>=? ORDER BY product, firstSeen, jsonPath",
                    (since.isoformat(),),
                ):
                    item = dict(row)
                    item["addedKeys"] = _jsonObject('{"v":' + (item.get("addedKeys") or "[]") + '}').get("v", [])
                    fieldEvents.append(item)
    except Exception as exc:
        fieldError = f"{type(exc).__name__}: {exc}"

    eventsByZip: dict[str, int] = defaultdict(int)
    for event in fieldEvents:
        eventsByZip[str(event.get("sourceZip") or "")] += 1
    def newHourCell(key: tuple[str, str, str]) -> dict[str, Any]:
        return {
            "factory": key[0], "date": key[1], "hour": key[2],
            "zipCount": 0, "zipPaths": set(), "mleCount": 0, "statuses": set(),
            "earliestQueued": None, "lastCompleted": None, "totalElapsedSec": 0.0,
            "productAffected": defaultdict(int), "sqlNull": 0, "fieldAdds": 0,
            "diskPaths": set(), "diskByStatus": defaultdict(set),
            "lastScanAt": diskScanCompletedAt,
        }

    nowLocal = datetime.now(Common.TZ_SHANGHAI)
    matrixMap: dict[tuple[str, str, str], dict[str, Any]] = {}
    todayText = nowLocal.date().isoformat()
    for factoryFolder in Common.FACTORY_FOLDERS:
        factoryName = factoryFolder.removesuffix("_1h_zip")
        for hourValue in range(24):
            key = (factoryName, todayText, f"{hourValue:02d}")
            matrixMap[key] = newHourCell(key)
    for disk in diskRows:
        windowStart = str(disk.get("windowStart") or "")
        if len(windowStart) < 10:
            continue
        hour = windowStart[8:10]
        key = (str(disk.get("factory") or "-"), str(disk.get("workDate") or "-"), hour)
        cell = matrixMap.setdefault(key, newHourCell(key))
        diskPath = str(disk.get("path") or "")
        diskStatus = str(disk.get("diskStatus") or "unknown")
        cell["diskPaths"].add(diskPath)
        cell["diskByStatus"][diskStatus].add(diskPath)
        cell["statuses"].add(diskStatus)
        if diskStatus == "complete":
            cell["zipPaths"].add(diskPath)
            cell["statuses"].add(str(disk.get("queueStatus") or "notQueued"))
        cell["zipCount"] = len(cell["zipPaths"])
    for row in zipRows:
        windowStart = str(row.get("windowStart") or "")
        if len(windowStart) < 10:
            continue
        hour = windowStart[8:10]
        key = (str(row.get("factory") or "-"), str(row.get("workDate") or "-"), hour)
        cell = matrixMap.setdefault(key, newHourCell(key))
        cell["mleCount"] += int(row.get("physicalMles") or 0)
        cell["zipPaths"].add(str(row.get("path") or ""))
        cell["zipCount"] = len(cell["zipPaths"])
        cell["statuses"].add(str(row.get("queueStatus") or "-"))
        queued = row.get("queuedAt")
        completed = row.get("completedAt")
        if queued and (cell["earliestQueued"] is None or queued < cell["earliestQueued"]):
            cell["earliestQueued"] = queued
        if completed and (cell["lastCompleted"] is None or completed > cell["lastCompleted"]):
            cell["lastCompleted"] = completed
        cell["totalElapsedSec"] += float(row.get("elapsedSec") or 0)
        for product, affected in (row.get("productAffected") or {}).items():
            cell["productAffected"][product] += int(affected or 0)
        cell["sqlNull"] += int(row.get("sqlNull") or 0)
        cell["fieldAdds"] += eventsByZip.get(str(row.get("path") or ""), 0)
    matrix = []
    for cell in sorted(matrixMap.values(), key=lambda item: (item["date"], item["factory"], item["hour"])):
        diskByStatus = cell["diskByStatus"]
        cell["completeZips"] = len(diskByStatus.get("complete") or ())
        cell["partFiles"] = len(diskByStatus.get("part") or ())
        cell["nonTargetFiles"] = sum(len(diskByStatus.get(name) or ()) for name in ("ict", "nonTarget"))
        cell["emptyFiles"] = len(diskByStatus.get("empty") or ())
        cell["scanFiles"] = len(cell["diskPaths"])
        statusParts = []
        for statusName in ("complete", "part", "ict", "nonTarget", "empty"):
            count = len(diskByStatus.get(statusName) or ())
            if count:
                statusParts.append(f"{statusName}={count}")
        cell["scanStatuses"] = " · ".join(statusParts) or "无文件"
        hourStart = datetime.strptime(f"{cell['date']}{cell['hour']}", "%Y-%m-%d%H").replace(tzinfo=Common.TZ_SHANGHAI)
        hourEnd = hourStart + timedelta(hours=1)
        queueStates = set(cell["statuses"])
        lastCompleted = Common.parseIso(cell.get("lastCompleted"))
        active = bool(queueStates.intersection({Common.STATUS_TO_UNPACK, Common.STATUS_PENDING, Common.STATUS_RUNNING}))
        if nowLocal < hourStart:
            cell["scanState"] = "等待窗口"
            cell["hourTimer"] = {"mode": "countdown", "epoch": int(hourStart.timestamp()), "label": "距开始"}
        elif nowLocal < hourEnd:
            cell["scanState"] = "扫描中 · 完整包" if cell["completeZips"] else ("扫描中 · .part" if cell["partFiles"] else "扫描中 · 未发现")
            cell["hourTimer"] = {"mode": "countdown", "epoch": int(hourEnd.timestamp()), "label": "本小时剩余"}
        else:
            cell["scanState"] = "已发现完整包" if cell["completeZips"] else (".part 未完成" if cell["partFiles"] else ("空包" if cell["emptyFiles"] else ("仅非目标包" if cell["nonTargetFiles"] else "未发现")))
            if lastCompleted and not active:
                delay = max(0, int((lastCompleted - hourEnd).total_seconds()))
                cell["hourTimer"] = {"mode": "fixed", "seconds": delay, "label": "完成延迟"}
            else:
                cell["hourTimer"] = {"mode": "elapsed", "epoch": int(hourEnd.timestamp()), "label": "窗口结束后"}
        cell["hourWindow"] = f"{cell['hour']}:00–{(int(cell['hour']) + 1) % 24:02d}:00"
        cell["statuses"] = ", ".join(sorted(queueStates))
        cell["productAffected"] = dict(cell["productAffected"])
        matrix.append(cell)

    # Daily factory ledger. Keep every KPI traceable to a detail table below.
    factoryDailyMap: dict[tuple[str, str], dict[str, Any]] = {}

    def dailyFactory(factory: Any, workDate: Any) -> dict[str, Any]:
        key = (str(factory or "-"), str(workDate or "-"))
        return factoryDailyMap.setdefault(key, {
            "factory": key[0], "date": key[1], "isTotal": False,
            "landedFiles": 0, "completeZips": 0, "partFiles": 0,
            "nonTargetFiles": 0, "emptyFiles": 0,
            "physicalMles": 0, "queuedMles": 0, "storedMles": 0,
            "runningMles": 0, "pendingMles": 0, "failedMles": 0,
            "sharedMles": 0, "dedupeDropped": 0, "affectedRows": 0,
            "sqlNull": 0,
        })

    dayCursor = since
    while dayCursor <= nowLocal.date():
        for factoryFolder in Common.FACTORY_FOLDERS:
            dailyFactory(factoryFolder.removesuffix("_1h_zip"), dayCursor.isoformat())
        dayCursor += timedelta(days=1)

    for row in diskRows:
        daily = dailyFactory(row.get("factory"), row.get("workDate"))
        daily["landedFiles"] += 1
        diskStatus = str(row.get("diskStatus") or "unknown")
        if diskStatus == "complete":
            daily["completeZips"] += 1
        elif diskStatus == "part":
            daily["partFiles"] += 1
        elif diskStatus in {"ict", "nonTarget", "invalidName"}:
            daily["nonTargetFiles"] += 1
        elif diskStatus == "empty":
            daily["emptyFiles"] += 1
    for row in zipRows:
        daily = dailyFactory(row.get("factory"), row.get("workDate"))
        for source, target in (
            ("physicalMles", "physicalMles"), ("queueMles", "queuedMles"),
            ("stored", "storedMles"), ("running", "runningMles"),
            ("pending", "pendingMles"), ("failed", "failedMles"),
            ("shared", "sharedMles"), ("dedupeDropped", "dedupeDropped"),
            ("affectedRows", "affectedRows"), ("sqlNull", "sqlNull"),
        ):
            daily[target] += int(row.get(source) or 0)
    factoryDaily: list[dict[str, Any]] = []
    for daily in factoryDailyMap.values():
        queued = int(daily["queuedMles"])
        stored = int(daily["storedMles"])
        daily["unaccountedMles"] = max(
            0, queued - stored - int(daily["runningMles"])
            - int(daily["pendingMles"]) - int(daily["failedMles"]),
        )
        daily["completionRate"] = round(stored / queued * 100.0, 1) if queued else 0.0
        factoryDaily.append(daily)
    for workDate in sorted({str(row["date"]) for row in factoryDaily}, reverse=True):
        rowsForDate = [row for row in factoryDaily if row["date"] == workDate]
        total = dailyFactory("全部工厂", workDate).copy()
        total["isTotal"] = True
        for key in (
            "landedFiles", "completeZips", "partFiles", "nonTargetFiles", "emptyFiles",
            "physicalMles", "queuedMles", "storedMles", "runningMles", "pendingMles",
            "failedMles", "sharedMles", "dedupeDropped", "affectedRows", "sqlNull",
            "unaccountedMles",
        ):
            total[key] = sum(int(row.get(key) or 0) for row in rowsForDate)
        total["completionRate"] = round(
            total["storedMles"] / total["queuedMles"] * 100.0, 1
        ) if total["queuedMles"] else 0.0
        factoryDaily.append(total)
    factoryDaily.sort(key=lambda item: (item["date"], bool(item.get("isTotal")), item["factory"]), reverse=True)

    failures: list[dict[str, Any]] = []
    for row in diskRows:
        if row.get("diskStatus") != "complete":
            failures.append({
                "type": "diskSkip", "source": row.get("path"),
                "detail": row.get("diskStatus"), "count": 1,
            })
    for job in mleJobs + zipJobs:
        monitor = _jsonObject(job.get("extra")).get("monitor") or {}
        if job.get("status") == Common.STATUS_FAILED:
            failures.append({
                "type": "failed", "source": job.get("logicalPath") or job.get("sourcePath"),
                "detail": job.get("error") or monitor.get("error"), "count": 1,
            })
        sql = monitor.get("sql") or {}
        for key, count in (sql.get("foreignKeySkips") or {})
        items():
            if count:
                failures.append({"type": "foreignKeySkip", "source": job.get("logicalPath"), "detail": key, "count": count})
        for logical, tableStats in (sql.get("tables") or {}).items():
            for field, count in ((tableStats or {}).get("nullCells") or {}).items():
                if count:
                    failures.append({"type": "sqlNull", "source": job.get("logicalPath"), "detail": f"{logical}.{field}", "count": count})
        if sql.get("retryCount"):
            failures.append({"type": "retry", "source": job.get("logicalPath"), "detail": sql.get("finalResult"), "count": sql.get("retryCount")})
        quality = ((monitor.get("extract") or {}).get("quality") or {})
        for logical, tableStats in (quality.get("tables") or {}).items():
            if (tableStats or {}).get("dedupeDropped"):
                failures.append({"type": "dedupeDrop", "source": job.get("logicalPath"), "detail": logical, "count": tableStats["dedupeDropped"]})
        for kind in ("sensor", "nvlink", "die"):
            bucket = quality.get(kind) or {}
            for group, label in (("dropReasons", "Drop"), ("missingFields", "Missing"), ("invalidFields", "Invalid")):
                for reason, count in (bucket.get(group) or {}).items():
                    if count:
                        failures.append({"type": f"{kind}{label}", "source": job.get("logicalPath"), "detail": reason, "count": count})
    for ref in refs:
        if ref.get("shared"):
            failures.append({
                "type": "sharedSha", "source": ref.get("logicalPath"),
                "detail": f"mleJob={ref.get('mleJobId')} zipJob={ref.get('zipJobId')}",
                "count": 1,
            })

    completeDisk = [row for row in diskRows if row.get("diskStatus") == "complete"]
    partDisk = [row for row in diskRows if row.get("diskStatus") == "part"]
    rejectedDisk = [row for row in diskRows if row.get("diskStatus") not in {"complete", "part"}]
    unqueuedDisk = [row for row in completeDisk if not row.get("queueId")]
    queuedCompleteDisk = [row for row in completeDisk if row.get("queueId")]
    monitors = [_jsonObject(job.get("extra")).get("monitor") or {} for job in mleJobs]
    tableQuality = [
        (mon.get("extract") or {}).get("quality") or {} for mon in monitors
    ]
    dedupeRaw = sum(
        int(item.get("raw") or 0)
        for quality in tableQuality
        for item in (quality.get("tables") or {}).values() if isinstance(item, dict)
    )
    dedupeUnique = sum(
        int(item.get("deduped") or 0)
        for quality in tableQuality
        for item in (quality.get("tables") or {}).values() if isinstance(item, dict)
    )
    dropTotal = sum(
        _sumValues((quality.get(kind) or {}).get("dropReasons") or {})
        for quality in tableQuality for kind in ("sensor", "nvlink", "die")
    )
    nullTotal = sum(row["sqlNull"] for row in productStats.values())
    pid = Common.workerPidAlive()
    proc = workerProc(pid)
    stage = inferStage(scheduler, proc)
    queue = scheduler.snapshot()
    affectedTotal = sum(row["affectedRows"] for row in productStats.values())
    physicalTotal = sum(int(row.get("physicalMles") or 0) for row in zipRows)
    pipeline = [
        {"name": "文件落盘", "total": len(diskRows), "ok": len(diskRows), "failed": 0, "unit": "文件", "source": "磁盘目录扫描", "rule": "目录中可见的全部归档/临时文件", "state": "scanned"},
        {"name": "可处理 ZIP 判定", "total": len(diskRows), "ok": len(completeDisk), "failed": len(rejectedDisk), "inFlight": len(partDisk), "unit": "ZIP", "source": "diskStatus", "rule": "所有完整、非空且命名有效的小时 ZIP（包含 GC、ICT 等类型）；.part 为下载中", "state": "all targets"},
        {"name": "ZIP 入队", "total": len(completeDisk), "ok": len(queuedCompleteDisk), "failed": 0, "inFlight": len(unqueuedDisk), "unit": "ZIP job", "source": "etlJob(kind=zip)", "rule": "仅对当前落盘 ZIP 按 sourcePath 对账；新到盘文件等待下一轮扫描入队", "state": "queue"},
        {"name": "ZIP 解压", "total": len(zipJobs), "ok": sum(job.get("status") == Common.STATUS_STORED for job in zipJobs), "failed": sum(job.get("status") == Common.STATUS_FAILED for job in zipJobs), "unit": "ZIP job", "source": "etlJob.status", "rule": "stored=解压完成，failed=解压失败", "state": stage.get("stage")},
        {"name": "物理 MLE 枚举", "total": physicalTotal, "ok": len(refs), "failed": max(0, physicalTotal - len(refs)), "unit": "MLE", "source": "ZIP monitor + etlJobRef", "rule": "ZIP 内物理文件数与引用数对账", "state": "physical"},
        {"name": "MLE 入队 / spool", "total": len(refs), "ok": len(mleJobs), "failed": sum(1 for row in mleRows if row.get("spoolSize") is None), "unit": "MLE job", "source": "etlJobRef + spool", "rule": "引用生成 MLE job 且 spool 文件可见", "state": "spool"},
        {"name": "解码", "total": len(mleJobs), "ok": sum((mon.get("decode") or {}).get("success") is True for mon in monitors), "failed": sum((mon.get("decode") or {}).get("success") is False and (mon.get("decode") or {}).get("error") for mon in monitors), "unit": "MLE job", "source": "monitor.decode", "rule": "decode success=true 计成功", "state": "decode"},
        {"name": "结构化提取", "total": len(mleJobs), "ok": sum((mon.get("extract") or {}).get("success") is True for mon in monitors), "failed": sum((mon.get("extract") or {}).get("success") is False for mon in monitors), "unit": "MLE job", "source": "monitor.extract", "rule": "extract success=true 计成功", "state": "extract"},
        {"name": "记录去重", "total": dedupeRaw, "ok": dedupeUnique, "failed": max(0, dedupeRaw - dedupeUnique), "unit": "record", "source": "extract.quality.tables", "rule": "raw = unique + dedupe dropped", "state": "dedupe"},
        {"name": "质量校验", "total": nullTotal + dropTotal, "ok": nullTotal, "failed": dropTotal, "unit": "cell/record", "source": "SQL NULL + dropReasons", "rule": "NULL 保留并披露；drop 为明确剔除", "state": "quality"},
        {"name": "MySQL upsert", "total": affectedTotal, "ok": affectedTotal, "failed": sum(row["failed"] for row in productStats.values()), "unit": "affected row", "source": "monitor.sql", "rule": "以 MySQL affectedRows 为最终写入影响量", "state": "upsert"},
        {"name": "Daily 汇总同步", "total": int(syncCount or 0), "ok": int(syncCount or 0) if not syncError and not noSync else 0, "failed": int(bool(syncError)), "unit": "row", "source": "DailyMLEParserMonitor", "rule": "按 watermark 同步；no-sync 不计成功", "state": "no-sync" if noSync else ("error" if syncError else "synced")},
    ]
    return {
        "generatedAt": datetime.now(Common.TZ_SHANGHAI).isoformat(),
        "since": since.isoformat(), "worker": proc, "stage": stage,
        "queue": queue,
        "diskScan": {
            "startedAt": diskScanStartedAt,
            "completedAt": diskScanCompletedAt,
            "elapsedSec": diskScanElapsedSec,
            "status": "error" if diskErrors else "complete",
        },
        "pipeline": pipeline, "disk": diskRows, "diskErrors": diskErrors,
        "zips": zipRows, "mles": mleRows,
        "products": sorted(productStats.values(), key=lambda item: item["product"]),
        "fieldEvents": fieldEvents, "fieldError": fieldError,
        "matrix": matrix, "factoryDaily": factoryDaily, "failures": failures,
        "daily": {"affectedRows": syncCount, "watermark": watermark, "error": syncError, "noSync": noSync},
    }


def _h(value: Any) -> str:
    if value is None:
        return "-"
    if isinstance(value, (dict, list, tuple, set)):
        value = json.dumps(value, ensure_ascii=False, default=str, sort_keys=True)
    return html.escape(redactSensitive(value), quote=True)


def _cellStateClass(value: Any) -> str:
    text = str(value or "").strip().lower()
    if text in {"failed", "down", "error", "dead", "false", "空包", "未发现"} or text.startswith(("failed", ".part")):
        return "state-bad"
    if text in {"running", "decode", "extract", "schema", "mysqlupsert", "unpack", "ingest", "scan"} or text.startswith("扫描中"):
        return "state-live"
    if text in {"stored", "complete", "synced", "success", "alive", "true"} or text.startswith("已发现"):
        return "state-good"
    if text in {"pending", "tounpack", "idle", "no-sync", "等待窗口", "仅非目标包"}:
        return "state-warn"
    return ""


def _clockText(seconds: Any) -> str:
    total = max(0, int(seconds or 0))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


DASHBOARD_EN_TRANSLATIONS = {
    "MLE ETL 实时小时包监控": "MLE ETL Real-Time Hourly Package Monitor",
    "仪表盘导航": "Dashboard navigation",
    "工厂日产对比": "Factory daily output",
    "处理链路": "Pipeline",
    "运行总览": "Runtime overview",
    "磁盘库存": "Disk inventory",
    "ZIP 队列": "ZIP queue",
    "MLE 明细": "MLE details",
    "MySQL 影响": "MySQL impact",
    "Schema 发现": "Schema discovery",
    "小时矩阵": "Hourly matrix",
    "异常与质量": "Exceptions and quality",
    "系统运行中": "System running",
    "Worker 已停止": "Worker stopped",
    "完成": "Done",
    "异常": "Alert",
    "条异常": "errors",
    "采样": "Sampled",
    "所有内容安全转义": "all values HTML-escaped",
    "队列完成": "Queue complete",
    "条质量事件": "quality events",
    "将面板语言切换为英文": "Switch dashboard language to English",
    "将面板语言切换为中文": "Switch dashboard language to Chinese",
    "中文": "中文",
    "English": "English",
    "上次刷新": "Last Refresh",
    "快照时间": "Snapshot Time",
    "当前小时": "Current Hour",
    "数据年龄": "Data Age",
    "秒前": "s ago",
    "实时": "Live",
    "实时刷新状态": "Live refresh status",
    "监控刷新": "Monitor refresh",
    "等待首轮刷新": "Waiting for first refresh",
    "静态快照": "Static snapshot",
    "数据端点": "Data endpoint",
    "扫盘周期": "Disk scan cycle",
    "运行模式": "Run mode",
    "Worker 与队列运行态": "Worker and queue runtime",
    "运行": "Runtime",
    "队列累计成功": "Queue stored total",
    "队列累计失败": "Queue failed total",
    "progress.json / worker 日志尾部": "progress.json / worker log tail",
    "各工厂每日生产对比": "Daily factory production comparison",
    "个工厂": "factories",
    "全厂落盘": "Plant landed files",
    "全部可见文件": "All visible files",
    "可处理 ZIP": "Processable ZIPs",
    "完整、非空、命名有效（含 ICT）": "Complete, non-empty, valid names (incl. ICT)",
    "物理 MLE": "Physical MLEs",
    "ZIP 实际枚举": "Enumerated from ZIP",
    "已入库 MLE": "Ingested MLEs",
    "完成率": "Completion",
    "失败 / 未归账": "Failed / unaccounted",
    "需关注的差额": "Gaps to investigate",
    "统一口径": "Shared definition",
    "主指标为“已入库 MLE”；落盘文件来自磁盘目录，物理 MLE 来自 ZIP 枚举，入队/成功/失败来自 etlJobRef 与 etlJob，MySQL rows 来自 affectedRows。卡片只对比最新生产日，明细表保留 since 范围内全部日期。": "Primary metric is ingested MLEs. Landed files come from the disk directory, physical MLEs from ZIP enumeration, queued/stored/failed from etlJobRef and etlJob, and MySQL rows from affectedRows. Cards compare the latest production day; the ledger keeps every date in the since window.",
    "工厂 × 日期完整对账表": "Factory × date reconciliation",
    "生产日期": "Production date",
    "选择生产日期": "Choose production date",
    "上个月": "Previous month",
    "下个月": "Next month",
    "当前实时": "Live",
    "历史快照": "historical snapshot",
    "行": "rows",
    "落盘文件": "Landed files",
    "完整 ZIP": "Complete ZIPs",
    "入队 MLE": "Queued MLEs",
    "去重": "Dedupe",
    "当天暂无可对比的工厂生产数据": "No comparable factory production data for this day",
    "全链路动态阶段": "Live pipeline stages",
    "当前": "Now",
    "每次采样均来自真实状态": "every sample is from live state",
    "逐阶段数量口径与数据来源": "Per-stage counts and sources",
    "步骤": "Step",
    "阶段": "Stage",
    "输入": "Input",
    "成功输出": "Successful output",
    "失败/剔除": "Failed / dropped",
    "处理中/差额": "In flight / gap",
    "单位": "Unit",
    "数据来源": "Source",
    "统计规则": "Rule",
    "阅读方式": "How to read",
    "每行独立声明单位，不能跨单位直接相减；同一行满足“输入 = 成功输出 + 失败/剔除 + 处理中/差额”时可完整对账。点击导航中的磁盘、ZIP、MLE、MySQL 可继续下钻到原始对象。": "Each row has its own unit; do not subtract across units. A row balances when input = successful output + failed/dropped + in flight/gap. Use Disk, ZIP, MLE, or MySQL in the nav to drill into source objects.",
    "磁盘小时 ZIP 库存": "Hourly ZIP disk inventory",
    "最近扫盘": "Last scan",
    "个对象": "objects",
    "默认不解压未入队 ZIP，只有 --count-disk-mles 才枚举物理 MLE。": "Unqueued ZIPs are not unzipped by default; physical MLEs are enumerated only with --count-disk-mles.",
    "工厂": "Factory",
    "日期": "Date",
    "小时起": "Window start",
    "小时止": "Window end",
    "文件": "File",
    "路径": "Path",
    "字节": "Bytes",
    "磁盘状态": "Disk status",
    "入队状态": "Queue status",
    "盘内 MLE": "On-disk MLEs",
    "枚举异常": "Enumeration error",
    "ZIP 入队与解压": "ZIP enqueue and unpack",
    "个 ZIP job": "ZIP jobs",
    "小时窗口": "Hour window",
    "磁盘": "Disk",
    "入队": "Queued",
    "解压": "Unpack",
    "引用 MLE": "Referenced MLEs",
    "去重丢弃": "Dedupe dropped",
    "耗时秒": "Elapsed sec",
    "MLE 处理明细": "MLE processing details",
    "当前展示": "Showing",
    "条引用": "refs",
    "小时": "Hour",
    "逻辑嵌套路径": "Logical nested path",
    "源文件": "Source file",
    "状态": "Status",
    "产品": "Product",
    "解码秒": "Decode sec",
    "提取秒": "Extract sec",
    "去重秒": "Dedupe sec",
    "入库秒": "MySQL sec",
    "总秒": "Total sec",
    "错误": "Error",
    "按产品入库统计": "Ingestion by product",
    "外键 skip": "FK skips",
    "重试": "Retries",
    "按产品新增 JSON 对象 / 字段": "New JSON objects / fields by product",
    "个事件": "events",
    "首次发现": "First seen",
    "类型": "Type",
    "字段": "Field",
    "新增 keys": "Added keys",
    "点数": "Points",
    "非空": "Non-null",
    "源 ZIP": "Source ZIP",
    "源 MLE": "Source MLE",
    "无新增对象/字段事件。": "No new object/field events.",
    "个小时窗口": "hour windows",
    "小时计时 / 延迟": "Hour timer / delay",
    "实时扫盘状态": "Live scan state",
    "扫到文件": "Files scanned",
    "完整包": "Complete packages",
    "异常命名": "Invalid names",
    "空包": "Empty packages",
    "扫盘分类": "Scan classes",
    "队列状态": "Queue status",
    "最早排队": "Earliest queued",
    "最后完成": "Last completed",
    "总耗时秒": "Total elapsed sec",
    "按产品 affected": "Affected by product",
    "字段新增": "Field adds",
    "失败、跳过与数据质量": "Failures, skips, and data quality",
    "条明细": "rows",
    "来源": "Source",
    "详情": "Detail",
    "数量": "Count",
    "磁盘扫描错误：": "Disk scan errors: ",
    "无数据": "No data",
    "生产日": "Production day",
    "非目标": "Non-target",
    "已入库": "Ingested",
    "处理中": "In progress",
    "等待": "Waiting",
    "失败": "Failed",
    "未归账": "Unaccounted",
    "完成率 %": "Completion %",
    "共享复用": "Shared reuse",
    "所选日期暂无生产数据": "No production data for the selected date",
    "文件落盘": "File landing",
    "可处理 ZIP 判定": "Processable ZIP check",
    "ZIP 入队": "ZIP enqueue",
    "ZIP 解压": "ZIP unpack",
    "物理 MLE 枚举": "Physical MLE enumeration",
    "MLE 入队 / spool": "MLE enqueue / spool",
    "解码": "Decode",
    "结构化提取": "Structured extract",
    "记录去重": "Record dedupe",
    "质量校验": "Quality checks",
    "Daily 汇总同步": "Daily summary sync",
    "运行中": "Running",
    "总量": "Total",
    "成功": "OK",
    "失败/丢弃": "Failed / dropped",
    "失败 / 待完成": "Failed / pending",
    "处理中/待完成": "In progress / pending",
    "磁盘目录扫描": "Disk directory scan",
    "目录中可见的全部归档/临时文件": "All archive/temp files visible in the directory",
    "所有完整、非空且命名有效的小时 ZIP（包含 GC、ICT 等类型）；.part 为下载中": "All complete, non-empty, validly named hourly ZIPs (including GC, ICT); .part means still downloading",
    "仅对当前落盘 ZIP 按 sourcePath 对账；新到盘文件等待下一轮扫描入队": "Reconcile currently landed ZIPs by sourcePath; newly landed files wait for the next scan",
    "stored=解压完成，failed=解压失败": "stored = unpack complete, failed = unpack failed",
    "ZIP 内物理文件数与引用数对账": "Reconcile physical files inside the ZIP with references",
    "引用生成 MLE job 且 spool 文件可见": "A reference created an MLE job and the spool file is visible",
    "decode success=true 计成功": "decode success=true counts as OK",
    "extract success=true 计成功": "extract success=true counts as OK",
    "NULL 保留并披露；drop 为明确剔除": "NULLs are kept and disclosed; drop is an explicit reject",
    "以 MySQL affectedRows 为最终写入影响量": "MySQL affectedRows is the final write impact",
    "按 watermark 同步；no-sync 不计成功": "Sync by watermark; no-sync does not count as success",
    "快照数据陈旧": "Snapshot is stale",
    "快照陈旧": "Stale snapshot",
    "正在刷新": "Refreshing",
    "正在获取最新快照…": "Fetching latest snapshot…",
    "实时数据已连接": "Live data connected",
    "请求超时": "Request timed out",
    "实时数据连接失败": "Live data connection failed",
    "失败 · 保留上一份成功快照": "Failed · keeping last good snapshot",
    "浏览器网络离线": "Browser is offline",
    "离线 · 保留上一份成功快照": "Offline · keeping last good snapshot",
}


def _dashboardLanguageScript() -> str:
    translations = json.dumps(DASHBOARD_EN_TRANSLATIONS, ensure_ascii=False)
    return """<script>(()=>{
const LANGUAGE_STORAGE_KEY="mle-realtime-monitor-language";
const EN_TRANSLATIONS=%s;
const originalTextNodes=new Map();
const originalAriaLabels=new Map();
let currentLanguage=(()=>{try{return localStorage.getItem(LANGUAGE_STORAGE_KEY)==="en"?"en":"zh";}catch(_){return "zh";}})();
const t=key=>{
  const template=currentLanguage==="en"?(EN_TRANSLATIONS[key]||key):key;
  return String(template);
};
const setText=(node,value)=>{
  if(!node)return;
  const next=String(value);
  if(node.nodeType===Node.TEXT_NODE){
    if(node.nodeValue!==next)node.nodeValue=next;
    return;
  }
  if(node.textContent!==next)node.textContent=next;
};
const applyLanguage=(root)=>{
  const scope=root||document.body||document.documentElement;
  if(!scope)return;
  if(!root){
    document.documentElement.lang=currentLanguage==="zh"?"zh-CN":"en";
    const title=t("MLE ETL 实时小时包监控");
    if(document.title!==title)document.title=title;
  }
  const walker=document.createTreeWalker(scope,NodeFilter.SHOW_TEXT);
  let node;
  while((node=walker.nextNode())){
    if(node.parentElement&&node.parentElement.closest("script,style,#languageToggle,.language-toggle"))continue;
    const trimmed=node.nodeValue.trim();
    if(!trimmed)continue;
    if(!originalTextNodes.has(node))originalTextNodes.set(node,trimmed);
    const original=originalTextNodes.get(node);
    if(!Object.prototype.hasOwnProperty.call(EN_TRANSLATIONS,original))continue;
    const translated=t(original);
    if(trimmed!==translated)node.nodeValue=node.nodeValue.replace(trimmed,translated);
  }
  (root?scope.querySelectorAll("[aria-label]"):document.querySelectorAll("[aria-label]")).forEach(element=>{
    if(element.id==="languageToggle")return;
    if(!originalAriaLabels.has(element))originalAriaLabels.set(element,element.getAttribute("aria-label"));
    const original=originalAriaLabels.get(element);
    const next=t(original);
    if(element.getAttribute("aria-label")!==next)element.setAttribute("aria-label",next);
  });
  if(root)return;
  const button=document.getElementById("languageToggle");
  if(button){
    const label=currentLanguage==="zh"?t("English"):t("中文");
    const hint=currentLanguage==="zh"?t("将面板语言切换为英文"):t("将面板语言切换为中文");
    setText(button,label);
    if(button.getAttribute("aria-label")!==hint)button.setAttribute("aria-label",hint);
    if(button.getAttribute("title")!==hint)button.setAttribute("title",hint);
  }
  const picker=document.getElementById("production-date");
  const month=document.getElementById("production-date-month");
  if(picker&&month&&picker.value){
    const parts=picker.value.slice(0,7).split("-").map(Number);
    if(parts.length===2&&parts[0]&&parts[1])setText(month,window.__mleMonthLabel(new Date(Date.UTC(parts[0],parts[1]-1,1))));
  }
  const grid=document.getElementById("production-date-grid");
  if(grid){
    const weekdays=window.__mleWeekdays();
    grid.querySelectorAll(".production-date-weekday").forEach((item,index)=>{if(weekdays[index])setText(item,weekdays[index]);});
  }
};
window.__mleSyncText=(current,nextValue)=>{
  const next=String(nextValue);
  const nextTrim=next.trim();
  const currentTrim=current.nodeValue.trim();
  if(next===current.nodeValue||nextTrim===currentTrim)return;
  if(Object.prototype.hasOwnProperty.call(EN_TRANSLATIONS,nextTrim)){
    originalTextNodes.set(current,nextTrim);
    setText(current,current.nodeValue.replace(currentTrim||current.nodeValue,t(nextTrim)));
    return;
  }
  originalTextNodes.delete(current);
  setText(current,next);
};
window.__mleTranslateSubtree=node=>applyLanguage(node);
window.__mleT=t;
window.__mleLang=()=>currentLanguage;
window.__mleWeekdays=()=>currentLanguage==="zh"?["日","一","二","三","四","五","六"]:["Su","Mo","Tu","We","Th","Fr","Sa"];
window.__mleMonthLabel=value=>new Intl.DateTimeFormat(currentLanguage==="zh"?"zh-CN":"en-US",{year:"numeric",month:"long",timeZone:"UTC"}).format(value);
window.__mleClock=value=>new Intl.DateTimeFormat(currentLanguage==="zh"?"zh-CN":"en-US",{hour:"2-digit",minute:"2-digit",second:"2-digit",hour12:false}).format(value);
window.__mleDateState=(date,maxDate,visible)=> (date===maxDate?t("当前实时"):date+" · "+t("历史快照"))+" · "+visible+" "+t("行");
window.__mleDateTrigger=(date,maxDate)=>date+(date===maxDate?" · "+t("当前实时"):"");
window.__mleApplyLanguage=applyLanguage;
document.addEventListener("DOMContentLoaded",()=>{
  applyLanguage();
  const button=document.getElementById("languageToggle");
  if(!button||button.dataset.bound)return;
  button.dataset.bound="1";
  button.addEventListener("click",()=>{
    currentLanguage=currentLanguage==="zh"?"en":"zh";
    try{localStorage.setItem(LANGUAGE_STORAGE_KEY,currentLanguage);}catch(_){}
    applyLanguage();
  });
});
})();</script>""" % translations


def _htmlTable(columns: list[tuple[str, str]], rows: list[dict[str, Any]], empty: str = "无数据") -> str:
    head = "".join(f"<th>{_h(label)}</th>" for _, label in columns)
    if not rows:
        body = f'<tr><td colspan="{len(columns)}">{_h(empty)}</td></tr>'
    else:
        bodyRows = []
        for row in rows:
            cells = []
            for key, _ in columns:
                value = row.get(key)
                if key == "hourTimer" and isinstance(value, dict):
                    mode = str(value.get("mode") or "fixed")
                    if mode not in {"countdown", "elapsed", "fixed"}:
                        mode = "fixed"
                    epoch = int(value.get("epoch") or 0)
                    fixedSeconds = int(value.get("seconds") or 0)
                    if mode == "countdown":
                        seconds = max(0, epoch - int(time.time()))
                    elif mode == "elapsed":
                        seconds = max(0, int(time.time()) - epoch)
                    else:
                        seconds = fixedSeconds
                    timerClass = "state-good" if mode == "fixed" else ("state-live" if mode == "countdown" else "state-warn")
                    cells.append(f'<td><span class="hour-timer {timerClass}" data-timer-mode="{mode}" data-timer-epoch="{epoch}" data-timer-seconds="{fixedSeconds}">{_clockText(seconds)}</span><small class="timer-label">{_h(value.get("label"))}</small></td>')
                    continue
                classes = []
                if key.lower().endswith(("path", "error", "detail", "sha256")):
                    classes.append("mono")
                stateClass = _cellStateClass(value)
                if stateClass:
                    classes.append(stateClass)
                cells.append(f'<td class="{" ".join(classes)}">{_h(value)}</td>')
            rowClass = "data-row total-row" if row.get("isTotal") else "data-row"
            bodyRows.append(f'<tr class="{rowClass}">' + "".join(cells) + "</tr>")
        body = "".join(bodyRows)
    return f'<div class="scroll"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'


def _productionTable(rows: list[dict[str, Any]]) -> str:
    columns = [
        ("date", "生产日"), ("factory", "工厂"), ("landedFiles", "落盘文件"),
        ("completeZips", "完整 ZIP"), ("partFiles", ".part"),
        ("nonTargetFiles", "非目标"), ("emptyFiles", "空包"),
        ("physicalMles", "物理 MLE"), ("queuedMles", "入队 MLE"),
        ("storedMles", "已入库"), ("runningMles", "处理中"),
        ("pendingMles", "等待"), ("failedMles", "失败"),
        ("unaccountedMles", "未归账"), ("completionRate", "完成率 %"),
        ("sharedMles", "共享复用"), ("dedupeDropped", "去重丢弃"),
        ("sqlNull", "SQL NULL"), ("affectedRows", "MySQL rows"),
    ]
    head = "".join(f"<th>{_h(label)}</th>" for _, label in columns)
    bodyRows = []
    for row in rows:
        cells = []
        for key, _ in columns:
            value = row.get(key)
            stateClass = _cellStateClass(value)
            cells.append(f'<td class="{stateClass}">{_h(value)}</td>')
        rowClass = "data-row total-row" if row.get("isTotal") else "data-row"
        bodyRows.append(
            f'<tr class="{rowClass}" data-production-date="{_h(row.get("date"))}">'
            + "".join(cells) + "</tr>"
        )
    bodyRows.append(
        f'<tr id="production-ledger-empty" hidden><td colspan="{len(columns)}">所选日期暂无生产数据</td></tr>'
    )
    return (
        f'<div class="scroll production-ledger-scroll"><table><thead><tr>{head}</tr></thead>'
        f'<tbody id="production-ledger-body">{"".join(bodyRows)}</tbody></table></div>'
    )


def renderHtmlDashboard(data: dict[str, Any], *, refreshSec: float = 0) -> str:
    worker = data.get("worker") or {}
    stage = data.get("stage") or {}
    pipeline = list(data.get("pipeline") or [])
    activeStage = str(stage.get("stage") or "idle")
    activeNames = {
        "scan": {"磁盘小时 ZIP", "合规过滤"},
        "ingest": {"ZIP 入队"},
        "unpack": {"解压", "实际物理 MLE 枚举", "MLE 入队 / spool"},
        "store": {"解码"},
        "decode": {"解码"},
        "extract": {"提取", "record 去重", "null / drop"},
        "schema": {"MySQL upsert"},
        "mysqlUpsert": {"MySQL upsert"},
        "mysqlStored": {"MySQL upsert"},
    }.get(activeStage, set())
    flowParts: list[str] = []
    for index, item in enumerate(pipeline):
        name = str(item.get("name") or "-")
        total = int(item.get("total") or 0)
        ok = int(item.get("ok") or 0)
        failed = int(item.get("failed") or 0)
        inFlight = int(item.get("inFlight", max(0, total - ok - failed)) or 0)
        percent = min(100.0, (ok / total * 100.0) if total > 0 else 0.0)
        if name in activeNames and worker.get("alive"):
            health = "active"
        elif failed:
            health = "alert"
        elif total and ok >= total:
            health = "complete"
        else:
            health = "waiting"
        label = "运行中" if health == "active" else ("异常" if health == "alert" else ("完成" if health == "complete" else "等待"))
        thirdValue: str | int = failed
        thirdLabel = "失败/丢弃"
        thirdClass = "bad"
        if inFlight:
            thirdValue = f"{failed} / {inFlight}" if failed else inFlight
            thirdLabel = "失败 / 待完成" if failed else "处理中/待完成"
            thirdClass = "state-warn"
        flowParts.append(
            f'<div class="flow-card {health}" data-phase="{_h(name)}">'
            f'<div class="flow-top"><span class="step">{index + 1:02d}</span>'
            f'<span class="phase-state">{label}</span></div>'
            f'<strong>{_h(name)}</strong>'
            f'<div class="flow-numbers">'
            f'<span><b data-metric="flow-{index}-total">{total}</b><small>总量</small></span>'
            f'<span class="ok"><b data-metric="flow-{index}-ok">{ok}</b><small>成功</small></span>'
            f'<span class="{thirdClass}"><b data-metric="flow-{index}-failed">{thirdValue}</b><small>{thirdLabel}</small></span>'
            f'</div><div class="meter"><i style="width:{percent:.2f}%"></i></div>'
            f'<small class="phase-detail">{_h(item.get("state"))}</small></div>'
        )
    flow = "".join(flowParts)
    pipelineLedger = []
    for index, item in enumerate(pipeline):
        total = int(item.get("total") or 0)
        output = int(item.get("ok") or 0)
        rejected = int(item.get("failed") or 0)
        pipelineLedger.append({
            "step": f"{index + 1:02d}", "name": item.get("name"),
            "input": total, "output": output, "rejected": rejected,
            "inFlight": int(item.get("inFlight", max(0, total - output - rejected)) or 0),
            "unit": item.get("unit"), "source": item.get("source"),
            "rule": item.get("rule"),
        })
    diskSummary = defaultdict(int)
    for row in data.get("disk") or []:
        diskSummary[str(row.get("diskStatus"))] += 1
    fieldByProduct: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in data.get("fieldEvents") or []:
        fieldByProduct[str(event.get("product") or "UNKNOWN")].append(event)
    fieldHtml = "".join(
        f"<h3>{_h(product)} · {len(events)}</h3>" +
        _htmlTable([
            ("firstSeen", "首次发现"), ("kind", "类型"), ("jsonPath", "JSON path"),
            ("fieldName", "字段"), ("shapeText", "shape"), ("addedKeys", "新增 keys"),
            ("pointCount", "点数"), ("nonNullCount", "非空"),
            ("sourceZip", "源 ZIP"), ("sourceMle", "源 MLE"),
        ], events)
        for product, events in sorted(fieldByProduct.items())
    ) or "<p>无新增对象/字段事件。</p>"
    diskRows = list(data.get("disk") or [])
    zips = list(data.get("zips") or [])
    mles = list(data.get("mles") or [])
    failures = list(data.get("failures") or [])
    factoryDaily = list(data.get("factoryDaily") or [])
    productionDates = sorted({str(row.get("date") or "") for row in factoryDaily if row.get("date")})
    latestProductionDate = productionDates[-1] if productionDates else "-"
    earliestProductionDate = productionDates[0] if productionDates else latestProductionDate
    latestFactories = [
        row for row in factoryDaily
        if str(row.get("date") or "") == latestProductionDate and not row.get("isTotal")
    ]
    latestTotal = next((
        row for row in factoryDaily
        if str(row.get("date") or "") == latestProductionDate and row.get("isTotal")
    ), {})
    productionPeak = max((int(row.get("storedMles") or 0) for row in latestFactories), default=0)
    productionCards = []
    for index, row in enumerate(sorted(latestFactories, key=lambda item: int(item.get("storedMles") or 0), reverse=True)):
        stored = int(row.get("storedMles") or 0)
        width = stored / productionPeak * 100.0 if productionPeak else 0.0
        productionCards.append(
            f'<article class="factory-card"><div class="factory-rank">#{index + 1:02d}</div>'
            f'<div class="factory-name"><strong>{_h(row.get("factory"))}</strong><span>{_h(row.get("date"))}</span></div>'
            f'<div class="factory-output"><b data-metric="factory-{index}-stored">{stored}</b><small>已入库 MLE</small></div>'
            f'<div class="factory-bar"><i style="width:{width:.2f}%"></i></div>'
            f'<div class="factory-metrics">'
            f'<span><small>落盘文件</small><b>{_h(row.get("landedFiles"))}</b></span>'
            f'<span><small>完整 ZIP</small><b>{_h(row.get("completeZips"))}</b></span>'
            f'<span><small>物理 MLE</small><b>{_h(row.get("physicalMles"))}</b></span>'
            f'<span><small>入队 MLE</small><b>{_h(row.get("queuedMles"))}</b></span>'
            f'<span><small>MySQL rows</small><b>{_h(row.get("affectedRows"))}</b></span>'
            f'<span><small>失败 / 未归账</small><b class="bad">{_h(row.get("failedMles"))} / {_h(row.get("unaccountedMles"))}</b></span>'
            f'</div><div class="factory-rate"><span><span>完成率</span> {_h(row.get("completionRate"))}%</span>'
            f'<span><span>去重</span> {_h(row.get("dedupeDropped"))} · NULL {_h(row.get("sqlNull"))}</span></div></article>'
        )
    productionHtml = "".join(productionCards) or '<div class="empty-state">当天暂无可对比的工厂生产数据</div>'
    logTail = "\n".join(worker.get("logTail") or [])
    progress = worker.get("progress")
    diskScan = data.get("diskScan") or {}
    queue = data.get("queue") or {}
    queueTotals = queue.get("totals") or {}
    byStatus = queue.get("byStatus") or {}
    queueJobs = int(queueTotals.get("jobs") or 0)
    queueDone = int(queueTotals.get("done") or 0)
    queueFailed = int(queueTotals.get("failed") or 0)
    queueCompletion = min(100.0, (queueDone / queueJobs * 100.0) if queueJobs else 0.0)
    workerHealth = "healthy" if worker.get("alive") else "critical"
    workerHealthLabel = "系统运行中" if worker.get("alive") else "Worker 已停止"
    refreshMs = max(1000, int(refreshSec * 1000)) if refreshSec > 0 else 0
    liveLabelHtml = "静态快照" if refreshSec <= 0 else f'<span>实时</span> · {refreshSec:g}s'
    renderNow = datetime.now(Common.TZ_SHANGHAI)
    currentHourWindow = f"{renderNow:%H}:00–{(renderNow.hour + 1) % 24:02d}:00"
    selectedProductionDate = date.fromisoformat(latestProductionDate)
    productionMonthStart = selectedProductionDate.replace(day=1)
    productionGridStart = productionMonthStart - timedelta(days=(productionMonthStart.weekday() + 1) % 7)
    productionCalendarParts = [
        f'<span class="production-date-weekday">{label}</span>'
        for label in ("日", "一", "二", "三", "四", "五", "六")
    ]
    for offset in range(42):
        calendarDate = productionGridStart + timedelta(days=offset)
        dateKey = calendarDate.isoformat()
        classes = "production-date-day"
        if calendarDate.month != selectedProductionDate.month:
            classes += " outside-month"
        if dateKey == latestProductionDate:
            classes += " selected"
        disabled = dateKey < earliestProductionDate or dateKey > latestProductionDate
        chooseDate = (
            "const picker=document.getElementById('production-date');"
            f"picker.value='{dateKey}';picker.oninput();"
            "document.getElementById('production-date-calendar').hidden=true;"
            "document.getElementById('production-date-trigger').setAttribute('aria-expanded','false');"
        )
        productionCalendarParts.append(
            f'<button class="{classes}" type="button" data-date="{dateKey}"'
            f'{" disabled" if disabled else ""} onclick="{_h(chooseDate)}">{calendarDate.day}</button>'
        )
    productionCalendarHtml = "".join(productionCalendarParts)
    productionCalendarMonthLabel = f"{selectedProductionDate.year}年{selectedProductionDate.month}月"
    productionCalendarToggle = (
        "const calendar=document.getElementById('production-date-calendar');"
        "calendar.hidden=!calendar.hidden;"
        "this.setAttribute('aria-expanded',String(!calendar.hidden));"
    )
    productionDateInline = (
        "window.__productionDate=this.value;"
        "window.__applyProductionDate=()=>{"
        "const picker=document.getElementById('production-date');"
        "if(!picker)return;"
        "const date=window.__productionDate||picker.value;"
        "picker.value=date;let visible=0;"
        "document.querySelectorAll('#production-ledger-body tr[data-production-date]').forEach(row=>{"
        "const show=row.dataset.productionDate===date;row.hidden=!show;if(show)visible+=1;});"
        "const empty=document.getElementById('production-ledger-empty');if(empty)empty.hidden=visible>0;"
        "const state=document.getElementById('production-ledger-date');"
        "if(state)state.textContent=window.__mleDateState?window.__mleDateState(date,picker.max,visible):(date===picker.max?'当前实时':date+' · 历史快照')+' · '+visible+' 行';"
        "const trigger=document.getElementById('production-date-trigger');"
        "if(trigger)trigger.textContent=window.__mleDateTrigger?window.__mleDateTrigger(date,picker.max):date+(date===picker.max?' · 当前实时':'');};"
        "window.__applyProductionDate();"
                    )
    return f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>MLE ETL 实时小时包监控</title>
<style>
:root{{--bg:#06101a;--surface:#0b1825;--card:#102131;--card2:#13283a;--line:#203c50;--text:#eaf6ff;--muted:#7f9caf;--ok:#37e59b;--bad:#ff627d;--warn:#ffc857;--accent:#42c8ff;--violet:#9b8cff;--shadow:0 18px 50px rgba(0,0,0,.28)}}
*{{box-sizing:border-box}} html,body{{width:100%;min-height:100%;scrollbar-width:none}} body{{margin:0;background:radial-gradient(circle at 15% -10%,rgba(66,200,255,.14),transparent 32%),radial-gradient(circle at 90% 0,rgba(155,140,255,.12),transparent 30%),var(--bg);color:var(--text);font:14px/1.5 Inter,ui-sans-serif,system-ui,sans-serif;-ms-overflow-style:none}}
html::-webkit-scrollbar,body::-webkit-scrollbar,.scroll::-webkit-scrollbar,.flow::-webkit-scrollbar,pre::-webkit-scrollbar{{display:none;width:0;height:0}}
body::before{{content:"";position:fixed;inset:0;pointer-events:none;opacity:.25;background-image:linear-gradient(rgba(255,255,255,.025) 1px,transparent 1px),linear-gradient(90deg,rgba(255,255,255,.025) 1px,transparent 1px);background-size:32px 32px}} html{{scroll-behavior:auto}} main{{position:relative;display:grid;grid-template-columns:218px minmax(0,1fr);gap:22px;width:100%;max-width:none;min-height:100vh;margin:0;padding:18px 24px 42px}} .workspace{{min-width:0}}
.hero{{display:flex;align-items:flex-start;justify-content:space-between;gap:24px;margin-bottom:18px}} .eyebrow{{color:var(--accent);font-size:11px;font-weight:800;letter-spacing:.18em;text-transform:uppercase}} h1{{margin:4px 0 5px;font-size:clamp(26px,2.2vw,40px);letter-spacing:-.035em}} .hero-side{{display:flex;align-items:center;gap:10px;flex-wrap:wrap;justify-content:flex-end}} .language-toggle{{min-height:32px;padding:0 11px;border:1px solid rgba(66,200,255,.4);border-radius:999px;background:rgba(14,27,37,.76);color:var(--accent);font:inherit;font-size:12px;font-weight:800;cursor:pointer;white-space:nowrap}} .language-toggle:hover,.language-toggle:focus-visible{{background:rgba(66,200,255,.12);outline:2px solid rgba(66,200,255,.3);outline-offset:2px}} .live-badge,.stamp{{border:1px solid var(--line);background:rgba(10,25,38,.82);border-radius:999px;padding:8px 12px;color:var(--muted);backdrop-filter:blur(12px)}} .live-badge{{color:var(--ok);font-weight:800}} .live-dot{{display:inline-block;width:8px;height:8px;margin-right:7px;border-radius:50%;background:currentColor;box-shadow:0 0 0 0 rgba(55,229,155,.5);animation:livePulse 1.8s infinite}} .live-badge.syncing{{color:var(--accent)}} .live-badge.offline{{color:var(--bad)}}
.meta,small{{color:var(--muted)}} .panel{{margin:14px 0;padding:18px;border:1px solid rgba(72,118,145,.35);border-radius:16px;background:linear-gradient(145deg,rgba(15,34,49,.92),rgba(8,23,35,.9));box-shadow:var(--shadow);backdrop-filter:blur(14px)}} .section-head{{display:flex;align-items:end;justify-content:space-between;gap:16px;margin-bottom:14px}} h2{{margin:0;font-size:18px;letter-spacing:-.01em}} h3{{color:var(--accent);margin:20px 0 8px}} .section-count{{color:var(--muted);font-size:12px}}
.refresh-bar{{display:grid;grid-template-columns:repeat(4,minmax(180px,1fr));gap:10px;margin:0 0 16px;padding:12px;border:1px solid var(--line);border-radius:13px;background:rgba(8,20,30,.84);box-shadow:var(--shadow)}} .refresh-item{{display:flex;min-width:0;min-height:58px;flex-direction:column;justify-content:center;gap:4px;padding:9px 10px;border:1px solid rgba(148,163,184,.12);border-radius:9px;background:rgba(7,16,23,.36)}} .refresh-item span{{color:var(--muted);font-size:11px}} .refresh-item strong{{overflow:hidden;color:#f4fbff;font-size:13px;text-overflow:ellipsis;white-space:nowrap}} .live-badge.online{{color:var(--ok)}} .live-badge.stale{{color:var(--warn)}}
.cards{{display:grid;grid-template-columns:repeat(6,minmax(150px,1fr));gap:10px}} .card{{position:relative;min-height:116px;padding:14px;border:1px solid var(--line);border-radius:13px;background:linear-gradient(160deg,var(--card2),var(--card));overflow:hidden}} .card::after{{content:"";position:absolute;right:-28px;bottom:-42px;width:100px;height:100px;border-radius:50%;background:var(--glow,var(--accent));opacity:.08;filter:blur(2px)}} .card-label{{color:var(--muted);font-size:11px;font-weight:700;letter-spacing:.1em;text-transform:uppercase}} .card-value{{display:block;margin:7px 0 2px;font-size:24px;font-weight:800;letter-spacing:-.03em}} .card-detail{{color:var(--muted);font-size:12px;word-break:break-all}} .ok{{color:var(--ok)}} .bad{{color:var(--bad)}} .warn{{color:var(--warn)}}
.flow{{display:grid;grid-template-columns:repeat(6,minmax(170px,1fr));gap:10px}} .flow-card{{position:relative;min-height:164px;padding:13px;border:1px solid var(--line);border-radius:13px;background:linear-gradient(155deg,rgba(20,43,61,.96),rgba(11,27,41,.96));overflow:hidden;transition:none}} .flow-card strong{{display:block;min-height:42px;margin:11px 0 8px;font-size:14px}} .flow-top{{display:flex;align-items:center;justify-content:space-between}} .step{{display:grid;place-items:center;width:27px;height:27px;border-radius:8px;background:rgba(127,156,175,.12);color:var(--muted);font:700 11px ui-monospace,monospace}} .phase-state{{font-size:10px;font-weight:800;letter-spacing:.08em}} .flow-numbers{{display:grid;grid-template-columns:repeat(3,1fr);gap:5px}} .flow-numbers span{{display:flex;flex-direction:column}} .flow-numbers b{{font-size:17px}} .flow-numbers small{{font-size:9px}} .phase-detail{{display:block;margin-top:6px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}}
.flow-card.active{{border-color:var(--accent);box-shadow:0 0 0 1px rgba(66,200,255,.22),0 0 28px rgba(66,200,255,.13);transform:translateY(-2px)}} .flow-card.active .phase-state{{color:var(--accent)}} .flow-card.active::before{{content:"";position:absolute;inset:-60% -30%;background:linear-gradient(105deg,transparent 42%,rgba(66,200,255,.13) 50%,transparent 58%);animation:none}} .flow-card.complete .phase-state{{color:var(--ok)}} .flow-card.alert{{border-color:rgba(255,98,125,.65)}} .flow-card.alert .phase-state{{color:var(--bad)}} .flow-card.waiting .phase-state{{color:var(--muted)}} .meter{{height:4px;margin-top:9px;border-radius:9px;background:#07121c;overflow:hidden}} .meter i{{display:block;height:100%;border-radius:inherit;background:linear-gradient(90deg,var(--accent),var(--ok));transition:none}}
.factory-grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(290px,1fr));gap:12px}} .factory-card{{position:relative;padding:16px;border:1px solid var(--line);border-radius:14px;background:linear-gradient(150deg,rgba(20,43,61,.98),rgba(8,22,34,.98));overflow:hidden}} .factory-rank{{position:absolute;right:14px;top:12px;color:#476b80;font:800 12px ui-monospace,monospace}} .factory-name{{display:flex;align-items:baseline;gap:9px}} .factory-name strong{{font-size:16px;text-transform:uppercase}} .factory-name span{{color:var(--muted);font-size:11px}} .factory-output{{display:flex;align-items:baseline;gap:10px;margin-top:12px}} .factory-output b{{font-size:34px;line-height:1;color:#fff;letter-spacing:-.04em}} .factory-output small{{font-size:11px}} .factory-bar{{height:7px;margin:13px 0 15px;border-radius:99px;background:#06111b;overflow:hidden}} .factory-bar i{{display:block;height:100%;border-radius:inherit;background:linear-gradient(90deg,var(--accent),var(--ok));box-shadow:0 0 15px rgba(66,200,255,.35)}} .factory-metrics{{display:grid;grid-template-columns:repeat(3,1fr);gap:9px}} .factory-metrics span{{display:flex;flex-direction:column;padding:8px;border:1px solid rgba(72,118,145,.22);border-radius:8px;background:rgba(4,15,24,.35)}} .factory-metrics small{{font-size:9px}} .factory-metrics b{{font-size:15px}} .factory-rate{{display:flex;justify-content:space-between;gap:10px;margin-top:12px;color:var(--muted);font-size:10px}} .definition-note{{display:flex;gap:8px;align-items:flex-start;margin:12px 0 0;padding:10px 12px;border-left:2px solid var(--accent);background:rgba(66,200,255,.05);color:#9ec5dc;font-size:11px}} .empty-state{{padding:34px;text-align:center;color:var(--muted);border:1px dashed var(--line);border-radius:12px}} .ledger-title{{margin:18px 0 8px;color:#ccecff;font-size:12px;font-weight:800;letter-spacing:.08em;text-transform:uppercase}} .production-ledger-head{{display:flex;align-items:center;justify-content:space-between;gap:14px;flex-wrap:wrap;margin:18px 0 8px}} .production-ledger-head .ledger-title{{margin:0}} .production-date-control{{display:flex;align-items:center;gap:9px;padding:6px 9px;border:1px solid var(--line);border-radius:10px;background:rgba(6,17,27,.72)}} .production-date-control label{{color:var(--muted);font-size:11px}} .production-date-control input{{color:var(--text);color-scheme:dark;border:0;background:transparent;font:700 12px ui-monospace,monospace;outline:none}} .production-date-state{{color:var(--ok);font-size:10px;font-weight:800}} .production-ledger-scroll tr[hidden]{{display:none}} .production-panel{{overflow:visible}} .production-panel .metric-changed{{animation:none}} .production-panel .factory-bar i{{transition:none}} .production-date-picker{{position:relative}} .production-date-trigger{{min-width:190px;height:32px;padding:0 34px 0 11px;border:1px solid rgba(148,163,184,.3);border-radius:8px;background:#0a1823;color:var(--accent);font:700 12px ui-monospace,monospace;text-align:left;cursor:pointer;position:relative}} .production-date-trigger::after{{content:"▾";position:absolute;right:11px;color:var(--muted)}} .production-date-trigger:hover,.production-date-trigger:focus-visible{{border-color:rgba(66,200,255,.55);outline:none;box-shadow:0 0 0 2px rgba(66,200,255,.1)}} .production-date-calendar{{position:absolute;z-index:1100;top:39px;right:0;width:316px;padding:12px;border:1px solid rgba(148,163,184,.36);border-radius:10px;background:#10202e;box-shadow:0 18px 48px rgba(0,0,0,.48);user-select:none}} .production-date-calendar[hidden]{{display:none}} .production-date-calendar-head{{display:flex;align-items:center;justify-content:space-between;margin-bottom:10px}} .production-date-calendar-head strong{{color:var(--text);font-size:14px}} .production-date-calendar-head button{{display:grid;width:30px;height:30px;padding:0;place-items:center;border:1px solid rgba(148,163,184,.28);border-radius:7px;background:#0a1823;color:var(--accent);font-size:18px;cursor:pointer}} .production-date-calendar-head button:disabled{{color:#455563;cursor:not-allowed}} .production-date-calendar-grid{{display:grid;grid-template-columns:repeat(7,1fr);gap:3px}} .production-date-weekday{{display:grid;height:26px;place-items:center;color:var(--muted);font-size:11px;font-weight:700}} .production-date-day{{min-width:0;width:100%;height:32px;padding:0;border:1px solid transparent;border-radius:5px;background:transparent;color:#b8d2e1;font:inherit;cursor:pointer;transition:background 90ms ease,color 90ms ease,border-color 90ms ease}} .production-date-day:not(:disabled):hover{{border-color:rgba(66,200,255,.38);background:rgba(66,200,255,.3)}} .production-date-day.outside-month{{color:#657789}} .production-date-day.selected{{border-color:var(--accent);background:var(--accent);color:#041018;font-weight:900;box-shadow:0 0 12px rgba(66,200,255,.28)}} .production-date-day:disabled{{color:#455563;cursor:not-allowed;background:transparent}}
.scroll{{overflow:auto;border:1px solid var(--line);border-radius:11px;scrollbar-width:none;-ms-overflow-style:none;background:rgba(6,17,27,.5)}} table{{width:100%;border-collapse:separate;border-spacing:0}} th,td{{padding:9px 11px;border-bottom:1px solid rgba(36,65,83,.65);text-align:left;vertical-align:top;white-space:nowrap}} th{{position:sticky;top:0;z-index:2;background:#142c3e;color:#9ec5dc;font-size:11px;letter-spacing:.04em;text-transform:uppercase}} .data-row{{transition:background .18s}} .data-row:hover{{background:rgba(66,200,255,.055)}} .total-row td{{position:sticky;bottom:0;background:#163449;color:#f3fbff;font-weight:800;border-top:1px solid var(--accent)}} td.mono,pre{{white-space:pre-wrap;word-break:break-all;font-family:ui-monospace,SFMono-Regular,monospace;font-size:12px}}
.state-good{{color:var(--ok)}} .state-live{{color:var(--accent);font-weight:700}} .state-bad{{color:var(--bad);font-weight:700}} .state-warn{{color:var(--warn)}} .runtime-strip{{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:10px}} .runtime-item{{display:flex;align-items:flex-start;gap:12px;min-width:0;padding:10px 12px;border:1px solid rgba(36,65,83,.7);border-radius:10px;background:rgba(4,15,24,.42)}} .runtime-item span{{flex:none;color:var(--muted);font-size:10px;font-weight:800;letter-spacing:.1em}} .runtime-item b{{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:11px;font-weight:500;color:#b8d2e1}} .live-error{{min-height:18px;color:var(--bad);font-size:12px;text-align:right}} details{{margin-top:10px;border-top:1px solid var(--line);padding-top:10px}} summary{{cursor:pointer;color:#9ec5dc}} pre{{background:#050d14;border:1px solid var(--line);padding:12px;border-radius:9px;max-height:260px;overflow:auto;scrollbar-width:none;-ms-overflow-style:none}} .metric-changed{{animation:none}} .scan-errors{{margin-top:10px;color:var(--bad)}}
.hourly-panel .scroll{{max-height:72vh}} .hour-timer{{display:block;min-width:88px;font:800 15px/1.2 ui-monospace,SFMono-Regular,monospace;letter-spacing:.04em}} .timer-label{{display:block;margin-top:3px;font-size:9px;letter-spacing:.06em;text-transform:uppercase}}
.rail{{position:sticky;top:18px;display:flex;height:calc(100vh - 36px);min-height:600px;flex-direction:column;padding:17px 13px;border:1px solid rgba(72,118,145,.38);border-radius:18px;background:linear-gradient(180deg,rgba(14,31,45,.97),rgba(7,19,29,.95));box-shadow:var(--shadow);backdrop-filter:blur(16px)}} .rail-brand{{display:flex;align-items:center;gap:11px;padding:3px 6px 17px;border-bottom:1px solid var(--line)}} .brand-mark{{position:relative;display:grid;width:36px;height:36px;place-items:center;border:1px solid rgba(66,200,255,.4);border-radius:11px;background:linear-gradient(145deg,rgba(66,200,255,.18),rgba(155,140,255,.14));color:var(--accent);font-weight:900;letter-spacing:-.08em;box-shadow:inset 0 0 18px rgba(66,200,255,.08)}} .brand-mark::after{{content:"";position:absolute;right:5px;bottom:5px;width:5px;height:5px;border-radius:50%;background:var(--ok);box-shadow:0 0 8px var(--ok)}} .rail-brand strong{{display:block;font-size:13px}} .rail-brand small{{display:block;font-size:9px;letter-spacing:.11em;text-transform:uppercase}} .rail-kicker{{margin:17px 8px 7px;color:#54778c;font-size:9px;font-weight:900;letter-spacing:.16em;text-transform:uppercase}} .rail-nav{{display:flex;flex-direction:column;gap:3px}} .rail-nav a{{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:8px 9px;border:1px solid transparent;border-radius:9px;color:#8eacbd;text-decoration:none;transition:.18s ease}} .rail-nav a:hover,.rail-nav a:focus-visible{{border-color:rgba(66,200,255,.28);background:rgba(66,200,255,.07);color:#ecf9ff;outline:none;transform:translateX(2px)}} .rail-nav i{{width:6px;height:6px;flex:none;border-radius:50%;background:#35586c}} .rail-nav .hot i{{background:var(--accent);box-shadow:0 0 8px rgba(66,200,255,.75)}} .rail-nav .danger i{{background:var(--bad);box-shadow:0 0 8px rgba(255,98,125,.55)}} .rail-health{{margin-top:auto;padding:12px;border:1px solid rgba(72,118,145,.3);border-radius:12px;background:rgba(5,16,25,.48)}} .health-head{{display:flex;align-items:center;justify-content:space-between;gap:8px}} .health-head span{{color:var(--muted);font-size:10px;font-weight:800;letter-spacing:.08em;text-transform:uppercase}} .health-head b{{font-size:11px}} .health-head b.healthy{{color:var(--ok)}} .health-head b.critical{{color:var(--bad)}} .rail-progress{{position:relative;height:5px;margin:11px 0 7px;border-radius:99px;background:#05101a;overflow:hidden}} .rail-progress i{{display:block;height:100%;border-radius:inherit;background:linear-gradient(90deg,var(--accent),var(--ok));box-shadow:0 0 10px rgba(55,229,155,.35)}} .rail-stats{{display:flex;justify-content:space-between;color:var(--muted);font:10px ui-monospace,monospace}} .section-anchor{{scroll-margin-top:18px}} .hero{{padding:8px 2px 0}} .hero h1{{max-width:720px}} .hero .meta{{max-width:780px}} .panel{{position:relative;overflow:hidden}} .panel::before{{content:"";position:absolute;top:0;left:18px;width:44px;height:1px;background:var(--accent);box-shadow:0 0 9px rgba(66,200,255,.65)}} .flow-card{{z-index:1}} .flow-card:not(:last-child)::after{{content:"";position:absolute;z-index:-1;top:26px;right:-11px;width:11px;height:1px;background:linear-gradient(90deg,var(--line),var(--accent))}} .overview-status{{display:flex;align-items:center;gap:8px;margin-top:10px;flex-wrap:wrap}} .status-pill{{display:inline-flex;align-items:center;gap:6px;padding:5px 8px;border:1px solid var(--line);border-radius:999px;background:rgba(7,19,29,.58);color:var(--muted);font-size:10px}} .status-pill::before{{content:"";width:5px;height:5px;border-radius:50%;background:var(--muted)}} .status-pill.healthy{{color:var(--ok)}} .status-pill.healthy::before{{background:var(--ok);box-shadow:0 0 7px var(--ok)}} .status-pill.critical{{color:var(--bad)}} .status-pill.critical::before{{background:var(--bad);box-shadow:0 0 7px var(--bad)}}
@keyframes livePulse{{70%{{box-shadow:0 0 0 8px rgba(55,229,155,0)}}100%{{box-shadow:0 0 0 0 rgba(55,229,155,0)}}}} @keyframes sweep{{to{{transform:translateX(55%)}}}} @keyframes metricFlash{{0%,100%{{color:inherit}}35%{{color:#fff;text-shadow:0 0 14px var(--accent)}}}} @media(max-width:1400px){{.cards,.flow{{grid-template-columns:repeat(3,minmax(170px,1fr))}}.refresh-bar{{grid-template-columns:repeat(2,minmax(180px,1fr))}}.flow-card::after{{display:none}}}} @media(max-width:1040px){{main{{grid-template-columns:1fr;padding-top:12px}}.rail{{position:relative;top:0;height:auto;min-height:0}}.rail-brand{{padding-bottom:11px}}.rail-kicker{{display:none}}.rail-nav{{display:grid;grid-template-columns:repeat(5,minmax(120px,1fr));margin-top:10px;overflow:auto}}.rail-health{{margin-top:10px}}}} @media(max-width:760px){{main{{padding:10px}}.hero{{flex-direction:column}}.hero-side{{justify-content:flex-start}}.cards,.flow,.refresh-bar{{grid-template-columns:1fr}}.panel{{padding:13px}}.rail-nav{{grid-template-columns:repeat(2,minmax(130px,1fr))}}}}
</style>{_dashboardLanguageScript()}<script>(()=>{{const interval={refreshMs};if(!interval)return;window.__dashboardDomSyncVersion=3;const timeoutMs=Math.max(1200,Math.min(3500,interval-250));const staleMs=Math.max(15000,interval*4);let busy=false;let refreshCount=0;let selectedProductionDate="";const applyProductionDate=()=>{{const picker=document.getElementById("production-date");if(!picker)return;if(window.__productionDate)selectedProductionDate=window.__productionDate;if(!selectedProductionDate)selectedProductionDate=picker.value;picker.value=selectedProductionDate;let visible=0;document.querySelectorAll("#production-ledger-body tr[data-production-date]").forEach(row=>{{const show=row.dataset.productionDate===selectedProductionDate;row.hidden=!show;if(show)visible+=1;}});const empty=document.getElementById("production-ledger-empty");if(empty)empty.hidden=visible>0;const state=document.getElementById("production-ledger-date");if(state){{const next=window.__mleDateState(selectedProductionDate,picker.max,visible);if(state.textContent!==next)state.textContent=next;}}const trigger=document.getElementById("production-date-trigger");if(trigger){{const next=window.__mleDateTrigger(selectedProductionDate,picker.max);if(trigger.textContent!==next)trigger.textContent=next;}}}};let productionCalendarMonth="";const shiftProductionMonth=(monthKey,amount)=>{{const parts=monthKey.split("-").map(Number);const shifted=new Date(Date.UTC(parts[0],parts[1]-1+amount,1));return shifted.toISOString().slice(0,7);}};const renderProductionCalendar=()=>{{const picker=document.getElementById("production-date");const grid=document.getElementById("production-date-grid");const label=document.getElementById("production-date-month");const prev=document.getElementById("production-date-prev");const next=document.getElementById("production-date-next");if(!picker||!grid||!label||!prev||!next)return;const selected=window.__productionDate||selectedProductionDate||picker.value;const monthKey=productionCalendarMonth||selected.slice(0,7);productionCalendarMonth=monthKey;const parts=monthKey.split("-").map(Number);const monthStart=new Date(Date.UTC(parts[0],parts[1]-1,1));label.textContent=window.__mleMonthLabel(monthStart);prev.disabled=shiftProductionMonth(monthKey,-1)<picker.min.slice(0,7);next.disabled=shiftProductionMonth(monthKey,1)>picker.max.slice(0,7);grid.replaceChildren();window.__mleWeekdays().forEach(day=>{{const node=document.createElement("span");node.className="production-date-weekday";node.textContent=day;grid.appendChild(node);}});const offset=monthStart.getUTCDay();for(let index=0;index<42;index+=1){{const date=new Date(Date.UTC(parts[0],parts[1]-1,1-offset+index));const dateKey=date.toISOString().slice(0,10);const day=document.createElement("button");day.type="button";day.className="production-date-day"+(date.getUTCMonth()!==parts[1]-1?" outside-month":"")+(dateKey===selected?" selected":"");day.dataset.date=dateKey;day.textContent=String(date.getUTCDate());day.disabled=dateKey<picker.min||dateKey>picker.max;grid.appendChild(day);}}}};const bindProductionDate=()=>{{const picker=document.getElementById("production-date");const root=document.getElementById("production-date-picker");const trigger=document.getElementById("production-date-trigger");const calendar=document.getElementById("production-date-calendar");const prev=document.getElementById("production-date-prev");const next=document.getElementById("production-date-next");const grid=document.getElementById("production-date-grid");if(!picker||!root||!trigger||!calendar||!prev||!next||!grid)return;selectedProductionDate=picker.value;const selectDate=()=>{{selectedProductionDate=picker.value;window.__productionDate=picker.value;applyProductionDate();renderProductionCalendar();}};picker.addEventListener("input",selectDate);picker.addEventListener("change",selectDate);prev.addEventListener("click",()=>{{productionCalendarMonth=shiftProductionMonth(productionCalendarMonth,-1);renderProductionCalendar();}});next.addEventListener("click",()=>{{productionCalendarMonth=shiftProductionMonth(productionCalendarMonth,1);renderProductionCalendar();}});grid.addEventListener("click",event=>{{const day=event.target.closest("button[data-date]");if(!day||day.disabled)return;picker.value=day.dataset.date;selectDate();calendar.hidden=true;trigger.setAttribute("aria-expanded","false");}});document.addEventListener("click",event=>{{if(!root.contains(event.target)){{calendar.hidden=true;trigger.setAttribute("aria-expanded","false");}}}});applyProductionDate();renderProductionCalendar();}};const syncAttrs=(current,next)=>{{Array.from(current.attributes).forEach(attr=>{{const keepHidden=attr.name==="hidden"&&current.matches&&current.matches("[data-production-date]");if(attr.name!=="open"&&!keepHidden&&!next.hasAttribute(attr.name))current.removeAttribute(attr.name);}});Array.from(next.attributes).forEach(attr=>{{if(attr.name!=="open"&&current.getAttribute(attr.name)!==attr.value)current.setAttribute(attr.name,attr.value);}});}};const syncNode=(current,next)=>{{const picker=document.getElementById("production-date");const chosenDate=window.__productionDate||selectedProductionDate;if(current.nodeType===Node.ELEMENT_NODE&&(current.id==="languageToggle"||current.id==="production-date-picker"||(current.classList&&(current.classList.contains("language-toggle")||current.classList.contains("hero-side")||current.classList.contains("rail-nav")||current.classList.contains("rail-brand")||current.classList.contains("rail-kicker")))))return;if(current.nodeType===Node.ELEMENT_NODE&&current.classList&&current.classList.contains("production-ledger-scroll")&&chosenDate&&picker&&chosenDate!==picker.max)return;if(current.nodeType!==next.nodeType||(current.nodeType===Node.ELEMENT_NODE&&current.tagName!==next.tagName)){{const clone=next.cloneNode(true);current.replaceWith(clone);if(window.__mleTranslateSubtree)window.__mleTranslateSubtree(clone);return;}}if(current.nodeType===Node.TEXT_NODE){{if(window.__mleSyncText)window.__mleSyncText(current,next.nodeValue);else if(current.nodeValue!==next.nodeValue)current.nodeValue=next.nodeValue;return;}}if(current.nodeType!==Node.ELEMENT_NODE)return;syncAttrs(current,next);const currentChildren=Array.from(current.childNodes);const nextChildren=Array.from(next.childNodes);const shared=Math.min(currentChildren.length,nextChildren.length);for(let index=0;index<shared;index+=1)syncNode(currentChildren[index],nextChildren[index]);for(let index=shared;index<nextChildren.length;index+=1){{const clone=nextChildren[index].cloneNode(true);current.appendChild(clone);if(window.__mleTranslateSubtree)window.__mleTranslateSubtree(clone);}}while(current.childNodes.length>nextChildren.length)current.lastChild.remove();}};const put=(id,value)=>{{const node=document.getElementById(id);if(!node)return;const next=String(value);if(node.textContent!==next)node.textContent=next;}};const clock=value=>window.__mleClock(value);const setBadge=(mode,text)=>{{const badge=document.getElementById('live-status');if(!badge)return;const nextClass='live-badge '+mode;if(badge.className!==nextClass)badge.className=nextClass;const label=badge.querySelector('.live-text');if(label&&label.textContent!==text)label.textContent=text;}};const updateStatus=()=>{{const root=document.getElementById('dashboard');if(!root)return;const stamp=Date.parse(root.dataset.generated||'');const now=new Date();put('current-hour-window',String(now.getHours()).padStart(2,'0')+':00–'+String((now.getHours()+1)%24).padStart(2,'0')+':00');if(Number.isNaN(stamp)){{put('data-age','-');return;}}const elapsed=Math.max(0,Math.round((Date.now()-stamp)/1000));put('data-age',elapsed+' '+window.__mleT('秒前'));put('snapshot-time',clock(new Date(stamp)));if(elapsed*1000>staleMs&&!busy){{setBadge('stale',window.__mleT('快照数据陈旧'));put('refresh-state',window.__mleT('快照陈旧')+' · '+elapsed+'s');}}}};const tick=async()=>{{if(busy)return;busy=true;const started=performance.now();const controller=new AbortController();const timeout=window.setTimeout(()=>controller.abort(),timeoutMs);try{{const response=await fetch(location.pathname+'?live='+Date.now(),{{cache:'no-store',headers:{{'Accept':'text/html'}},signal:controller.signal}});if(!response.ok)throw new Error('HTTP '+response.status+' '+response.statusText);const parsed=new DOMParser().parseFromString(await response.text(),'text/html');const next=parsed.getElementById('dashboard');const current=document.getElementById('dashboard');if(!next||!current)throw new Error('dashboard root missing');syncNode(current,next);applyProductionDate();refreshCount+=1;put('last-refresh',clock(new Date()));put('refresh-endpoint',location.pathname);put('refresh-state',window.__mleT('成功')+' · '+Math.round(performance.now()-started)+'ms · #'+refreshCount);setBadge('online',window.__mleT('实时数据已连接')+' · '+interval/1000+'s');put('live-error','');}}catch(exc){{const message=exc&&exc.name==='AbortError'?window.__mleT('请求超时')+'（'+timeoutMs+'ms）':String(exc);setBadge('offline',window.__mleT('实时数据连接失败'));put('refresh-state',window.__mleT('失败 · 保留上一份成功快照'));put('live-error',message);}}finally{{window.clearTimeout(timeout);busy=false;updateStatus();}}}};window.setInterval(tick,interval);window.setInterval(updateStatus,1000);document.addEventListener('visibilitychange',()=>{{if(!document.hidden)tick();}});window.addEventListener('online',tick);window.addEventListener('offline',()=>{{setBadge('offline',window.__mleT('浏览器网络离线'));put('refresh-state',window.__mleT('离线 · 保留上一份成功快照'));}});bindProductionDate();window.setTimeout(tick,Math.min(1000,interval));updateStatus();}})();</script></head><body><main id="dashboard" data-generated="{_h(data.get('generatedAt'))}">
<aside class="rail" aria-label="仪表盘导航">
<div class="rail-brand"><span class="brand-mark">ML</span><span><strong>MLE Monitor</strong><small>Operations console</small></span></div>
<div class="rail-kicker">Navigation</div>
<nav class="rail-nav">
<a class="hot" href="#production"><span>工厂日产对比</span><i></i></a>
<a class="hot" href="#pipeline"><span>处理链路</span><i></i></a>
<a href="#runtime"><span>运行总览</span><i></i></a>
<a href="#disk"><span>磁盘库存</span><i></i></a>
<a href="#zip"><span>ZIP 队列</span><i></i></a>
<a href="#mle"><span>MLE 明细</span><i></i></a>
<a href="#mysql"><span>MySQL 影响</span><i></i></a>
<a href="#schema"><span>Schema 发现</span><i></i></a>
<a href="#hourly"><span>小时矩阵</span><i></i></a>
<a class="{'danger' if failures else ''}" href="#exceptions"><span>异常与质量</span><i></i></a>
</nav>
<div class="rail-health">
<div class="health-head"><span>System health</span><b class="{workerHealth}">{_h(workerHealthLabel)}</b></div>
<div class="rail-progress" title="队列完成度 {queueCompletion:.1f}%"><i style="width:{queueCompletion:.2f}%"></i></div>
<div class="rail-stats"><span>{queueCompletion:.1f}% <span>完成</span></span><span>{queueFailed} <span>条异常</span></span></div>
</div>
</aside>
<div class="workspace">
<header class="hero">
<div>
<div class="eyebrow">Pipeline observability · disk → mysql → daily</div>
<h1>MLE ETL 实时小时包监控</h1>
<div class="meta"><span>采样</span> {_h(data.get("generatedAt"))} · since {_h(data.get("since"))} · <span>所有内容安全转义</span></div>
<div class="overview-status"><span class="status-pill {workerHealth}">{_h(workerHealthLabel)}</span><span class="status-pill"><span>队列完成</span> {queueCompletion:.1f}%</span><span class="status-pill">{_h(len(failures))} <span>条质量事件</span></span></div>
</div>
<div class="hero-side">
<div id="live-status" class="live-badge" aria-live="polite"><span class="live-dot"></span><span class="live-text">{liveLabelHtml}</span></div>
<button id="languageToggle" class="language-toggle" type="button" aria-label="将面板语言切换为英文">English</button>
<div class="stamp"><span>上次刷新</span> <b id="last-refresh">--</b></div>
<div class="stamp"><span>快照时间</span> <b id="snapshot-time">{_h(data.get('generatedAt'))}</b></div>
<div class="stamp"><span>当前小时</span> <b id="current-hour-window">{_h(currentHourWindow)}</b></div>
<div class="stamp"><span>数据年龄</span> <b id="data-age">0 <span>秒前</span></b></div>
</div>
</header>
<div id="live-error" class="live-error"></div>
<section class="refresh-bar" aria-label="实时刷新状态">
<div class="refresh-item"><span>监控刷新</span><strong id="refresh-state">{'等待首轮刷新' if refreshSec > 0 else '静态快照'}</strong></div>
<div class="refresh-item"><span>数据端点</span><strong id="refresh-endpoint">MLEParserMonitor-dashboard.html</strong></div>
<div class="refresh-item"><span>扫盘周期</span><strong>{_h(diskScan.get('status'))} · {_h(diskScan.get('elapsedSec'))}s</strong></div>
<div class="refresh-item"><span>运行模式</span><strong>READ ONLY · --no-sync</strong></div>
</section>
<section id="runtime" class="panel section-anchor">
<div class="section-head"><div><div class="eyebrow">Runtime</div><h2>Worker 与队列运行态</h2></div><span class="section-count">PID {_h(worker.get('pid'))} · {_h(worker.get('state'))}</span></div>
<div class="cards">
<div class="card" style="--glow:var(--ok)"><span class="card-label">Worker</span><b class="card-value {'ok' if worker.get('alive') else 'bad'}" data-metric="worker-state">{'ALIVE' if worker.get('alive') else 'DOWN'}</b><span class="card-detail"><span>运行</span> {_h(worker.get('elapsed'))}</span></div>
<div class="card" style="--glow:var(--accent)"><span class="card-label">Active queue</span><b class="card-value" data-metric="queue-active">{_h(queueTotals.get('active', 0))}</b><span class="card-detail">pending {_h(byStatus.get(Common.STATUS_PENDING, 0))} · running {_h(byStatus.get(Common.STATUS_RUNNING, 0))}</span></div>
<div class="card" style="--glow:var(--ok)"><span class="card-label">Stored</span><b class="card-value ok" data-metric="queue-stored">{_h(queueTotals.get('done', 0))}</b><span class="card-detail">队列累计成功</span></div>
<div class="card" style="--glow:var(--bad)"><span class="card-label">Failed</span><b class="card-value bad" data-metric="queue-failed">{_h(queueTotals.get('failed', 0))}</b><span class="card-detail">队列累计失败</span></div>
<div class="card" style="--glow:var(--violet)"><span class="card-label">Process I/O</span><b class="card-value" data-metric="io-read">{_h(worker.get('readGB'))} GB</b><span class="card-detail">write {_h(worker.get('writeGB'))} GB</span></div>
<div class="card" style="--glow:var(--accent)"><span class="card-label">Current phase</span><b class="card-value state-live" data-metric="current-stage">{_h(stage.get('stage'))}</b><span class="card-detail">{_h(stage.get('detail'))}</span></div>
</div>
<div class="runtime-strip"><div class="runtime-item"><span>OPEN ZIP</span><b>{_h(worker.get('openZips') or [])}</b></div><div class="runtime-item"><span>DAILY SYNC</span><b>{_h(data.get('daily'))}</b></div></div>
<details><summary>progress.json / worker 日志尾部</summary><pre>{_h(progress)}</pre><pre>{_h(logTail)}</pre></details>
</section>
<section id="production" class="panel production-panel section-anchor">
<div class="section-head"><div><div class="eyebrow">Daily factory production</div><h2>各工厂每日生产对比</h2></div><span class="section-count">{_h(latestProductionDate)} · {_h(len(latestFactories))} <span>个工厂</span></span></div>
<div class="cards production-totals">
<div class="card" style="--glow:var(--accent)"><span class="card-label">全厂落盘</span><b class="card-value">{_h(latestTotal.get("landedFiles", 0))}</b><span class="card-detail">全部可见文件</span></div>
<div class="card" style="--glow:var(--ok)"><span class="card-label">可处理 ZIP</span><b class="card-value ok">{_h(latestTotal.get("completeZips", 0))}</b><span class="card-detail">完整、非空、命名有效（含 ICT）</span></div>
<div class="card" style="--glow:var(--violet)"><span class="card-label">物理 MLE</span><b class="card-value">{_h(latestTotal.get("physicalMles", 0))}</b><span class="card-detail">ZIP 实际枚举</span></div>
<div class="card" style="--glow:var(--ok)"><span class="card-label">已入库 MLE</span><b class="card-value ok">{_h(latestTotal.get("storedMles", 0))}</b><span class="card-detail">完成率 {_h(latestTotal.get("completionRate", 0))}%</span></div>
<div class="card" style="--glow:var(--accent)"><span class="card-label">MySQL rows</span><b class="card-value">{_h(latestTotal.get("affectedRows", 0))}</b><span class="card-detail">affectedRows</span></div>
<div class="card" style="--glow:var(--bad)"><span class="card-label">失败 / 未归账</span><b class="card-value bad">{_h(latestTotal.get("failedMles", 0))} / {_h(latestTotal.get("unaccountedMles", 0))}</b><span class="card-detail">需关注的差额</span></div>
</div>
<div class="factory-grid">{productionHtml}</div>
<div class="definition-note"><b>统一口径</b><span>主指标为“已入库 MLE”；落盘文件来自磁盘目录，物理 MLE 来自 ZIP 枚举，入队/成功/失败来自 etlJobRef 与 etlJob，MySQL rows 来自 affectedRows。卡片只对比最新生产日，明细表保留 since 范围内全部日期。</span></div>
<div class="production-ledger-head"><div class="ledger-title">工厂 × 日期完整对账表</div><div class="production-date-control"><label>生产日期</label><div id="production-date-picker" class="production-date-picker"><input id="production-date" type="hidden" min="{_h(earliestProductionDate)}" max="{_h(latestProductionDate)}" value="{_h(latestProductionDate)}" oninput="{_h(productionDateInline)}"><button id="production-date-trigger" class="production-date-trigger" type="button" aria-haspopup="dialog" aria-expanded="false" onclick="{_h(productionCalendarToggle)}">{_h(latestProductionDate)} · 当前实时</button><div id="production-date-calendar" class="production-date-calendar" role="dialog" aria-label="选择生产日期" hidden><div class="production-date-calendar-head"><button id="production-date-prev" type="button" aria-label="上个月">‹</button><strong id="production-date-month">{_h(productionCalendarMonthLabel)}</strong><button id="production-date-next" type="button" aria-label="下个月">›</button></div><div id="production-date-grid" class="production-date-calendar-grid">{productionCalendarHtml}</div></div></div><span id="production-ledger-date" class="production-date-state" aria-live="polite">当前实时</span></div></div>
{_productionTable(factoryDaily)}
</section>
<section id="pipeline" class="panel pipeline-panel section-anchor">
<div class="section-head"><div><div class="eyebrow">Live pipeline</div><h2>全链路动态阶段</h2></div><span class="section-count"><span>当前</span> {_h(activeStage)} · <span>每次采样均来自真实状态</span></span></div>
<div class="flow">{flow}</div>
<div class="ledger-title">逐阶段数量口径与数据来源</div>
{_htmlTable([("step","步骤"),("name","阶段"),("input","输入"),("output","成功输出"),("rejected","失败/剔除"),("inFlight","处理中/差额"),("unit","单位"),("source","数据来源"),("rule","统计规则")], pipelineLedger)}
<div class="definition-note"><b>阅读方式</b><span>每行独立声明单位，不能跨单位直接相减；同一行满足“输入 = 成功输出 + 失败/剔除 + 处理中/差额”时可完整对账。点击导航中的磁盘、ZIP、MLE、MySQL 可继续下钻到原始对象。</span></div>
</section>
<section id="disk" class="panel section-anchor">
<div class="section-head"><div><div class="eyebrow">Disk inventory</div><h2>磁盘小时 ZIP 库存</h2></div><span class="section-count"><span>最近扫盘</span> {_h(diskScan.get('completedAt'))} · {_h(diskScan.get('elapsedSec'))}s · {_h(diskScan.get('status'))}</span></div><p class="meta">{_h(len(diskRows))} <span>个对象</span> · {_h(dict(diskSummary))}；<span>默认不解压未入队 ZIP，只有 --count-disk-mles 才枚举物理 MLE。</span></p>
{_htmlTable([("factory","工厂"),("workDate","日期"),("windowStart","小时起"),("windowEnd","小时止"),("name","文件"),("path","路径"),("size","字节"),("diskStatus","磁盘状态"),("queueStatus","入队状态"),("scannedAt","最近扫盘"),("diskPhysicalMles","盘内 MLE"),("diskCountError","枚举异常")], diskRows)}
</section>
<section id="zip" class="panel section-anchor">
<div class="section-head"><div><div class="eyebrow">ZIP queue</div><h2>ZIP 入队与解压</h2></div><span class="section-count">{_h(len(zips))} <span>个 ZIP job</span></span></div>
{_htmlTable([("id","ZIP job"),("factory","工厂"),("workDate","日期"),("windowStart","小时窗口"),("name","ZIP"),("path","路径"),("diskStatus","磁盘"),("queueStatus","入队"),("unpackStage","解压"),("physicalMles","物理 MLE"),("queueMles","引用 MLE"),("pending","pending"),("running","running"),("stored","stored"),("failed","failed"),("shared","shared"),("dedupeDropped","去重丢弃"),("elapsedSec","耗时秒"),("error","异常")], zips)}
</section>
<section id="mle" class="panel section-anchor">
<div class="section-head"><div><div class="eyebrow">MLE execution</div><h2>MLE 处理明细</h2></div><span class="section-count"><span>当前展示</span> {_h(len(mles))} <span>条引用</span></span></div>
{_htmlTable([("id","MLE job"),("parentZip","父 ZIP"),("window","小时"),("logicalPath","逻辑嵌套路径"),("sourceName","源文件"),("spoolPath","spool"),("spoolSize","字节"),("sha256","SHA256"),("shared","shared/reused"),("status","状态"),("stage","阶段"),("product","产品"),("decodeSec","解码秒"),("extractSec","提取秒"),("dedupeSec","去重秒"),("mysqlSec","入库秒"),("elapsedSec","总秒"),("error","错误")], mles)}
</section>
<section id="mysql" class="panel section-anchor">
<div class="section-head"><div><div class="eyebrow">MySQL impact</div><h2>按产品入库统计</h2></div><span class="section-count">affected rows / NULL / skip / retry</span></div>
{_htmlTable([("product","产品"),("mleJobs","MLE"),("stored","stored"),("failed","failed"),("affectedRows","MySQL affected rows"),("sqlNull","SQL NULL"),("fkSkips","外键 skip"),("drop","drop"),("dedupeDropped","dedupe"),("retries","重试")], data.get("products") or [])}
</section>
<section id="schema" class="panel section-anchor">
<div class="section-head"><div><div class="eyebrow">Schema discovery</div><h2>按产品新增 JSON 对象 / 字段</h2></div><span class="section-count">{_h(len(data.get('fieldEvents') or []))} <span>个事件</span></span></div>
{fieldHtml}<p class="bad">{_h(data.get("fieldError")) if data.get("fieldError") else ""}</p>
</section>
<section id="hourly" class="panel hourly-panel section-anchor">
<div class="section-head"><div><div class="eyebrow">Hourly matrix</div><h2>Factory × Hour</h2></div><span class="section-count">{_h(len(data.get('matrix') or []))} <span>个小时窗口</span></span></div>
{_htmlTable([("factory","工厂"),("date","日期"),("hourWindow","小时窗口"),("hourTimer","小时计时 / 延迟"),("scanState","实时扫盘状态"),("scanFiles","扫到文件"),("completeZips","完整包"),("partFiles",".part"),("nonTargetFiles","异常命名"),("emptyFiles","空包"),("scanStatuses","扫盘分类"),("lastScanAt","最近扫盘"),("zipCount","可处理 ZIP"),("mleCount","MLE"),("statuses","队列状态"),("earliestQueued","最早排队"),("lastCompleted","最后完成"),("totalElapsedSec","总耗时秒"),("productAffected","按产品 affected"),("sqlNull","SQL NULL"),("fieldAdds","字段新增")], data.get("matrix") or [])}
</section>
<section id="exceptions" class="panel section-anchor">
<div class="section-head"><div><div class="eyebrow">Exceptions</div><h2>失败、跳过与数据质量</h2></div><span class="section-count">{_h(len(failures))} <span>条明细</span></span></div>
{_htmlTable([("type","类型"),("source","来源"),("detail","详情"),("count","数量")], failures)}
<p class="scan-errors"><span>磁盘扫描错误：</span>{_h(data.get("diskErrors") or [])}</p>
</section>
</div>
</main><script>(()=>{{const clock=value=>{{const total=Math.max(0,Math.floor(value));const hours=Math.floor(total/3600);const minutes=Math.floor(total%3600/60);const seconds=total%60;return String(hours).padStart(2,'0')+':'+String(minutes).padStart(2,'0')+':'+String(seconds).padStart(2,'0');}};const tick=()=>{{const now=Math.floor(Date.now()/1000);document.querySelectorAll('.hour-timer').forEach(node=>{{const mode=node.dataset.timerMode;const epoch=Number(node.dataset.timerEpoch||0);const fixed=Number(node.dataset.timerSeconds||0);const value=mode==='countdown'?Math.max(0,epoch-now):(mode==='elapsed'?Math.max(0,now-epoch):fixed);node.textContent=clock(value);}});}};tick();setInterval(tick,1000);}})();</script></body></html>"""


def writeHtmlDashboard(path: Path, document: str) -> None:
    path = path.expanduser().resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    try:
        temp.write_text(document, encoding="utf-8")
        os.replace(temp, path)
    finally:
        try:
            temp.unlink()
        except FileNotFoundError:
            pass

def startWorker() -> int:
    cmd = [pythonBin(), "-u", str(Common.HERE / "MLEParser.py"), *DEFAULT_WORKER_ARGV]
    Common.WORKER_LOG.parent.mkdir(parents=True, exist_ok=True)
    log = Common.WORKER_LOG.open("a", encoding="utf-8")
    log.write(f"\n# keepalive spawn {Common.nowIso()} {' '.join(cmd)}\n")
    log.flush()
    proc = subprocess.Popen(
        cmd,
        cwd=str(Common.HERE),
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    return int(proc.pid)


def stopWorker(timeoutSec: float = 20.0) -> None:
    pid = Common.workerPidAlive()
    if not pid:
        return
    print(f"[keepalive] stopping worker pid={pid}", flush=True)
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    deadline = time.time() + timeoutSec
    while time.time() < deadline:
        if not Path(f"/proc/{pid}").exists():
            return
        time.sleep(0.2)
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def reloadMonitor() -> None:
    script = str(Common.HERE / "MLEParserMonitor.py")
    argv = [pythonBin(), "-u", script, *sys.argv[1:]]
    print(f"[keepalive] reload monitor {' '.join(argv)}", flush=True)
    os.execv(argv[0], argv)


def hasUnfinishedWork(scheduler: Common.EtlScheduler) -> bool:
    totals = scheduler.snapshot().get("totals") or {}
    return int(totals.get("active") or 0) > 0


def keepaliveOnce(
    scheduler: Common.EtlScheduler,
    *,
    restartIdle: bool,
    backoff: list[float],
    crashIndex: int,
    lastRestart: float,
) -> tuple[int, float]:
    if Common.workerPidAlive():
        return crashIndex, lastRestart
    if not restartIdle and not hasUnfinishedWork(scheduler):
        print("[keepalive] worker down, queue idle, skip restart", flush=True)
        return crashIndex, lastRestart
    wait = backoff[min(crashIndex, len(backoff) - 1)]
    now = time.monotonic()
    if lastRestart and now - lastRestart < wait:
        remain = wait - (now - lastRestart)
        print(f"[keepalive] restart backoff {remain:.0f}s", flush=True)
        return crashIndex, lastRestart
    child = startWorker()
    print(f"[keepalive] spawned worker pid={child}", flush=True)
    return crashIndex + 1, now


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="MLE ETL 实时监控、HTML 仪表盘与 worker 保活")
    parser.add_argument("--since", help="磁盘和队列起始日 YYYY-MM-DD，默认 today")
    parser.add_argument("--watch", type=float, default=0, help="持续刷新秒数；0 表示一次性快照")
    parser.add_argument("--html", default=str(DASHBOARD_HTML), help="HTML 输出路径")
    parser.add_argument("--mle-limit", type=int, default=500, help="HTML 最多展示的 MLE 引用行")
    parser.add_argument("--count-disk-mles", action="store_true", help="枚举尚未入队完整 ZIP 内的物理 MLE")
    parser.add_argument("--no-sync", action="store_true", help="只读快照：不启动 worker、不改 MySQL schema、不执行 Daily upsert")
    parser.add_argument("--keepalive", action="store_true", help="worker 异常退出时自动拉起")
    parser.add_argument("--interval", type=float, default=5, help="兼容参数；keepalive 的默认刷新间隔")
    parser.add_argument("--rescan-idle", action="store_true", dest="rescanIdle", help="空闲时也定期拉起 worker 扫新的今日 zip")
    args = parser.parse_args(argv)
    if args.no_sync and args.keepalive:
        parser.error("--no-sync 不能与 --keepalive 同时使用")
    try:
        sinceDate = Common.parseSinceDate(args.since)
    except ValueError as exc:
        parser.error(f"--since 必须为 YYYY-MM-DD: {exc}")
    htmlPath = Path(args.html)
    if not htmlPath.is_absolute():
        htmlPath = Common.HERE / htmlPath
    interval = args.watch if args.watch > 0 else args.interval
    loop = args.watch > 0 or args.keepalive
    if args.keepalive:
        acquireMonitorLock()
    queueError: str | None = None
    try:
        scheduler = Common.EtlScheduler(readOnly=args.no_sync)
    except sqlite3.Error as exc:
        if not args.no_sync:
            raise
        queueError = f"queue unavailable: {type(exc).__name__}: {exc}"
        scheduler = Common.EtlScheduler(queueDb=Path(":memory:"), spoolDir=Path("/tmp"))
    productionHistory = collectProductionHistory(scheduler, PRODUCTION_HISTORY_SINCE)
    crashIndex = 0
    lastRestart = 0.0
    backoff = [10.0, 30.0, 60.0, 120.0, 300.0]
    mtimes = sourceMtimes()
    watermark: str | None = None
    fullSyncDone = False
    if args.keepalive and not Common.workerPidAlive():
        child = startWorker()
        print(f"[keepalive] spawned worker pid={child}", flush=True)
        lastRestart = time.monotonic()
    try:
        while True:
            syncCount: int | None = None
            syncError: str | None = None
            if not args.no_sync:
                try:
                    syncSince = None if not fullSyncDone else watermark
                    syncCount, watermark = syncDailyMonitor(scheduler, syncSince)
                    fullSyncDone = True
                except Exception as exc:
                    syncError = f"{type(exc).__name__}: {exc}"
                    print(f"[monitor] DailyMLEParserMonitor sync failed:\n{redactSensitive(traceback.format_exc())}", flush=True)
            data = collectDashboardData(
                scheduler,
                since=sinceDate,
                countDiskMles=args.count_disk_mles,
                mleLimit=max(1, args.mle_limit),
                syncCount=syncCount,
                watermark=watermark,
                syncError=syncError,
                noSync=args.no_sync,
            )
            if queueError:
                data["diskErrors"].append(queueError)
            currentProduction = list(data.get("factoryDaily") or [])
            currentProductionDates = {str(row.get("date") or "") for row in currentProduction}
            data["factoryDaily"] = currentProduction + [
                row for row in productionHistory
                if str(row.get("date") or "") not in currentProductionDates
            ]
            document = renderHtmlDashboard(data, refreshSec=args.watch if args.watch > 0 else 0)
            writeHtmlDashboard(htmlPath, document)
            print(
                renderDashboard(scheduler, syncCount=syncCount, watermark=watermark, syncError=syncError),
                flush=True,
            )
            print(
                f"html={htmlPath} disk={len(data['disk'])} zips={len(data['zips'])} "
                f"mleRefs={len(data['mles'])} products={len(data['products'])} "
                f"fieldEvents={len(data['fieldEvents'])} noSync={args.no_sync}",
                flush=True,
            )
            print(
                "flow " + " -> ".join(
                    f"{item['name']}={item['ok']}/{item['failed']}"
                    for item in data["pipeline"]
                ),
                flush=True,
            )
            for product in data["products"]:
                print(
                    f"product={product['product']} affected={product['affectedRows']} "
                    f"sqlNull={product['sqlNull']} fkSkip={product['fkSkips']} "
                    f"drop={product['drop']} dedupe={product['dedupeDropped']} "
                    f"retry={product['retries']}",
                    flush=True,
                )
            failureCounts: dict[str, int] = defaultdict(int)
            for item in data["failures"]:
                failureCounts[str(item.get("type") or "unknown")] += int(item.get("count") or 0)
            print(f"exceptions {dict(sorted(failureCounts.items()))}", flush=True)
            if args.keepalive:
                current = sourceMtimes()
                names = changedNames(mtimes, current)
                if names:
                    print(f"[keepalive] source changed: {', '.join(names)}", flush=True)
                    if any(name in {"Common.py", "MLEParser.py", "MLEParserMonitor.py"} for name in names):
                        stopWorker()
                        child = startWorker()
                        print(f"[keepalive] spawned worker pid={child} after code reload", flush=True)
                        crashIndex = 0
                        lastRestart = 0.0
                    mtimes = current
                    if "MLEParserMonitor.py" in names:
                        reloadMonitor()
                crashIndex, lastRestart = keepaliveOnce(
                    scheduler,
                    restartIdle=args.rescanIdle,
                    backoff=backoff,
                    crashIndex=crashIndex,
                    lastRestart=lastRestart,
                )
                if Common.workerPidAlive():
                    crashIndex = 0
            if not loop:
                return 0
            time.sleep(max(1.0, interval))
    except KeyboardInterrupt:
        print("monitor stopped", flush=True)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
