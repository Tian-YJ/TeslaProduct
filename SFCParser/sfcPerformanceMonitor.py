#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
sfcPerformanceMonitor.py
SFC ETL unified performance monitoring: package_Loginfo, stage metrics, batch dispatch, realtime ops watchdog, and email alerts.

Environment plan (B migration target 10.22.24.122):
    - SFC write DB host: 10.22.24.122:3306  database TeslaDatabase (getLogSFCParserMysqlConfig)
    - Monitor host:      10.22.24.122:8080
    - Legacy reference:  10.23.200.223 / 10.23.200.50 / 10.22.24.123 (retired)

Ops entry points:
    python sfcPerformanceMonitor.py realtime-watch
    python sfcPerformanceMonitor.py ops --panel all
    python sfcPerformanceMonitor.py daily-production --date 2026-06-09 --persist
"""

import os
import re
import json
import logging
import datetime
import threading
import subprocess
import sys
import time
import smtplib
import argparse
import glob
import signal
import http.server
import socketserver
import urllib.parse
from abc import ABC, abstractmethod
from contextlib import contextmanager
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Optional, Dict, Any, List, Callable, Tuple

import pymysql

from SFCParserCommon import (
    SecurityUtils,
    ConnectionManager,
    resolveMysqlConfig,
    DEFAULT_TARGET_DATABASE,
    ensureTableNative,
)

logger = logging.getLogger("SfcPerformanceMonitor")

BEIJING_TZ = datetime.timezone(datetime.timedelta(hours=8), name="CST")


def beijing_now() -> datetime.datetime:
    """Timezone-aware wall clock used by the read-only monitoring output."""
    return datetime.datetime.now(BEIJING_TZ)


def format_db_time(value: Any) -> Any:
    """Render production MySQL DATETIME values explicitly as Beijing time."""
    if not isinstance(value, datetime.datetime):
        return value
    beijing_value = (
        value.replace(tzinfo=BEIJING_TZ)
        if value.tzinfo is None else value.astimezone(BEIJING_TZ)
    )
    return beijing_value.isoformat(
        sep=" ", timespec="seconds",
    )


def format_db_rows(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [
        {key: format_db_time(value) for key, value in row.items()}
        for row in rows
    ]


PACKAGE_STAGE_METRICS_TABLE = "package_LoginfoStageMetrics"

PACKAGE_MONITOR_COLUMNS = {
    "flowType": "VARCHAR(32) NULL",
    "runId": "VARCHAR(64) NULL",
    "currentStage": "VARCHAR(128) NULL",
    "currentStageStatus": "VARCHAR(32) NULL",
    "currentStageAt": "DATETIME NULL",
    "stagePayloadJson": "LONGTEXT NULL",
    "performanceStartedAt": "DATETIME NULL",
    "performanceEndedAt": "DATETIME NULL",
    "performanceDurationMs": "BIGINT NULL",
    "phaseMetricsJson": "LONGTEXT NULL",
    "fileMetricsJson": "LONGTEXT NULL",
    "warningsJson": "LONGTEXT NULL",
    "lastFailure": "TEXT NULL",
}

packageLoginfoTableReady = False
packageLoginfoTableLock = threading.Lock()

MARK_UNZIP_FLOW_TYPES = frozenset({"process", "order", "fa"})
RESUMABLE_FLOW_TYPES = frozenset({"process", "material", "order", "fa"})


# ============================================================
# Metrics backend (optional extension point)
# ============================================================

class MetricsBackend(ABC):
    @abstractmethod
    def emit(self, eventType: str, payload: Dict):
        pass


class NoopBackend(MetricsBackend):
    def emit(self, eventType: str, payload: Dict):
        pass


class JsonFileBackend(MetricsBackend):
    def __init__(self, outputDir: str):
        self.outputDir = outputDir
        os.makedirs(outputDir, exist_ok=True)
        self.lock = threading.Lock()

    def emit(self, eventType: str, payload: Dict):
        try:
            timestamp = datetime.datetime.now().strftime("%Y%m%d")
            path = os.path.join(self.outputDir, f"metrics_{timestamp}.jsonl")
            with self.lock:
                with open(path, "a", encoding="utf-8") as handle:
                    record = {
                        "ts": datetime.datetime.now().isoformat(),
                        "event": eventType,
                        "payload": payload,
                    }
                    handle.write(json.dumps(record, default=str) + "\n")
        except Exception:
            pass


# ============================================================
# package_Loginfo native access
# ============================================================

class PackageLoginfoNative:
    """package_Loginfo file status (pure pymysql)."""

    def __init__(
        self,
        fileName,
        filePath=None,
        connectionMgr: Optional[ConnectionManager] = None,
        mysqlConfig: Optional[Dict] = None,
        database: str = DEFAULT_TARGET_DATABASE,
    ):
        self.fileName = os.path.basename(fileName)
        self.filePath = filePath
        cfg = mysqlConfig or resolveMysqlConfig()
        self.connectionMgr = connectionMgr or ConnectionManager(cfg, database=database)
        self.rawConnConfig = self.connectionMgr.config
        ensurePackageLoginfoTable(self.connectionMgr)

    @contextmanager
    def openConnection(self):
        conn = None
        try:
            conn = pymysql.connect(**self.rawConnConfig)
            yield conn
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    def fetchRow(self, conn, sql: str, params: tuple):
        cursor = conn.cursor(pymysql.cursors.DictCursor)
        try:
            cursor.execute(sql, params)
            return cursor.fetchone()
        finally:
            cursor.close()

    def execute(self, conn, sql: str, params: tuple = ()):
        cursor = conn.cursor()
        try:
            cursor.execute(sql, params)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()

    @staticmethod
    def jsonDump(value: Any) -> Optional[str]:
        if value is None:
            return None
        try:
            return json.dumps(value, ensure_ascii=False, default=str)
        except Exception:
            return None

    @staticmethod
    def parseIsoDateTime(value: Optional[str]) -> Optional[datetime.datetime]:
        if not value:
            return None
        try:
            return datetime.datetime.fromisoformat(value)
        except Exception:
            return None

    def initialDataSource(self, fileSize=None):
        with self.openConnection() as conn:
            row = self.fetchRow(
                conn,
                "SELECT fileName, fileSize, status, unzip, mleStatus, mleUnzip, download, downloadDateTime "
                "FROM package_Loginfo WHERE fileName=%s",
                (self.fileName,),
            )
            if row:
                if (
                    fileSize is not None
                    and row.get("fileSize") is not None
                    and int(fileSize) != int(row["fileSize"])
                ):
                    logger.info(
                        "package_Loginfo size changed for %s: %s -> %s",
                        self.fileName, row["fileSize"], fileSize,
                    )
                    self.execute(
                        conn,
                        """
                        UPDATE package_Loginfo SET
                            fileSize=%s, status=NULL, unzip=NULL,
                            mleStatus=NULL, mleUnzip=NULL,
                            download=NULL, downloadDateTime=NULL
                        WHERE fileName=%s
                        """,
                        (str(fileSize), self.fileName),
                    )
                return

            cm = package_type = log_type = package_date = None
            for pattern in (
                r"(?P<cm>\w{2,4})_(?P<packageType>TestData)_(?P<logType>\w{2,5})_(?P<year>\d{4})(?P<month>\d{2})(?P<day>\d{2})(?P<hour>\d{2}).+\.zip",
                r"(?P<cm>\w{2,4})_(?P<logType>\w{2,12})_(?P<year>\d{4})(?P<month>\d{2})(?P<day>\d{2})(?P<hour>\d{2})",
            ):
                match = re.search(pattern, self.fileName, re.IGNORECASE)
                if match:
                    groups = match.groupdict()
                    cm = groups.get("cm")
                    package_type = groups.get("packageType")
                    log_type = groups.get("logType")
                    package_date = datetime.datetime.strptime(
                        "{year}-{month}-{day} {hour}:00:00".format(**groups),
                        "%Y-%m-%d %H:%M:%S",
                    )
                    break

            mle_status = unzip = None
            if fileSize is not None and str(fileSize) == "22":
                mle_status = "complete"
                unzip = "unzip"

            self.execute(
                conn,
                """
                INSERT INTO package_Loginfo
                    (fileName, filePath, fileSize, cm, packageType, logType, packageDate, mleStatus, unzip)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    self.fileName,
                    self.filePath,
                    str(fileSize) if fileSize is not None else None,
                    cm,
                    package_type,
                    log_type,
                    package_date,
                    mle_status,
                    unzip,
                ),
            )
            logger.info("package_Loginfo inserted: %s", self.fileName)

    def getDataSourceStatus(self) -> Optional[str]:
        with self.openConnection() as conn:
            row = self.fetchRow(
                conn, "SELECT status FROM package_Loginfo WHERE fileName=%s", (self.fileName,)
            )
            return None if row is None else row.get("status")

    def setUnzipStatus(self, unzip=None):
        with self.openConnection() as conn:
            self.execute(
                conn,
                """
                UPDATE package_Loginfo
                SET unzip=%s, processTime=%s
                WHERE fileName=%s
                """,
                (
                    unzip.lower() if unzip else None,
                    datetime.datetime.now(),
                    self.fileName,
                ),
            )

    def setDataSourceStatus(self, status):
        with self.openConnection() as conn:
            row = self.fetchRow(
                conn, "SELECT 1 FROM package_Loginfo WHERE fileName=%s", (self.fileName,)
            )
            if row is None:
                return
            self.execute(
                conn,
                "UPDATE package_Loginfo SET status=%s WHERE fileName=%s",
                (status, self.fileName),
            )

    def setStageStatus(
        self,
        stageName: str,
        stageStatus: str,
        flowType: Optional[str] = None,
        runId: Optional[str] = None,
        payload: Optional[Dict[str, Any]] = None,
    ):
        with self.openConnection() as conn:
            row = self.fetchRow(
                conn, "SELECT 1 FROM package_Loginfo WHERE fileName=%s", (self.fileName,)
            )
            if row is None:
                return
            self.execute(
                conn,
                """
                UPDATE package_Loginfo
                SET currentStage=%s,
                    currentStageStatus=%s,
                    currentStageAt=%s,
                    stagePayloadJson=%s,
                    flowType=COALESCE(%s, flowType),
                    runId=COALESCE(%s, runId)
                WHERE fileName=%s
                """,
                (
                    stageName,
                    stageStatus,
                    datetime.datetime.now(),
                    self.jsonDump(payload),
                    flowType,
                    runId,
                    self.fileName,
                ),
            )

    def setPerformanceReport(self, report: Dict[str, Any]):
        startedAt = self.parseIsoDateTime(report.get("startedAt"))
        endedAt = self.parseIsoDateTime(report.get("endedAt"))
        durationMs = int(float(report.get("durationS", 0)) * 1000)
        phaseMetrics = report.get("phaseMetrics", {}) or {}
        fileMetrics = report.get("fileMetrics", {}) or {}
        warnings = report.get("warnings", []) or []
        lastFailure = report.get("lastFailure")
        finalPayload = {
            "durationMs": durationMs,
            "phaseCount": len(phaseMetrics),
            "processedRows": fileMetrics.get("processedRows"),
            "failedRows": fileMetrics.get("failedRows"),
        }

        with self.openConnection() as conn:
            row = self.fetchRow(
                conn, "SELECT 1 FROM package_Loginfo WHERE fileName=%s", (self.fileName,)
            )
            if row is None:
                return
            self.upsertPhaseMetrics(conn, report)
            self.execute(
                conn,
                """
                UPDATE package_Loginfo
                SET flowType=%s,
                    runId=%s,
                    currentStage=%s,
                    currentStageStatus=%s,
                    currentStageAt=%s,
                    stagePayloadJson=%s,
                    performanceStartedAt=%s,
                    performanceEndedAt=%s,
                    performanceDurationMs=%s,
                    phaseMetricsJson=%s,
                    fileMetricsJson=%s,
                    warningsJson=%s,
                    lastFailure=%s
                WHERE fileName=%s
                """,
                (
                    report.get("flowType"),
                    report.get("runId"),
                    "finished",
                    "success" if report.get("success") else "failed",
                    datetime.datetime.now(),
                    self.jsonDump(finalPayload),
                    startedAt,
                    endedAt,
                    durationMs,
                    self.jsonDump(phaseMetrics),
                    self.jsonDump(fileMetrics),
                    self.jsonDump(warnings),
                    lastFailure,
                    self.fileName,
                ),
            )

    def upsertPhaseMetrics(self, conn, report: Dict[str, Any]):
        phaseMetrics = report.get("phaseMetrics", {}) or {}
        if not phaseMetrics:
            return

        rows = []
        for phaseName, metric in phaseMetrics.items():
            metric = metric or {}
            status = None
            if "success" in metric:
                status = "success" if metric.get("success") else "failed"
            elif metric.get("error"):
                status = "failed"
            elif metric.get("durationMs") is not None:
                status = "success"

            rows.append(
                (
                    self.fileName,
                    report.get("runId"),
                    report.get("flowType"),
                    str(phaseName)[:191],
                    status,
                    metric.get("durationMs"),
                    metric.get("rows") if metric.get("rows") is not None else metric.get("totalRead"),
                    metric.get("groupCount"),
                    metric.get("merged"),
                    self.parseIsoDateTime(metric.get("ts")),
                    self.jsonDump(metric),
                )
            )

        if not rows:
            return

        tableQ = SecurityUtils.quoteIdentifier(PACKAGE_STAGE_METRICS_TABLE)
        cursor = conn.cursor()
        try:
            cursor.executemany(
                f"""
                INSERT INTO {tableQ}
                (fileName, runId, flowType, phaseName, phaseStatus, durationMs,
                 rowsCount, groupCount, mergedRows, recordedAt, payloadJson)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    flowType = VALUES(flowType),
                    phaseStatus = VALUES(phaseStatus),
                    durationMs = VALUES(durationMs),
                    rowsCount = VALUES(rowsCount),
                    groupCount = VALUES(groupCount),
                    mergedRows = VALUES(mergedRows),
                    recordedAt = VALUES(recordedAt),
                    payloadJson = VALUES(payloadJson)
                """,
                rows,
            )
        finally:
            cursor.close()

    def closeDbConnection(self):
        pass

    # Backward-compatible misspelling
    closeDBConncetion = closeDbConnection


def ensurePackageLoginfoMonitorColumns(connectionMgr: ConnectionManager) -> None:
    with connectionMgr.getConnection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = DATABASE() AND table_name = 'package_Loginfo'
                """
            )
            existing = {row[0] for row in cursor.fetchall()}
            alters = []
            for colName, colType in PACKAGE_MONITOR_COLUMNS.items():
                if colName not in existing:
                    alters.append(f"ADD COLUMN `{colName}` {colType}")
            if alters:
                cursor.execute(f"ALTER TABLE `package_Loginfo` {', '.join(alters)}")
                conn.commit()
                logger.info("package_Loginfo monitor columns added: %s", alters)
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()


def ensureStageMetricsTable(connectionMgr: ConnectionManager) -> None:
    tableQ = SecurityUtils.quoteIdentifier(PACKAGE_STAGE_METRICS_TABLE)
    with connectionMgr.getConnection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {tableQ} (
                    fileName VARCHAR(255) NOT NULL,
                    runId VARCHAR(64) NOT NULL,
                    flowType VARCHAR(32) NULL,
                    phaseName VARCHAR(191) NOT NULL,
                    phaseStatus VARCHAR(16) NULL,
                    durationMs BIGINT NULL,
                    rowsCount BIGINT NULL,
                    groupCount BIGINT NULL,
                    mergedRows BIGINT NULL,
                    recordedAt DATETIME NULL,
                    payloadJson LONGTEXT NULL,
                    createdAt DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updatedAt DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                    PRIMARY KEY (fileName, runId, phaseName),
                    KEY idx_stage_time (flowType, phaseName, recordedAt),
                    KEY idx_stage_duration (flowType, phaseName, durationMs),
                    KEY idx_stage_status (flowType, phaseStatus, recordedAt)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                """
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()


def _resolveConnectionPool(connectionMgr):
    """ConnectionManager delegates to ConnectionPool; ensureTableNative needs the pool."""
    # ConnectionPool has both acquire() and transaction(); ConnectionManager only
    # exposes acquire/getConnection and needs _ensurePool() to get the real pool.
    if hasattr(connectionMgr, "acquire") and hasattr(connectionMgr, "transaction"):
        return connectionMgr
    if hasattr(connectionMgr, "_ensurePool"):
        return connectionMgr._ensurePool()
    raise TypeError(f"Unsupported connection handle: {type(connectionMgr)!r}")


def ensurePackageLoginfoTable(connectionMgr: ConnectionManager) -> None:
    global packageLoginfoTableReady
    if packageLoginfoTableReady:
        return
    with packageLoginfoTableLock:
        if packageLoginfoTableReady:
            return
        from fileUtility.dataSourceModel import DataSoureFile
        pool = _resolveConnectionPool(connectionMgr)
        ensureTableNative(pool, DataSoureFile.__table__)
        ensurePackageLoginfoMonitorColumns(connectionMgr)
        ensureStageMetricsTable(connectionMgr)
        packageLoginfoTableReady = True


def createDataSourceFileStatus(
    fileName,
    filePath=None,
    fileSize=None,
    mysqlConfig: Optional[Dict] = None,
    database: str = DEFAULT_TARGET_DATABASE,
):
    cfg = mysqlConfig or resolveMysqlConfig()
    mgr = ConnectionManager(cfg, database=database)
    return PackageLoginfoNative(
        fileName, filePath=filePath, connectionMgr=mgr, mysqlConfig=cfg, database=database,
    )


def buildStageCallback(fileInfo: PackageLoginfoNative, flowType: str) -> Callable:
    def onStage(ctx, stageName: str, stageStatus: str, payload: Optional[Dict[str, Any]] = None):
        try:
            fileInfo.setStageStatus(
                stageName,
                stageStatus,
                flowType=flowType,
                runId=ctx.runId,
                payload=payload,
            )
        except Exception:
            pass
    return onStage


def runSfcFileBatch(
    etl,
    files: List[str],
    mysqlConfig: Dict,
    *,
    database: str = DEFAULT_TARGET_DATABASE,
    fileRetryCount: int = 3,
    collectReports: bool = False,
    skipComplete: bool = True,
) -> List[Dict]:
    """
    Unified batch processing entry: package_Loginfo status + optional stage monitoring + retry.
    """
    reports: List[Dict] = []
    flowType = getattr(etl, "flowType", "")

    for idx, filePath in enumerate(files, 1):
        filename = os.path.basename(filePath)
        logger.info("[%s/%s] %s", idx, len(files), filename)
        fileInfo = None
        try:
            fileInfo = createDataSourceFileStatus(
                filename, filePath=filePath, mysqlConfig=mysqlConfig, database=database,
            )
            try:
                fileInfo.initialDataSource(os.path.getsize(filePath))
            except Exception:
                pass

            if skipComplete and fileInfo.getDataSourceStatus() == "complete":
                logger.info("Skip already-completed: %s", filename)
                continue

            fileInfo.setDataSourceStatus("processing")
            fileInfo.setStageStatus(
                "fileDispatch",
                "running",
                flowType=flowType,
                payload={"index": idx, "total": len(files), "retry": fileRetryCount},
            )

            success = False
            lastReport = None
            for attempt in range(1, fileRetryCount + 1):
                try:
                    lastReport = etl.runFile(filePath)
                    if lastReport.get("success"):
                        success = True
                        break
                    logger.warning("Attempt %s/%s failed: %s", attempt, fileRetryCount, filename)
                except Exception as exc:
                    logger.error("Attempt %s crashed: %s", attempt, exc)

            if lastReport:
                fileInfo.setPerformanceReport(lastReport)
                if collectReports:
                    reports.append(lastReport)

            if success:
                if flowType in MARK_UNZIP_FLOW_TYPES:
                    fileInfo.setUnzipStatus("unzip")
                fileInfo.setDataSourceStatus("complete")
                logger.info("Done: %s", filename)
            else:
                fileInfo.setDataSourceStatus("pending")
                logger.error("All retries failed: %s", filename)

        except Exception as exc:
            if fileInfo:
                try:
                    fileInfo.setStageStatus(
                        "fileDispatch",
                        "failed",
                        flowType=flowType,
                        payload={"error": str(exc)},
                    )
                    fileInfo.setDataSourceStatus("pending")
                except Exception:
                    pass
            logger.exception("Error processing %s: %s", filename, exc)
            if collectReports:
                reports.append({"filename": filename, "success": False, "error": str(exc)})
        finally:
            etl.tempMgr.cleanupOrphanTables(etl.connectionMgr, maxAgeMinutes=5)
            if fileInfo:
                try:
                    fileInfo.closeDbConnection()
                except Exception:
                    pass

    return reports


# ============================================================
# Ops panels (ex sfc_ops_monitor)
# ============================================================

FLOW_ORDER = ("process", "material", "order", "fa")

RUN_LOG_FINISH_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}),\d+ \[INFO\] \[([^\]]+\.CSV)\] "
    r"Finished, success=(True|False), duration=([\d.]+)s"
    r"(?:, chunks=(\d+) \(success=(\d+), failed=(\d+)\))?"
)

FLOW_TYPE_FROM_FNAME = re.compile(
    r"_(Process|Material|Order|Fa)_", re.I
)


def _parse_log_ts(ts: str) -> datetime.datetime:
    return datetime.datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")


def daily_report_period(
    slot_hour: int, now: Optional[datetime.datetime] = None
) -> Tuple[datetime.datetime, datetime.datetime, str]:
    """Three periods: 08 night (yesterday 20:00–today 08:00), 14 morning, 20 afternoon."""
    now = now or datetime.datetime.now()
    today = now.date()
    if slot_hour == 8:
        start = datetime.datetime.combine(
            today - datetime.timedelta(days=1), datetime.time(20, 0)
        )
        end = datetime.datetime.combine(today, datetime.time(8, 0))
        label = "Night (yesterday 20:00–today 08:00)"
    elif slot_hour == 14:
        start = datetime.datetime.combine(today, datetime.time(8, 0))
        end = datetime.datetime.combine(today, datetime.time(14, 0))
        label = "Morning (08:00–14:00)"
    elif slot_hour == 20:
        start = datetime.datetime.combine(today, datetime.time(14, 0))
        end = datetime.datetime.combine(today, datetime.time(20, 0))
        label = "Afternoon (14:00–20:00)"
    else:
        raise ValueError("slot_hour must be 8, 14, or 20")
    return start, end, label


def parse_run_log_finishes(
    run_log: str,
    period_start: datetime.datetime,
    period_end: datetime.datetime,
) -> List[Dict[str, Any]]:
    """Parse completed file records within a period from run.log."""
    if not os.path.exists(run_log):
        return []
    records: List[Dict[str, Any]] = []
    seen = set()
    with open(run_log, encoding="utf-8", errors="replace") as f:
        for line in f:
            m = RUN_LOG_FINISH_RE.match(line.strip())
            if not m:
                continue
            ts = _parse_log_ts(m.group(1))
            if ts < period_start or ts >= period_end:
                continue
            fname = m.group(2)
            dur = float(m.group(4))
            key = (fname, m.group(1), dur)
            if key in seen:
                continue
            seen.add(key)
            ft = FLOW_TYPE_FROM_FNAME.search(fname)
            flow = ft.group(1).lower() if ft else "unknown"
            records.append(
                {
                    "finishedAt": m.group(1),
                    "file": fname,
                    "flowType": flow,
                    "success": m.group(3) == "True",
                    "durationSec": round(dur, 2),
                    "chunks": int(m.group(5)) if m.group(5) else 0,
                }
            )
    records.sort(key=lambda x: x["finishedAt"])
    return records


def summarize_finishes(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    by_flow: Dict[str, List[Dict[str, Any]]] = {k: [] for k in FLOW_ORDER}
    for rec in records:
        ft = rec.get("flowType") or "unknown"
        if ft in by_flow and rec.get("success"):
            by_flow[ft].append(rec)
    summary: Dict[str, Any] = {}
    for ft in FLOW_ORDER:
        items = by_flow[ft]
        if not items:
            summary[ft] = {"count": 0, "failCount": 0}
            continue
        durs = [x["durationSec"] for x in items]
        fails = sum(1 for x in records if x.get("flowType") == ft and not x.get("success"))
        summary[ft] = {
            "count": len(items),
            "failCount": fails,
            "totalDurationSec": round(sum(durs), 1),
            "avgDurationSec": round(sum(durs) / len(durs), 2),
            "maxDurationSec": round(max(durs), 2),
        }
    summary["totalOk"] = sum(summary[k].get("count", 0) for k in FLOW_ORDER)
    summary["totalFail"] = sum(
        1 for x in records if not x.get("success")
    )
    return summary


SFC_LOG_TYPES = ("Process", "Order", "Material", "Fa", "FA")
SFC_DAILY_PRODUCTION_TABLE = "sfcDailyProductionSummary"


def normalize_sfc_log_type(log_type: Optional[str]) -> str:
    if not log_type:
        return "Unknown"
    if log_type.upper() == "FA":
        return "Fa"
    return log_type


def calendar_day_window(
    stat_date: Optional[datetime.date] = None,
) -> Tuple[datetime.datetime, datetime.datetime, str]:
    """Calendar-day stats window: today 00:00:00 (inclusive) to next day 00:00:00 (exclusive)."""
    stat_date = stat_date or datetime.datetime.now().date()
    start = datetime.datetime.combine(stat_date, datetime.time.min)
    end = start + datetime.timedelta(days=1)
    return start, end, stat_date.isoformat()


def resolve_sfc_file_path(
    file_name: str,
    file_path: Optional[str],
    cm: Optional[str] = None,
    package_date: Optional[Any] = None,
    hdzip_root: str = "/mnt/HDZipPackage",
    allow_walk: Optional[bool] = None,
) -> Optional[str]:
    """Resolve source CSV path without full-disk scan by default."""
    if file_path:
        path = file_path if os.path.isabs(file_path) else os.path.join(hdzip_root, file_path)
        if os.path.isfile(path):
            return path
    if not file_name:
        return None
    if not os.path.isdir(hdzip_root):
        return None

    def _as_dt(value: Any) -> Optional[datetime.datetime]:
        if value is None:
            return None
        if isinstance(value, datetime.datetime):
            return value
        if isinstance(value, datetime.date):
            return datetime.datetime.combine(value, datetime.time.min)
        text = str(value).strip()
        if not text:
            return None
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                return datetime.datetime.strptime(text, fmt)
            except Exception:
                pass
        return None

    dt = _as_dt(package_date)
    day_list: List[datetime.date] = []
    if dt:
        base = dt.date()
        day_list = [
            base,
            base - datetime.timedelta(days=1),
            base + datetime.timedelta(days=1),
        ]
    else:
        today = datetime.datetime.now().date()
        day_list = [today, today - datetime.timedelta(days=1), today - datetime.timedelta(days=2)]

    cm_candidates: List[str] = []
    if cm:
        cm_clean = str(cm).strip("_ ")
        if cm_clean:
            cm_candidates.extend(
                [
                    f"{cm_clean}_SFC",
                    f"{cm_clean.upper()}_SFC",
                    f"{cm_clean.lower()}_sfc",
                ]
            )
    if "_SFC" in file_name.upper():
        prefix = file_name.split("_", 1)[0]
        if prefix:
            cm_candidates.extend([f"{prefix}_SFC", f"{prefix.upper()}_SFC", f"{prefix.lower()}_sfc"])
    # keep order while deduplicating
    cm_candidates = list(dict.fromkeys(cm_candidates))

    # 1) Fast path: cm/date scoped candidates
    for cm_dir in cm_candidates:
        for day in day_list:
            candidate = os.path.join(
                hdzip_root,
                cm_dir,
                f"{day.year:04d}",
                f"{day.month:02d}",
                f"{day.day:02d}",
                file_name,
            )
            if os.path.isfile(candidate):
                return candidate

    # 2) Bounded fallback: all *_SFC roots, but only specific day directories
    try:
        sfc_roots = [
            p for p in glob.glob(os.path.join(hdzip_root, "*_SFC"))
            if os.path.isdir(p)
        ]
    except Exception:
        sfc_roots = []
    for root in sfc_roots:
        for day in day_list:
            candidate = os.path.join(
                root,
                f"{day.year:04d}",
                f"{day.month:02d}",
                f"{day.day:02d}",
                file_name,
            )
            if os.path.isfile(candidate):
                return candidate

    # 3) Optional full walk (explicit opt-in only)
    if allow_walk is None:
        allow_walk = os.environ.get("SFC_ALLOW_HDZIP_WALK", "0") == "1"
    if allow_walk:
        for dirpath, _, files in os.walk(hdzip_root):
            if file_name in files:
                return os.path.join(dirpath, file_name)
    return None


def _normalize_flow_type(flow_type: Optional[str], log_type: Optional[str]) -> Optional[str]:
    ft = (flow_type or "").strip().lower()
    if ft in RESUMABLE_FLOW_TYPES:
        return ft
    lt = (log_type or "").strip().lower()
    if lt in ("process", "order", "material"):
        return lt
    if lt == "fa":
        return "fa"
    return None


def _build_etl_by_flow(flow_type: str, mysql_config: Dict):
    if flow_type == "process":
        from sfcProcessParser import SfcProcessParser
        return SfcProcessParser(mysql_config)
    if flow_type == "material":
        from sfcMaterialParser import SfcMaterialParser
        return SfcMaterialParser(mysql_config)
    if flow_type == "order":
        from sfcOrderParser import SfcOrderParser
        return SfcOrderParser(mysql_config)
    if flow_type == "fa":
        from sfcFAParser import SfcFAParser
        return SfcFAParser(mysql_config)
    raise ValueError(f"Unsupported flow type: {flow_type}")


def _fetch_resume_candidates(
    *,
    database: Optional[str] = None,
    limit: int = 500,
    max_age_hours: int = 240,
    since_time: Optional[datetime.datetime] = None,
) -> List[Dict[str, Any]]:
    conn = _ops_db_conn(database)
    try:
        try:
            if since_time is not None:
                return _ops_fetch(
                    conn,
                    """
                    SELECT fileName, filePath, flowType, logType, cm, packageDate, status, currentStageStatus
                    FROM package_Loginfo
                    WHERE (
                        status IN ('pending', 'processing')
                        OR currentStageStatus IN ('running', 'failed')
                    )
                      AND COALESCE(currentStageAt, packageDate, downloadDateTime) >= %s
                    ORDER BY
                      CASE status
                        WHEN 'processing' THEN 0
                        WHEN 'pending' THEN 1
                        ELSE 2
                      END,
                      COALESCE(currentStageAt, packageDate, downloadDateTime) DESC,
                      fileName
                    LIMIT %s
                    """,
                    (since_time, limit),
                )
            return _ops_fetch(
                conn,
                """
                SELECT fileName, filePath, flowType, logType, cm, packageDate, status, currentStageStatus
                FROM package_Loginfo
                WHERE (
                    status IN ('pending', 'processing')
                    OR currentStageStatus IN ('running', 'failed')
                )
                  AND (
                    COALESCE(currentStageAt, packageDate, downloadDateTime) IS NULL
                    OR COALESCE(currentStageAt, packageDate, downloadDateTime) >= NOW() - INTERVAL %s HOUR
                  )
                ORDER BY
                  CASE status
                    WHEN 'processing' THEN 0
                    WHEN 'pending' THEN 1
                    ELSE 2
                  END,
                  COALESCE(currentStageAt, packageDate, downloadDateTime) DESC,
                  fileName
                LIMIT %s
                """,
                (max_age_hours, limit),
            )
        except Exception as exc:
            # Fresh environments may not have package_Loginfo yet.
            if "package_Loginfo" in str(exc):
                logger.warning("resume-history skipped: package_Loginfo unavailable: %s", exc)
                return []
            raise
    finally:
        conn.close()


def resume_history_tasks(
    *,
    database: Optional[str] = None,
    hdzip_root: str = "/mnt/HDZipPackage",
    limit: int = 500,
    max_age_hours: int = 240,
    file_retry_count: int = 3,
    since_time: Optional[datetime.datetime] = None,
) -> Dict[str, Any]:
    """
    Resume unfinished historical tasks from package_Loginfo without full filesystem scan.
    """
    mysql_config = resolveMysqlConfig()
    candidates = _fetch_resume_candidates(
        database=database,
        limit=limit,
        max_age_hours=max_age_hours,
        since_time=since_time,
    )
    grouped: Dict[str, List[str]] = {k: [] for k in FLOW_ORDER}
    unresolved: List[str] = []

    for rec in candidates:
        flow = _normalize_flow_type(rec.get("flowType"), rec.get("logType"))
        if flow not in grouped:
            continue
        file_name = rec.get("fileName") or ""
        resolved = resolve_sfc_file_path(
            file_name=file_name,
            file_path=rec.get("filePath"),
            cm=rec.get("cm"),
            package_date=rec.get("packageDate"),
            hdzip_root=hdzip_root,
            allow_walk=False,
        )
        if not resolved:
            unresolved.append(file_name)
            continue
        grouped[flow].append(resolved)

    summary: Dict[str, Any] = {
        "scannedCandidates": len(candidates),
        "sinceTime": since_time.isoformat(sep=" ", timespec="seconds") if since_time else None,
        "resolvedByFlow": {k: len(v) for k, v in grouped.items()},
        "unresolvedCount": len(unresolved),
        "unresolvedExamples": unresolved[:20],
        "processedByFlow": {},
    }

    for flow in FLOW_ORDER:
        files = grouped.get(flow) or []
        if not files:
            continue
        # keep stable order + de-dup by full path
        files = list(dict.fromkeys(files))
        logger.info(
            "Resume history flow=%s files=%s (limit=%s, max_age_hours=%s)",
            flow, len(files), limit, max_age_hours,
        )
        etl = _build_etl_by_flow(flow, mysql_config)
        try:
            reports = runSfcFileBatch(
                etl,
                files,
                mysql_config,
                database=database or DEFAULT_TARGET_DATABASE,
                fileRetryCount=file_retry_count,
                collectReports=True,
                skipComplete=True,
            )
            ok = sum(1 for r in reports if r.get("success"))
            summary["processedByFlow"][flow] = {
                "total": len(reports),
                "success": ok,
                "failed": len(reports) - ok,
            }
        finally:
            try:
                etl.close()
            except Exception:
                pass
    return summary


def load_resume_since_time_from_monitor(
    monitor_json_path: str = "/tmp/sfc_fxhc_realtime_monitor.json",
) -> Optional[datetime.datetime]:
    """
    Read last monitor snapshot timestamp as resume lower-bound.
    """
    if not monitor_json_path or not os.path.exists(monitor_json_path):
        return None
    try:
        with open(monitor_json_path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
        ts = (payload or {}).get("timestamp")
        if not ts:
            return None
        return datetime.datetime.fromisoformat(str(ts))
    except Exception:
        return None


def count_csv_data_rows(file_path: str) -> int:
    try:
        with open(file_path, "r", encoding="utf-8", errors="replace") as handle:
            return max(0, sum(1 for _ in handle) - 2)
    except Exception:
        return 0


def ensure_daily_production_table(conn) -> None:
    sql = f"""
    CREATE TABLE IF NOT EXISTS {SecurityUtils.quoteIdentifier(SFC_DAILY_PRODUCTION_TABLE)} (
        statDate DATE NOT NULL,
        cm VARCHAR(32) NOT NULL,
        logType VARCHAR(32) NOT NULL,
        fileCount INT NOT NULL DEFAULT 0,
        rowCount BIGINT NOT NULL DEFAULT 0,
        totalBytes BIGINT NOT NULL DEFAULT 0,
        missingFiles INT NOT NULL DEFAULT 0,
        computedAt DATETIME NOT NULL,
        PRIMARY KEY (statDate, cm, logType)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """
    cur = conn.cursor()
    try:
        cur.execute(sql)
        conn.commit()
    finally:
        cur.close()


def compute_daily_sfc_production_summary(
    stat_date: Optional[datetime.date] = None,
    *,
    count_rows: bool = True,
    hdzip_root: str = "/mnt/HDZipPackage",
    database: Optional[str] = None,
) -> Dict[str, Any]:
    """Count SFC four-type CSV files and data rows within a calendar day (CSV minus 2 header rows)."""
    day_start, day_end, day_label = calendar_day_window(stat_date)
    summary: Dict[str, Any] = {
        "statDate": day_label,
        "periodStart": day_start.isoformat(sep=" "),
        "periodEnd": day_end.isoformat(sep=" "),
        "computedAt": datetime.datetime.now().isoformat(timespec="seconds"),
        "totalFiles": 0,
        "totalRows": 0,
        "totalBytes": 0,
        "missingFiles": 0,
        "factoryCount": 0,
        "byType": {},
        "byFactory": {},
        "byFactoryType": [],
    }
    conn = _ops_db_conn(database)
    try:
        rows = _ops_fetch(
            conn,
            """
            SELECT cm, logType, fileName, filePath, fileSize
            FROM package_Loginfo
            WHERE downloadDateTime >= %s AND downloadDateTime < %s
              AND logType IN ('Process','Order','Material','Fa','FA')
              AND cm IS NOT NULL AND cm != ''
            ORDER BY cm, logType, fileName
            """,
            (day_start, day_end),
        )
    finally:
        conn.close()

    by_type: Dict[str, Dict[str, int]] = {}
    by_cm: Dict[str, Dict[str, int]] = {}
    by_factory_type: List[Dict[str, Any]] = []

    for rec in rows:
        cm = rec.get("cm") or "Unknown"
        log_type = normalize_sfc_log_type(rec.get("logType"))
        file_name = rec.get("fileName") or ""
        file_size = int(rec.get("fileSize") or 0)
        row_cnt = 0
        missing = 0
        if count_rows:
            path = resolve_sfc_file_path(file_name, rec.get("filePath"), hdzip_root)
            if path:
                row_cnt = count_csv_data_rows(path)
            else:
                missing = 1

        summary["totalFiles"] += 1
        summary["totalRows"] += row_cnt
        summary["totalBytes"] += file_size
        summary["missingFiles"] += missing

        bt = by_type.setdefault(log_type, {"files": 0, "rows": 0, "bytes": 0})
        bt["files"] += 1
        bt["rows"] += row_cnt
        bt["bytes"] += file_size

        bf = by_cm.setdefault(cm, {"files": 0, "rows": 0, "bytes": 0})
        bf["files"] += 1
        bf["rows"] += row_cnt
        bf["bytes"] += file_size

        key = (cm, log_type)
        found = False
        for item in by_factory_type:
            if item["cm"] == cm and item["logType"] == log_type:
                item["files"] += 1
                item["rows"] += row_cnt
                item["bytes"] += file_size
                item["missingFiles"] += missing
                found = True
                break
        if not found:
            by_factory_type.append({
                "cm": cm,
                "logType": log_type,
                "files": 1,
                "rows": row_cnt,
                "bytes": file_size,
                "missingFiles": missing,
            })

    summary["byType"] = by_type
    summary["byFactory"] = by_cm
    summary["byFactoryType"] = sorted(
        by_factory_type, key=lambda x: (-x["rows"], x["cm"], x["logType"])
    )
    summary["factoryCount"] = len(by_cm)
    return summary


def persist_daily_production_summary(
    summary: Dict[str, Any],
    *,
    database: Optional[str] = None,
) -> None:
    conn = _ops_db_conn(database)
    try:
        ensure_daily_production_table(conn)
        cur = conn.cursor()
        computed_at = summary.get("computedAt") or datetime.datetime.now()
        stat_date = summary.get("statDate")
        delete_sql = f"""
        DELETE FROM {SecurityUtils.quoteIdentifier(SFC_DAILY_PRODUCTION_TABLE)}
        WHERE statDate=%s
        """
        insert_sql = f"""
        INSERT INTO {SecurityUtils.quoteIdentifier(SFC_DAILY_PRODUCTION_TABLE)}
        (statDate, cm, logType, fileCount, rowCount, totalBytes, missingFiles, computedAt)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
        """
        try:
            cur.execute(delete_sql, (stat_date,))
            for rec in summary.get("byFactoryType") or []:
                cur.execute(
                    insert_sql,
                    (
                        stat_date,
                        rec["cm"],
                        rec["logType"],
                        rec["files"],
                        rec["rows"],
                        rec["bytes"],
                        rec.get("missingFiles", 0),
                        computed_at,
                    ),
                )
            totals = summary
            cur.execute(
                insert_sql,
                (
                    stat_date,
                    "ALL",
                    "ALL",
                    totals.get("totalFiles", 0),
                    totals.get("totalRows", 0),
                    totals.get("totalBytes", 0),
                    totals.get("missingFiles", 0),
                    computed_at,
                ),
            )
            for log_type, agg in (summary.get("byType") or {}).items():
                cur.execute(
                    insert_sql,
                    (
                        stat_date,
                        "ALL",
                        log_type,
                        agg.get("files", 0),
                        agg.get("rows", 0),
                        agg.get("bytes", 0),
                        0,
                        computed_at,
                    ),
                )
            conn.commit()
        finally:
            cur.close()
    finally:
        conn.close()


def format_daily_production_text(summary: Dict[str, Any]) -> str:
    lines = [
        "SFC Daily Production %s  (%s ~ %s)" % (
            summary.get("statDate"),
            summary.get("periodStart"),
            summary.get("periodEnd"),
        ),
        "TOTAL files=%s rows=%s size=%.2fMB factories=%s missing=%s" % (
            summary.get("totalFiles", 0),
            summary.get("totalRows", 0),
            (summary.get("totalBytes", 0) or 0) / 1024 / 1024,
            summary.get("factoryCount", 0),
            summary.get("missingFiles", 0),
        ),
        "--- by type ---",
    ]
    for log_type in ("Process", "Order", "Material", "Fa"):
        agg = (summary.get("byType") or {}).get(log_type, {})
        lines.append(
            "%-8s files=%-4s rows=%-10s size=%.2fMB" % (
                log_type,
                agg.get("files", 0),
                agg.get("rows", 0),
                (agg.get("bytes", 0) or 0) / 1024 / 1024,
            )
        )
    lines.append("--- by factory ---")
    for cm, agg in sorted(
        (summary.get("byFactory") or {}).items(),
        key=lambda x: -x[1].get("rows", 0),
    ):
        lines.append(
            "%-6s files=%-4s rows=%-10s size=%.2fMB" % (
                cm,
                agg.get("files", 0),
                agg.get("rows", 0),
                (agg.get("bytes", 0) or 0) / 1024 / 1024,
            )
        )
    return "\n".join(lines)


def format_daily_production_html(summary: Dict[str, Any]) -> str:
    type_rows = ""
    for log_type in ("Process", "Order", "Material", "Fa"):
        agg = (summary.get("byType") or {}).get(log_type, {})
        type_rows += (
            "<tr><td>{t}</td><td>{f}</td><td>{r:,}</td><td>{mb:.2f}</td></tr>"
        ).format(
            t=log_type,
            f=agg.get("files", 0),
            r=agg.get("rows", 0),
            mb=(agg.get("bytes", 0) or 0) / 1024 / 1024,
        )
    factory_rows = ""
    for cm, agg in sorted(
        (summary.get("byFactory") or {}).items(),
        key=lambda x: -x[1].get("rows", 0),
    ):
        factory_rows += (
            "<tr><td>{cm}</td><td>{f}</td><td>{r:,}</td><td>{mb:.2f}</td></tr>"
        ).format(
            cm=cm,
            f=agg.get("files", 0),
            r=agg.get("rows", 0),
            mb=(agg.get("bytes", 0) or 0) / 1024 / 1024,
        )
    detail_rows = ""
    for rec in summary.get("byFactoryType") or []:
        detail_rows += (
            "<tr><td>{cm}</td><td>{lt}</td><td>{f}</td><td>{r:,}</td><td>{mb:.2f}</td></tr>"
        ).format(
            cm=rec.get("cm"),
            lt=rec.get("logType"),
            f=rec.get("files", 0),
            r=rec.get("rows", 0),
            mb=(rec.get("bytes", 0) or 0) / 1024 / 1024,
        )
    return """
    <h3>V. Daily Realtime Production Summary (calendar day 00:00–next day 00:00)</h3>
    <p><b>Stat date:</b> {date}<br/>
    <b>Window:</b> {start} ~ {end}<br/>
    <b>Total:</b> {files} files, {rows:,} data rows, ~{size:.2f} MB, {fac} factories</p>
    <h4>By File Type</h4>
    <table border="1" cellpadding="4" cellspacing="0">
    <tr><th>Type</th><th>Files</th><th>Data Rows</th><th>Size (MB)</th></tr>
    {type_rows}
    </table>
    <h4>By Factory</h4>
    <table border="1" cellpadding="4" cellspacing="0">
    <tr><th>Factory</th><th>Files</th><th>Data Rows</th><th>Size (MB)</th></tr>
    {factory_rows}
    </table>
    <h4>By Factory + Type</h4>
    <table border="1" cellpadding="4" cellspacing="0">
    <tr><th>Factory</th><th>Type</th><th>Files</th><th>Data Rows</th><th>Size (MB)</th></tr>
    {detail_rows}
    </table>
    """.format(
        date=summary.get("statDate"),
        start=summary.get("periodStart"),
        end=summary.get("periodEnd"),
        files=summary.get("totalFiles", 0),
        rows=summary.get("totalRows", 0),
        size=(summary.get("totalBytes", 0) or 0) / 1024 / 1024,
        fac=summary.get("factoryCount", 0),
        type_rows=type_rows or "<tr><td colspan='4'>No data</td></tr>",
        factory_rows=factory_rows or "<tr><td colspan='4'>No data</td></tr>",
        detail_rows=detail_rows or "<tr><td colspan='5'>No data</td></tr>",
    )


def _count_csv_data_rows(csv_path: str) -> int:
    """Count CSV data rows (exclude one header line)."""
    line_count = 0
    try:
        with open(csv_path, "rb") as fp:
            for chunk in iter(lambda: fp.read(1024 * 1024), b""):
                line_count += chunk.count(b"\n")
    except Exception:
        return 0
    return max(0, line_count - 1)


_BAD_ROW_LOG_CACHE: Dict[str, Any] = {
    "path": None, "offset": 0, "source": "", "lastError": "", "causes": {},
}
_SFC_DATE_PATH_RE = re.compile(r"/(\d{4})/(\d{2})/(\d{2})(?:/|$)")
_SFC_FACTORY_PATH_RE = re.compile(
    r"/([^/]+)_SFC/(?:\d{4}/\d{2}/\d{2})/", re.IGNORECASE,
)


def _refresh_bad_row_causes(ingest_log: str) -> Dict[str, Dict[str, str]]:
    """Incrementally map active DLQ files to source CSV and failure reason."""
    cache = _BAD_ROW_LOG_CACHE
    if not ingest_log or not os.path.isfile(ingest_log):
        return cache["causes"]
    if cache["path"] != ingest_log:
        cache.update({
            "path": ingest_log, "offset": 0, "source": "",
            "lastError": "", "causes": {},
        })

    size = os.path.getsize(ingest_log)
    if size < cache["offset"]:
        cache.update({"offset": 0, "source": "", "lastError": "", "causes": {}})

    source_re = re.compile(r"\[([^\]]+\.CSV)\] chunk failed .*?: (.+)$")
    bad_re = re.compile(
        r"Bad rows written: (.+?/)?(bad_rows_[^/]+\.csv) "
        r"\(\d+ rows, reason=(.+)\)$"
    )
    with open(ingest_log, encoding="utf-8", errors="replace") as handle:
        handle.seek(cache["offset"])
        for line in handle:
            source_match = source_re.search(line)
            if source_match:
                cache["source"] = source_match.group(1)
                cache["lastError"] = source_match.group(2)
            bad_match = bad_re.search(line)
            if bad_match:
                cache["causes"][bad_match.group(2)] = {
                    "sourceFile": cache.get("source", ""),
                    "rootCause": (
                        f"{bad_match.group(3)}: "
                        f"{cache.get('lastError') or '未记录详细错误'}"
                    ),
                }
        cache["offset"] = handle.tell()
    return cache["causes"]


def _checkpoint_task_progress(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Aggregate checkpoint files by source date and 30-minute landing window."""
    groups: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    flow_totals: Dict[str, Dict[str, int]] = {}
    factory_totals: Dict[str, Dict[str, int]] = {}
    status_totals = {
        "totalFiles": 0, "completeFiles": 0, "runningFiles": 0,
        "failedFiles": 0, "pendingFiles": 0,
    }
    for row in rows:
        file_path = str(row.get("filePath") or "")
        match = _SFC_DATE_PATH_RE.search(file_path)
        source_date = "-".join(match.groups()) if match else "未知日期"
        mtime_ns = int(row.get("fileMtimeNs") or 0)
        landed_at = (
            datetime.datetime.fromtimestamp(
                mtime_ns / 1_000_000_000, BEIJING_TZ,
            )
            if mtime_ns else None
        )
        landing_window = (
            landed_at.replace(
                minute=(landed_at.minute // 30) * 30, second=0, microsecond=0,
            ).isoformat(timespec="minutes")
            if landed_at else "未知窗口"
        )
        key = (source_date, landing_window, str(row.get("flowType") or "unknown"))
        factory_match = _SFC_FACTORY_PATH_RE.search(file_path)
        factory = factory_match.group(1).upper() if factory_match else "未知工厂"
        group = groups.setdefault(key, {
            "sourceDate": source_date,
            "landingWindowStart": landing_window,
            "flowType": key[2],
            "totalFiles": 0,
            "completeFiles": 0,
            "runningFiles": 0,
            "failedFiles": 0,
            "pendingFiles": 0,
            "rowsRead": 0,
            "validRows": 0,
            "mergedRows": 0,
            "firstStartedAt": None,
            "lastFinishedAt": None,
        })
        group["totalFiles"] += 1
        status_totals["totalFiles"] += 1
        status = str(row.get("status") or "").lower()
        flow_total = flow_totals.setdefault(key[2].lower(), {
            "totalFiles": 0, "completeFiles": 0, "runningFiles": 0,
            "failedFiles": 0, "pendingFiles": 0,
        })
        factory_total = factory_totals.setdefault(factory, {
            "factory": factory, "landedFiles": 0, "completeFiles": 0,
            "runningFiles": 0, "failedFiles": 0, "pendingFiles": 0,
            "latestCheckpointAt": None,
        })
        factory_total["landedFiles"] += 1
        updated_at = format_db_time(row.get("updatedAt"))
        if updated_at and (
            not factory_total["latestCheckpointAt"]
            or updated_at > factory_total["latestCheckpointAt"]
        ):
            factory_total["latestCheckpointAt"] = updated_at
        flow_total["totalFiles"] += 1
        status_key = f"{status}Files"
        if status_key in group:
            group[status_key] += 1
            status_totals[status_key] += 1
            flow_total[status_key] += 1
            factory_total[status_key] += 1
        else:
            group["pendingFiles"] += 1
            status_totals["pendingFiles"] += 1
            flow_total["pendingFiles"] += 1
            factory_total["pendingFiles"] += 1
        for field in ("rowsRead", "validRows", "mergedRows"):
            group[field] += int(row.get(field) or 0)
        started = format_db_time(row.get("startedAt"))
        finished = format_db_time(row.get("finishedAt"))
        if started and (not group["firstStartedAt"] or started < group["firstStartedAt"]):
            group["firstStartedAt"] = started
        if finished and (not group["lastFinishedAt"] or finished > group["lastFinishedAt"]):
            group["lastFinishedAt"] = finished

    for group in groups.values():
        group["progressPercent"] = round(
            group["completeFiles"] * 100 / max(1, group["totalFiles"]), 1,
        )
    status_totals["progressPercent"] = round(
        status_totals["completeFiles"] * 100 / max(1, status_totals["totalFiles"]), 1,
    )
    return {
        "summary": status_totals,
        "byFlow": flow_totals,
        "byFactory": sorted(
            factory_totals.values(), key=lambda item: item["factory"],
        ),
        "windows": sorted(
            groups.values(),
            key=lambda item: (
                item["sourceDate"], item["landingWindowStart"], item["flowType"],
            ),
            reverse=True,
        )[:300],
    }


def _checkpoint_daily_factory_stats(
    rows: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Aggregate current checkpoint state by landing date, factory and flow."""
    groups: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    for row in rows:
        file_path = str(row.get("filePath") or "")
        date_match = _SFC_DATE_PATH_RE.search(file_path)
        source_date = (
            "-".join(date_match.groups())
            if date_match else format_db_time(row.get("landingDate"))
        )
        if not source_date:
            mtime_ns = int(row.get("fileMtimeNs") or 0)
            source_date = (
                datetime.datetime.fromtimestamp(
                    mtime_ns / 1_000_000_000, BEIJING_TZ,
                ).date().isoformat()
                if mtime_ns else "未知日期"
            )
        source_date = str(source_date)[:10]
        factory_match = _SFC_FACTORY_PATH_RE.search(file_path)
        factory = factory_match.group(1).upper() if factory_match else "未知工厂"
        flow_type = str(row.get("flowType") or "unknown").lower()
        key = (source_date, factory, flow_type)
        group = groups.setdefault(key, {
            "sourceDate": source_date,
            "factory": factory,
            "flowType": flow_type,
            "landedFiles": 0,
            "completeFiles": 0,
            "pendingFiles": 0,
            "runningFiles": 0,
            "failedFiles": 0,
            "outstandingFiles": 0,
            "rowsRead": 0,
            "validRows": 0,
            "mergedRows": 0,
            "latestUpdate": None,
        })
        group["landedFiles"] += 1
        status = str(row.get("status") or "pending").lower()
        status_key = f"{status}Files"
        if status_key in group:
            group[status_key] += 1
        else:
            group["pendingFiles"] += 1
        if status != "complete":
            group["outstandingFiles"] += 1
        for field in ("rowsRead", "validRows", "mergedRows"):
            group[field] += int(row.get(field) or 0)
        updated_at = format_db_time(row.get("updatedAt"))
        if updated_at and (
            not group["latestUpdate"] or updated_at > group["latestUpdate"]
        ):
            group["latestUpdate"] = updated_at
    return sorted(
        groups.values(),
        key=lambda item: (
            item["sourceDate"], item["factory"], item["flowType"],
        ),
        reverse=True,
    )


def scan_bad_rows_stats(
    bad_rows_dir: str = "/tmp/sfc_etl/bad_rows",
    ingest_log: str = "/tmp/sfc-30min-ingest.log",
) -> Dict[str, Any]:
    """Scan DLQ bad_rows / retry_rows backlog for realtime monitor dashboard."""
    result: Dict[str, Any] = {
        "dir": bad_rows_dir,
        "available": False,
        "badRowFiles": 0,
        "retryFiles": 0,
        "badRowRows": 0,
        "retryRowRows": 0,
        "totalRows": 0,
        "latestBadRowAt": None,
        "latestRetryAt": None,
        "recentFiles": [],
        "error": None,
    }
    if not bad_rows_dir or not os.path.isdir(bad_rows_dir):
        result["error"] = f"bad_rows dir not found: {bad_rows_dir}"
        return result

    result["available"] = True
    recent: List[Dict[str, Any]] = []
    latest_bad_mtime = 0.0
    latest_retry_mtime = 0.0
    causes = _refresh_bad_row_causes(ingest_log)

    try:
        for name in sorted(os.listdir(bad_rows_dir)):
            if not name.lower().endswith(".csv"):
                continue
            full_path = os.path.join(bad_rows_dir, name)
            if not os.path.isfile(full_path):
                continue
            try:
                mtime = os.path.getmtime(full_path)
                size_bytes = os.path.getsize(full_path)
                row_count = _count_csv_data_rows(full_path)
            except Exception:
                continue

            if name.startswith("bad_rows_"):
                result["badRowFiles"] += 1
                result["badRowRows"] += row_count
                if mtime > latest_bad_mtime:
                    latest_bad_mtime = mtime
                    result["latestBadRowAt"] = datetime.datetime.fromtimestamp(
                        mtime
                    ).isoformat(timespec="seconds")
            elif name.startswith("retry_rows_"):
                result["retryFiles"] += 1
                result["retryRowRows"] += row_count
                if mtime > latest_retry_mtime:
                    latest_retry_mtime = mtime
                    result["latestRetryAt"] = datetime.datetime.fromtimestamp(
                        mtime
                    ).isoformat(timespec="seconds")
            else:
                continue

            recent.append(
                {
                    "fileName": name,
                    "kind": "bad_rows" if name.startswith("bad_rows_") else "retry_rows",
                    "rows": row_count,
                    "sizeBytes": size_bytes,
                    "modifiedAt": datetime.datetime.fromtimestamp(mtime).isoformat(
                        timespec="seconds"
                    ),
                    "sourceFile": causes.get(name, {}).get("sourceFile", ""),
                    "rootCause": causes.get(
                        name, {},
                    ).get("rootCause", "历史文件未记录根因"),
                }
            )
    except Exception as exc:
        result["error"] = str(exc)
        result["available"] = False
        return result

    result["totalRows"] = result["badRowRows"] + result["retryRowRows"]
    recent.sort(key=lambda item: item.get("modifiedAt") or "", reverse=True)
    result["recentFiles"] = recent[:20]
    return result


def scan_hdzip_realtime_inventory(
    hdzip_root: str = "/mnt/HDZipPackage",
) -> Dict[str, Any]:
    """Scan SFC factory directories under HDZipPackage and running realtime processes."""
    result: Dict[str, Any] = {
        "root": hdzip_root,
        "scannedAt": datetime.datetime.now().isoformat(timespec="seconds"),
        "host": os.environ.get("HOSTNAME", ""),
        "daemonProcesses": [],
        "factories": [],
    }
    try:
        out = subprocess.check_output(
            ["pgrep", "-af", "realtime"],
            universal_newlines=True,
            stderr=subprocess.DEVNULL,
        )
        for line in out.splitlines():
            low = line.lower()
            if "cursor" in low or "grep" in low:
                continue
            if any(
                k in line
                for k in (
                    "HDZipPackage",
                    "realtime_daemon",
                    "realtime_keepalive",
                    "realtime_monitor",
                    "sfc_",
                )
            ):
                result["daemonProcesses"].append(line.strip())
    except subprocess.CalledProcessError:
        pass

    if not os.path.isdir(hdzip_root):
        result["error"] = "hdzip root not found"
        return result

    now = time.time()
    for name in sorted(os.listdir(hdzip_root)):
        path = os.path.join(hdzip_root, name)
        if not os.path.isdir(path):
            continue
        if not (name.upper().endswith("_SFC") or name.endswith("_sfc")):
            continue
        latest_ts = 0.0
        latest_file = ""
        recent_2h = 0
        day_dirs: List[str] = []
        today = datetime.datetime.now()
        for day_offset in (0, 1, 2):
            d = today - datetime.timedelta(days=day_offset)
            day_dirs.append(
                os.path.join(path, str(d.year), f"{d.month:02d}", f"{d.day:02d}")
            )
        for day_dir in day_dirs:
            if not os.path.isdir(day_dir):
                continue
            try:
                find_out = subprocess.check_output(
                    [
                        "find",
                        day_dir,
                        "-maxdepth",
                        "2",
                        "-type",
                        "f",
                        "-iname",
                        "*.csv",
                        "-printf",
                        "%T@ %f\n",
                    ],
                    universal_newlines=True,
                    stderr=subprocess.DEVNULL,
                    timeout=15,
                )
                for row in find_out.splitlines():
                    parts = row.split(" ", 1)
                    if len(parts) != 2:
                        continue
                    ts = float(parts[0])
                    fn = parts[1]
                    if ts > latest_ts:
                        latest_ts = ts
                        latest_file = fn
                    if now - ts < 7200:
                        recent_2h += 1
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired, ValueError):
                continue
        active_root = any(name in p for p in result["daemonProcesses"])
        result["factories"].append(
            {
                "factory": name,
                "path": path,
                "realtimeDaemon": active_root,
                "latestCsvAt": datetime.datetime.fromtimestamp(latest_ts).strftime(
                    "%Y-%m-%d %H:%M:%S"
                )
                if latest_ts
                else "-",
                "latestCsvFile": latest_file[:80] if latest_file else "-",
                "csvFilesLast2h": recent_2h,
            }
        )
    result["activeRealtimeFactories"] = [
        f["factory"] for f in result["factories"] if f.get("realtimeDaemon")
    ]
    return result

_OPS_RUNNING_SQL = """
SELECT fileName, flowType, status, currentStage, currentStageStatus, currentStageAt,
       TIMESTAMPDIFF(SECOND, currentStageAt, NOW()) AS runningSeconds
FROM package_Loginfo
WHERE currentStageStatus = 'running'
ORDER BY currentStageAt DESC
LIMIT 200
"""

_OPS_STATUS_SQL = """
SELECT
  COALESCE(flowType, 'unknown') AS flowType,
  SUM(CASE WHEN status='complete' THEN 1 ELSE 0 END) AS completeCount,
  SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END) AS pendingCount,
  SUM(CASE WHEN status='processing' THEN 1 ELSE 0 END) AS processingCount,
  SUM(CASE WHEN currentStageStatus='failed' THEN 1 ELSE 0 END) AS failedStageCount
FROM package_Loginfo
GROUP BY COALESCE(flowType, 'unknown')
ORDER BY flowType
"""

_OPS_STAGE_STATS_SQL = """
WITH ranked AS (
  SELECT flowType, phaseName, durationMs,
    ROW_NUMBER() OVER (PARTITION BY flowType, phaseName ORDER BY durationMs) AS rn,
    COUNT(*) OVER (PARTITION BY flowType, phaseName) AS cnt
  FROM package_LoginfoStageMetrics
  WHERE recordedAt >= NOW() - INTERVAL %s MINUTE
    AND durationMs IS NOT NULL AND phaseStatus = 'success'
)
SELECT flowType, phaseName, COUNT(*) AS sampleCount,
  ROUND(AVG(durationMs), 2) AS avgMs, MIN(durationMs) AS minMs,
  MAX(durationMs) AS maxMs,
  MAX(CASE WHEN rn = CEIL(cnt * 0.95) THEN durationMs END) AS p95Ms
FROM ranked
GROUP BY flowType, phaseName
ORDER BY flowType, avgMs DESC
"""

_OPS_ANOMALY_STAGE_SQL = """
SELECT flowType, phaseName, COUNT(*) AS totalCount,
  SUM(CASE WHEN phaseStatus='failed' THEN 1 ELSE 0 END) AS failedCount,
  ROUND(100 * SUM(CASE WHEN phaseStatus='failed' THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS failRatePct,
  ROUND(AVG(durationMs), 2) AS avgMs, MAX(durationMs) AS maxMs
FROM package_LoginfoStageMetrics
WHERE recordedAt >= NOW() - INTERVAL %s MINUTE
GROUP BY flowType, phaseName
HAVING failRatePct >= %s OR maxMs >= %s
ORDER BY failRatePct DESC, maxMs DESC
"""

_OPS_ANOMALY_RUNNING_SQL = """
SELECT fileName, flowType, status, currentStage, currentStageStatus, currentStageAt,
  TIMESTAMPDIFF(SECOND, currentStageAt, NOW()) AS runningSeconds
FROM package_Loginfo
WHERE currentStageStatus='running' AND currentStageAt IS NOT NULL
  AND TIMESTAMPDIFF(SECOND, currentStageAt, NOW()) >= %s
ORDER BY runningSeconds DESC
LIMIT 200
"""


def _ops_db_conn(database: Optional[str] = None):
    cfg = resolveMysqlConfig()
    return pymysql.connect(
        host=cfg["ip"],
        port=int(cfg.get("port", 3306)),
        user=cfg["user"],
        password=cfg["password"],
        database=database or os.environ.get("SFC_RT_DATABASE", DEFAULT_TARGET_DATABASE),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
    )


def _ops_fetch(conn, sql: str, args: tuple = ()) -> List[Dict[str, Any]]:
    cur = conn.cursor()
    try:
        cur.execute(sql, args)
        return cur.fetchall()
    finally:
        cur.close()


def _ops_print_section(title: str, rows: List[Dict[str, Any]]):
    print(f"\n=== {title} ===")
    if not rows:
        print("(empty)")
        return
    print(json.dumps(rows, ensure_ascii=False, indent=2, default=str))


def runOpsPanel(
    panel: str = "all",
    *,
    database: Optional[str] = None,
    window_min: int = 60,
    fail_rate: float = 5.0,
    max_ms: int = 120000,
    running_sec: int = 300,
):
    conn = _ops_db_conn(database)
    try:
        if panel in ("all", "running"):
            _ops_print_section("RUNNING TASKS", _ops_fetch(conn, _OPS_RUNNING_SQL))
            _ops_print_section("STATUS OVERVIEW", _ops_fetch(conn, _OPS_STATUS_SQL))
        if panel in ("all", "stage-stats"):
            _ops_print_section(
                f"STAGE AVG/P95 (last {window_min} min)",
                _ops_fetch(conn, _OPS_STAGE_STATS_SQL, (window_min,)),
            )
        if panel in ("all", "anomalies"):
            _ops_print_section(
                f"ANOMALY STAGES (last {window_min} min)",
                _ops_fetch(conn, _OPS_ANOMALY_STAGE_SQL, (window_min, fail_rate, max_ms)),
            )
            _ops_print_section(
                f"LONG RUNNING TASKS (>= {running_sec}s)",
                _ops_fetch(conn, _OPS_ANOMALY_RUNNING_SQL, (running_sec,)),
            )
    finally:
        conn.close()


# ============================================================
# Realtime watch + queue backlog email alert
# ============================================================

class SfcKeepaliveSupervisor:
    """Supervise only the current rebuildSFCParser entry points."""

    PRIORITY_TASKS = ("sfcProcessParser", "sfcMaterialParser")
    DOWNSTREAM_TASKS = ("sfcOrderParser", "sfcFAParser")

    PARSER_TASKS = {
        "sfcProcessParser": ("sfcProcessParser.py", 0),
        "sfcMaterialParser": ("sfcMaterialParser.py", 15),
        "sfcOrderParser": ("sfcOrderParser.py", 30),
        "sfcFAParser": ("sfcFAParser.py", 45),
    }

    def __init__(self):
        self.base_dir = os.path.dirname(os.path.abspath(__file__))
        self.control_file = os.environ.get(
            "SFC_KEEPALIVE_CONTROL_FILE",
            "/tmp/sfc_monitor_site/sfc_keepalive_control.json",
        )
        self._control_mtime_ns = -1
        self.poll_interval = max(
            30, int(os.environ.get("SFC_KEEPALIVE_POLL_SEC", "300"))
        )
        self.restart_delay = max(
            5, int(os.environ.get("SFC_KEEPALIVE_RESTART_SEC", "30"))
        )
        self.lookback_days = max(
            0, int(os.environ.get("SFC_KEEPALIVE_LOOKBACK_DAYS", "1"))
        )
        self.tasks: Dict[str, Dict[str, Any]] = {}
        now = time.monotonic()
        for task_name, (script_name, initial_delay) in self.PARSER_TASKS.items():
            self.tasks[task_name] = {
                "taskName": task_name,
                "scriptName": script_name,
                "process": None,
                "pid": None,
                "state": "waiting",
                "disabled": False,
                "requestedEnabled": True,
                "nextStart": now + initial_delay,
                "lastStartAt": None,
                "lastExitAt": None,
                "lastExitCode": None,
                "restartCount": 0,
            }
        self.tasks["sfcMonitorHttpServer"] = {
            "taskName": "sfcMonitorHttpServer",
            "scriptName": None,
            "process": None,
            "pid": None,
            "state": "waiting",
            "disabled": False,
            "requestedEnabled": True,
            "nextStart": now,
            "lastStartAt": None,
            "lastExitAt": None,
            "lastExitCode": None,
            "restartCount": 0,
        }
        self.stopping = False

    def _apply_control(self):
        try:
            stat = os.stat(self.control_file)
        except FileNotFoundError:
            return
        if stat.st_mtime_ns == self._control_mtime_ns:
            return
        self._control_mtime_ns = stat.st_mtime_ns
        try:
            with open(self.control_file, encoding="utf-8") as handle:
                controls = json.load(handle).get("tasks", {})
        except Exception as exc:
            logger.error("keepalive control file invalid error=%s", exc)
            return
        now = time.monotonic()
        for task_name, config in controls.items():
            task = self.tasks.get(task_name)
            if task is None or not isinstance(config, dict):
                continue
            requested_enabled = bool(config.get("enabled", True))
            if requested_enabled == task["requestedEnabled"]:
                continue
            task["requestedEnabled"] = requested_enabled
            task["disabled"] = not requested_enabled
            process = task.get("process")
            if not requested_enabled:
                task["state"] = "stopRequested"
                if process is not None and process.poll() is None:
                    process.terminate()
                logger.warning(
                    "keepalive task stop requested taskName=%s", task_name
                )
            else:
                task["state"] = "startRequested"
                task["nextStart"] = now
                logger.info(
                    "keepalive task start requested taskName=%s", task_name
                )

    def _parser_environment(self) -> Dict[str, str]:
        env = os.environ.copy()
        today = beijing_now().date()
        env["SFC_START_DATE"] = (
            today - datetime.timedelta(days=self.lookback_days)
        ).isoformat()
        env["SFC_END_DATE"] = today.isoformat()
        env.pop("SFC_MIN_MTIME", None)
        env.setdefault("SFC_USE_ORCHESTRATOR", "1")
        env.setdefault("SFC_MAX_WORKERS", "4")
        env.setdefault("SFC_DB_READ_TIMEOUT_SEC", "7200")
        env.setdefault("SFC_DB_WRITE_TIMEOUT_SEC", "7200")
        env.setdefault("SFC_CHUNK_MIN_SIZE", "1000")
        env.setdefault("SFC_CHUNK_INITIAL_SIZE", "10000")
        env.setdefault("SFC_CHUNK_MAX_SIZE", "10000")
        env.setdefault("SFC_MATERIAL_LOCATION_SPLIT", "1")
        env.setdefault("SFC_FILE_STABILITY_ENABLED", "1")
        env.setdefault("SFC_FILE_MIN_AGE_SEC", "120")
        env.setdefault("SFC_FILE_STABILITY_PROBE_SEC", "2")
        return env

    def _command(self, task: Dict[str, Any]) -> Tuple[List[str], Dict[str, str]]:
        if task["taskName"] == "sfcMonitorHttpServer":
            return (
                [sys.executable, os.path.abspath(__file__), "monitorHttpServer"],
                os.environ.copy(),
            )
        return (
            [sys.executable, os.path.join(self.base_dir, task["scriptName"])],
            self._parser_environment(),
        )

    def _start(self, task: Dict[str, Any]):
        command, env = self._command(task)
        process = subprocess.Popen(
            command,
            cwd=self.base_dir,
            env=env,
            start_new_session=False,
        )
        task.update({
            "process": process,
            "pid": process.pid,
            "state": "running",
            "lastStartAt": beijing_now().isoformat(timespec="seconds"),
        })
        logger.info(
            "keepalive task started taskName=%s pid=%s command=%s",
            task["taskName"], process.pid, command,
        )

    def tick(self):
        if self.stopping:
            return
        self._apply_control()
        now = time.monotonic()
        landing_ready = os.path.ismount("/mnt/HDZipPackage")
        if all(
            self.tasks[name]["state"] == "cycleComplete"
            for name in self.PARSER_TASKS
        ):
            for name in self.PRIORITY_TASKS:
                self.tasks[name]["state"] = "waiting"
            for name in self.DOWNSTREAM_TASKS:
                self.tasks[name]["state"] = "waitingForPriority"
        for task in self.tasks.values():
            process = task.get("process")
            if process is not None:
                return_code = process.poll()
                if return_code is None:
                    continue
                task.update({
                    "process": None,
                    "pid": None,
                    "lastExitAt": beijing_now().isoformat(timespec="seconds"),
                    "lastExitCode": return_code,
                })
                if not task["requestedEnabled"]:
                    task["state"] = "stoppedByOperator"
                    task["disabled"] = True
                    logger.warning(
                        "keepalive task intentionally stopped taskName=%s exitCode=%s",
                        task["taskName"], return_code,
                    )
                    continue
                if return_code in (-signal.SIGTERM, 143):
                    task["state"] = "restartPending"
                    task["disabled"] = False
                    task["nextStart"] = now + self.restart_delay
                    logger.warning(
                        "keepalive task terminated unexpectedly taskName=%s "
                        "exitCode=%s restartIn=%ss",
                        task["taskName"], return_code, self.restart_delay,
                    )
                    continue
                task["restartCount"] += 1
                if return_code == 0 and task["scriptName"]:
                    task["state"] = "cycleComplete"
                    task["nextStart"] = now + self.poll_interval
                else:
                    task["state"] = "restartPending"
                    task["nextStart"] = now + self.restart_delay
                    logger.error(
                        "keepalive task exited taskName=%s exitCode=%s restartIn=%ss",
                        task["taskName"], return_code, self.restart_delay,
                    )
            if (
                task["taskName"] in self.PRIORITY_TASKS
                and task["state"] == "cycleComplete"
            ):
                continue
            if (
                task["taskName"] in self.DOWNSTREAM_TASKS
                and not all(
                    self.tasks[name]["state"] == "cycleComplete"
                    for name in self.PRIORITY_TASKS
                )
            ):
                task["state"] = "waitingForPriority"
                continue
            if task["disabled"] or now < task["nextStart"]:
                continue
            if task["scriptName"] and not landing_ready:
                task["state"] = "waitingForLandingMount"
                task["nextStart"] = now + self.restart_delay
                continue
            try:
                self._start(task)
            except Exception as exc:
                task["state"] = "startFailed"
                task["lastExitCode"] = str(exc)
                task["nextStart"] = now + self.restart_delay
                logger.error(
                    "keepalive task start failed taskName=%s error=%s",
                    task["taskName"], exc,
                )

    def snapshot(self) -> Dict[str, Any]:
        rows = []
        for task in self.tasks.values():
            rows.append({
                key: value
                for key, value in task.items()
                if key != "process"
            })
        return {
            "enabled": True,
            "supervisorTaskName": "sfcPerformanceMonitor",
            "supervisorPid": os.getpid(),
            "pollIntervalSec": self.poll_interval,
            "restartDelaySec": self.restart_delay,
            "lookbackDays": self.lookback_days,
            "tasks": rows,
        }

    def shutdown(self):
        self.stopping = True
        processes = [
            task["process"]
            for task in self.tasks.values()
            if task.get("process") is not None
            and task["process"].poll() is None
        ]
        for process in processes:
            try:
                process.terminate()
            except ProcessLookupError:
                pass
        deadline = time.monotonic() + 15
        for process in processes:
            timeout = max(0.1, deadline - time.monotonic())
            try:
                process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                process.kill()
        logger.info("SFC keepalive supervisor stopped")


def runMonitorHttpServer():
    root = os.environ.get("SFC_MONITOR_SITE_DIR", "/tmp/sfc_monitor_site")
    page = os.environ.get(
        "SFC_MONITOR_PAGE_FILE",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "sfc-realtime-monitor.html"),
    )
    host = os.environ.get("SFC_MONITOR_BIND_HOST", "0.0.0.0")
    port = int(os.environ.get("SFC_MONITOR_PORT", "8080"))
    os.makedirs(root, exist_ok=True)
    root_real = os.path.realpath(root)

    class MonitorHandler(http.server.SimpleHTTPRequestHandler):
        def translate_path(self, path):
            request_path = urllib.parse.urlparse(path).path
            if request_path in ("/", "/sfc-realtime-monitor.html"):
                return page
            target = os.path.realpath(
                os.path.join(root_real, request_path.lstrip("/"))
            )
            if target != root_real and not target.startswith(root_real + os.sep):
                return os.path.join(root_real, "__invalid_path__")
            return target

        def log_message(self, message, *args):
            logger.info("monitorHttpServer " + message, *args)

    class ThreadingHttpServer(
        socketserver.ThreadingMixIn, http.server.HTTPServer
    ):
        daemon_threads = True
        allow_reuse_address = True

    logger.info("monitorHttpServer serving http://%s:%s", host, port)
    ThreadingHttpServer((host, port), MonitorHandler).serve_forever()


class RealtimeOpsWatcher:
    """FXHC realtime daemon ops watchdog: snapshot JSON/logs + queue backlog email alerts."""

    def __init__(self):
        self.database = os.environ.get("SFC_RT_DATABASE", DEFAULT_TARGET_DATABASE)
        self.root = os.environ.get("SFC_RT_ROOT", "/mnt/HDZipPackage")
        self.state_path = os.environ.get("SFC_RT_STATE", "/tmp/sfc_fxhc_realtime_state.json")
        self.run_log = os.environ.get("SFC_RT_RUN_LOG", "/tmp/sfc_fxhc_realtime_run.log")
        self.queue_json = os.environ.get("SFC_RT_QUEUE_JSON", "/tmp/sfc_fxhc_realtime_queue.json")
        self.stats_json = os.environ.get("SFC_RT_STATS_JSON", "/tmp/sfc_fxhc_realtime_stats.json")
        self.mode_json = os.environ.get("SFC_RT_MODE_JSON", "/tmp/sfc_fxhc_realtime_mode.json")
        self.out_json = os.environ.get("SFC_RT_MONITOR_JSON", "/tmp/sfc_fxhc_realtime_monitor.json")
        self.out_log = os.environ.get("SFC_RT_MONITOR_LOG", "/tmp/sfc_fxhc_realtime_monitor.log")
        self.efficiency_json = os.environ.get(
            "SFC_RT_EFFICIENCY_JSON", "/tmp/sfc_fxhc_realtime_efficiency.json"
        )
        self.sync_efficiency = os.environ.get(
            "SFC_RT_SYNC_EFFICIENCY", "/tmp/sfc_fxhc_realtime_sync_efficiency.py"
        )
        self.baseline_json = os.environ.get(
            "SFC_RT_BASELINE_JSON", "/tmp/sfc_fxhc_realtime_baseline.json"
        )
        self.alert_state_path = os.environ.get(
            "SFC_RT_ALERT_STATE", "/tmp/sfc_fxhc_realtime_alert_state.json"
        )
        # Dashboard polling uses the same cadence, so every displayed value
        # comes from a database/DLQ snapshot no older than five seconds.
        self.interval = int(os.environ.get("SFC_RT_MONITOR_INTERVAL_SEC", "5"))
        self.daemon_pattern = os.environ.get(
            "SFC_RT_DAEMON_PATTERN", "sfc_fxhc_realtime_daemon.py"
        )
        self.ingest_runner_pattern = os.environ.get(
            "SFC_RT_INGEST_RUNNER_PATTERN",
            "SFC (checkpointed cycle|realtime (window|poll))",
        )
        self.stale_running_sec = int(
            os.environ.get("SFC_RT_STALE_RUNNING_SEC", "900")
        )
        # A monitoring session starts clean while retained checkpoints remain
        # available for future historical recovery.
        self.session_since = os.environ.get("SFC_RT_SESSION_SINCE", "").strip()
        self.session_min_mtime_ns = 0
        if self.session_since:
            try:
                session_dt = datetime.datetime.fromisoformat(self.session_since)
                if session_dt.tzinfo is None:
                    session_dt = session_dt.replace(tzinfo=datetime.timezone.utc)
                self.session_min_mtime_ns = int(session_dt.timestamp() * 1_000_000_000)
            except ValueError:
                logger.warning(
                    "Ignoring invalid SFC_RT_SESSION_SINCE=%r", self.session_since,
                )
        self.alert_threshold = int(os.environ.get("SFC_ALERT_QUEUE_THRESHOLD", "10"))
        self.alert_to = [
            x.strip()
            for x in os.environ.get("SFC_ALERT_EMAIL_TO", "ctian@nvidia.com").split(",")
            if x.strip()
        ]
        self.alert_from = os.environ.get("SFC_ALERT_EMAIL_FROM", "tesla-phm@nvidia.com")
        self.alert_mailhost = os.environ.get("SFC_ALERT_MAILHOST", "mailgw.nvidia.com")
        self.alert_cooldown_sec = int(os.environ.get("SFC_ALERT_COOLDOWN_SEC", "1800"))
        self.hdzip_root = os.environ.get("SFC_HDZIP_ROOT", "/mnt/HDZipPackage")
        self.daily_report_enabled = os.environ.get("SFC_DAILY_REPORT_ENABLED", "1") != "0"
        self.daily_report_hours = tuple(
            int(x.strip())
            for x in os.environ.get("SFC_DAILY_REPORT_HOURS", "8,14,20").split(",")
            if x.strip().isdigit()
        ) or (8, 14, 20)
        self.daily_report_window_min = int(
            os.environ.get("SFC_DAILY_REPORT_WINDOW_MIN", "12")
        )
        self.daily_production_json = os.environ.get(
            "SFC_DAILY_PRODUCTION_JSON", "/tmp/sfc_daily_production_summary.json"
        )
        self.daily_production_count_rows = (
            os.environ.get("SFC_DAILY_COUNT_ROWS", "1") != "0"
        )
        self.daily_production_persist = (
            os.environ.get("SFC_DAILY_PRODUCTION_PERSIST", "1") != "0"
        )
        # Reading every source CSV is intentionally decoupled from the
        # five-second operational snapshot.  Database/checkpoint/DLQ data
        # remains live; source-inventory data is refreshed periodically.
        self.landing_scan_interval = int(
            os.environ.get("SFC_RT_LANDING_SCAN_INTERVAL_SEC", "300")
        )
        self._landing_today_cache: Dict[str, Any] = {}
        self._landing_today_cache_at = 0.0
        self.efficiency_refresh_interval = int(
            os.environ.get("SFC_RT_EFFICIENCY_REFRESH_INTERVAL_SEC", "300")
        )
        self._efficiency_cache: Dict[str, Any] = {}
        self._efficiency_cache_at = 0.0
        self.resume_on_start = os.environ.get("SFC_RT_RESUME_ON_START", "1") != "0"
        self.resume_limit = int(os.environ.get("SFC_RT_RESUME_LIMIT", "500"))
        self.resume_max_age_hours = int(os.environ.get("SFC_RT_RESUME_MAX_AGE_HOURS", "240"))
        self.resume_retry_count = int(os.environ.get("SFC_RT_RESUME_RETRY_COUNT", "3"))
        self.resume_since_monitor = os.environ.get("SFC_RT_RESUME_SINCE_MONITOR", "1") != "0"
        self.bad_rows_dir = os.environ.get(
            "SFC_RT_BAD_ROWS_DIR", "/tmp/sfc_etl/bad_rows"
        )
        self.ingest_log = os.environ.get(
            "SFC_INGEST_LOG", "/tmp/sfc-30min-ingest.log"
        )
        self.monitor_host = os.environ.get("SFC_MONITOR_HOST", "10.22.24.122")
        self.monitor_port = int(os.environ.get("SFC_MONITOR_PORT", "8080"))
        self.monitor_page = os.environ.get(
            "SFC_MONITOR_PAGE", "sfc-realtime-monitor.html"
        )
        self.monitor_site_dir = os.environ.get(
            "SFC_MONITOR_SITE_DIR", "/tmp/sfc_monitor_site"
        )
        self.keepalive_enabled = (
            os.environ.get("SFC_KEEPALIVE_ENABLED", "0") != "0"
        )
        self.keepalive_supervisor = (
            SfcKeepaliveSupervisor() if self.keepalive_enabled else None
        )

    @staticmethod
    def _load_json(path: str, default: Any) -> Any:
        if not os.path.exists(path):
            return default
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return default

    def _daemon_pids(self) -> List[int]:
        try:
            out = subprocess.check_output(
                ["pgrep", "-f", self.daemon_pattern],
                universal_newlines=True,
            )
            return [int(x) for x in out.split() if x.strip().isdigit()]
        except subprocess.CalledProcessError:
            return []

    def _ingest_runner_pids(self) -> List[int]:
        """PIDs for the external checkpoint-aware batch loop, read only."""
        try:
            out = subprocess.check_output(
                ["pgrep", "-f", self.ingest_runner_pattern],
                universal_newlines=True,
            )
            return [int(x) for x in out.split() if x.strip().isdigit()]
        except subprocess.CalledProcessError:
            return []

    def _active_parser_processes(self) -> Dict[str, List[int]]:
        """Currently running checkpoint-aware SFC parser processes by flow."""
        processes: Dict[str, List[int]] = {
            "process": [], "material": [], "order": [], "fa": [],
        }
        script_to_flow = {
            "sfcProcessParser.py": "process",
            "sfcMaterialParser.py": "material",
            "sfcOrderParser.py": "order",
            "sfcFAParser.py": "fa",
        }
        try:
            out = subprocess.check_output(
                ["pgrep", "-af", "sfc(Process|Material|Order|FA)Parser.py"],
                universal_newlines=True,
                stderr=subprocess.DEVNULL,
            )
        except subprocess.CalledProcessError:
            return processes
        for line in out.splitlines():
            parts = line.strip().split(maxsplit=1)
            if len(parts) != 2 or not parts[0].isdigit():
                continue
            command = parts[1]
            executable = os.path.basename(command.split()[0]).lower()
            if not executable.startswith("python"):
                continue
            for script, flow_type in script_to_flow.items():
                if script in command:
                    processes[flow_type].append(int(parts[0]))
                    break
        return processes

    def _db_overview(self) -> Dict[str, Any]:
        overview: Dict[str, Any] = {"available": False}
        try:
            conn = _ops_db_conn(self.database)
            cur = conn.cursor()
            cur.execute(
                """
                SELECT COALESCE(flowType,'unknown') AS flowType,
                       SUM(status='complete') AS completeCount,
                       SUM(status='pending') AS pendingCount,
                       SUM(status='processing') AS processingCount
                FROM package_Loginfo GROUP BY flowType
                """
            )
            overview["byFlowType"] = cur.fetchall()
            cur.execute(
                """
                SELECT fileName, flowType, currentStage, currentStageStatus,
                       TIMESTAMPDIFF(SECOND, currentStageAt, NOW()) AS runningSeconds
                FROM package_Loginfo WHERE currentStageStatus='running'
                ORDER BY currentStageAt DESC LIMIT 20
                """
            )
            overview["runningTasks"] = cur.fetchall()
            cur.execute(
                """
                WITH ranked AS (
                  SELECT flowType, phaseName, durationMs, rowsCount,
                    ROW_NUMBER() OVER (
                      PARTITION BY flowType, phaseName ORDER BY durationMs
                    ) AS rn,
                    COUNT(*) OVER (
                      PARTITION BY flowType, phaseName
                    ) AS cnt
                  FROM package_LoginfoStageMetrics
                  WHERE recordedAt >= NOW() - INTERVAL 30 MINUTE
                    AND durationMs IS NOT NULL
                    AND phaseStatus = 'success'
                )
                SELECT flowType, phaseName, COUNT(*) AS sampleCount,
                       ROUND(AVG(durationMs), 1) AS avgMs,
                       MAX(durationMs) AS maxMs,
                       MAX(
                         CASE WHEN rn = CEIL(cnt * 0.95)
                              THEN durationMs END
                       ) AS p95Ms,
                       COALESCE(SUM(rowsCount), 0) AS rowsCount,
                       ROUND(
                         COALESCE(SUM(rowsCount), 0) * 1000
                         / NULLIF(SUM(durationMs), 0), 2
                       ) AS rowsPerSec,
                       ROUND(
                         COUNT(*) * 60000
                         / NULLIF(SUM(durationMs), 0), 2
                       ) AS filesPerMin,
                       'package_LoginfoStageMetrics' AS source
                FROM ranked
                GROUP BY flowType, phaseName
                ORDER BY flowType, avgMs DESC
                """
            )
            phase_stats = cur.fetchall()
            cur.execute(
                """
                WITH ranked AS (
                  SELECT COALESCE(flowType, 'unknown') AS flowType,
                         rowsRead, validRows,
                         TIMESTAMPDIFF(
                           MICROSECOND, startedAt, finishedAt
                         ) / 1000 AS durationMs,
                         ROW_NUMBER() OVER (
                           PARTITION BY COALESCE(flowType, 'unknown')
                           ORDER BY TIMESTAMPDIFF(
                             MICROSECOND, startedAt, finishedAt
                           )
                         ) AS rn,
                         COUNT(*) OVER (
                           PARTITION BY COALESCE(flowType, 'unknown')
                         ) AS cnt
                  FROM sfcEtlFileCheckpoint
                  WHERE status = 'complete'
                    AND startedAt IS NOT NULL
                    AND finishedAt >= NOW() - INTERVAL 30 MINUTE
                )
                SELECT flowType, 'end_to_end_ingest' AS phaseName,
                       COUNT(*) AS sampleCount,
                       ROUND(AVG(durationMs), 1) AS avgMs,
                       ROUND(MAX(durationMs), 1) AS maxMs,
                       ROUND(MAX(
                         CASE WHEN rn = CEIL(cnt * 0.95)
                              THEN durationMs END
                       ), 1) AS p95Ms,
                       COALESCE(SUM(rowsRead), 0) AS rowsCount,
                       COALESCE(SUM(validRows), 0) AS validRows,
                       ROUND(
                         COALESCE(SUM(validRows), 0) * 1000
                         / NULLIF(SUM(durationMs), 0), 2
                       ) AS rowsPerSec,
                       ROUND(
                         COUNT(*) * 60000
                         / NULLIF(SUM(durationMs), 0), 2
                       ) AS filesPerMin,
                       'rebuildSFCParser checkpoint' AS source
                FROM ranked
                GROUP BY flowType
                ORDER BY flowType
                """
            )
            checkpoint_stats = cur.fetchall()
            overview["phaseStats"] = checkpoint_stats + phase_stats
            overview["phaseSource"] = (
                "rebuildSFCParser · sfcEtlFileCheckpoint"
                + (
                    " + package_LoginfoStageMetrics"
                    if phase_stats else ""
                )
            )
            # Today summary by landing time (downloadDateTime), from 00:00.
            cur.execute(
                """
                SELECT COALESCE(flowType,'unknown') AS flowType,
                       SUM(status='complete') AS completeCount,
                       SUM(status='pending') AS pendingCount,
                       SUM(status='processing') AS processingCount,
                       SUM(currentStageStatus='failed') AS failedStageCount
                FROM package_Loginfo
                WHERE downloadDateTime >= CURDATE()
                  AND downloadDateTime < CURDATE() + INTERVAL 1 DAY
                GROUP BY COALESCE(flowType,'unknown')
                ORDER BY flowType
                """
            )
            overview["todayByFlowType"] = cur.fetchall()
            cur.execute(
                """
                SELECT COUNT(DISTINCT fileName) AS todayFiles
                FROM package_Loginfo
                WHERE downloadDateTime >= CURDATE()
                  AND downloadDateTime < CURDATE() + INTERVAL 1 DAY
                """
            )
            overview["todayFiles"] = int((cur.fetchone() or {}).get("todayFiles") or 0)
            cur.execute(
                """
                SELECT COALESCE(m.flowType,'unknown') AS flowType,
                       COALESCE(SUM(m.rowsCount),0) AS rowsCount
                FROM package_LoginfoStageMetrics m
                JOIN package_Loginfo l ON l.fileName = m.fileName
                WHERE l.downloadDateTime >= CURDATE()
                  AND l.downloadDateTime < CURDATE() + INTERVAL 1 DAY
                  AND m.phaseStatus='success'
                  AND m.phaseName='stream'
                GROUP BY COALESCE(m.flowType,'unknown')
                ORDER BY flowType
                """
            )
            rows_by_flow = cur.fetchall()
            overview["todayRowsByFlow"] = rows_by_flow
            overview["todayRows"] = int(sum(int(r.get("rowsCount") or 0) for r in rows_by_flow))
            cur.execute(
                """
                SELECT COALESCE(SUM(m.mergedRows),0) AS dedupRows
                FROM package_LoginfoStageMetrics m
                JOIN package_Loginfo l ON l.fileName = m.fileName
                WHERE l.downloadDateTime >= CURDATE()
                  AND l.downloadDateTime < CURDATE() + INTERVAL 1 DAY
                  AND m.phaseStatus='success'
                  AND m.phaseName='stream'
                """
            )
            overview["todayDedupRows"] = int((cur.fetchone() or {}).get("dedupRows") or 0)
            cur.execute(
                """
                SELECT COUNT(DISTINCT SUBSTRING_INDEX(fileName, '_', 1)) AS activeFactoryCount
                FROM package_Loginfo
                WHERE downloadDateTime >= CURDATE()
                  AND downloadDateTime < CURDATE() + INTERVAL 1 DAY
                """
            )
            overview["activeFactoryCount"] = int(
                (cur.fetchone() or {}).get("activeFactoryCount") or 0
            )
            # Last 30 days processed files trend (daily, by flow type).
            cur.execute(
                """
                SELECT DATE_FORMAT(downloadDateTime, '%Y-%m-%d') AS statDate,
                       COALESCE(flowType,'unknown') AS flowType,
                       COUNT(*) AS processedFiles
                FROM package_Loginfo
                WHERE downloadDateTime >= CURDATE() - INTERVAL 29 DAY
                  AND downloadDateTime < CURDATE() + INTERVAL 1 DAY
                  AND status = 'complete'
                GROUP BY DATE_FORMAT(downloadDateTime, '%Y-%m-%d'),
                         COALESCE(flowType,'unknown')
                ORDER BY statDate ASC, flowType ASC
                """
            )
            overview["dailyProcessedByFlow30d"] = cur.fetchall()
            cur.close()
            conn.close()
            overview["available"] = True
        except Exception as exc:
            overview["error"] = str(exc)
        return overview

    def _checkpoint_overview(self) -> Dict[str, Any]:
        """Current ETL checkpoint state plus persisted 30-minute write buckets."""
        overview: Dict[str, Any] = {
            "available": False, "runtimeSeconds": 0,
            "byStatus": [], "running": [], "recentWrites": [],
            "writeIntervals": [], "dailyProcessedByFlow30d": [],
            "todayCompletedByFlow": [], "dailyFactoryStatus30d": [],
            "todayProcessingSummary": {}, "ingestionEfficiency": [],
            "ingestionEfficiencySource": (
                "rebuildSFCParser · sfcEtlFileCheckpoint"
            ),
            "ingestionTotals": {},
            "taskProgress": {}, "badRows": {
                "source": "sfcEtlFileCheckpoint",
                "dir": "TeslaDatabase.sfcEtlFileCheckpoint",
                "available": False,
                "badRowFiles": 0, "retryFiles": 0,
                "badRowRows": 0, "retryRowRows": 0, "totalRows": 0,
                "recentFiles": [], "error": None,
            },
        }
        try:
            conn = _ops_db_conn(self.database)
            cur = conn.cursor()
            cur.execute(
                """
                SELECT flowType, status, COUNT(*) AS files,
                       COALESCE(SUM(rowsRead), 0) AS rowsRead,
                       COALESCE(SUM(validRows), 0) AS validRows,
                       COALESCE(SUM(invalidRows), 0) AS invalidRows,
                       COALESCE(SUM(mergedRows), 0) AS mergedRows,
                       MAX(updatedAt) AS latestUpdate
                FROM sfcEtlFileCheckpoint
                WHERE (%s = 0 OR fileMtimeNs >= %s)
                GROUP BY flowType, status
                ORDER BY flowType, status
                """,
                (self.session_min_mtime_ns, self.session_min_mtime_ns),
            )
            overview["byStatus"] = format_db_rows(cur.fetchall())
            cur.execute(
                """
                SELECT TIMESTAMPDIFF(
                           SECOND, MIN(startedAt), NOW()
                       ) AS runtimeSeconds
                FROM sfcEtlFileCheckpoint
                WHERE startedAt IS NOT NULL
                  AND (%s = 0 OR fileMtimeNs >= %s)
                """,
                (self.session_min_mtime_ns, self.session_min_mtime_ns),
            )
            overview["runtimeSeconds"] = int(
                (cur.fetchone() or {}).get("runtimeSeconds") or 0
            )
            cur.execute(
                """
                WITH ranked AS (
                  SELECT COALESCE(flowType, 'unknown') AS flowType,
                         rowsRead, validRows,
                         TIMESTAMPDIFF(
                           MICROSECOND, startedAt, finishedAt
                         ) / 1000 AS durationMs,
                         ROW_NUMBER() OVER (
                           PARTITION BY COALESCE(flowType, 'unknown')
                           ORDER BY TIMESTAMPDIFF(
                             MICROSECOND, startedAt, finishedAt
                           )
                         ) AS rn,
                         COUNT(*) OVER (
                           PARTITION BY COALESCE(flowType, 'unknown')
                         ) AS cnt
                  FROM sfcEtlFileCheckpoint
                  WHERE status = 'complete'
                    AND startedAt IS NOT NULL
                    AND finishedAt >= NOW() - INTERVAL 30 MINUTE
                )
                SELECT flowType, 'end_to_end_ingest' AS phaseName,
                       COUNT(*) AS sampleCount,
                       ROUND(AVG(durationMs), 1) AS avgMs,
                       ROUND(MAX(durationMs), 1) AS maxMs,
                       ROUND(MAX(
                         CASE WHEN rn = CEIL(cnt * 0.95)
                              THEN durationMs END
                       ), 1) AS p95Ms,
                       COALESCE(SUM(rowsRead), 0) AS rowsCount,
                       COALESCE(SUM(validRows), 0) AS validRows,
                       ROUND(
                         COALESCE(SUM(validRows), 0) * 1000
                         / NULLIF(SUM(durationMs), 0), 2
                       ) AS rowsPerSec,
                       ROUND(
                         COUNT(*) * 60000
                         / NULLIF(SUM(durationMs), 0), 2
                       ) AS filesPerMin,
                       'rebuildSFCParser checkpoint' AS source
                FROM ranked
                GROUP BY flowType
                ORDER BY flowType
                """
            )
            overview["ingestionEfficiency"] = cur.fetchall()
            cur.execute(
                """
                SELECT fileName, filePath, fileMtimeNs, flowType, status, attemptCount,
                       startedAt, finishedAt, updatedAt,
                       TIMESTAMPDIFF(SECOND, startedAt, NOW()) AS runningSeconds,
                       rowsRead, validRows, invalidRows, dedupRemoved,
                       mergedRows, lastError
                FROM sfcEtlFileCheckpoint
                WHERE status IN ('running', 'failed')
                  AND (%s = 0 OR fileMtimeNs >= %s)
                ORDER BY updatedAt DESC
                LIMIT 100
                """,
                (self.session_min_mtime_ns, self.session_min_mtime_ns),
            )
            overview["running"] = format_db_rows(cur.fetchall())
            cur.execute(
                """
                SELECT fileName, filePath, fileMtimeNs, flowType, status, attemptCount,
                       startedAt, finishedAt, updatedAt,
                       rowsRead, validRows, invalidRows, mergedRows, lastError
                FROM sfcEtlFileCheckpoint
                WHERE (%s = 0 OR fileMtimeNs >= %s)
                ORDER BY updatedAt DESC
                LIMIT 100
                """,
                (self.session_min_mtime_ns, self.session_min_mtime_ns),
            )
            overview["recentWrites"] = format_db_rows(cur.fetchall())
            cur.execute(
                """
                SELECT fileName, filePath, fileMtimeNs, flowType, status,
                       attemptCount, startedAt, finishedAt, updatedAt,
                       rowsRead, validRows, invalidRows, dedupRemoved,
                       mergedRows, lastError
                FROM sfcEtlFileCheckpoint
                WHERE (%s = 0 OR fileMtimeNs >= %s)
                ORDER BY updatedAt DESC
                LIMIT 10000
                """,
                (self.session_min_mtime_ns, self.session_min_mtime_ns),
            )
            task_files = cur.fetchall()
            overview["taskProgress"] = _checkpoint_task_progress(task_files)
            cur.execute(
                """
                SELECT filePath, fileMtimeNs, flowType, status, updatedAt,
                       rowsRead, validRows, mergedRows
                FROM sfcEtlFileCheckpoint
                WHERE fileMtimeNs >= UNIX_TIMESTAMP(
                          CURDATE() - INTERVAL 45 DAY
                      ) * 1000000000
                  AND fileMtimeNs < UNIX_TIMESTAMP(
                          CURDATE() + INTERVAL 1 DAY
                      ) * 1000000000
                  AND fileSize > 0
                  AND LOWER(filePath) LIKE '%.csv'
                ORDER BY fileMtimeNs DESC
                """
            )
            overview["dailyFactoryStatus30d"] = (
                _checkpoint_daily_factory_stats(cur.fetchall())
            )
            cur.execute(
                """
                SELECT COUNT(*) AS badRowFiles,
                       COALESCE(SUM(invalidRows), 0) AS badRowRows,
                       MAX(updatedAt) AS latestBadRowAt
                FROM sfcEtlFileCheckpoint
                WHERE invalidRows > 0
                  AND (%s = 0 OR fileMtimeNs >= %s)
                """,
                (self.session_min_mtime_ns, self.session_min_mtime_ns),
            )
            bad_row_summary = cur.fetchone() or {}
            cur.execute(
                """
                SELECT fileName, filePath, invalidRows AS invalidRowCount,
                       updatedAt AS modifiedAt, lastError
                FROM sfcEtlFileCheckpoint
                WHERE invalidRows > 0
                  AND (%s = 0 OR fileMtimeNs >= %s)
                ORDER BY updatedAt DESC
                LIMIT 20
                """,
                (self.session_min_mtime_ns, self.session_min_mtime_ns),
            )
            recent_bad_rows = cur.fetchall()
            for item in recent_bad_rows:
                item["kind"] = "checkpoint_invalid"
                item["rows"] = int(item.pop("invalidRowCount", 0) or 0)
                item["sizeBytes"] = 0
                item["modifiedAt"] = format_db_time(item.get("modifiedAt"))
                item["sourceFile"] = item.get("filePath") or ""
                item["rootCause"] = (
                    item.pop("lastError", None)
                    or "sfcEtlFileCheckpoint invalidRows"
                )
            bad_row_count = int(bad_row_summary.get("badRowRows") or 0)
            overview["badRows"] = {
                "source": "sfcEtlFileCheckpoint",
                "dir": "TeslaDatabase.sfcEtlFileCheckpoint",
                "available": True,
                "badRowFiles": int(bad_row_summary.get("badRowFiles") or 0),
                "retryFiles": 0,
                "badRowRows": bad_row_count,
                "retryRowRows": 0,
                "totalRows": bad_row_count,
                "latestBadRowAt": format_db_time(
                    bad_row_summary.get("latestBadRowAt"),
                ),
                "latestRetryAt": None,
                "recentFiles": recent_bad_rows,
                "error": None,
            }
            cur.execute(
                """
                SELECT COALESCE(flowType,'unknown') AS flowType,
                       COUNT(*) AS processedFiles
                FROM sfcEtlFileCheckpoint
                WHERE status = 'complete'
                  AND fileMtimeNs >= UNIX_TIMESTAMP(CURDATE()) * 1000000000
                  AND fileMtimeNs < UNIX_TIMESTAMP(
                      CURDATE() + INTERVAL 1 DAY
                  ) * 1000000000
                  AND (%s = 0 OR fileMtimeNs >= %s)
                GROUP BY COALESCE(flowType,'unknown')
                ORDER BY flowType
                """,
                (self.session_min_mtime_ns, self.session_min_mtime_ns),
            )
            overview["todayCompletedByFlow"] = cur.fetchall()
            cur.execute(
                """
                SELECT COUNT(*) AS completedFiles,
                       COALESCE(SUM(rowsRead), 0) AS rowsRead,
                       COALESCE(SUM(validRows), 0) AS validRows,
                       COALESCE(SUM(dedupRemoved), 0) AS dedupRemoved,
                       COALESCE(SUM(mergedRows), 0) AS mergedRows
                FROM sfcEtlFileCheckpoint
                WHERE status = 'complete'
                  AND finishedAt >= CURDATE()
                  AND finishedAt < CURDATE() + INTERVAL 1 DAY
                """
            )
            overview["todayProcessingSummary"] = cur.fetchone() or {}
            cur.execute(
                """
                SELECT MIN(startedAt) AS historyStartedAt,
                       COALESCE(SUM(
                           CASE WHEN status = 'complete'
                                THEN fileSize ELSE 0 END
                       ), 0) AS historicalIngestedBytes,
                       COALESCE(SUM(
                           CASE WHEN status = 'complete'
                                  AND finishedAt >= CURDATE()
                                  AND finishedAt < CURDATE() + INTERVAL 1 DAY
                                THEN fileSize ELSE 0 END
                       ), 0) AS todayRealtimeIngestedBytes
                FROM sfcEtlFileCheckpoint
                """
            )
            ingestion_totals = cur.fetchone() or {}
            ingestion_totals["historyStartedAt"] = format_db_time(
                ingestion_totals.get("historyStartedAt")
            )
            overview["ingestionTotals"] = ingestion_totals
            cur.execute(
                """
                SELECT
                    COUNT(*) AS trackedFiles,
                    COALESCE(SUM(GREATEST(attemptCount - 1, 0)), 0) AS resumeAttempts,
                    COALESCE(SUM(attemptCount > 1), 0) AS resumedFiles,
                    COALESCE(SUM(
                        status = 'running'
                        AND updatedAt < NOW() - INTERVAL %s SECOND
                    ), 0) AS staleRunningFiles,
                    MAX(CASE WHEN attemptCount > 1 THEN updatedAt END) AS latestResumeAt
                FROM sfcEtlFileCheckpoint
                WHERE (%s = 0 OR fileMtimeNs >= %s)
                """,
                (
                    self.stale_running_sec,
                    self.session_min_mtime_ns,
                    self.session_min_mtime_ns,
                ),
            )
            recovery = cur.fetchone() or {}
            recovery["latestResumeAt"] = format_db_time(
                recovery.get("latestResumeAt"),
            )
            parser_processes = self._active_parser_processes()
            parser_pids = [
                pid for pids in parser_processes.values() for pid in pids
            ]
            recovery["runnerPids"] = sorted(set(
                self._ingest_runner_pids() + parser_pids
            ))
            recovery["runnerFlows"] = [
                flow_type
                for flow_type, pids in parser_processes.items()
                if pids
            ]
            recovery["runnerActive"] = bool(recovery["runnerPids"])
            recovery["staleThresholdSec"] = self.stale_running_sec
            overview["recovery"] = recovery
            cur.execute(
                """
                SELECT
                    FROM_UNIXTIME(
                        FLOOR(UNIX_TIMESTAMP(finishedAt) / 1800) * 1800
                    ) AS bucketStart,
                    flowType,
                    COUNT(*) AS files,
                    COALESCE(SUM(rowsRead), 0) AS rowsRead,
                    COALESCE(SUM(validRows), 0) AS validRows,
                    COALESCE(SUM(mergedRows), 0) AS mergedRows
                FROM sfcEtlFileCheckpoint
                WHERE status = 'complete'
                  AND finishedAt >= NOW() - INTERVAL 48 HOUR
                  AND (%s = 0 OR fileMtimeNs >= %s)
                GROUP BY bucketStart, flowType
                ORDER BY bucketStart, flowType
                """,
                (self.session_min_mtime_ns, self.session_min_mtime_ns),
            )
            overview["writeIntervals"] = format_db_rows(cur.fetchall())
            cur.close()
            conn.close()
            overview["available"] = True
        except Exception as exc:
            overview["error"] = str(exc)
        return overview

    def _runtime_performance(self) -> Dict[str, Any]:
        """Database contention, connection pressure and 30-minute phase trends."""
        result: Dict[str, Any] = {
            "available": False, "dbStatus": {}, "activeTransactions": 0,
            "lockWaits": 0, "phaseIntervals": [],
        }
        checkpoint_phase_sql = """
            SELECT
                FROM_UNIXTIME(
                    FLOOR(UNIX_TIMESTAMP(finishedAt) / 1800) * 1800
                ) AS bucketStart,
                CONCAT(
                    COALESCE(flowType, 'unknown'), '_end_to_end'
                ) AS phaseName,
                COUNT(*) AS samples,
                ROUND(AVG(
                    TIMESTAMPDIFF(
                        MICROSECOND, startedAt, finishedAt
                    ) / 1000
                ), 1) AS avgMs,
                MAX(
                    TIMESTAMPDIFF(
                        MICROSECOND, startedAt, finishedAt
                    ) / 1000
                ) AS maxMs,
                COALESCE(SUM(rowsRead), 0) AS rowsCount,
                COALESCE(SUM(mergedRows), 0) AS mergedRows
            FROM sfcEtlFileCheckpoint
            WHERE status = 'complete'
              AND startedAt IS NOT NULL
              AND finishedAt >= NOW() - INTERVAL 48 HOUR
            GROUP BY bucketStart, CONCAT(
                COALESCE(flowType, 'unknown'), '_end_to_end'
            )
            ORDER BY bucketStart, phaseName
        """
        try:
            conn = _ops_db_conn(self.database)
            cur = conn.cursor()
            cur.execute(
                """
                SHOW GLOBAL STATUS WHERE Variable_name IN (
                    'Threads_connected', 'Threads_running',
                    'Innodb_row_lock_waits', 'Innodb_row_lock_time',
                    'Innodb_buffer_pool_reads'
                )
                """
            )
            result["dbStatus"] = {
                row["Variable_name"]: int(row["Value"] or 0)
                for row in cur.fetchall()
            }
            try:
                cur.execute("SELECT COUNT(*) AS n FROM information_schema.innodb_trx")
                result["activeTransactions"] = int((cur.fetchone() or {}).get("n") or 0)
            except Exception:
                pass
            try:
                cur.execute(
                    """
                    SELECT COUNT(*) AS n
                    FROM information_schema.innodb_trx
                    WHERE trx_wait_started IS NOT NULL
                    """
                )
                result["lockWaits"] = int((cur.fetchone() or {}).get("n") or 0)
            except Exception:
                pass
            try:
                cur.execute(
                    """
                    SELECT
                        FROM_UNIXTIME(
                            FLOOR(UNIX_TIMESTAMP(recordedAt) / 1800) * 1800
                        ) AS bucketStart,
                        phaseName,
                        COUNT(*) AS samples,
                        ROUND(AVG(durationMs), 1) AS avgMs,
                        MAX(durationMs) AS maxMs,
                        COALESCE(SUM(rowsCount), 0) AS rowsCount,
                        COALESCE(SUM(mergedRows), 0) AS mergedRows
                    FROM package_LoginfoStageMetrics
                    WHERE recordedAt >= NOW() - INTERVAL 48 HOUR
                      AND phaseStatus = 'success'
                      AND durationMs IS NOT NULL
                    GROUP BY bucketStart, phaseName
                    ORDER BY bucketStart, phaseName
                    """
                )
                phase_intervals = cur.fetchall()
                if phase_intervals:
                    result["phaseIntervals"] = phase_intervals
                    result["phaseSource"] = "package_LoginfoStageMetrics"
                else:
                    cur.execute(checkpoint_phase_sql)
                    result["phaseIntervals"] = cur.fetchall()
                    result["phaseSource"] = (
                        "sfcEtlFileCheckpoint end-to-end"
                    )
            except Exception as exc:
                # The deployed database does not yet have the optional phase
                # metrics table.  Keep the dashboard useful with the complete
                # checkpoint duration, without mutating ETL schemas here.
                result["stageMetricsError"] = str(exc)
                cur.execute(checkpoint_phase_sql)
                result["phaseIntervals"] = cur.fetchall()
                result["phaseSource"] = "sfcEtlFileCheckpoint end-to-end"
            cur.close()
            conn.close()
            result["available"] = True
        except Exception as exc:
            result["error"] = str(exc)
        return result

    def _runtime_config(self) -> Dict[str, Any]:
        return {
            "monitorIntervalSec": self.interval,
            "landingScanIntervalSec": self.landing_scan_interval,
            "efficiencyRefreshIntervalSec": self.efficiency_refresh_interval,
            "database": self.database,
            "hdzipRoot": self.hdzip_root,
            "badRowsDir": self.bad_rows_dir,
            "resumeOnStart": self.resume_on_start,
            "resumeLimit": self.resume_limit,
            "alertQueueThreshold": self.alert_threshold,
            "monitorSessionSince": self.session_since or None,
            "keepaliveEnabled": self.keepalive_enabled,
        }

    def _sync_efficiency(self) -> Dict[str, Any]:
        if (
            self._efficiency_cache
            and time.time() - self._efficiency_cache_at
            < self.efficiency_refresh_interval
        ):
            return self._efficiency_cache
        if os.path.exists(self.sync_efficiency):
            try:
                subprocess.run(
                    [sys.executable, self.sync_efficiency],
                    check=False,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            except Exception:
                pass
        self._efficiency_cache = self._load_json(self.efficiency_json, {})
        self._efficiency_cache_at = time.time()
        return self._efficiency_cache

    def _refresh_daily_production(self, *, persist: bool = False) -> Dict[str, Any]:
        summary = compute_daily_sfc_production_summary(
            count_rows=self.daily_production_count_rows,
            hdzip_root=self.hdzip_root,
            database=self.database,
        )
        with open(self.daily_production_json, "w", encoding="utf-8") as handle:
            json.dump(summary, handle, ensure_ascii=False, indent=2, default=str)
        if persist and self.daily_production_persist:
            persist_daily_production_summary(summary, database=self.database)
        return summary

    def _scan_today_landing_files(self) -> Dict[str, Any]:
        """
        Realtime landing-file counter from /mnt/HDZipPackage style tree:
        <factory>_SFC/YYYY/MM/DD/*.csv
        """
        now = datetime.datetime.now()
        day_suffix = f"/{now.year:04d}/{now.month:02d}/{now.day:02d}"
        by_flow = {k: 0 for k in FLOW_ORDER}
        by_flow_rows = {k: 0 for k in FLOW_ORDER}
        by_factory: Dict[str, Dict[str, Any]] = {}
        total = 0
        total_rows = 0

        def _count_csv_rows(csv_path: str) -> int:
            # SFC CSV convention: first 2 lines are preamble/header.
            line_count = 0
            with open(csv_path, "rb") as fp:
                for chunk in iter(lambda: fp.read(1024 * 1024), b""):
                    line_count += chunk.count(b"\n")
            return max(0, line_count - 2)

        try:
            for name in os.listdir(self.hdzip_root):
                base = os.path.join(self.hdzip_root, name)
                if not (
                    os.path.isdir(base)
                    and (name.upper().endswith("_SFC") or name.lower().endswith("_sfc"))
                ):
                    continue
                day_dir = base + day_suffix
                if not os.path.isdir(day_dir):
                    continue
                try:
                    files = os.listdir(day_dir)
                except Exception:
                    continue
                factory = name[:-4]
                factory_stats = by_factory.setdefault(
                    factory, {"files": 0, "rows": 0, "latestLandedAt": None},
                )
                for fn in files:
                    if not fn.lower().endswith(".csv"):
                        continue
                    total += 1
                    factory_stats["files"] += 1
                    fp = os.path.join(day_dir, fn)
                    try:
                        mtime = os.path.getmtime(fp)
                        previous = factory_stats.get("_latestMtime", 0)
                        if mtime > previous:
                            factory_stats["_latestMtime"] = mtime
                            factory_stats["latestLandedAt"] = (
                                datetime.datetime.fromtimestamp(
                                    mtime, BEIJING_TZ,
                                ).isoformat(timespec="seconds")
                            )
                    except OSError:
                        pass
                    rows = 0
                    try:
                        rows = _count_csv_rows(fp)
                    except Exception:
                        rows = 0
                    total_rows += rows
                    factory_stats["rows"] += rows
                    low = fn.lower()
                    if "_process_" in low:
                        by_flow["process"] += 1
                        by_flow_rows["process"] += rows
                    elif "_material_" in low:
                        by_flow["material"] += 1
                        by_flow_rows["material"] += rows
                    elif "_order_" in low:
                        by_flow["order"] += 1
                        by_flow_rows["order"] += rows
                    elif "_fa_" in low:
                        by_flow["fa"] += 1
                        by_flow_rows["fa"] += rows
        except Exception as exc:
            return {
                "error": str(exc),
                "totalFiles": 0,
                "totalRows": 0,
                "byFlow": by_flow,
                "byFlowRows": by_flow_rows,
                "byFactory": by_factory,
            }
        for stats in by_factory.values():
            stats.pop("_latestMtime", None)
        return {
            "date": now.date().isoformat(),
            "totalFiles": total,
            "totalRows": total_rows,
            "byFlow": by_flow,
            "byFlowRows": by_flow_rows,
            "byFactory": by_factory,
        }

    def _landing_today_snapshot(self) -> Dict[str, Any]:
        """Refresh expensive source-file inventory without delaying live DB status."""
        now = datetime.datetime.now()
        cache_is_current_day = (
            self._landing_today_cache.get("date") == now.date().isoformat()
        )
        cache_is_fresh = (
            time.time() - self._landing_today_cache_at
            < self.landing_scan_interval
        )
        if cache_is_current_day and cache_is_fresh:
            return self._landing_today_cache
        self._landing_today_cache = self._scan_today_landing_files()
        self._landing_today_cache_at = time.time()
        return self._landing_today_cache

    def collect_snapshot(self) -> Dict[str, Any]:
        state_raw = self._load_json(self.state_path, {})
        completed = state_raw.get("completed", {})
        daily_production = self._load_json(self.daily_production_json, {})
        now = datetime.datetime.now()
        need_refresh = (
            not daily_production
            or daily_production.get("statDate") != now.date().isoformat()
            or daily_production.get("error")
        )
        if not need_refresh:
            try:
                computed = datetime.datetime.fromisoformat(
                    daily_production.get("computedAt", "")
                )
                if (now - computed).total_seconds() > 3600:
                    need_refresh = True
            except ValueError:
                need_refresh = True
        at_report_slot = (
            now.hour in self.daily_report_hours
            and now.minute < self.daily_report_window_min
        )
        if need_refresh or at_report_slot:
            try:
                daily_production = compute_daily_sfc_production_summary(
                    count_rows=self.daily_production_count_rows and at_report_slot,
                    hdzip_root=self.hdzip_root,
                    database=self.database,
                )
                with open(self.daily_production_json, "w", encoding="utf-8") as handle:
                    json.dump(daily_production, handle, ensure_ascii=False, indent=2, default=str)
            except Exception as exc:
                daily_production = {"error": str(exc)}
        checkpoint = self._checkpoint_overview()
        parser_processes = self._active_parser_processes()
        parser_pids = [
            pid for pids in parser_processes.values() for pid in pids
        ]
        daemon_pids = self._daemon_pids()
        active_service_pids = sorted(set(daemon_pids + parser_pids))
        mysql_cfg = resolveMysqlConfig()
        return {
            "timestamp": beijing_now().isoformat(timespec="seconds"),
            "database": self.database,
            "databaseHost": mysql_cfg.get("ip"),
            "databasePort": int(mysql_cfg.get("port", 3306)),
            "configSource": "/home/tesla_product/TeslaWeb/TeslaWeb:getLogSFCParserMysqlConfig",
            "root": self.root,
            "daemonRunning": bool(active_service_pids),
            "daemonPids": active_service_pids,
            "activeParserPids": parser_processes,
            "ingestMode": self._load_json(self.mode_json, {}),
            "stateCompleted": {k: completed.get(k, []) for k in FLOW_ORDER},
            "stateCounts": {k: len(completed.get(k, [])) for k in FLOW_ORDER},
            "queue": self._load_json(self.queue_json, {}),
            "stats": self._load_json(self.stats_json, {}),
            "efficiency": self._sync_efficiency(),
            "baseline": self._load_json(self.baseline_json, {}),
            "dbOverview": self._db_overview(),
            "checkpoint": checkpoint,
            "runtimePerformance": self._runtime_performance(),
            "runtimeConfig": self._runtime_config(),
            "landingToday": self._landing_today_snapshot(),
            "dailyProduction": daily_production,
            "runLogSizeBytes": os.path.getsize(self.run_log) if os.path.exists(self.run_log) else 0,
            "badRows": checkpoint.get("badRows") or {
                "source": "sfcEtlFileCheckpoint",
                "available": False,
                "totalRows": 0,
                "error": checkpoint.get("error") or "checkpoint 数据暂不可用",
            },
            "monitorWebUrl": (
                f"http://{self.monitor_host}:{self.monitor_port}/{self.monitor_page}"
            ),
            "monitorSiteDir": self.monitor_site_dir,
            "keepalive": (
                self.keepalive_supervisor.snapshot()
                if self.keepalive_supervisor else {
                    "enabled": False,
                    "supervisorTaskName": "sfcPerformanceMonitor",
                }
            ),
        }

    @staticmethod
    def queue_backlog_total(snap: Dict[str, Any]) -> Tuple[int, Dict[str, int]]:
        mode = snap.get("ingestMode") or {}
        depth = (snap.get("queue") or {}).get("queueDepth") or {}
        by_flow = {k: int(depth.get(k, 0) or 0) for k in FLOW_ORDER}
        mode_total = mode.get("queueTotal")
        if mode_total is not None:
            return int(mode_total), by_flow
        return sum(by_flow.values()), by_flow

    def _format_human(self, snap: Dict[str, Any]) -> str:
        total, depth = self.queue_backlog_total(snap)
        lines = [
            "=" * 72,
            "SFC Realtime Monitor  db=%s  root=%s" % (snap["database"], snap["root"]),
            "at=%s  daemon=%s  pids=%s" % (
                snap["timestamp"], snap["daemonRunning"], snap["daemonPids"]),
            "mode=%s  queueTotal=%s  depth=%s" % (
                (snap.get("ingestMode") or {}).get("mode", "-"),
                total,
                depth,
            ),
        ]
        st = (snap.get("stats") or {}).get("stats", {})
        for kind in FLOW_ORDER:
            done = len((snap.get("stateCompleted") or {}).get(kind, []))
            s = st.get(kind, {})
            lines.append(
                "%-9s completed=%-4d  session_ok=%-4d fail=%-3d  last=%s"
                % (kind, done, s.get("ok", 0), s.get("fail", 0), s.get("lastFile") or "-")
            )
        if (snap.get("dbOverview") or {}).get("runningTasks"):
            lines.append("-" * 72)
            for row in snap["dbOverview"]["runningTasks"][:5]:
                lines.append(
                    "  RUN [%s] %s %s %ss"
                    % (row.get("flowType"), row.get("fileName"),
                       row.get("currentStage"), row.get("runningSeconds"))
                )
        lines.append("")
        return "\n".join(lines)

    def _load_alert_state(self) -> Dict[str, Any]:
        return self._load_json(self.alert_state_path, {})

    def _save_alert_state(self, state: Dict[str, Any]):
        with open(self.alert_state_path, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=2)

    def _send_html_email(self, subject: str, html: str):
        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = self.alert_from
        msg["To"] = ", ".join(self.alert_to)
        msg.attach(MIMEText(html, "html", "utf-8"))
        with smtplib.SMTP(self.alert_mailhost, 25, timeout=30) as smtp:
            smtp.send_message(msg)

    def _build_daily_report_html(
        self,
        snap: Dict[str, Any],
        slot_hour: int,
        period_start: datetime.datetime,
        period_end: datetime.datetime,
        period_label: str,
    ) -> str:
        finishes = parse_run_log_finishes(self.run_log, period_start, period_end)
        perf = summarize_finishes(finishes)
        inventory = scan_hdzip_realtime_inventory(self.hdzip_root)
        daily_production = snap.get("dailyProduction") or {}
        if not daily_production or daily_production.get("error"):
            try:
                daily_production = self._refresh_daily_production(persist=False)
            except Exception as exc:
                daily_production = {"error": str(exc)}
        daily_production_html = (
            format_daily_production_html(daily_production)
            if daily_production and not daily_production.get("error")
            else "<p>Daily production summary unavailable</p>"
        )
        mode = snap.get("ingestMode") or {}
        st = (snap.get("stats") or {}).get("stats", {})
        state_counts = snap.get("stateCounts") or {}
        queue_total, depth = self.queue_backlog_total(snap)

        rows_html = ""
        for rec in finishes[-80:]:
            ok = "OK" if rec["success"] else "FAIL"
            rows_html += (
                "<tr><td>{ts}</td><td>{flow}</td><td>{file}</td>"
                "<td>{ok}</td><td>{dur}s</td><td>{chunks}</td></tr>"
            ).format(
                ts=rec["finishedAt"],
                flow=rec["flowType"],
                file=rec["file"],
                ok=ok,
                dur=rec["durationSec"],
                chunks=rec.get("chunks") or "-",
            )

        perf_rows = ""
        for ft in FLOW_ORDER:
            s = perf.get(ft, {})
            perf_rows += (
                "<tr><td>{ft}</td><td>{cnt}</td><td>{fail}</td>"
                "<td>{avg}s</td><td>{max}s</td><td>{tot}s</td></tr>"
            ).format(
                ft=ft,
                cnt=s.get("count", 0),
                fail=s.get("failCount", 0),
                avg=s.get("avgDurationSec", "-"),
                max=s.get("maxDurationSec", "-"),
                tot=s.get("totalDurationSec", "-"),
            )

        inv_rows = ""
        for fac in inventory.get("factories", []):
            rt = "Yes" if fac.get("realtimeDaemon") else "No"
            inv_rows += (
                "<tr><td>{name}</td><td>{rt}</td><td>{n2h}</td>"
                "<td>{latest}</td><td>{file}</td></tr>"
            ).format(
                name=fac.get("factory"),
                rt=rt,
                n2h=fac.get("csvFilesLast2h", 0),
                latest=fac.get("latestCsvAt"),
                file=fac.get("latestCsvFile"),
            )

        proc_lines = "<br/>".join(
            inventory.get("daemonProcesses") or ["(no realtime daemon processes)"]
        )
        progress_lines = []
        for ft in FLOW_ORDER:
            s = st.get(ft, {})
            progress_lines.append(
                "%s: today state completed=%s  session_ok=%s fail=%s last=%s"
                % (
                    ft,
                    state_counts.get(ft, 0),
                    s.get("ok", 0),
                    s.get("fail", 0),
                    s.get("lastFile") or "-",
                )
            )

        return """
        <html><body style="font-family:Arial,sans-serif;font-size:13px;">
        <h2>SFC Realtime Ops Daily Report — {label}</h2>
        <p><b>Report period:</b> {pstart} ~ {pend}<br/>
        <b>Generated at:</b> {now}<br/>
        <b>Host:</b> {host}<br/>
        <b>Database:</b> {db}<br/>
        <b>Data root:</b> {root}</p>

        <h3>I. Production Progress</h3>
        <p>Daemon: {daemon} (pids={pids})<br/>
        Mode: {mode}  queueTotal={qtotal}  depth={depth}<br/>
        todayPending={today}</p>
        <pre>{progress}</pre>

        <h3>II. Period File Processing Details ({nfin} total, showing latest 80)</h3>
        <table border="1" cellpadding="4" cellspacing="0">
        <tr><th>Completed At</th><th>Type</th><th>File</th><th>Status</th><th>Duration</th><th>chunks</th></tr>
        {rows}
        </table>

        <h3>III. Performance Summary</h3>
        <p>Period success {ok} fail {fail}</p>
        <table border="1" cellpadding="4" cellspacing="0">
        <tr><th>flow</th><th>Success</th><th>Failed</th><th>Avg Duration</th><th>Max Duration</th><th>Total Duration</th></tr>
        {perf}
        </table>

        <h3>IV. /mnt/HDZipPackage Realtime Tasks and Factory Activity</h3>
        <p><b>Running processes:</b><br/>{procs}</p>
        <p><b>Factories with realtime daemon:</b> {active}</p>
        <table border="1" cellpadding="4" cellspacing="0">
        <tr><th>Factory</th><th>realtime</th><th>CSV (2h)</th><th>Latest CSV Time</th><th>Latest File</th></tr>
        {inv}
        </table>

        {daily_production}
        </body></html>
        """.format(
            label=period_label,
            pstart=period_start.strftime("%Y-%m-%d %H:%M"),
            pend=period_end.strftime("%Y-%m-%d %H:%M"),
            now=snap.get("timestamp"),
            host=inventory.get("host") or "-",
            db=snap.get("database"),
            root=snap.get("root"),
            daemon=snap.get("daemonRunning"),
            pids=snap.get("daemonPids"),
            mode=mode.get("mode", "-"),
            qtotal=queue_total,
            depth=json.dumps(depth, ensure_ascii=False),
            today=mode.get("todayPending", "-"),
            progress="\n".join(progress_lines),
            nfin=len(finishes),
            rows=rows_html or "<tr><td colspan='6'>No completed records in this period</td></tr>",
            ok=perf.get("totalOk", 0),
            fail=perf.get("totalFail", 0),
            perf=perf_rows,
            procs=proc_lines,
            active=", ".join(inventory.get("activeRealtimeFactories") or ["(none)"]),
            inv=inv_rows or "<tr><td colspan='5'>No SFC factory directories</td></tr>",
            daily_production=daily_production_html,
        )

    def send_daily_report(self, slot_hour: int, snap: Optional[Dict[str, Any]] = None):
        snap = snap or self.collect_snapshot()
        period_start, period_end, period_label = daily_report_period(slot_hour)
        html = self._build_daily_report_html(
            snap, slot_hour, period_start, period_end, period_label
        )
        subject = (
            "[SFC Realtime Daily] %s production progress and performance — db=%s"
            % (period_label, snap.get("database"))
        )
        self._send_html_email(subject, html)
        logger.warning(
            "Daily report email sent slot=%s to %s period=%s..%s",
            slot_hour,
            self.alert_to,
            period_start,
            period_end,
        )
        state = self._load_alert_state()
        key = "%s:%02d" % (datetime.datetime.now().date().isoformat(), slot_hour)
        state["lastDailyReportKey"] = key
        state["lastDailyReportAt"] = datetime.datetime.now().isoformat(timespec="seconds")
        state["lastDailyReportSlot"] = slot_hour
        self._save_alert_state(state)

    def evaluate_daily_reports(self, snap: Dict[str, Any]):
        if not self.daily_report_enabled:
            return
        now = datetime.datetime.now()
        if now.minute >= self.daily_report_window_min:
            return
        for slot_hour in self.daily_report_hours:
            if now.hour != slot_hour:
                continue
            key = "%s:%02d" % (now.date().isoformat(), slot_hour)
            state = self._load_alert_state()
            if state.get("lastDailyReportKey") == key:
                continue
            try:
                if self.daily_production_persist and slot_hour == 8:
                    yesterday = datetime.datetime.now().date() - datetime.timedelta(days=1)
                    y_summary = compute_daily_sfc_production_summary(
                        yesterday,
                        count_rows=self.daily_production_count_rows,
                        hdzip_root=self.hdzip_root,
                        database=self.database,
                    )
                    persist_daily_production_summary(y_summary, database=self.database)
                self._refresh_daily_production(
                    persist=self.daily_production_persist and slot_hour in self.daily_report_hours
                )
                self.send_daily_report(slot_hour, snap)
            except Exception as exc:
                logger.error("Failed to send daily report slot=%s: %s", slot_hour, exc)

    def _should_send_backlog_alert(self, queue_total: int) -> bool:
        if queue_total <= self.alert_threshold:
            return False
        state = self._load_alert_state()
        last_sent = state.get("lastBacklogAlertAt")
        if not last_sent:
            return True
        try:
            last_dt = datetime.datetime.fromisoformat(last_sent)
        except ValueError:
            return True
        elapsed = (datetime.datetime.now() - last_dt).total_seconds()
        last_total = int(state.get("lastBacklogQueueTotal", 0))
        if elapsed >= self.alert_cooldown_sec:
            return True
        if queue_total >= last_total + 5:
            return True
        return False

    def _clear_backlog_alert_if_recovered(self, queue_total: int):
        if queue_total > self.alert_threshold:
            return
        state = self._load_alert_state()
        if state.get("backlogActive"):
            state["backlogActive"] = False
            state["recoveredAt"] = datetime.datetime.now().isoformat(timespec="seconds")
            self._save_alert_state(state)

    def _send_backlog_alert_email(self, snap: Dict[str, Any], queue_total: int, by_flow: Dict[str, int]):
        subject = (
            "[SFC Realtime] queue backlog alert: %s tasks (threshold>%s)"
            % (queue_total, self.alert_threshold)
        )
        mode = snap.get("ingestMode") or {}
        html = """
        <html><body>
        <h3>SFC Realtime Queue Backlog Alert</h3>
        <p><b>Time:</b> {ts}</p>
        <p><b>Database:</b> {db}</p>
        <p><b>Root:</b> {root}</p>
        <p><b>Queue total:</b> {total} (threshold &gt; {threshold})</p>
        <p><b>By flow:</b> {depth}</p>
        <p><b>Ingest mode:</b> {mode}  todayPending={today}</p>
        <p><b>Daemon running:</b> {daemon}  pids={pids}</p>
        </body></html>
        """.format(
            ts=snap.get("timestamp"),
            db=snap.get("database"),
            root=snap.get("root"),
            total=queue_total,
            threshold=self.alert_threshold,
            depth=json.dumps(by_flow, ensure_ascii=False),
            mode=mode.get("mode", "-"),
            today=mode.get("todayPending", "-"),
            daemon=snap.get("daemonRunning"),
            pids=snap.get("daemonPids"),
        )
        try:
            self._send_html_email(subject, html)
            logger.warning(
                "Backlog alert email sent to %s (queueTotal=%s)", self.alert_to, queue_total
            )
            self._save_alert_state({
                "lastBacklogAlertAt": datetime.datetime.now().isoformat(timespec="seconds"),
                "lastBacklogQueueTotal": queue_total,
                "backlogActive": True,
                "lastSnapshot": {
                    "mode": mode.get("mode"),
                    "queueDepth": by_flow,
                },
            })
        except Exception as exc:
            logger.error("Failed to send backlog alert email: %s", exc)

    def evaluate_alerts(self, snap: Dict[str, Any]):
        queue_total, by_flow = self.queue_backlog_total(snap)
        if queue_total > self.alert_threshold:
            if self._should_send_backlog_alert(queue_total):
                self._send_backlog_alert_email(snap, queue_total, by_flow)
        else:
            self._clear_backlog_alert_if_recovered(queue_total)
        self.evaluate_daily_reports(snap)

    def write_outputs(self, snap: Dict[str, Any]):
        # Do not expose a partially-written JSON document to the dashboard.
        output_tmp = f"{self.out_json}.{os.getpid()}.tmp"
        with open(output_tmp, "w", encoding="utf-8") as f:
            json.dump(snap, f, ensure_ascii=False, indent=2, default=str)
        os.replace(output_tmp, self.out_json)
        # Keep monitor HTTP site JSON in sync with the live snapshot.
        try:
            os.makedirs(self.monitor_site_dir, exist_ok=True)
            site_json = os.path.join(self.monitor_site_dir, "sfc_realtime_monitor.json")
            site_alias = os.path.join(
                self.monitor_site_dir, "sfc_fxhc_realtime_monitor.json"
            )
            site_tmp = f"{site_json}.{os.getpid()}.tmp"
            with open(site_tmp, "w", encoding="utf-8") as f:
                json.dump(snap, f, ensure_ascii=False, indent=2, default=str)
            os.replace(site_tmp, site_json)
            if os.path.islink(site_alias) or os.path.exists(site_alias):
                try:
                    os.remove(site_alias)
                except OSError:
                    pass
            try:
                os.symlink(site_json, site_alias)
            except OSError:
                # Fallback: duplicate file if symlink is unavailable.
                with open(site_alias, "w", encoding="utf-8") as f:
                    json.dump(snap, f, ensure_ascii=False, indent=2, default=str)
        except Exception as exc:
            logger.warning("monitor site json sync failed: %s", exc)
        with open(self.out_log, "a", encoding="utf-8") as f:
            f.write(self._format_human(snap))

    def run_forever(self):
        if not os.path.exists(self.out_log):
            with open(self.out_log, "w", encoding="utf-8") as f:
                f.write(
                    "SFC realtime monitor started interval=%ss alert_threshold=%s alert_to=%s\n\n"
                    % (self.interval, self.alert_threshold, self.alert_to)
                )
        logger.info(
            "Realtime watch started interval=%ss threshold=%s mail=%s daily_hours=%s",
            self.interval,
            self.alert_threshold,
            self.alert_to,
            self.daily_report_hours,
        )
        if self.resume_on_start:
            try:
                since_time = (
                    load_resume_since_time_from_monitor(self.out_json)
                    if self.resume_since_monitor else None
                )
                resume_summary = resume_history_tasks(
                    database=self.database,
                    hdzip_root=self.hdzip_root,
                    limit=self.resume_limit,
                    max_age_hours=self.resume_max_age_hours,
                    file_retry_count=self.resume_retry_count,
                    since_time=since_time,
                )
                logger.info("Resume history summary: %s", resume_summary)
            except Exception as exc:
                logger.error("Resume history on start failed: %s", exc)
        try:
            while True:
                if self.keepalive_supervisor:
                    self.keepalive_supervisor.tick()
                snap = self.collect_snapshot()
                self.write_outputs(snap)
                self.evaluate_alerts(snap)
                time.sleep(self.interval)
        finally:
            if self.keepalive_supervisor:
                self.keepalive_supervisor.shutdown()


def runRealtimeWatch():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )
    received_signal = {"number": None}

    def _stop_on_signal(signum, _frame):
        received_signal["number"] = signum
        signal_name = signal.Signals(signum).name
        logger.warning(
            "sfcPerformanceMonitor received %s(%s); stopping pid=%s ppid=%s sid=%s pgid=%s",
            signal_name,
            signum,
            os.getpid(),
            os.getppid(),
            os.getsid(0),
            os.getpgid(0),
        )
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _stop_on_signal)
    signal.signal(signal.SIGINT, _stop_on_signal)
    try:
        RealtimeOpsWatcher().run_forever()
    except KeyboardInterrupt:
        signum = received_signal["number"]
        if signum is None:
            logger.info("sfcPerformanceMonitor stopped by keyboard interrupt")
        else:
            logger.info(
                "sfcPerformanceMonitor stopped after receiving %s(%s)",
                signal.Signals(signum).name,
                signum,
            )


def controlKeepaliveTask(action: str, task_name: str):
    control_file = os.environ.get(
        "SFC_KEEPALIVE_CONTROL_FILE",
        "/tmp/sfc_monitor_site/sfc_keepalive_control.json",
    )
    monitor_json = os.environ.get(
        "SFC_RT_MONITOR_JSON",
        "/tmp/sfc_monitor_site/sfc_realtime_monitor.json",
    )
    if action == "status":
        snapshot = RealtimeOpsWatcher._load_json(monitor_json, {})
        keepalive = snapshot.get("keepalive", {})
        tasks = keepalive.get("tasks", [])
        selected = tasks if task_name == "all" else [
            task for task in tasks if task.get("taskName") == task_name
        ]
        print(json.dumps({
            "supervisorPid": keepalive.get("supervisorPid"),
            "tasks": selected,
        }, ensure_ascii=False, indent=2))
        return

    task_names = list(SfcKeepaliveSupervisor.PARSER_TASKS)
    task_names.append("sfcMonitorHttpServer")
    selected_names = task_names if task_name == "all" else [task_name]
    data = RealtimeOpsWatcher._load_json(control_file, {"tasks": {}})
    if not isinstance(data, dict):
        data = {"tasks": {}}
    controls = data.setdefault("tasks", {})
    enabled = action == "start"
    updated_at = beijing_now().isoformat(timespec="seconds")
    for name in selected_names:
        controls[name] = {
            "enabled": enabled,
            "updatedAt": updated_at,
        }
    os.makedirs(os.path.dirname(control_file), exist_ok=True)
    temp_path = "%s.%s.tmp" % (control_file, os.getpid())
    with open(temp_path, "w", encoding="utf-8") as handle:
        json.dump(data, handle, ensure_ascii=False, indent=2)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temp_path, control_file)
    print("%s requested for %s" % (action, ", ".join(selected_names)))


def main():
    parser = argparse.ArgumentParser(description="SFC performance monitor & ops")
    sub = parser.add_subparsers(dest="command")

    sub.add_parser("realtime-watch", help="daemon realtime monitor loop + email alerts")
    sub.add_parser(
        "monitorHttpServer",
        help="serve the current realtime monitor page and JSON on port 8080",
    )
    keepalive_p = sub.add_parser(
        "keepaliveTask",
        help="start, stop, or inspect one supervised camelCase task",
    )
    keepalive_p.add_argument(
        "action", choices=["start", "stop", "status"]
    )
    keepalive_p.add_argument(
        "taskName",
        choices=[
            "all",
            "sfcProcessParser",
            "sfcMaterialParser",
            "sfcOrderParser",
            "sfcFAParser",
            "sfcMonitorHttpServer",
        ],
    )

    dr_p = sub.add_parser("daily-report", help="send one daily ops report email now")
    dr_p.add_argument(
        "--slot",
        type=int,
        choices=[8, 14, 20],
        default=None,
        help="report slot hour (default: nearest past slot today)",
    )
    dr_p.add_argument("--force", action="store_true", help="ignore already-sent guard")

    inv_p = sub.add_parser(
        "inventory", help="list HDZipPackage SFC factories and realtime processes"
    )
    inv_p.add_argument("--hdzip-root", default="/mnt/HDZipPackage")

    dp_p = sub.add_parser(
        "daily-production",
        help="compute SFC daily production summary (calendar day 00:00-24:00)",
    )
    dp_p.add_argument("--date", default=None, help="YYYY-MM-DD, default today")
    dp_p.add_argument("--persist", action="store_true", help="save to DB summary table")
    dp_p.add_argument("--json", action="store_true", help="print JSON instead of text")
    dp_p.add_argument("--no-row-count", action="store_true", help="skip CSV row counting")
    dp_p.add_argument("--database", default=None)
    dp_p.add_argument("--hdzip-root", default="/mnt/HDZipPackage")

    ops_p = sub.add_parser("ops", help="one-shot DB ops panels")
    ops_p.add_argument(
        "--panel", default="all", choices=["all", "running", "stage-stats", "anomalies"]
    )
    ops_p.add_argument("--database", default=None)
    ops_p.add_argument("--window-min", type=int, default=60)
    ops_p.add_argument("--fail-rate", type=float, default=5.0)
    ops_p.add_argument("--max-ms", type=int, default=120000)
    ops_p.add_argument("--running-sec", type=int, default=300)

    rh_p = sub.add_parser(
        "resume-history",
        help="resume unfinished package_Loginfo tasks without full disk scan",
    )
    rh_p.add_argument("--database", default=None)
    rh_p.add_argument("--hdzip-root", default="/mnt/HDZipPackage")
    rh_p.add_argument("--limit", type=int, default=500)
    rh_p.add_argument("--max-age-hours", type=int, default=240)
    rh_p.add_argument("--retry-count", type=int, default=3)
    rh_p.add_argument(
        "--since-monitor",
        action="store_true",
        help="resume from last monitor timestamp (out_json timestamp)",
    )
    rh_p.add_argument(
        "--since-ts",
        default=None,
        help="resume lower-bound timestamp (ISO, e.g. 2026-07-06T15:20:00)",
    )

    args = parser.parse_args()
    if args.command == "realtime-watch":
        runRealtimeWatch()
    elif args.command == "monitorHttpServer":
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(message)s",
        )
        runMonitorHttpServer()
    elif args.command == "keepaliveTask":
        controlKeepaliveTask(args.action, args.taskName)
    elif args.command == "daily-report":
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(message)s",
        )
        watcher = RealtimeOpsWatcher()
        slot = args.slot
        if slot is None:
            now = datetime.datetime.now()
            for h in sorted(watcher.daily_report_hours, reverse=True):
                if now.hour >= h:
                    slot = h
                    break
            slot = slot or watcher.daily_report_hours[0]
        if args.force:
            watcher._save_alert_state({})
        watcher.send_daily_report(slot)
        print("Daily report sent slot=%s to %s" % (slot, watcher.alert_to))
    elif args.command == "inventory":
        data = scan_hdzip_realtime_inventory(args.hdzip_root)
        print(json.dumps(data, ensure_ascii=False, indent=2))
    elif args.command == "daily-production":
        stat_date = None
        if args.date:
            stat_date = datetime.datetime.strptime(args.date, "%Y-%m-%d").date()
        summary = compute_daily_sfc_production_summary(
            stat_date,
            count_rows=not args.no_row_count,
            hdzip_root=args.hdzip_root,
            database=args.database,
        )
        if args.persist:
            persist_daily_production_summary(summary, database=args.database)
        if args.json:
            print(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
        else:
            print(format_daily_production_text(summary))
    elif args.command == "ops":
        runOpsPanel(
            args.panel,
            database=args.database,
            window_min=args.window_min,
            fail_rate=args.fail_rate,
            max_ms=args.max_ms,
            running_sec=args.running_sec,
        )
    elif args.command == "resume-history":
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(message)s",
        )
        since_time = None
        if args.since_ts:
            since_time = datetime.datetime.fromisoformat(args.since_ts)
        elif args.since_monitor:
            since_time = load_resume_since_time_from_monitor()
        summary = resume_history_tasks(
            database=args.database,
            hdzip_root=args.hdzip_root,
            limit=args.limit,
            max_age_hours=args.max_age_hours,
            file_retry_count=args.retry_count,
            since_time=since_time,
        )
        print(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
