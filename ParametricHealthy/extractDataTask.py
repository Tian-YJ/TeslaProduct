#!/home/tesla_product/.pyenv/versions/tesla_env_3.10/bin/python
"""Extract daily Current facts and retained same-product history facts."""

from __future__ import annotations

import argparse
import bisect
import csv
import fcntl
import hashlib
import json
import logging
import math
import os
import re
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence

LOGGER = logging.getLogger("extractDataTask")
ROOT = Path(__file__).resolve().parent
DB_NAME = "TeslaDatabase"
DB_USER = "tesla"
DB_PASSWORD = os.environ.get("PARAMETRIC_HEALTHY_DB_PASSWORD", "")
DB_PORT = 3306
HOST_50 = "10.23.200.50"
HOST_122 = "10.22.24.122"
CPU_GPU_INDEX = "100"
DEFAULT_BASELINE_CAP = 20_000
DEFAULT_PROGRESS_THRESHOLD = 0.80
DEFAULT_BATCH_SIZE = 200
TEST_TIME_FILTER_VERSION = 3
ADAPTIVE_RELATION_BATCH_FLOOR = 500
ADAPTIVE_RELATION_BATCH_CEILING = 3_000
ADAPTIVE_RELATION_TARGET_QUERIES = 100
ADAPTIVE_RELATION_FAST_SECONDS = 10.0
ADAPTIVE_RELATION_SLOW_SECONDS = 120.0
DENSE_PRIMARY_MAX_GAP = 10
DENSE_PRIMARY_MAX_OVERHEAD = 3
DENSE_PRIMARY_RANGE_BATCH_SIZE = 100
NVLINK_EXTRACTION_VERSION = 1
GPU_MFG_PARAMETRIC_EXTRACTION_VERSION = 2
NVLINK_PARENT_MAX_GAP = 10
NVLINK_RANGE_BATCH_SIZE = 100
DATE_DIRECTORY_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
PROCESS_PREFIX_PATTERN = re.compile(r"^(?:\d+)?G\d{3,4}$", re.IGNORECASE)
PARAMETRIC_PREFIX_PATTERN = re.compile(r"(G\d{3,4})", re.IGNORECASE)
WEEK_TABLE_PATTERN = re.compile(r"^y\d{2}w\d{2}_material$")
FOCUSED_PROCESS_STATION = "FCT"
FOCUSED_COMPONENT_PN = "1801G548-DFADC47"
FOCUSED_TEST_STATIONS = ("pg548sku201_bat2", "pg548sku301_thermal")
FOCUSED_TEST_NAMES = ("CaskLinpackHMMAgemm", "ThermalResistance")
FOCUSED_TEST_ID = "0max:T218_StreamVec_RO_GB112_HIGHFB_V2"
FOCUSED_PERF_POINT = "0.max"
FOCUSED_SENSOR_NAMES = {"gpuavg": "GpuAvg", "gpuoffsetmax": "GpuOffsetMax"}
FOCUSED_FILENAME = "testParametric.csv"
FOCUSED_ERROR_CODES = {"83", "140"}
FOCUSED_ERROR_COMPONENT_PNS = {
    "83": "180-1G548-DFAD-C57",
    "140": FOCUSED_COMPONENT_PN,
}
FOCUSED_ERROR_CODE_FILENAME = "ErrorCode.csv"
FOCUSED_GPU_MFG_STATION = "nvlinkTestSpec_concurrent"
FOCUSED_GPU_MFG_SENSOR_NAMES = {"raw_ber": "raw_ber", "total_raw_ber": "total_raw_ber"}
GPU_MFG_PARAMETRIC_FILENAME = "gpuMfgParametric.csv"
LEGACY_FOCUSED_FILENAMES = ("focusedParametric.csv", "focusedErrorCode.csv")
TARGET_PRODUCT_PREFIXES = {"G548"}

YIELD_FIELDS = [
    "cohort", "yieldRowId", "WorkOrder", "Facility", "Product", "PN699", "productSku",
    "PBR_BuiltDate", "BuildPhase", "Operation", "OperationSeq", "InitialOperation",
    "InputUnit", "OutputUnit", "firstPassYield", "AdjustedPassYield", "LastPassYield",
    "FirstIterationsPass", "InlineRetestPass", "FaReworkPass", "FailureBoardsAPY",
    "FailureBoardsLPY", "NVPBRNum",
]
WORKORDER_SN_FIELDS = [
    "cohort", "WorkOrder", "SN", "Product", "PN699", "facility", "nvpn", "prefix",
    "planningNvpn", "mfgPn", "processStartTime", "processEndTime", "processRowCount", "processStation", "materialWeek",
    "historyEffectiveDate", "comparisonKey",
]
COMMON_FACT_FIELDS = [
    "cohort", "WorkOrder", "SN", "Product", "PN699", "facility", "nvpn", "prefix",
    "comparisonKey", "sourceTable",
]
MATERIAL_FIELDS = COMMON_FACT_FIELDS + [
    "materialWeek", "componentPN", "componentMPN", "componentType", "dateCode", "lotCode",
    "vendor", "location", "qty", "componentSN", "coo", "startTime",
]
MFG_FIELDS = COMMON_FACT_FIELDS + [
    "gpuMfgInfoId", "Station", "runId", "errorCode", "gpuIndex", "deviceType",
]
TEST_FIELDS = COMMON_FACT_FIELDS + [
    "testInfoId", "recordKey", "mfgLogFile", "runId", "gpuIndex", "deviceType",
    "testStation", "testName", "testNum", "testSeq", "testID", "perfPoint",
    "parentTestSeq", "dieKey", "testErrorCode", "startTime", "endTime", "testExecutionKey",
]
SENSOR_FIELDS = TEST_FIELDS + ["sensorName", "GPU_MIN", "gpu_AVG", "GPU_MAX"]
NVLINK_FIELDS = COMMON_FACT_FIELDS + [
    "gpuMfgInfoId", "gpuIndex", "deviceType", "link_id", "lane", "metric_name", "value_float",
]
FOCUSED_FIELDS = COMMON_FACT_FIELDS[:-1] + [
    "processStation", "componentPN", "testInfoId", "gpuIndex", "deviceType", "testStation",
    "testName", "testID", "perfPoint", "testErrorCode", "startTime", "endTime", "testExecutionKey",
    "GpuAvg_MIN", "GpuAvg_AVG", "GpuAvg_MAX",
    "GpuOffsetMax_MIN", "GpuOffsetMax_AVG", "GpuOffsetMax_MAX",
]
FOCUSED_ERROR_CODE_FIELDS = [
    "ErrorCode", "componentPN", "cohort", "WorkOrder", "SN", "Product", "PN699",
    "facility", "nvpn", "prefix", "comparisonKey", "gpuMfgInfoId", "Station", "runId",
    "gpuIndex", "deviceType",
]
GPU_MFG_PARAMETRIC_FIELDS = [
    "station", "sensor", "componentPN", "GPU_MIN", "gpu_AVG", "GPU_MAX", "cohort",
    "WorkOrder", "SN", "Product", "PN699", "facility", "nvpn", "prefix", "comparisonKey",
    "gpuMfgInfoId", "runId", "gpuIndex", "deviceType",
]
FACT_FILES = (
    "Yield.csv", "workOrderSN.csv", "material.csv", "gpuMfgInfo.csv", "testInfo.csv",
    "testSensorData.csv", "GpuMfgNvlink.csv", FOCUSED_FILENAME, FOCUSED_ERROR_CODE_FILENAME,
    GPU_MFG_PARAMETRIC_FILENAME,
)


@dataclass(frozen=True)
class DatabaseConfig:
    host: str
    port: int = DB_PORT
    user: str = DB_USER
    password: str = DB_PASSWORD
    database: str = DB_NAME


class Database:
    def __init__(self, config: DatabaseConfig, label: str) -> None:
        self.config = config
        self.label = label
        self.connection: Any = None
        self.cursorClass: Any = None
        self.streamCursorClass: Any = None

    def connect(self) -> "Database":
        try:
            import pymysql
            self.cursorClass = pymysql.cursors.DictCursor
            self.streamCursorClass = pymysql.cursors.SSDictCursor
            self.connection = pymysql.connect(
                host=self.config.host, port=self.config.port, user=self.config.user,
                password=self.config.password, database=self.config.database, charset="utf8mb4",
                autocommit=True, connect_timeout=10, write_timeout=60,
            )
        except ImportError:
            try:
                import MySQLdb
                import MySQLdb.cursors
            except ImportError as error:
                raise RuntimeError("Install pymysql or mysqlclient") from error
            self.cursorClass = MySQLdb.cursors.DictCursor
            self.streamCursorClass = getattr(MySQLdb.cursors, "SSDictCursor", MySQLdb.cursors.DictCursor)
            self.connection = MySQLdb.connect(
                host=self.config.host, port=self.config.port, user=self.config.user,
                passwd=self.config.password, db=self.config.database, charset="utf8mb4",
                connect_timeout=10,
            )
            self.connection.autocommit(True)
        LOGGER.info("Connected to %s", self.label)
        return self

    def query(self, sql: str, parameters: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        cursor = self.connection.cursor(self.cursorClass)
        try:
            cursor.execute(sql, tuple(parameters or ()))
            return [dict(row) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def streamQuery(
        self,
        sql: str,
        parameters: Sequence[Any] | None = None,
        fetchSize: int = 10_000,
    ) -> Iterator[dict[str, Any]]:
        cursor = self.connection.cursor(self.streamCursorClass)
        try:
            cursor.execute(sql, tuple(parameters or ()))
            while True:
                rows = cursor.fetchmany(fetchSize)
                if not rows:
                    break
                for row in rows:
                    yield dict(row)
        finally:
            cursor.close()

    def close(self) -> None:
        if self.connection is not None:
            self.connection.close()
            self.connection = None

    def __enter__(self) -> "Database":
        return self.connect()

    def __exit__(self, errorType: Any, error: Any, traceback: Any) -> None:
        self.close()


def nowIso() -> str:
    return datetime.now().astimezone().isoformat()


def chunks(items: Sequence[Any], size: int) -> Iterator[list[Any]]:
    for start in range(0, len(items), size):
        yield list(items[start:start + size])


def placeholders(count: int) -> str:
    if count <= 0:
        raise ValueError("Cannot build an empty IN clause")
    return ",".join(["%s"] * count)


def quoteIdentifier(identifier: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_]+", identifier):
        raise ValueError(f"Unsafe SQL identifier: {identifier!r}")
    return f"`{identifier}`"


def optionalQuery(database: Database, sql: str, parameters: Sequence[Any], tableName: str) -> list[dict[str, Any]]:
    try:
        return database.query(sql, parameters)
    except Exception as error:
        if 1146 in [value for value in getattr(error, "args", ()) if isinstance(value, int)]:
            LOGGER.warning("Missing table %s", tableName)
            return []
        raise


def initialRelationBatchSize(itemCount: int, baseBatchSize: int) -> int:
    targetSize = math.ceil(itemCount / ADAPTIVE_RELATION_TARGET_QUERIES) if itemCount else baseBatchSize
    roundedTarget = math.ceil(targetSize / 100) * 100
    batchCeiling = max(baseBatchSize, ADAPTIVE_RELATION_BATCH_CEILING)
    return min(
        batchCeiling,
        max(baseBatchSize, ADAPTIVE_RELATION_BATCH_FLOOR, roundedTarget),
    )


def adjustedRelationBatchSize(batchSize: int, elapsedSeconds: float, baseBatchSize: int) -> int:
    batchCeiling = max(baseBatchSize, ADAPTIVE_RELATION_BATCH_CEILING)
    if elapsedSeconds > ADAPTIVE_RELATION_SLOW_SECONDS:
        return max(baseBatchSize, math.floor(batchSize / 2 / 100) * 100)
    if elapsedSeconds < ADAPTIVE_RELATION_FAST_SECONDS:
        return min(batchCeiling, math.ceil(batchSize * 1.5 / 100) * 100)
    return batchSize


def adaptiveRelationQueries(
    database: Database,
    values: Sequence[Any],
    sqlFactory: Callable[[int], str],
    tableName: str,
    baseBatchSize: int,
) -> Iterator[list[dict[str, Any]]]:
    batchSize = initialRelationBatchSize(len(values), baseBatchSize)
    offset = 0
    if len(values) > baseBatchSize:
        LOGGER.info("Adaptive query %s: %d values, initial batch %d", tableName, len(values), batchSize)
    while offset < len(values):
        batch = list(values[offset:offset + batchSize])
        started = time.monotonic()
        result = optionalQuery(database, sqlFactory(len(batch)), batch, tableName)
        elapsedSeconds = time.monotonic() - started
        offset += len(batch)
        nextBatchSize = adjustedRelationBatchSize(batchSize, elapsedSeconds, baseBatchSize)
        if nextBatchSize != batchSize:
            LOGGER.info(
                "Adaptive query %s: %.1fs for %d values, next batch %d",
                tableName, elapsedSeconds, len(batch), nextBatchSize,
            )
        yield result
        batchSize = nextBatchSize


def optionalStreamQuery(
    database: Database,
    sql: str,
    parameters: Sequence[Any],
    tableName: str,
    fetchSize: int = 10_000,
) -> Iterator[dict[str, Any]]:
    try:
        yield from database.streamQuery(sql, parameters, fetchSize)
    except Exception as error:
        if 1146 in [value for value in getattr(error, "args", ()) if isinstance(value, int)]:
            LOGGER.warning("Missing table %s", tableName)
            return
        raise


def boundedPrimaryKeyRows(
    database: Database,
    values: Sequence[int],
    selectClause: str,
    tableName: str,
    idAlias: str,
    baseBatchSize: int,
) -> Iterator[dict[str, Any]]:
    requestedIds = sorted(set(values))
    if not requestedIds:
        return
    ranges: list[tuple[int, int]] = []
    rangeStart = previousId = requestedIds[0]
    for currentId in requestedIds[1:]:
        if currentId - previousId > DENSE_PRIMARY_MAX_GAP:
            ranges.append((rangeStart, previousId))
            rangeStart = currentId
        previousId = currentId
    ranges.append((rangeStart, previousId))
    boundedRowCount = sum(end - start + 1 for start, end in ranges)
    useBoundedRanges = (
        len(ranges) * 2 <= len(requestedIds)
        and boundedRowCount <= len(requestedIds) * DENSE_PRIMARY_MAX_OVERHEAD
    )
    table = quoteIdentifier(tableName)
    if not useBoundedRanges:
        sqlFactory = lambda count: (
            f"SELECT {selectClause} FROM {table} FORCE INDEX (`PRIMARY`) "
            f"WHERE id IN ({placeholders(count)})"
        )
        for rows in adaptiveRelationQueries(
            database, requestedIds, sqlFactory, tableName, baseBatchSize,
        ):
            yield from rows
        return
    LOGGER.info(
        "Bounded primary query %s: %d candidate IDs, %d ranges, at most %d rows",
        tableName, len(requestedIds), len(ranges), boundedRowCount,
    )
    requestedIdSet = set(requestedIds)
    for rangeBatch in chunks(ranges, DENSE_PRIMARY_RANGE_BATCH_SIZE):
        predicate = " OR ".join(["id BETWEEN %s AND %s"] * len(rangeBatch))
        parameters = [value for primaryRange in rangeBatch for value in primaryRange]
        for row in optionalQuery(
            database,
            f"SELECT {selectClause} FROM {table} FORCE INDEX (`PRIMARY`) WHERE {predicate}",
            parameters,
            tableName,
        ):
            if int(row[idAlias]) in requestedIdSet:
                yield row


def cleanValue(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace").replace("\x00", "")
    return str(value).replace("\x00", "") if isinstance(value, str) else value


def writeJsonAtomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".part")
    temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def loadJson(path: Path, default: Mapping[str, Any] | None = None) -> dict[str, Any]:
    if not path.exists():
        return dict(default or {})
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise ValueError(f"JSON root must be an object: {path}")
    return loaded


def writeCsvAtomic(path: Path, fields: Sequence[str], rows: Iterable[Mapping[str, Any]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".part")
    count = 0
    with temporary.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fields), extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({field: cleanValue(row.get(field)) for field in fields})
            count += 1
    os.replace(temporary, path)
    return count


def readCsv(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open(newline="", encoding="utf-8-sig") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def iterCsv(path: Path) -> Iterator[dict[str, str]]:
    if not path.exists():
        return
    with path.open(newline="", encoding="utf-8-sig") as handle:
        for row in csv.DictReader(handle):
            yield dict(row)


def sha256File(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def normalizeGpuIndex(value: Any) -> str:
    text = str(value if value is not None else "").strip()
    return text[:-2] if text.endswith(".0") and text[:-2].lstrip("-").isdigit() else text


def deviceType(value: Any) -> str:
    normalized = normalizeGpuIndex(value)
    if not normalized:
        return "UNKNOWN"
    if normalized == CPU_GPU_INDEX:
        return "CPU"
    return "GPU" if normalized.lstrip("-").isdigit() else "UNKNOWN"


def canonicalSensorName(value: Any) -> str:
    return FOCUSED_SENSOR_NAMES.get(str(value or "").strip().casefold(), "")


def canonicalGpuMfgSensorName(value: Any) -> str:
    return FOCUSED_GPU_MFG_SENSOR_NAMES.get(str(value or "").strip().casefold(), "")


def materialWeekFromSn(serialNumber: Any) -> str:
    serial = str(serialNumber or "").strip()
    if len(serial) < 7 or not serial[3:7].isdigit() or not 1 <= int(serial[3:5]) <= 53:
        return ""
    return f"y{serial[5:7]}w{serial[3:5]}"


def productPrefix(*values: Any) -> str:
    for value in values:
        match = PARAMETRIC_PREFIX_PATTERN.search(str(value or ""))
        if match:
            return match.group(1).upper()
    return ""


def comparisonKey(pn699: Any, nvpn: Any, facility: Any) -> str:
    return "|".join(str(value or "").strip() for value in (pn699, nvpn, facility))


def rowRank(row: Mapping[str, Any]) -> tuple[str, str, str, str]:
    return (
        str(row.get("historyEffectiveDate") or ""), str(row.get("SN") or ""),
        str(row.get("WorkOrder") or ""), str(row.get("comparisonKey") or ""),
    )


def distinctLatestRows(rows: Iterable[Mapping[str, Any]], limit: int = 0) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in sorted((dict(item) for item in rows), key=rowRank, reverse=True):
        serialNumber = str(row.get("SN") or "").strip()
        if not serialNumber or serialNumber in seen:
            continue
        seen.add(serialNumber)
        row["SN"] = serialNumber
        result.append(row)
        if limit and len(result) >= limit:
            break
    return result


def yieldSelectSql() -> str:
    return """
        SELECT id AS yieldRowId,WorkOrder,Facility,Product,PN699,productSku,PBR_BuiltDate,
               BuildPhase,Operation,OperationSeq,InitialOperation,InputUnit,OutputUnit,
               firstPassYield,AdjustedPassYield,LastPassYield,FirstIterationsPass,
               InlineRetestPass,FaReworkPass,FailureBoardsAPY,FailureBoardsLPY,NVPBRNum
        FROM WorkOrderYieldOplus WHERE WorkOrder IS NOT NULL AND WorkOrder<>''
    """


def fetchYieldRows(database: Database, workorders: Sequence[str], batchSize: int) -> list[dict[str, Any]]:
    rawRows = []
    for batch in chunks(list(workorders), batchSize):
        rawRows.extend(database.query(yieldSelectSql() + f" AND WorkOrder IN ({placeholders(len(batch))})", batch))
    best: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rawRows:
        key = (str(row.get("WorkOrder") or ""), str(row.get("Operation") or ""))
        if key not in best or int(row.get("yieldRowId") or 0) > int(best[key].get("yieldRowId") or 0):
            best[key] = row
    return sorted(best.values(), key=lambda row: (str(row.get("WorkOrder")), str(row.get("OperationSeq"))))


def representativeYieldRows(rows: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for inputRow in rows:
        row = dict(inputRow)
        workorder = str(row.get("WorkOrder") or "")
        previous = result.get(workorder)
        rank = (float(str(row.get("InputUnit") or "0").replace(",", "")), int(row.get("yieldRowId") or 0))
        previousRank = (float(str(previous.get("InputUnit") or "0").replace(",", "")), int(previous.get("yieldRowId") or 0)) if previous else (-1, -1)
        if previous is None or rank > previousRank:
            result[workorder] = row
    return result


def workordersForBusinessDate(database: Database, businessDate: date) -> list[str]:
    businessDateEnd = businessDate + timedelta(days=1)
    rows = database.query(
        "SELECT DISTINCT WorkOrder FROM WorkOrderYieldOplus FORCE INDEX (idx_PBR_BuiltDate) "
        "WHERE WorkOrder IS NOT NULL AND WorkOrder<>'' AND PBR_BuiltDate>=%s AND PBR_BuiltDate<%s "
        "ORDER BY WorkOrder",
        (businessDate.isoformat(), businessDateEnd.isoformat()),
    )
    return [str(row["WorkOrder"]) for row in rows if row.get("WorkOrder")]


def firstPbrDates(database: Database, workorders: Sequence[str], batchSize: int) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for batch in chunks(list(workorders), batchSize):
        rows = database.query(
            f"SELECT WorkOrder,MIN(PBR_BuiltDate) AS firstPbrBuiltDate FROM WorkOrderYieldOplus "
            f"WHERE WorkOrder IN ({placeholders(len(batch))}) GROUP BY WorkOrder",
            batch,
        )
        for row in rows:
            workorder = str(row.get("WorkOrder") or "")
            if workorder and row.get("firstPbrBuiltDate"):
                result[workorder] = row["firstPbrBuiltDate"]
    return result


def newWorkordersForBusinessDate(
    database: Database,
    workorders: Sequence[str],
    businessDate: date,
    batchSize: int,
) -> tuple[list[str], dict[str, Any]]:
    firstDates = firstPbrDates(database, workorders, batchSize)
    target = businessDate.isoformat()
    selected = sorted(
        workorder for workorder in workorders
        if str(firstDates.get(workorder) or "")[:10] == target
    )
    return selected, {workorder: firstDates[workorder] for workorder in selected}


def detectWorkorders(database: Database, state: dict[str, Any], targetDate: date) -> list[str]:
    pending = {str(value) for value in state.get("pendingWorkOrders", []) if value}
    completed = {str(value) for value in state.get("completedWorkOrders", []) if value}
    watermark = int(state.get("lastYieldRowId", 0) or 0)
    if watermark == 0:
        nextDate = targetDate + timedelta(days=1)
        latest = database.query(
            "SELECT MAX(PBR_BuiltDate) AS businessDate FROM WorkOrderYieldOplus "
            "WHERE PBR_BuiltDate IS NOT NULL AND PBR_BuiltDate<%s",
            (nextDate.isoformat(),),
        )[0].get("businessDate")
        if not latest:
            state["lastYieldRowId"] = int(database.query("SELECT COALESCE(MAX(id),0) AS maximumId FROM WorkOrderYieldOplus")[0]["maximumId"])
            state["pendingWorkOrders"] = []
            return []
        businessDate = latest.date() if isinstance(latest, datetime) else latest if isinstance(latest, date) else date.fromisoformat(str(latest)[:10])
        businessDateEnd = businessDate + timedelta(days=1)
        rows = database.query(
            "SELECT DISTINCT WorkOrder FROM WorkOrderYieldOplus WHERE WorkOrder IS NOT NULL "
            "AND WorkOrder<>'' AND PBR_BuiltDate>=%s AND PBR_BuiltDate<%s",
            (businessDate.isoformat(), businessDateEnd.isoformat()),
        )
        pending.update(str(row["WorkOrder"]) for row in rows if row.get("WorkOrder") and str(row["WorkOrder"]) not in completed)
        watermark = int(database.query("SELECT COALESCE(MAX(id),0) AS maximumId FROM WorkOrderYieldOplus")[0]["maximumId"])
        state["bootstrapDate"] = targetDate.isoformat()
        state["bootstrapBusinessDate"] = businessDate.isoformat()
    else:
        rows = database.query("SELECT id,WorkOrder FROM WorkOrderYieldOplus WHERE id>%s ORDER BY id", (watermark,))
        for row in rows:
            workorder = str(row.get("WorkOrder") or "")
            if workorder and workorder not in completed:
                pending.add(workorder)
        if rows:
            watermark = max(int(row.get("id") or 0) for row in rows)
    state["lastYieldRowId"] = watermark
    state["pendingWorkOrders"] = sorted(pending)
    state["completedWorkOrders"] = sorted(completed)
    return sorted(pending)


def listProcessPrefixes(database: Database) -> list[str]:
    rows = database.query(
        "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME LIKE %s",
        (DB_NAME, "%\\_process"),
    )
    result = []
    for row in rows:
        tableName = str(row.get("TABLE_NAME") or "")
        prefix = tableName[:-8].upper() if tableName.endswith("_process") else ""
        if PROCESS_PREFIX_PATTERN.fullmatch(prefix):
            result.append(prefix)
    return sorted(set(result))


def fetchProcessRows(database: Database, workorders: Sequence[str], batchSize: int, prefixes: Sequence[str] | None = None) -> list[dict[str, Any]]:
    result = []
    seen = set()
    for prefix in prefixes or listProcessPrefixes(database):
        tableName = f"{prefix}_process"
        table = quoteIdentifier(tableName)
        for batch in chunks(list(workorders), batchSize):
            sql = f"""
                SELECT wo AS WorkOrder,nvsn AS SN,MAX(facility) AS facility,MAX(nvpn) AS nvpn,
                       MAX(planningNvpn) AS planningNvpn,MAX(mfgPn) AS mfgPn,
                       MIN(startTime) AS processStartTime,
                       MAX(COALESCE(endTime,startTime)) AS processEndTime,
                       COUNT(*) AS processRowCount,
                       MAX(CASE WHEN station='FCT' THEN station ELSE '' END) AS processStation
                FROM {table} WHERE wo IN ({placeholders(len(batch))})
                  AND nvsn IS NOT NULL AND nvsn<>'' GROUP BY wo,nvsn
            """
            for row in optionalQuery(database, sql, batch, tableName):
                key = (str(row.get("WorkOrder") or ""), str(row.get("SN") or ""))
                if not key[1] or key in seen:
                    continue
                seen.add(key)
                row["prefix"] = prefix
                row["materialWeek"] = materialWeekFromSn(row.get("SN"))
                result.append(row)
    return result


def preferredColumnIndex(database: Database, tableName: str, columnName: str) -> str:
    rows = database.query(
        "SELECT INDEX_NAME FROM information_schema.STATISTICS "
        "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s AND COLUMN_NAME=%s AND SEQ_IN_INDEX=1 "
        "ORDER BY CASE WHEN INDEX_NAME LIKE %s THEN 0 ELSE 1 END,INDEX_NAME LIMIT 1",
        (DB_NAME, tableName, columnName, "%testNum"),
    )
    return str(rows[0].get("INDEX_NAME") or "") if rows else ""


def preferredCompositeIndex(database: Database, tableName: str, firstColumn: str, secondColumn: str) -> str:
    rows = database.query(
        "SELECT firstColumn.INDEX_NAME FROM information_schema.STATISTICS AS firstColumn "
        "JOIN information_schema.STATISTICS AS secondColumn "
        "ON secondColumn.TABLE_SCHEMA=firstColumn.TABLE_SCHEMA "
        "AND secondColumn.TABLE_NAME=firstColumn.TABLE_NAME "
        "AND secondColumn.INDEX_NAME=firstColumn.INDEX_NAME "
        "WHERE firstColumn.TABLE_SCHEMA=%s AND firstColumn.TABLE_NAME=%s "
        "AND firstColumn.COLUMN_NAME=%s AND firstColumn.SEQ_IN_INDEX=1 "
        "AND secondColumn.COLUMN_NAME=%s AND secondColumn.SEQ_IN_INDEX=2 "
        "ORDER BY firstColumn.INDEX_NAME LIMIT 1",
        (DB_NAME, tableName, firstColumn, secondColumn),
    )
    return str(rows[0].get("INDEX_NAME") or "") if rows else ""


def enrichProcessRows(processRows: Iterable[Mapping[str, Any]], yieldByWorkorder: Mapping[str, Mapping[str, Any]]) -> list[dict[str, Any]]:
    result = []
    for inputRow in processRows:
        row = dict(inputRow)
        yieldRow = yieldByWorkorder.get(str(row.get("WorkOrder") or ""), {})
        row["Product"] = yieldRow.get("Product")
        row["PN699"] = yieldRow.get("PN699") or yieldRow.get("Product")
        row["historyEffectiveDate"] = yieldRow.get("PBR_BuiltDate") or ""
        row["comparisonKey"] = comparisonKey(row.get("PN699"), row.get("nvpn"), row.get("facility"))
        result.append(row)
    return distinctLatestRows(result)


def calculateProgress(database: Database, processRows: Sequence[Mapping[str, Any]], batchSize: int, threshold: float) -> list[dict[str, Any]]:
    processByWorkorder: dict[str, set[str]] = defaultdict(set)
    testedByWorkorder: dict[str, set[str]] = defaultdict(set)
    rowsByPrefix: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in processRows:
        processByWorkorder[str(row.get("WorkOrder"))].add(str(row.get("SN")))
        rowsByPrefix[str(row.get("prefix"))].append(row)
    for prefix, rows in rowsByPrefix.items():
        workordersBySn: dict[str, set[str]] = defaultdict(set)
        for row in rows:
            workordersBySn[str(row.get("SN"))].add(str(row.get("WorkOrder")))
        tableName = f"{prefix}_testInfo"
        table = quoteIdentifier(tableName)
        indexName = preferredColumnIndex(database, tableName, "serialNumber")
        indexHint = f" FORCE INDEX ({quoteIdentifier(indexName)})" if indexName else ""
        for serialNumber in sorted(workordersBySn):
            sql = f"SELECT serialNumber AS SN FROM {table}{indexHint} WHERE serialNumber=%s LIMIT 1"
            for hit in optionalQuery(database, sql, [serialNumber], tableName):
                for workorder in workordersBySn.get(str(hit.get("SN") or ""), ()):
                    testedByWorkorder[workorder].add(str(hit.get("SN")))
    result = []
    for workorder, serialNumbers in sorted(processByWorkorder.items()):
        tested = len(testedByWorkorder.get(workorder, set()))
        progress = tested / len(serialNumbers) if serialNumbers else 0.0
        result.append({
            "WorkOrder": workorder, "processDistinctSN": len(serialNumbers),
            "testedDistinctSN": tested, "progress": progress, "threshold": threshold,
            "ready": bool(serialNumbers) and progress >= threshold,
        })
    return result


def promoteCompletedOutputs(outputRoot: Path, stateDirectory: Path, targetDate: date, state: dict[str, Any]) -> None:
    historyPath = stateDirectory / "historyCohort.csv"
    historyRows = readCsv(historyPath)
    promoted = set(state.get("promotedDates", []))
    completed = set(state.get("completedWorkOrders", []))
    pending = set(state.get("pendingWorkOrders", []))
    changed = False
    for directory in sorted(outputRoot.iterdir() if outputRoot.exists() else []):
        if not directory.is_dir() or not DATE_DIRECTORY_PATTERN.fullmatch(directory.name) or directory.name >= targetDate.isoformat() or directory.name in promoted:
            continue
        manifestPath = directory / "reportManifest.json"
        if not manifestPath.exists() or loadJson(manifestPath).get("status") != "complete":
            continue
        currentRows = readCsv(directory / "workOrderSN.csv")
        historyRows.extend({**row, "cohort": "Baseline"} for row in currentRows)
        workorders = {row.get("WorkOrder", "") for row in currentRows}
        completed.update(workorders)
        pending.difference_update(workorders)
        promoted.add(directory.name)
        changed = True
    if changed:
        grouped: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
        for row in historyRows:
            grouped[str(row.get("comparisonKey") or "")].append(row)
        retained = []
        for rows in grouped.values():
            retained.extend(distinctLatestRows(rows))
        writeCsvAtomic(historyPath, WORKORDER_SN_FIELDS, retained)
        state["promotedDates"] = sorted(promoted)
        state["completedWorkOrders"] = sorted(value for value in completed if value)
        state["pendingWorkOrders"] = sorted(value for value in pending if value)


def initializeHistory(database50: Database, database122: Database, currentRows: Sequence[Mapping[str, Any]], existingRows: Sequence[Mapping[str, Any]], batchSize: int) -> list[dict[str, Any]]:
    history = [dict(row) for row in existingRows]
    existingKeys = {str(row.get("comparisonKey") or "") for row in history}
    currentWorkorders = {str(row.get("WorkOrder") or "") for row in currentRows}
    currentByKey: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in currentRows:
        currentByKey[str(row.get("comparisonKey") or "")].append(row)
    pendingGroups: dict[tuple[str, str], dict[str, Mapping[str, Any]]] = defaultdict(dict)
    for key, rows in currentByKey.items():
        if key in existingKeys:
            continue
        sample = rows[0]
        pn699 = str(sample.get("PN699") or "")
        prefix = str(sample.get("prefix") or "")
        if not pn699 or not prefix:
            LOGGER.warning("Cannot initialize baseline for incomplete key %s", key)
            continue
        pendingGroups[(pn699, prefix)][key] = sample
    for (pn699, prefix), samplesByKey in pendingGroups.items():
        sql = """
            SELECT WorkOrder,MAX(PBR_BuiltDate) AS PBR_BuiltDate,MAX(Product) AS Product,
                   MAX(PN699) AS PN699 FROM WorkOrderYieldOplus
            WHERE PN699=%s AND WorkOrder IS NOT NULL AND WorkOrder<>''
        """
        sql = sql.replace("WHERE PN699=%s", "WHERE (PN699=%s OR ((PN699 IS NULL OR PN699='') AND Product=%s))")
        parameters: list[Any] = [pn699, pn699]
        if currentWorkorders:
            sql += f" AND WorkOrder NOT IN ({placeholders(len(currentWorkorders))})"
            parameters.extend(sorted(currentWorkorders))
        sql += " GROUP BY WorkOrder ORDER BY PBR_BuiltDate DESC,WorkOrder DESC"
        workorderRows = database50.query(sql, parameters)
        yieldByWorkorder = {str(row.get("WorkOrder")): row for row in workorderRows}
        matchingByKey: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for processRow in fetchProcessRows(database122, list(yieldByWorkorder), batchSize, [prefix]):
            key = comparisonKey(pn699, processRow.get("nvpn"), processRow.get("facility"))
            if key not in samplesByKey:
                continue
            yieldRow = yieldByWorkorder.get(str(processRow.get("WorkOrder") or ""), {})
            item = dict(processRow)
            item.update({
                "cohort": "Baseline", "Product": yieldRow.get("Product"),
                "PN699": yieldRow.get("PN699") or pn699,
                "historyEffectiveDate": yieldRow.get("PBR_BuiltDate") or "",
                "comparisonKey": key,
            })
            matchingByKey[key].append(item)
        for key in samplesByKey:
            archived = distinctLatestRows(matchingByKey.get(key, []))
            LOGGER.info("Initial history archive %s: %d SN", key, len(archived))
            history.extend(archived)
            existingKeys.add(key)
    grouped: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in history:
        grouped[str(row.get("comparisonKey") or "")].append(row)
    retained = []
    for rows in grouped.values():
        retained.extend(distinctLatestRows(rows))
    return retained


def selectBaseline(
    database50: Database,
    database122: Database,
    currentRows: Sequence[Mapping[str, Any]],
    baselineCap: int,
    asOfDate: date,
    batchSize: int,
) -> list[dict[str, Any]]:
    currentPrefixes = {str(row.get("prefix") or "") for row in currentRows if row.get("prefix")}
    if not currentPrefixes:
        return []
    minimum = database50.query(
        "SELECT MIN(PBR_BuiltDate) AS minimumDate FROM WorkOrderYieldOplus "
        "WHERE PBR_BuiltDate IS NOT NULL AND PBR_BuiltDate<%s",
        (asOfDate.isoformat(),),
    )[0].get("minimumDate")
    if not minimum:
        return []
    minimumDate = minimum.date() if isinstance(minimum, datetime) else minimum if isinstance(minimum, date) else date.fromisoformat(str(minimum)[:10])
    candidates: list[dict[str, Any]] = []
    seenWorkorders: set[str] = set()
    windowEnd = asOfDate
    windowDays = 1
    while windowEnd > minimumDate:
        windowStart = max(minimumDate, windowEnd - timedelta(days=windowDays))
        yieldRows = database50.query(
            "SELECT WorkOrder,MAX(PBR_BuiltDate) AS PBR_BuiltDate,MAX(Product) AS Product,"
            "MAX(PN699) AS PN699 FROM WorkOrderYieldOplus FORCE INDEX (idx_PBR_BuiltDate) "
            "WHERE WorkOrder IS NOT NULL AND WorkOrder<>'' AND PBR_BuiltDate>=%s AND PBR_BuiltDate<%s "
            "GROUP BY WorkOrder",
            (windowStart.isoformat(), windowEnd.isoformat()),
        )
        yieldByWorkorder: dict[str, dict[str, Any]] = {}
        workordersByPrefix: dict[str, list[str]] = defaultdict(list)
        for inputRow in yieldRows:
            row = dict(inputRow)
            workorder = str(row.get("WorkOrder") or "")
            prefix = productPrefix(row.get("PN699"), row.get("Product"))
            if not workorder or workorder in seenWorkorders or prefix not in currentPrefixes:
                continue
            seenWorkorders.add(workorder)
            yieldByWorkorder[workorder] = row
            workordersByPrefix[prefix].append(workorder)
        processRows = []
        for prefix, workorders in sorted(workordersByPrefix.items()):
            processRows.extend(fetchProcessRows(database122, workorders, batchSize, [prefix]))
        candidates.extend(enrichProcessRows(processRows, yieldByWorkorder))
        selected = distinctLatestRows(candidates, baselineCap)
        LOGGER.info(
            "Prefix baseline window %s to %s: %d WorkOrders, %d candidate rows, %d distinct SN",
            windowStart, windowEnd, len(yieldByWorkorder), len(candidates), len(selected),
        )
        if len(selected) >= baselineCap or windowStart <= minimumDate:
            return [{**row, "cohort": "Baseline"} for row in selected]
        windowEnd = windowStart
        windowDays *= 2
    return [{**row, "cohort": "Baseline"} for row in distinctLatestRows(candidates, baselineCap)]


def tableColumns(database: Database, tableName: str) -> set[str]:
    return {
        str(row.get("COLUMN_NAME"))
        for row in database.query(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s",
            (DB_NAME, tableName),
        )
    }


def openWriter(path: Path, fields: Sequence[str], append: bool = False) -> tuple[Any, csv.DictWriter]:
    path.parent.mkdir(parents=True, exist_ok=True)
    hasContent = path.exists() and path.stat().st_size > 0
    handle = path.open("a" if append else "w", newline="", encoding="utf-8")
    writer = csv.DictWriter(handle, fieldnames=list(fields), extrasaction="ignore")
    if not append or not hasContent:
        writer.writeheader()
    return handle, writer


def writeFact(writer: csv.DictWriter, fields: Sequence[str], row: Mapping[str, Any]) -> None:
    writer.writerow({field: cleanValue(row.get(field)) for field in fields})


def commonFact(processRow: Mapping[str, Any], cohort: str, sourceTable: str) -> dict[str, Any]:
    return {
        "cohort": cohort, "WorkOrder": processRow.get("WorkOrder"), "SN": processRow.get("SN"),
        "Product": processRow.get("Product"), "PN699": processRow.get("PN699"),
        "facility": processRow.get("facility"), "nvpn": processRow.get("nvpn"),
        "prefix": processRow.get("prefix"), "comparisonKey": processRow.get("comparisonKey"),
        "sourceTable": sourceTable,
    }


def testExecutionKey(row: Mapping[str, Any]) -> str:
    fields = (
        "mfgLogFile", "runId", "gpuIndex", "testSeq", "testName", "testNum", "testID",
        "perfPoint", "parentTestSeq", "dieKey", "startTime",
    )
    value = "\x1f".join(str(row.get(field) or "") for field in fields)
    return hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()


def datetimeValue(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime.combine(value, datetime.min.time())
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def testMatchesProcessTime(
    fact: Mapping[str, Any],
    processRow: Mapping[str, Any],
    cohort: str,
) -> bool:
    testStart = datetimeValue(fact.get("startTime"))
    if testStart is None:
        return False
    if cohort == "Current":
        processStart = datetimeValue(processRow.get("processStartTime"))
        return processStart is not None and testStart >= processStart
    historyDate = str(processRow.get("historyEffectiveDate") or "")[:10]
    return testStart.date().isoformat() == historyDate


def extractionInputFingerprint(processRows: Sequence[Mapping[str, Any]]) -> str:
    values = sorted(
        "\x1f".join(
            str(row.get(field) or "")
            for field in (
                "prefix", "WorkOrder", "SN", "comparisonKey", "historyEffectiveDate",
                "processStartTime", "processEndTime", "processStation",
            )
        )
        for row in processRows
    )
    return hashlib.sha256("\n".join(values).encode("utf-8", errors="replace")).hexdigest()


def factBatchKey(prefix: str, serialNumbers: Sequence[str]) -> str:
    digest = hashlib.sha256("\n".join(serialNumbers).encode("utf-8", errors="replace")).hexdigest()
    return f"{prefix}:{digest}"


def processRowsBySn(processRows: Sequence[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    return {
        str(row.get("SN")): row
        for row in processRows
        if row.get("SN")
    }


def processRowIdentity(row: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(
        str(row.get(field) or "")
        for field in (
            "prefix", "WorkOrder", "comparisonKey", "historyEffectiveDate",
            "processStartTime", "processEndTime", "processStation",
        )
    )


def currentFactBatchKeys(processRows: Sequence[Mapping[str, Any]], batchSize: int) -> set[str]:
    serialNumbersByPrefix: dict[str, set[str]] = defaultdict(set)
    for row in processRows:
        if row.get("SN"):
            serialNumbersByPrefix[str(row.get("prefix") or "")].add(str(row["SN"]))
    return {
        factBatchKey(prefix, batch)
        for prefix, serialNumbers in serialNumbersByPrefix.items()
        for batch in chunks(sorted(serialNumbers), batchSize)
    }


def testTimePredicate(
    alias: str,
    serialNumbers: Sequence[str],
    processBySn: Mapping[str, Mapping[str, Any]],
) -> tuple[str, list[Any]]:
    qualifier = f"{quoteIdentifier(alias)}." if alias else ""
    serialNumbersByDate: dict[date, list[str]] = defaultdict(list)
    for serialNumber in serialNumbers:
        value = str(processBySn.get(serialNumber, {}).get("historyEffectiveDate") or "")[:10]
        try:
            businessDate = date.fromisoformat(value)
        except ValueError as error:
            raise RuntimeError(f"Missing valid historyEffectiveDate for SN {serialNumber}") from error
        serialNumbersByDate[businessDate].append(serialNumber)
    clauses = []
    parameters: list[Any] = []
    for businessDate, datedSerialNumbers in sorted(serialNumbersByDate.items()):
        clauses.append(
            f"({qualifier}serialNumber IN ({placeholders(len(datedSerialNumbers))}) "
            f"AND {qualifier}startTime >= %s AND {qualifier}startTime < %s)"
        )
        parameters.extend(datedSerialNumbers)
        parameters.extend((businessDate.isoformat(), (businessDate + timedelta(days=1)).isoformat()))
    if not clauses:
        raise ValueError("Cannot build TestInfo time predicate for an empty SN batch")
    return f"({' OR '.join(clauses)})", parameters


def focusedTestPredicate(alias: str = "") -> tuple[str, list[Any]]:
    qualifier = f"{quoteIdentifier(alias)}." if alias else ""
    predicate = (
        f"{qualifier}station IN ({placeholders(len(FOCUSED_TEST_STATIONS))}) "
        f"AND {qualifier}testName IN ({placeholders(len(FOCUSED_TEST_NAMES))}) "
        f"AND {qualifier}testID=%s AND {qualifier}perfPoint=%s"
    )
    return predicate, [*FOCUSED_TEST_STATIONS, *FOCUSED_TEST_NAMES, FOCUSED_TEST_ID, FOCUSED_PERF_POINT]


def writeFocusedParametricCsv(destination: Path) -> int:
    processBySn = {
        (str(row.get("prefix") or ""), str(row.get("SN") or "")): row
        for row in iterCsv(destination / "workOrderSN.csv")
        if row.get("SN")
    }
    materialKeys = {
        (str(row.get("prefix") or ""), str(row.get("SN") or ""))
        for row in iterCsv(destination / "material.csv")
        if str(row.get("componentPN") or "") == FOCUSED_COMPONENT_PN
    }
    sensorsByTest: dict[tuple[str, str], dict[str, dict[str, str]]] = defaultdict(dict)
    for row in iterCsv(destination / "testSensorData.csv"):
        sensorName = canonicalSensorName(row.get("sensorName"))
        if not sensorName:
            continue
        key = (str(row.get("prefix") or ""), str(row.get("testInfoId") or ""))
        current = sensorsByTest[key].get(sensorName)
        if current is None or str(row.get("sensorName") or "") == sensorName:
            sensorsByTest[key][sensorName] = row

    def focusedRows() -> Iterator[dict[str, Any]]:
        for test in iterCsv(destination / "testInfo.csv"):
            processKey = (str(test.get("prefix") or ""), str(test.get("SN") or ""))
            process = processBySn.get(processKey, {})
            if str(process.get("processStation") or "") != FOCUSED_PROCESS_STATION:
                continue
            if processKey not in materialKeys:
                continue
            sensorKey = (processKey[0], str(test.get("testInfoId") or ""))
            sensors = sensorsByTest.get(sensorKey, {})
            gpuAvg = sensors.get("GpuAvg", {})
            gpuOffsetMax = sensors.get("GpuOffsetMax", {})
            yield {
                **test,
                "processStation": FOCUSED_PROCESS_STATION,
                "componentPN": FOCUSED_COMPONENT_PN,
                "GpuAvg_MIN": gpuAvg.get("GPU_MIN"),
                "GpuAvg_AVG": gpuAvg.get("gpu_AVG"),
                "GpuAvg_MAX": gpuAvg.get("GPU_MAX"),
                "GpuOffsetMax_MIN": gpuOffsetMax.get("GPU_MIN"),
                "GpuOffsetMax_AVG": gpuOffsetMax.get("gpu_AVG"),
                "GpuOffsetMax_MAX": gpuOffsetMax.get("GPU_MAX"),
            }

    return writeCsvAtomic(destination / FOCUSED_FILENAME, FOCUSED_FIELDS, focusedRows())


def writeFocusedErrorCodeCsv(destination: Path) -> int:
    focusedComponentPns = set(FOCUSED_ERROR_COMPONENT_PNS.values())
    materialPnsByKey: dict[tuple[str, str], set[str]] = defaultdict(set)
    for row in iterCsv(destination / "material.csv"):
        componentPn = str(row.get("componentPN") or "").strip()
        if componentPn in focusedComponentPns:
            materialKey = (str(row.get("prefix") or ""), str(row.get("SN") or ""))
            materialPnsByKey[materialKey].add(componentPn)

    def focusedRows() -> Iterator[dict[str, Any]]:
        for row in iterCsv(destination / "gpuMfgInfo.csv"):
            errorCode = str(row.get("errorCode") or "").strip()
            componentPn = FOCUSED_ERROR_COMPONENT_PNS.get(errorCode)
            materialKey = (str(row.get("prefix") or ""), str(row.get("SN") or ""))
            if not componentPn or componentPn not in materialPnsByKey.get(materialKey, set()):
                continue
            yield {
                **row,
                "ErrorCode": errorCode,
                "componentPN": componentPn,
            }

    return writeCsvAtomic(
        destination / FOCUSED_ERROR_CODE_FILENAME,
        FOCUSED_ERROR_CODE_FIELDS,
        focusedRows(),
    )


def writeGpuMfgParametricCsv(destination: Path) -> int:
    materialKeys = {
        (str(row.get("prefix") or ""), str(row.get("SN") or ""))
        for row in iterCsv(destination / "material.csv")
        if str(row.get("componentPN") or "").strip() == FOCUSED_COMPONENT_PN
    }
    parentsById: dict[tuple[str, str], dict[str, str]] = {}
    for row in iterCsv(destination / "gpuMfgInfo.csv"):
        prefix = str(row.get("prefix") or "")
        materialKey = (prefix, str(row.get("SN") or ""))
        gpuMfgInfoId = str(row.get("gpuMfgInfoId") or "")
        if (
            str(row.get("Station") or "").strip() != FOCUSED_GPU_MFG_STATION
            or materialKey not in materialKeys
            or not gpuMfgInfoId
        ):
            continue
        parentsById[(prefix, gpuMfgInfoId)] = row

    def focusedRows() -> Iterator[dict[str, Any]]:
        aggregates: dict[str, list[float]] = {}
        activeParentKey: tuple[str, str] | None = None
        previousSortKey: tuple[str, int] | None = None

        def completedRows() -> Iterator[dict[str, Any]]:
            if activeParentKey is None:
                return
            parent = parentsById.get(activeParentKey)
            if parent is None:
                return
            for sensorName in sorted(FOCUSED_GPU_MFG_SENSOR_NAMES.values()):
                values = aggregates.get(sensorName)
                if not values:
                    continue
                yield {
                    **parent,
                    "station": FOCUSED_GPU_MFG_STATION,
                    "sensor": sensorName,
                    "componentPN": FOCUSED_COMPONENT_PN,
                    "GPU_MIN": values[0],
                    "gpu_AVG": values[1] / values[2],
                    "GPU_MAX": values[3],
                }

        for row in iterCsv(destination / "GpuMfgNvlink.csv"):
            prefix = str(row.get("prefix") or "")
            gpuMfgInfoId = str(row.get("gpuMfgInfoId") or "")
            if not gpuMfgInfoId.isdigit():
                continue
            parentKey = (prefix, gpuMfgInfoId)
            sortKey = (prefix, int(gpuMfgInfoId))
            if previousSortKey is not None and sortKey < previousSortKey:
                raise RuntimeError(
                    f"GpuMfgNvlink.csv is not ordered by prefix+gpuMfgInfoId at {parentKey}"
                )
            previousSortKey = sortKey
            if activeParentKey is not None and parentKey != activeParentKey:
                yield from completedRows()
                aggregates.clear()
            activeParentKey = parentKey
            if parentKey not in parentsById:
                continue
            sensorName = canonicalGpuMfgSensorName(row.get("metric_name"))
            if not sensorName:
                continue
            try:
                value = float(str(row.get("value_float") or "").strip())
            except ValueError:
                continue
            if not math.isfinite(value):
                continue
            values = aggregates.get(sensorName)
            if values is None:
                aggregates[sensorName] = [value, value, 1.0, value]
            else:
                values[0] = min(values[0], value)
                values[1] += value
                values[2] += 1.0
                values[3] = max(values[3], value)
        yield from completedRows()

    return writeCsvAtomic(
        destination / GPU_MFG_PARAMETRIC_FILENAME,
        GPU_MFG_PARAMETRIC_FIELDS,
        focusedRows(),
    )

def nvlinkParentRanges(parentIds: Sequence[int]) -> list[tuple[int, int]]:
    values = sorted(set(parentIds))
    if not values:
        return []
    ranges = []
    rangeStart = previousId = values[0]
    for currentId in values[1:]:
        if currentId - previousId > NVLINK_PARENT_MAX_GAP:
            ranges.append((rangeStart, previousId))
            rangeStart = currentId
        previousId = currentId
    ranges.append((rangeStart, previousId))
    return ranges


def writeGpuMfgNvlinkCsv(
    database: Database,
    destination: Path,
    statePath: Path,
) -> int:
    parentPath = destination / "gpuMfgInfo.csv"
    outputPath = destination / "GpuMfgNvlink.csv"
    temporaryPath = outputPath.with_suffix(outputPath.suffix + ".part")
    sourceFingerprint = sha256File(parentPath)
    state = loadJson(statePath)
    canResume = (
        int(state.get("extractionVersion", 0)) == NVLINK_EXTRACTION_VERSION
        and state.get("sourceFingerprint") == sourceFingerprint
    )
    if canResume and state.get("status") == "complete" and outputPath.exists():
        if state.get("outputSha256") == sha256File(outputPath):
            return int(state.get("rowCount", 0))
    if not canResume:
        state = {
            "extractionVersion": NVLINK_EXTRACTION_VERSION,
            "status": "inProgress",
            "sourceFingerprint": sourceFingerprint,
            "prefixes": {},
            "rowCount": 0,
            "matchedParentCount": 0,
            "updatedAt": nowIso(),
        }
        temporaryPath.unlink(missing_ok=True)
    activeWrite = dict(state.get("activeWrite") or {})
    if activeWrite and temporaryPath.exists():
        with temporaryPath.open("rb+") as handle:
            handle.truncate(int(activeWrite["outputOffset"]))
        state.pop("activeWrite", None)
        writeJsonAtomic(statePath, state)

    parentsByPrefix: dict[str, dict[int, dict[str, str]]] = defaultdict(dict)
    for row in iterCsv(parentPath):
        prefix = str(row.get("prefix") or "")
        gpuMfgInfoId = str(row.get("gpuMfgInfoId") or "")
        if prefix and gpuMfgInfoId.isdigit():
            parentsByPrefix[prefix][int(gpuMfgInfoId)] = row

    prefixStates = dict(state.get("prefixes") or {})
    recoveredComplete = (
        canResume
        and not temporaryPath.exists()
        and outputPath.exists()
        and bool(parentsByPrefix)
        and all(
            prefix in prefixStates
            and int(prefixStates[prefix].get("nextRangeIndex", 0))
                >= len(nvlinkParentRanges(list(parentsById)))
            for prefix, parentsById in parentsByPrefix.items()
        )
    )
    if recoveredComplete:
        state.update({
            "status": "complete",
            "completedAt": nowIso(),
            "updatedAt": nowIso(),
            "outputBytes": outputPath.stat().st_size,
            "outputSha256": sha256File(outputPath),
        })
        state.pop("activeWrite", None)
        writeJsonAtomic(statePath, state)
        return int(state.get("rowCount", 0))

    append = temporaryPath.exists() and temporaryPath.stat().st_size > 0
    handle, writer = openWriter(temporaryPath, NVLINK_FIELDS, append)
    rowCount = int(state.get("rowCount", 0))
    matchedParentCount = int(state.get("matchedParentCount", 0))
    try:
        for prefix, parentsById in sorted(parentsByPrefix.items()):
            tableName = f"{prefix}_gpuMfg_nvlink"
            table = quoteIdentifier(tableName)
            indexName = preferredColumnIndex(database, tableName, "gpuMfgInfoId")
            indexHint = f" FORCE INDEX ({quoteIdentifier(indexName)})" if indexName else ""
            parentIds = sorted(parentsById)
            ranges = nvlinkParentRanges(parentIds)
            prefixState = dict(dict(state.get("prefixes") or {}).get(prefix) or {})
            nextRangeIndex = int(prefixState.get("nextRangeIndex", 0))
            LOGGER.info(
                "NVLink %s: %d parent IDs compressed to %d bounded ranges; resume at %d",
                prefix, len(parentsById), len(ranges), nextRangeIndex,
            )
            while nextRangeIndex < len(ranges):
                rangeBatch = ranges[nextRangeIndex:nextRangeIndex + NVLINK_RANGE_BATCH_SIZE]
                outputOffset = handle.tell()
                state["activeWrite"] = {
                    "prefix": prefix,
                    "nextRangeIndex": nextRangeIndex,
                    "outputOffset": outputOffset,
                }
                state["updatedAt"] = nowIso()
                writeJsonAtomic(statePath, state)
                predicate = " OR ".join(["gpuMfgInfoId BETWEEN %s AND %s"] * len(rangeBatch))
                parameters = [value for parentRange in rangeBatch for value in parentRange]
                requestedIds = set()
                for start, end in rangeBatch:
                    left = bisect.bisect_left(parentIds, start)
                    right = bisect.bisect_right(parentIds, end)
                    requestedIds.update(parentIds[left:right])
                batchRows = 0
                matchedIds = set()
                sql = (
                    "SELECT gpuMfgInfoId,link_id,lane,metric_name,value_float "
                    f"FROM {table}{indexHint} WHERE {predicate} "
                    "ORDER BY gpuMfgInfoId,link_id,lane,metric_name"
                )
                for fact in optionalStreamQuery(database, sql, parameters, tableName):
                    parentId = int(fact.get("gpuMfgInfoId") or 0)
                    if parentId not in requestedIds:
                        continue
                    parent = parentsById[parentId]
                    writeFact(writer, NVLINK_FIELDS, {
                        **parent,
                        **fact,
                        "sourceTable": tableName,
                    })
                    batchRows += 1
                    matchedIds.add(parentId)
                handle.flush()
                rowCount += batchRows
                matchedParentCount += len(matchedIds)
                nextRangeIndex += len(rangeBatch)
                prefixes = dict(state.get("prefixes") or {})
                prefixes[prefix] = {
                    "parentCount": len(parentsById),
                    "rangeCount": len(ranges),
                    "nextRangeIndex": nextRangeIndex,
                }
                state.update({
                    "prefixes": prefixes,
                    "rowCount": rowCount,
                    "matchedParentCount": matchedParentCount,
                    "updatedAt": nowIso(),
                })
                state.pop("activeWrite", None)
                writeJsonAtomic(statePath, state)
                LOGGER.info(
                    "NVLink %s ranges %d/%d: +%d rows, total %d",
                    prefix, nextRangeIndex, len(ranges), batchRows, rowCount,
                )
    finally:
        handle.close()
    os.replace(temporaryPath, outputPath)
    state.update({
        "status": "complete",
        "rowCount": rowCount,
        "matchedParentCount": matchedParentCount,
        "completedAt": nowIso(),
        "updatedAt": nowIso(),
        "outputBytes": outputPath.stat().st_size,
        "outputSha256": sha256File(outputPath),
    })
    state.pop("activeWrite", None)
    writeJsonAtomic(statePath, state)
    return rowCount


def extractFacts(
    database50: Database,
    database122: Database,
    destination: Path,
    processRows: Sequence[Mapping[str, Any]],
    cohort: str,
    batchSize: int,
    resumeStatePath: Path | None = None,
    focusedTestIdsByPrefix: dict[str, set[int]] | None = None,
) -> dict[str, int]:
    destination.mkdir(parents=True, exist_ok=True)
    if focusedTestIdsByPrefix is None:
        focusedTestIdsByPrefix = {}
    workorders = sorted({str(row.get("WorkOrder")) for row in processRows if row.get("WorkOrder")})
    inputFingerprint = extractionInputFingerprint(processRows)
    resumeState = loadJson(resumeStatePath) if resumeStatePath and resumeStatePath.exists() else {}
    checkpointVersionMatches = int(resumeState.get("testTimeFilterVersion", 0)) == TEST_TIME_FILTER_VERSION
    canResume = bool(resumeState.get("baseFilesComplete")) and checkpointVersionMatches
    if resumeState.get("baseFilesComplete") and not checkpointVersionMatches:
        LOGGER.info("Extraction filter version changed; restarting %s extraction", cohort)
        resumeState = {}
    if canResume:
        if resumeState.get("cohort") != cohort:
            raise RuntimeError("Current extraction checkpoint does not match the requested cohort")
        if int(resumeState.get("batchSize", 0)) != batchSize:
            raise RuntimeError("Current extraction checkpoint batch size does not match")
        activeWrite = resumeState.get("activeWrite") or {}
        for filename, offset in dict(activeWrite.get("offsets") or {}).items():
            path = destination / filename
            if path.exists():
                with path.open("rb+") as handle:
                    handle.truncate(int(offset))
        if activeWrite:
            resumeState.pop("activeWrite", None)
            writeJsonAtomic(resumeStatePath, resumeState)
        if not resumeState.get("sensorMatchesOnly"):
            sensorPath = destination / "testSensorData.csv"

            def matchingSensorRows() -> Iterator[dict[str, str]]:
                with sensorPath.open(newline="", encoding="utf-8") as handle:
                    for row in csv.DictReader(handle):
                        if any(str(row.get(field) or "").strip() for field in ("GPU_MIN", "gpu_AVG", "GPU_MAX")):
                            yield row

            refreshedCounts = dict(resumeState.get("counts", {}))
            refreshedCounts["testSensorData.csv"] = writeCsvAtomic(
                sensorPath, SENSOR_FIELDS, matchingSensorRows(),
            )
            resumeState.update({
                "sensorMatchesOnly": True,
                "counts": refreshedCounts,
                "updatedAt": nowIso(),
            })
            writeJsonAtomic(resumeStatePath, resumeState)
            LOGGER.info(
                "Removed non-matching Sensor placeholders; %d matching rows retained",
                refreshedCounts["testSensorData.csv"],
            )
        if resumeState.get("inputFingerprint") != inputFingerprint:
            existingRows = readCsv(destination / "workOrderSN.csv")
            existingBySn = processRowsBySn(existingRows)
            currentBySn = processRowsBySn(processRows)
            removedSerialNumbers = set(existingBySn) - set(currentBySn)
            changedSerialNumbers = {
                serialNumber
                for serialNumber in set(existingBySn) & set(currentBySn)
                if processRowIdentity(existingBySn[serialNumber]) != processRowIdentity(currentBySn[serialNumber])
            }
            addedSerialNumbers = set(currentBySn) - set(existingBySn)
            if removedSerialNumbers or changedSerialNumbers or not addedSerialNumbers:
                raise RuntimeError("Current extraction checkpoint does not match the requested cohort")
            completedMaterialPrefixes = set(resumeState.get("materialPrefixesCompleted", []))
            addedPrefixes = {str(currentBySn[serialNumber].get("prefix") or "") for serialNumber in addedSerialNumbers}
            if completedMaterialPrefixes & addedPrefixes:
                raise RuntimeError("Late Current SN belongs to a completed material prefix")
            completedBatchKeys = set(resumeState.get("factBatchKeysCompleted", []))
            if not completedBatchKeys <= currentFactBatchKeys(processRows, batchSize):
                raise RuntimeError("Late Current SN changes a completed fact batch")
            refreshedCounts = dict(resumeState.get("counts", {}))
            refreshedCounts["Yield.csv"] = writeCsvAtomic(
                destination / "Yield.csv", YIELD_FIELDS,
                ({**row, "cohort": cohort} for row in fetchYieldRows(database50, workorders, batchSize)),
            )
            refreshedCounts["workOrderSN.csv"] = writeCsvAtomic(
                destination / "workOrderSN.csv", WORKORDER_SN_FIELDS,
                ({**row, "cohort": cohort} for row in processRows),
            )
            resumeState.update({
                "inputFingerprint": inputFingerprint,
                "counts": refreshedCounts,
                "updatedAt": nowIso(),
            })
            writeJsonAtomic(resumeStatePath, resumeState)
            LOGGER.info(
                "Accepted %d additive late-arriving Current SN and refreshed base files",
                len(addedSerialNumbers),
            )
        counts = {name: int(resumeState.get("counts", {}).get(name, 0)) for name in FACT_FILES}
        LOGGER.info(
            "Resuming %s extraction: %d material prefixes and %d fact batches complete",
            cohort,
            len(resumeState.get("materialPrefixesCompleted", [])),
            len(resumeState.get("factBatchKeysCompleted", [])),
        )
    else:
        counts = {
            "Yield.csv": writeCsvAtomic(destination / "Yield.csv", YIELD_FIELDS, ({**row, "cohort": cohort} for row in fetchYieldRows(database50, workorders, batchSize))),
            "workOrderSN.csv": writeCsvAtomic(destination / "workOrderSN.csv", WORKORDER_SN_FIELDS, ({**row, "cohort": cohort} for row in processRows)),
            "material.csv": 0, "gpuMfgInfo.csv": 0, "testInfo.csv": 0,
            "testSensorData.csv": 0, "GpuMfgNvlink.csv": 0, FOCUSED_FILENAME: 0,
            FOCUSED_ERROR_CODE_FILENAME: 0,
            GPU_MFG_PARAMETRIC_FILENAME: 0,
        }
        resumeState = {
            "schemaVersion": 3,
            "status": "inProgress",
            "cohort": cohort,
            "batchSize": batchSize,
            "inputFingerprint": inputFingerprint,
            "baseFilesComplete": True,
            "sensorMatchesOnly": True,
            "testTimeFilterVersion": TEST_TIME_FILTER_VERSION,
            "materialPrefixesCompleted": [],
            "factBatchKeysCompleted": [],
            "counts": counts,
            "updatedAt": nowIso(),
        }
        if resumeStatePath:
            writeJsonAtomic(resumeStatePath, resumeState)
    materialPrefixesCompleted = set(resumeState.get("materialPrefixesCompleted", []))
    materialBatchKeysCompleted = set(resumeState.get("materialBatchKeysCompleted", []))
    factBatchKeysCompleted = set(resumeState.get("factBatchKeysCompleted", []))
    materialHandle, materialWriter = openWriter(destination / "material.csv", MATERIAL_FIELDS, canResume)
    mfgHandle, mfgWriter = openWriter(destination / "gpuMfgInfo.csv", MFG_FIELDS, canResume)
    testHandle, testWriter = openWriter(destination / "testInfo.csv", TEST_FIELDS, canResume)
    sensorHandle, sensorWriter = openWriter(destination / "testSensorData.csv", SENSOR_FIELDS, canResume)
    handlesByFile = {
        "material.csv": materialHandle,
        "gpuMfgInfo.csv": mfgHandle,
        "testInfo.csv": testHandle,
        "testSensorData.csv": sensorHandle,
    }

    def checkpoint(activeWrite: Mapping[str, Any] | None = None) -> None:
        if not resumeStatePath:
            return
        for handle in handlesByFile.values():
            handle.flush()
        resumeState.update({
            "status": "inProgress",
            "testTimeFilterVersion": TEST_TIME_FILTER_VERSION,
            "materialPrefixesCompleted": sorted(materialPrefixesCompleted),
            "materialBatchKeysCompleted": sorted(materialBatchKeysCompleted),
            "factBatchKeysCompleted": sorted(factBatchKeysCompleted),
            "counts": counts,
            "updatedAt": nowIso(),
        })
        if activeWrite:
            resumeState["activeWrite"] = dict(activeWrite)
        else:
            resumeState.pop("activeWrite", None)
        writeJsonAtomic(resumeStatePath, resumeState)

    rowsByPrefix: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in processRows:
        rowsByPrefix[str(row.get("prefix") or "")].append(row)
    try:
        for prefix, prefixRows in sorted(rowsByPrefix.items()):
            processBySn = {str(row.get("SN")): row for row in prefixRows}
            if prefix not in materialPrefixesCompleted:
                checkpoint({
                    "phase": "material",
                    "prefix": prefix,
                    "offsets": {"material.csv": materialHandle.tell()},
                })
                snsByWeek: dict[str, list[str]] = defaultdict(list)
                for row in prefixRows:
                    if row.get("materialWeek"):
                        snsByWeek[str(row["materialWeek"])].append(str(row.get("SN")))
                for week, serialNumbers in sorted(snsByWeek.items()):
                    tableName = f"{week}_material"
                    if not WEEK_TABLE_PATTERN.fullmatch(tableName):
                        continue
                    table = quoteIdentifier(tableName)
                    materialIndex = preferredColumnIndex(database122, tableName, "nvsn")
                    materialIndexHint = f" FORCE INDEX ({quoteIdentifier(materialIndex)})" if materialIndex else ""
                    for serialBatch in chunks(sorted(set(serialNumbers)), 50):
                        materialBatchKey = factBatchKey(f"{prefix}:{week}", serialBatch)
                        if materialBatchKey in materialBatchKeysCompleted:
                            continue
                        checkpoint({
                            "phase": "material",
                            "prefix": prefix,
                            "week": week,
                            "batchKey": materialBatchKey,
                            "offsets": {"material.csv": materialHandle.tell()},
                        })
                        materialIds = [
                            int(row["materialId"])
                            for row in optionalQuery(
                                database122,
                                f"SELECT id AS materialId FROM {table}{materialIndexHint} "
                                f"WHERE nvsn IN ({placeholders(len(serialBatch))})",
                                serialBatch,
                                tableName,
                            )
                        ]
                        materialSql = lambda count: (
                            "SELECT nvsn AS SN,facility,nvpn,componentPN,componentMPN,componentType,"
                            "dateCode,lotCode,vendor,location,qty,componentSN,coo,startTime "
                            f"FROM {table} FORCE INDEX (`PRIMARY`) WHERE id IN ({placeholders(count)})"
                        )
                        for facts in adaptiveRelationQueries(
                            database122, sorted(set(materialIds)), materialSql, tableName, batchSize,
                        ):
                            for fact in facts:
                                processRow = processBySn.get(str(fact.get("SN") or ""))
                                if processRow:
                                    writeFact(materialWriter, MATERIAL_FIELDS, {**commonFact(processRow, cohort, tableName), **fact, "materialWeek": week})
                                    counts["material.csv"] += 1
                        materialBatchKeysCompleted.add(materialBatchKey)
                        checkpoint()
                materialPrefixesCompleted.add(prefix)
                checkpoint()
            mfgName = f"{prefix}_gpuMfgInfo"
            testName = f"{prefix}_testInfo"
            sensorName = f"{prefix}_testParametric_sensor"
            mfgTable, testTable = quoteIdentifier(mfgName), quoteIdentifier(testName)
            sensorTable = quoteIdentifier(sensorName)
            mfgErrorIndex = (
                preferredCompositeIndex(database50, mfgName, "serialNumber", "errorCode")
                or preferredColumnIndex(database50, mfgName, "serialNumber")
            )
            mfgStationIndex = (
                preferredCompositeIndex(database50, mfgName, "serialNumber", "station")
                or preferredColumnIndex(database50, mfgName, "serialNumber")
            )
            columns = tableColumns(database50, testName)
            testQueryIndex = (
                preferredCompositeIndex(database50, testName, "serialNumber", "station")
                or preferredColumnIndex(database50, testName, "serialNumber")
            )
            sensorTestIndex = preferredColumnIndex(database50, sensorName, "testInfoId")
            mfgErrorIndexHint = f" FORCE INDEX ({quoteIdentifier(mfgErrorIndex)})" if mfgErrorIndex else ""
            mfgStationIndexHint = f" FORCE INDEX ({quoteIdentifier(mfgStationIndex)})" if mfgStationIndex else ""
            testIndexHint = f" FORCE INDEX ({quoteIdentifier(testQueryIndex)})" if testQueryIndex else ""
            sensorIndexHint = f" FORCE INDEX ({quoteIdentifier(sensorTestIndex)})" if sensorTestIndex else ""
            optionalColumns = [name for name in ("recordKey", "mfgLogFile", "parentTestSeq", "dieKey", "perfPoint") if name in columns]
            testSelect = [
                "id AS testInfoId", "serialNumber AS SN", "station AS testStation", "testName",
                "testNum", "testSeq", "testID", "runId", "gpuIndex",
                "errorCode AS testErrorCode", "startTime", "endTime",
            ] + [quoteIdentifier(name) for name in optionalColumns]
            for batch in chunks(sorted(processBySn), batchSize):
                batchKey = factBatchKey(prefix, batch)
                if batchKey in factBatchKeysCompleted:
                    continue
                checkpoint({
                    "phase": "facts",
                    "prefix": prefix,
                    "batchKey": batchKey,
                    "offsets": {
                        filename: handlesByFile[filename].tell()
                        for filename in ("gpuMfgInfo.csv", "testInfo.csv", "testSensorData.csv")
                    },
                })
                mfgById = {}
                mfgIds = {
                    int(row["gpuMfgInfoId"])
                    for row in optionalQuery(
                        database50,
                        f"SELECT id AS gpuMfgInfoId FROM {mfgTable}{mfgErrorIndexHint} "
                        f"WHERE serialNumber IN ({placeholders(len(batch))}) "
                        f"AND errorCode IN ({placeholders(len(FOCUSED_ERROR_CODES))})",
                        [*batch, *sorted(FOCUSED_ERROR_CODES)],
                        mfgName,
                    )
                }
                mfgIds.update(
                    int(row["gpuMfgInfoId"])
                    for row in optionalQuery(
                        database50,
                        f"SELECT id AS gpuMfgInfoId FROM {mfgTable}{mfgStationIndexHint} "
                        f"WHERE serialNumber IN ({placeholders(len(batch))}) AND station=%s",
                        [*batch, FOCUSED_GPU_MFG_STATION],
                        mfgName,
                    )
                )
                mfgSelect = (
                    "id AS gpuMfgInfoId,serialNumber AS SN,station AS Station,runId,errorCode,gpuIndex"
                )
                for fact in boundedPrimaryKeyRows(
                    database50, sorted(mfgIds), mfgSelect, mfgName, "gpuMfgInfoId", batchSize,
                ):
                    mfgId = str(fact.get("gpuMfgInfoId") or "")
                    processRow = processBySn.get(str(fact.get("SN") or ""))
                    if not processRow or not mfgId or mfgId in mfgById:
                        continue
                    output = {**commonFact(processRow, cohort, mfgName), **fact, "gpuIndex": normalizeGpuIndex(fact.get("gpuIndex")), "deviceType": deviceType(fact.get("gpuIndex"))}
                    mfgById[mfgId] = output
                    writeFact(mfgWriter, MFG_FIELDS, output)
                    counts["gpuMfgInfo.csv"] += 1
                testsById = {}
                focusedPredicate, focusedParameters = focusedTestPredicate()
                candidateRows = optionalQuery(
                    database50,
                    f"SELECT id AS testInfoId "
                    f"FROM {testTable}{testIndexHint} WHERE serialNumber IN ({placeholders(len(batch))}) "
                    f"AND {focusedPredicate}",
                    [*batch, *focusedParameters],
                    testName,
                )
                candidateIds = sorted({int(row["testInfoId"]) for row in candidateRows})
                if candidateIds:
                    testSql = lambda count: (
                        f"SELECT {', '.join(testSelect)} FROM {testTable} FORCE INDEX (`PRIMARY`) "
                        f"WHERE id IN ({placeholders(count)})"
                    )
                    for facts in adaptiveRelationQueries(
                        database50, candidateIds, testSql, testName, batchSize,
                    ):
                        for fact in facts:
                            processRow = processBySn.get(str(fact.get("SN") or ""))
                            if (
                                not processRow
                                or not testMatchesProcessTime(fact, processRow, cohort)
                                or str(fact.get("testStation") or "") not in FOCUSED_TEST_STATIONS
                                or str(fact.get("testName") or "") not in FOCUSED_TEST_NAMES
                                or str(fact.get("testID") or "") != FOCUSED_TEST_ID
                                or str(fact.get("perfPoint") or "") != FOCUSED_PERF_POINT
                            ):
                                continue
                            output = {**commonFact(processRow, cohort, testName), **fact, "gpuIndex": normalizeGpuIndex(fact.get("gpuIndex")), "deviceType": deviceType(fact.get("gpuIndex"))}
                            output["testExecutionKey"] = testExecutionKey(output)
                            testsById[str(fact.get("testInfoId"))] = output
                            writeFact(testWriter, TEST_FIELDS, output)
                            counts["testInfo.csv"] += 1
                sensorByKey = {}
                sensorSql = lambda count: (
                    "SELECT testInfoId,sensor_name AS sensorName,min_val AS GPU_MIN,"
                    "avg_val AS gpu_AVG,max_val AS GPU_MAX "
                    f"FROM {sensorTable}{sensorIndexHint} WHERE testInfoId IN ({placeholders(count)}) "
                    "AND LOWER(sensor_name) IN ('gpuavg','gpuoffsetmax')"
                )
                for facts in adaptiveRelationQueries(database50, list(testsById), sensorSql, sensorName, batchSize):
                    for fact in facts:
                        testId = str(fact.get("testInfoId") or "")
                        canonicalName = canonicalSensorName(fact.get("sensorName"))
                        if testId not in testsById or not canonicalName:
                            continue
                        key = (testId, canonicalName)
                        current = sensorByKey.get(key)
                        if current is None or str(fact.get("sensorName") or "") == canonicalName:
                            sensorByKey[key] = {**fact, "sensorName": canonicalName}
                for (testId, _), sensor in sorted(sensorByKey.items()):
                    writeFact(sensorWriter, SENSOR_FIELDS, {**testsById[testId], **sensor})
                    counts["testSensorData.csv"] += 1
                factBatchKeysCompleted.add(batchKey)
                checkpoint()
    finally:
        for handle in handlesByFile.values():
            handle.close()
    counts["GpuMfgNvlink.csv"] = writeGpuMfgNvlinkCsv(
        database50,
        destination,
        destination / "nvlinkExtractionCheckpoint.json",
    )
    counts[FOCUSED_FILENAME] = writeFocusedParametricCsv(destination)
    counts[FOCUSED_ERROR_CODE_FILENAME] = writeFocusedErrorCodeCsv(destination)
    counts[GPU_MFG_PARAMETRIC_FILENAME] = writeGpuMfgParametricCsv(destination)
    for legacyFilename in LEGACY_FOCUSED_FILENAMES:
        (destination / legacyFilename).unlink(missing_ok=True)
    if resumeStatePath:
        resumeState.update({"status": "complete", "counts": counts, "completedAt": nowIso(), "updatedAt": nowIso()})
        resumeState.pop("activeWrite", None)
        writeJsonAtomic(resumeStatePath, resumeState)
    return counts

def fileMetadata(directory: Path) -> dict[str, Any]:
    return {name: {"bytes": (directory / name).stat().st_size, "sha256": sha256File(directory / name)} for name in FACT_FILES}


def currentDirectoryFor(outputDirectory: Path) -> Path:
    currentDirectory = outputDirectory / "current"
    currentDirectory.mkdir(parents=True, exist_ok=True)
    for filename in (*FACT_FILES, "currentExtractionCheckpoint.json"):
        legacyPath = outputDirectory / filename
        currentPath = currentDirectory / filename
        if legacyPath.exists() and not currentPath.exists():
            legacyPath.replace(currentPath)
    return currentDirectory


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-date", default=date.today().isoformat())
    parser.add_argument("--output-root", type=Path, default=ROOT)
    parser.add_argument("--state-directory", type=Path)
    parser.add_argument("--baseline-cap", type=int, default=DEFAULT_BASELINE_CAP)
    parser.add_argument("--progress-threshold", type=float, default=DEFAULT_PROGRESS_THRESHOLD)
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--workorder", action="append", default=[])
    parser.add_argument("--business-date-report", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--nvlink-only", action="store_true")
    parser.add_argument("--gpu-mfg-parametric-only", action="store_true")
    parser.add_argument("--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    return parser


def runNvlinkBackfill(args: argparse.Namespace) -> int:
    targetDate = date.fromisoformat(args.target_date)
    outputRoot = args.output_root.resolve()
    stateDirectory = (args.state_directory or outputRoot / "dailyState").resolve()
    outputDirectory = outputRoot / targetDate.isoformat()
    manifestPath = outputDirectory / "extractionManifest.json"
    manifest = loadJson(manifestPath)
    if manifest.get("status") != "complete":
        raise RuntimeError(f"Completed extraction manifest not found: {manifestPath}")
    stateDirectory.mkdir(parents=True, exist_ok=True)
    with (stateDirectory / ".extractDataTask.lock").open("a+") as lockHandle:
        try:
            fcntl.flock(lockHandle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Another extraction process is active")
        previousFiles = manifest.get("files")
        counts = dict(manifest.get("counts") or {})
        with Database(DatabaseConfig(HOST_50), "db50") as database50:
            for cohort, directoryName, checkpointName in (
                ("Current", "current", "currentExtractionCheckpoint.json"),
                ("Baseline", "baseline", "baselineExtractionCheckpoint.json"),
            ):
                destination = outputDirectory / directoryName
                rowCount = writeGpuMfgNvlinkCsv(
                    database50,
                    destination,
                    destination / "nvlinkExtractionCheckpoint.json",
                )
                cohortCounts = dict(counts.get(cohort) or {})
                parametricRowCount = writeGpuMfgParametricCsv(destination)
                cohortCounts["GpuMfgNvlink.csv"] = rowCount
                cohortCounts[GPU_MFG_PARAMETRIC_FILENAME] = parametricRowCount
                counts[cohort] = cohortCounts
                checkpointPath = destination / checkpointName
                checkpoint = loadJson(checkpointPath)
                checkpointCounts = dict(checkpoint.get("counts") or {})
                checkpointCounts["GpuMfgNvlink.csv"] = rowCount
                checkpointCounts[GPU_MFG_PARAMETRIC_FILENAME] = parametricRowCount
                checkpoint.update({
                    "counts": checkpointCounts,
                    "nvlinkExtractionVersion": NVLINK_EXTRACTION_VERSION,
                    "gpuMfgParametricExtractionVersion": GPU_MFG_PARAMETRIC_EXTRACTION_VERSION,
                    "updatedAt": nowIso(),
                })
                writeJsonAtomic(checkpointPath, checkpoint)
        files = {
            "Current": fileMetadata(outputDirectory / "current"),
            "Baseline": fileMetadata(outputDirectory / "baseline"),
        }
        dataChanged = previousFiles != files
        manifest.update({
            "schemaVersion": "2.6",
            "generatedAt": nowIso(),
            "dataChanged": dataChanged,
            "counts": counts,
            "files": files,
            "nvlinkRule": {
                "source": "*_gpuMfg_nvlink",
                "joinKey": "gpuMfgInfoId",
                "fields": ["link_id", "lane", "metric_name", "value_float"],
                "queryRule": "bounded gpuMfgInfoId index ranges; exact retained-parent filtering",
            },
            "gpuMfgParametricRule": {
                "station": FOCUSED_GPU_MFG_STATION,
                "sensorNames": list(FOCUSED_GPU_MFG_SENSOR_NAMES.values()),
                "componentPN": FOCUSED_COMPONENT_PN,
                "source": "GpuMfgNvlink.csv",
                "output": GPU_MFG_PARAMETRIC_FILENAME,
                "joinRule": "filter retained parents by prefix+SN and station; aggregate value_float MIN/AVG/MAX by prefix+gpuMfgInfoId+metric_name",
            },
        })
        if dataChanged:
            manifest["revision"] = int(manifest.get("revision", 1)) + 1
            manifest["revisionReason"] = "nvlinkBackfill"
            (outputDirectory / "reportManifest.json").unlink(missing_ok=True)
        writeJsonAtomic(manifestPath, manifest)
        writeJsonAtomic(stateDirectory / "lastExtractionRun.json", {
            "status": "complete",
            "targetDate": targetDate.isoformat(),
            "outputDirectory": str(outputDirectory),
            "dataChanged": dataChanged,
            "revision": manifest.get("revision"),
            "revisionReason": manifest.get("revisionReason"),
            "generatedAt": nowIso(),
        })
    return 0



def runGpuMfgParametricBackfill(args: argparse.Namespace) -> int:
    targetDate = date.fromisoformat(args.target_date)
    outputRoot = args.output_root.resolve()
    stateDirectory = (args.state_directory or outputRoot / "dailyState").resolve()
    outputDirectory = outputRoot / targetDate.isoformat()
    manifestPath = outputDirectory / "extractionManifest.json"
    manifest = loadJson(manifestPath)
    if manifest.get("status") != "complete":
        raise RuntimeError(f"Completed extraction manifest not found: {manifestPath}")
    stateDirectory.mkdir(parents=True, exist_ok=True)
    with (stateDirectory / ".extractDataTask.lock").open("a+") as lockHandle:
        try:
            fcntl.flock(lockHandle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Another extraction process is active")
        previousFiles = manifest.get("files")
        counts = dict(manifest.get("counts") or {})
        for cohort, directoryName, checkpointName in (
            ("Current", "current", "currentExtractionCheckpoint.json"),
            ("Baseline", "baseline", "baselineExtractionCheckpoint.json"),
        ):
            destination = outputDirectory / directoryName
            nvlinkState = loadJson(destination / "nvlinkExtractionCheckpoint.json")
            if nvlinkState.get("status") != "complete":
                raise RuntimeError(f"NVLink extraction is not complete for {cohort}")
            rowCount = writeGpuMfgParametricCsv(destination)
            cohortCounts = dict(counts.get(cohort) or {})
            cohortCounts[GPU_MFG_PARAMETRIC_FILENAME] = rowCount
            counts[cohort] = cohortCounts
            checkpointPath = destination / checkpointName
            checkpoint = loadJson(checkpointPath)
            checkpointCounts = dict(checkpoint.get("counts") or {})
            checkpointCounts[GPU_MFG_PARAMETRIC_FILENAME] = rowCount
            checkpoint.update({
                "counts": checkpointCounts,
                "gpuMfgParametricExtractionVersion": GPU_MFG_PARAMETRIC_EXTRACTION_VERSION,
                "updatedAt": nowIso(),
            })
            writeJsonAtomic(checkpointPath, checkpoint)
        files = {
            "Current": fileMetadata(outputDirectory / "current"),
            "Baseline": fileMetadata(outputDirectory / "baseline"),
        }
        dataChanged = previousFiles != files
        manifest.update({
            "schemaVersion": "2.6",
            "generatedAt": nowIso(),
            "dataChanged": dataChanged,
            "counts": counts,
            "files": files,
            "gpuMfgParametricRule": {
                "station": FOCUSED_GPU_MFG_STATION,
                "sensorNames": list(FOCUSED_GPU_MFG_SENSOR_NAMES.values()),
                "componentPN": FOCUSED_COMPONENT_PN,
                "source": "GpuMfgNvlink.csv",
                "output": GPU_MFG_PARAMETRIC_FILENAME,
                "joinRule": "filter retained parents by prefix+SN and station; aggregate value_float MIN/AVG/MAX by prefix+gpuMfgInfoId+metric_name",
            },
        })
        if dataChanged:
            manifest["revision"] = int(manifest.get("revision", 1)) + 1
            manifest["revisionReason"] = "gpuMfgParametricBackfill"
            (outputDirectory / "reportManifest.json").unlink(missing_ok=True)
        writeJsonAtomic(manifestPath, manifest)
        writeJsonAtomic(stateDirectory / "lastExtractionRun.json", {
            "status": "complete",
            "targetDate": targetDate.isoformat(),
            "outputDirectory": str(outputDirectory),
            "dataChanged": dataChanged,
            "revision": manifest.get("revision"),
            "revisionReason": manifest.get("revisionReason"),
            "generatedAt": nowIso(),
        })
    return 0

def runExtraction(args: argparse.Namespace) -> int:
    targetDate = date.fromisoformat(args.target_date)
    businessDateReport = bool(args.business_date_report)
    isHistoricalDate = targetDate < date.today()
    if args.baseline_cap <= 0 or not 0 < args.progress_threshold <= 1 or args.batch_size <= 0:
        raise ValueError("Invalid cap, progress threshold, or batch size")
    outputRoot = args.output_root.resolve()
    stateDirectory = (args.state_directory or outputRoot / "dailyState").resolve()
    stateDirectory.mkdir(parents=True, exist_ok=True)
    statePath = stateDirectory / "extractionState.json"
    lastRunPath = stateDirectory / "lastExtractionRun.json"
    with (stateDirectory / ".extractDataTask.lock").open("a+") as lockHandle:
        try:
            fcntl.flock(lockHandle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            LOGGER.info("Another extraction process is active")
            return 0
        state = loadJson(statePath, {"lastYieldRowId": 0, "pendingWorkOrders": [], "completedWorkOrders": [], "promotedDates": []})
        promoteCompletedOutputs(outputRoot, stateDirectory, targetDate, state)
        with Database(DatabaseConfig(HOST_50), "db50") as database50, Database(DatabaseConfig(HOST_122), "db122") as database122:
            explicit = [item.strip() for value in args.workorder for item in value.split(",") if item.strip()]
            if explicit:
                workorders = sorted(set(explicit))
            elif businessDateReport:
                workorders = workordersForBusinessDate(database50, targetDate)
            else:
                workorders = detectWorkorders(database50, state, targetDate)
            firstPbrByWorkorder: dict[str, Any] = {}
            if businessDateReport:
                candidateWorkorders = list(workorders)
                workorders, firstPbrByWorkorder = newWorkordersForBusinessDate(
                    database50, workorders, targetDate, args.batch_size,
                )
                excluded = sorted(set(candidateWorkorders) - set(workorders))
                if excluded:
                    LOGGER.info("Excluded %d WorkOrders whose first PBR date is not %s", len(excluded), targetDate)
            if not businessDateReport:
                writeJsonAtomic(statePath, state)
            if not workorders and not businessDateReport:
                writeJsonAtomic(lastRunPath, {"status": "noNewWorkOrder", "targetDate": targetDate.isoformat(), "generatedAt": nowIso()})
                return 0
            sourceWorkorders = list(workorders)
            yieldRows = fetchYieldRows(database50, workorders, args.batch_size)
            yieldByWorkorder = representativeYieldRows(yieldRows)
            for workorder, firstPbrDate in firstPbrByWorkorder.items():
                if workorder in yieldByWorkorder:
                    yieldByWorkorder[workorder]["PBR_BuiltDate"] = firstPbrDate
            workordersByPrefix: dict[str, list[str]] = defaultdict(list)
            ignoredWorkorders = []
            excludedProductWorkorders = []
            for workorder in workorders:
                yieldRow = yieldByWorkorder.get(workorder, {})
                prefix = productPrefix(yieldRow.get("PN699"), yieldRow.get("Product"))
                if prefix in TARGET_PRODUCT_PREFIXES:
                    workordersByPrefix[prefix].append(workorder)
                elif prefix:
                    excludedProductWorkorders.append(workorder)
                else:
                    ignoredWorkorders.append(workorder)
            if ignoredWorkorders and not businessDateReport:
                pending = set(state.get("pendingWorkOrders", []))
                pending.difference_update(ignoredWorkorders)
                state["pendingWorkOrders"] = sorted(pending)
                state["ignoredNonParametricWorkOrders"] = sorted(set(state.get("ignoredNonParametricWorkOrders", [])) | set(ignoredWorkorders))
                writeJsonAtomic(statePath, state)
            workorders = sorted(workorder for values in workordersByPrefix.values() for workorder in values)
            if not workorders and not businessDateReport:
                writeJsonAtomic(lastRunPath, {"status": "noEligibleParametricWorkOrder", "targetDate": targetDate.isoformat(), "ignoredWorkOrders": ignoredWorkorders, "generatedAt": nowIso()})
                return 0
            processRows = []
            for prefix, prefixWorkorders in sorted(workordersByPrefix.items()):
                processRows.extend(fetchProcessRows(database122, prefixWorkorders, args.batch_size, [prefix]))
            currentRows = enrichProcessRows(processRows, yieldByWorkorder)
            progress = calculateProgress(database50, currentRows, args.batch_size, args.progress_threshold) if not isHistoricalDate else []
            progressedWorkorders = {str(row.get("WorkOrder")) for row in progress}
            missingWorkorders = sorted(set(workorders) - progressedWorkorders) if not isHistoricalDate else []
            if not isHistoricalDate and workorders and (not progress or missingWorkorders or not all(bool(row["ready"]) for row in progress)):
                writeJsonAtomic(lastRunPath, {"status": "waitingForEightyPercent", "targetDate": targetDate.isoformat(), "pendingWorkOrders": workorders, "missingProcessWorkOrders": missingWorkorders, "progress": progress, "generatedAt": nowIso()})
                return 3
            outputDirectory = outputRoot / targetDate.isoformat()
            manifestPath = outputDirectory / "extractionManifest.json"
            existingManifest = loadJson(manifestPath) if manifestPath.exists() else {}
            sameWorkorders = set(existingManifest.get("workOrders", existingManifest.get("newWorkOrders", []))) == set(workorders)
            if existingManifest.get("status") == "complete" and sameWorkorders and not args.force and not businessDateReport:
                writeJsonAtomic(lastRunPath, {"status": "complete", "outputDirectory": str(outputDirectory), "reused": True, "generatedAt": nowIso()})
                return 0
            baselineDirectory = outputDirectory / "baseline"
            currentDirectory = currentDirectoryFor(outputDirectory)
            baselineCheckpointPath = baselineDirectory / "baselineExtractionCheckpoint.json"
            baselineCheckpoint = loadJson(baselineCheckpointPath) if baselineCheckpointPath.exists() else {}
            if (
                baselineCheckpoint.get("status") in {"inProgress", "complete"}
                and baselineCheckpoint.get("baseFilesComplete")
                and (baselineDirectory / "workOrderSN.csv").exists()
            ):
                baselineRows = readCsv(baselineDirectory / "workOrderSN.csv")
                LOGGER.info("Locked Baseline cohort to %d checkpointed SN", len(baselineRows))
            else:
                baselineRows = selectBaseline(
                    database50, database122, currentRows, args.baseline_cap, targetDate, args.batch_size,
                )
            focusedTestIdsByPrefix: dict[str, set[int]] = {}
            currentCounts = extractFacts(
                database50, database122, currentDirectory, currentRows, "Current", args.batch_size,
                currentDirectory / "currentExtractionCheckpoint.json", focusedTestIdsByPrefix,
            )
            baselineCounts = extractFacts(
                database50, database122, baselineDirectory, baselineRows, "Baseline", args.batch_size,
                baselineCheckpointPath, focusedTestIdsByPrefix,
            )
            files = {"Current": fileMetadata(currentDirectory), "Baseline": fileMetadata(baselineDirectory)}
            previousSourceWorkorders = set(existingManifest.get("sourceWorkOrders", existingManifest.get("workOrders", existingManifest.get("newWorkOrders", []))))
            currentSourceWorkorders = set(sourceWorkorders)
            addedWorkorders = sorted(currentSourceWorkorders - previousSourceWorkorders)
            removedWorkorders = sorted(previousSourceWorkorders - currentSourceWorkorders)
            sourceDataChanged = existingManifest.get("files") != files
            dataChanged = (
                existingManifest.get("status") != "complete"
                or bool(addedWorkorders)
                or bool(removedWorkorders)
                or sourceDataChanged
            )
            sourceMaximumYieldId = int(database50.query("SELECT COALESCE(MAX(id),0) AS maximumId FROM WorkOrderYieldOplus")[0]["maximumId"])
            checkedAt = nowIso()
            if not dataChanged:
                reportMode = "businessDateSnapshot" if businessDateReport else "incrementalArrival"
                if businessDateReport:
                    businessReports = dict(state.get("businessReports", {}))
                    businessReports[targetDate.isoformat()] = {
                        "status": "complete", "lastCheckedAt": checkedAt, "dataChanged": False,
                        "revision": int(existingManifest.get("revision", 1) or 1),
                        "workOrderCount": len(workorders), "sourceWorkOrderCount": len(sourceWorkorders),
                        "sourceMaxYieldRowId": sourceMaximumYieldId,
                    }
                    state["businessReports"] = businessReports
                    writeJsonAtomic(statePath, state)
                writeJsonAtomic(lastRunPath, {
                    "status": "complete", "reportMode": reportMode, "targetDate": targetDate.isoformat(),
                    "outputDirectory": str(outputDirectory), "reused": True, "dataChanged": False,
                    "revision": int(existingManifest.get("revision", 1) or 1),
                    "workOrderCount": len(workorders), "sourceWorkOrderCount": len(sourceWorkorders),
                    "sourceMaxYieldRowId": sourceMaximumYieldId, "generatedAt": checkedAt,
                })
                return 0
            previousRevision = int(existingManifest.get("revision", 0) or 0)
            revision = previousRevision + 1 if existingManifest.get("status") == "complete" else 1
            historicalReport = businessDateReport and isHistoricalDate
            if existingManifest.get("status") != "complete":
                revisionReason = "historicalBackfill" if historicalReport else "initialReport"
            elif addedWorkorders and historicalReport:
                revisionReason = "delayedWorkOrder"
            else:
                revisionReason = "sourceDataRefresh"
            reportManifestPath = outputDirectory / "reportManifest.json"
            if reportManifestPath.exists():
                reportManifestPath.unlink()
            currentByKey: dict[str, int] = defaultdict(int)
            baselineByKey: dict[str, int] = defaultdict(int)
            for row in currentRows:
                currentByKey[str(row.get("comparisonKey") or "")] += 1
            for row in baselineRows:
                baselineByKey[str(row.get("comparisonKey") or "")] += 1
            manifest = {
                "schemaVersion": "2.7", "status": "complete", "reportDate": targetDate.isoformat(),
                "generatedAt": checkedAt, "reportMode": "businessDateSnapshot" if businessDateReport else "incrementalArrival",
                "revision": revision, "revisionReason": revisionReason, "dataChanged": True,
                "sourceMaxYieldRowId": sourceMaximumYieldId,
                "sourceWorkOrders": sourceWorkorders, "workOrders": workorders, "newWorkOrders": workorders,
                "addedWorkOrders": addedWorkorders, "removedWorkOrders": removedWorkorders,
                "lateWorkOrders": addedWorkorders if historicalReport and existingManifest.get("status") == "complete" else [],
                "isLateRevision": bool(addedWorkorders) and historicalReport and existingManifest.get("status") == "complete",
                "noBusinessData": not sourceWorkorders, "noEligibleParametricData": not workorders,
                "ignoredNonParametricWorkOrders": ignoredWorkorders,
                "targetProductPrefixes": sorted(TARGET_PRODUCT_PREFIXES),
                "excludedOutOfScopeWorkOrders": excludedProductWorkorders,
                "sourceBusinessDates": sorted({str(row.get("historyEffectiveDate") or "")[:10] for row in currentRows if row.get("historyEffectiveDate")}),
                "comparisonDimension": ["PN699", "nvpn", "facility"],
                "baselineGlobalDistinctSnCap": args.baseline_cap,
                "baselinePrefixes": sorted({str(row.get("prefix") or "") for row in currentRows if row.get("prefix")}),
                "baselineRule": "newest globally distinct SN from current-day prefixes by PBR date strictly before reportDate; retain each selected SN's mapped WorkOrder",
                "currentRule": (
                    "all available actual SN from WorkOrders whose first PBR date equals the historical business date; test-progress threshold not applied"
                    if isHistoricalDate else
                    "all actual SN after every WorkOrder reaches tested-SN/process-SN threshold"
                ),
                "currentCapApplied": False, "progressThreshold": args.progress_threshold, "progress": progress,
                "currentDistinctSN": len({str(row.get("SN")) for row in currentRows}),
                "baselineDistinctSN": len({str(row.get("SN")) for row in baselineRows}),
                "currentByComparisonKey": dict(currentByKey), "baselineByComparisonKey": dict(baselineByKey),
                "cpuRule": "raw facts retain gpuIndex=100; GPU analysis excludes CPU and UNKNOWN",
                "sourceRouting": {
                    "10.22.24.122": ["*_process", "*_material"],
                    "10.23.200.50": ["WorkOrderYieldOplus", "*_gpuMfgInfo", "*_gpuMfg_nvlink", "*_gpuMfg_sensor", "*_testInfo", "*_testParametric_sensor"],
                },
                "timeAssociationRule": {
                    "Current": "testInfo.startTime/endTime are MLE GpuSummary run windows; include when startTime >= selected WorkOrder MIN(process.startTime); PBR_BuiltDate only attributes the report",
                    "Baseline": "retained historical rule: testInfo.startTime calendar date equals historyEffectiveDate",
                    "Sensor": "inherits the retained TestInfo association through testInfoId",
                },
                "focusedParametricRule": {
                    "testStations": list(FOCUSED_TEST_STATIONS),
                    "testNames": list(FOCUSED_TEST_NAMES),
                    "testID": FOCUSED_TEST_ID,
                    "perfPoint": FOCUSED_PERF_POINT,
                    "sensorNames": list(FOCUSED_SENSOR_NAMES.values()),
                    "processStation": FOCUSED_PROCESS_STATION,
                    "componentPN": FOCUSED_COMPONENT_PN,
                    "output": FOCUSED_FILENAME,
                    "joinRule": "inner match by prefix+SN; Sensor values pivot by prefix+testInfoId",
                },
                "focusedErrorCodeRule": {
                    "errorCodes": sorted(FOCUSED_ERROR_CODES),
                    "errorCodeComponentPNs": dict(sorted(FOCUSED_ERROR_COMPONENT_PNS.items())),
                    "output": FOCUSED_ERROR_CODE_FILENAME,
                    "joinRule": "inner match gpuMfgInfo and the PCB PN mapped to its errorCode by prefix+SN; one row per matching gpuMfgInfo row",
                },
                "gpuMfgParametricRule": {
                    "station": FOCUSED_GPU_MFG_STATION,
                    "sensorNames": list(FOCUSED_GPU_MFG_SENSOR_NAMES.values()),
                    "componentPN": FOCUSED_COMPONENT_PN,
                    "source": "GpuMfgNvlink.csv",
                    "output": GPU_MFG_PARAMETRIC_FILENAME,
                    "joinRule": "filter retained parents by prefix+SN and station; aggregate value_float MIN/AVG/MAX by prefix+gpuMfgInfoId+metric_name",
                },
                "testTimeFilterVersion": TEST_TIME_FILTER_VERSION,
                "counts": {"Current": currentCounts, "Baseline": baselineCounts},
                "files": files,
            }
            writeJsonAtomic(manifestPath, manifest)
            if businessDateReport:
                businessReports = dict(state.get("businessReports", {}))
                businessReports[targetDate.isoformat()] = {
                    "status": "complete", "lastCheckedAt": checkedAt, "dataChanged": True,
                    "revision": revision, "revisionReason": revisionReason,
                    "workOrderCount": len(workorders), "sourceWorkOrderCount": len(sourceWorkorders),
                    "sourceMaxYieldRowId": sourceMaximumYieldId,
                }
                state["businessReports"] = businessReports
            else:
                state["lastSuccessfulExtractionDate"] = targetDate.isoformat()
            writeJsonAtomic(statePath, state)
            writeJsonAtomic(lastRunPath, {
                "status": "complete", "reportMode": manifest["reportMode"], "targetDate": targetDate.isoformat(),
                "outputDirectory": str(outputDirectory), "reused": False, "dataChanged": True,
                "revision": revision, "revisionReason": revisionReason,
                "workOrderCount": len(workorders), "sourceWorkOrderCount": len(sourceWorkorders),
                "addedWorkOrders": addedWorkorders, "removedWorkOrders": removedWorkorders,
                "lateWorkOrders": manifest["lateWorkOrders"], "noBusinessData": not sourceWorkorders,
                "sourceMaxYieldRowId": sourceMaximumYieldId, "generatedAt": checkedAt,
            })
            return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = buildParser().parse_args(argv)
    logging.basicConfig(level=getattr(logging, args.log_level), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        if args.gpu_mfg_parametric_only:
            return runGpuMfgParametricBackfill(args)
        return runNvlinkBackfill(args) if args.nvlink_only else runExtraction(args)
    except Exception:
        LOGGER.exception("Daily extraction failed")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
