#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==========================================================
sfcProcessParser.py
SFC Process file ETL (refactor V1.0)
==========================================================

Business rules (UNCHANGED — preserved bit-for-bit per Principle #1):
    - Field mapping: 35 fields (incl. iteration/iterationFlg/LPY/APY defaults).
    - Validation: NVPN must yield a non-empty product via extractProduct().
    - Dedup: (nvsn, station, startTime).
    - Grouping: by product (from NVPN).
    - Target table: {product}_process (dynamic table creation).
    - History recompute: Fast Path / Full Path with FPY/LPY/APY rules
      verbatim from the previous implementation.

Refactor notes:
    - No business logic changes.
    - Uses Common new-name facades: Logger / ConfigManager / SecurityUtils /
      TableManager. Legacy names remain importable from SFCParserCommon.
    - Class renamed to `SfcProcessParser`; the legacy `ProcessEtl` symbol is
      preserved as a backward-compatible alias.
    - `alignColumnOrder` and `PROCESS_COLUMN_ORDER` are retained verbatim
      (no external reference verified -> keep per Principle #4).
==========================================================
"""

import os
import sys
import datetime
import traceback
from collections import defaultdict
from typing import Optional, List, Dict, Tuple

import pymysql

from SFCParserCommon import (
    # New unified facades
    Logger,
    ConfigManager,
    SecurityUtils,
    TableManager,
    # Existing public symbols still re-used
    SfcEtlBase,
    buildTablePool,
    tableExists,
    resolveMysqlConfig,
    DEFAULT_TARGET_DATABASE,
    isValidNvpn,
    normalizeNvpn,
    resolveNvpn,
)
from FilePathParser.FileUtility import workThroughDir

try:
    from sfcPerformanceMonitor import runSfcFileBatch
except ImportError:
    runSfcFileBatch = None

# Parser-local module logger (kept so external log filters that match on
# "SfcProcessParser" continue to work). All log calls go through Logger.<level>.
_LOG_NAME = "SfcProcessParser"
Logger.getLogger(_LOG_NAME)  # ensure registration


# ============================================================
# Field definitions (UNCHANGED)
# ============================================================

PROCESS_TEMP_CSV_FIELDS = (
    "csvFile", "recordTime", "nvsn", "nvpn", "facility", "lineName",
    "stationId", "station", "stationName", "startTime", "endTime",
    "result", "empId", "errorCode", "errorCodeDes", "ecid", "otherSn",
    "diag", "vbios", "interposer", "bin", "wo", "nvPbr", "testLogName",
    "da", "eco", "dispositionCode", "mfgPn", "flagName", "planningNvpn",
    "eol", "iteration", "iterationFlg", "errorCodeLPY", "errorCodeAPY",
)

PROCESS_LOAD_DATA_FIELDS = (
    "csvFile", "recordTime", "nvsn", "nvpn", "facility", "lineName",
    "stationId", "station", "stationName", "@startTime", "@endTime",
    "result", "empId", "errorCode", "errorCodeDes", "ecid", "otherSn",
    "diag", "vbios", "interposer", "bin", "wo", "nvPbr", "testLogName",
    "da", "eco", "dispositionCode", "mfgPn", "flagName", "planningNvpn",
    "eol", "iteration", "iterationFlg", "errorCodeLPY", "errorCodeAPY",
)

# Full-row update policy
PROCESS_MERGE_UPDATE_FIELDS_FULL = (
    "csvFile", "recordTime", "nvpn", "facility", "lineName", "stationId",
    "stationName", "result", "empId", "errorCode", "errorCodeDes", "ecid",
    "otherSn", "diag", "vbios", "interposer", "bin", "wo", "nvPbr",
    "testLogName", "da", "eco", "dispositionCode", "mfgPn", "flagName",
    "planningNvpn", "eol", "endTime", "iteration", "iterationFlg",
    "errorCodeLPY", "errorCodeAPY",
)

# Metrics-only duplicate update policy
PROCESS_MERGE_UPDATE_FIELDS_METRICS_ONLY = (
    "endTime", "iteration", "iterationFlg", "errorCodeLPY", "errorCodeAPY",
)

PROCESS_COLUMN_ORDER = (
    "id", "facility", "bin", "csvFile", "ecid", "station", "errorCode",
    "endTime", "vbios", "recordTime", "nvsn", "nvpn", "lineName",
    "stationId", "stationName", "startTime", "iteration", "iterationFlg",
    "result", "errorCodeAPY", "errorCodeLPY", "errorCodeDes", "otherSn",
    "diag", "interposer", "wo", "nvPbr", "testLogName", "da", "eco",
    "dispositionCode", "mfgPn", "flagName", "planningNvpn", "eol", "empId",
)

HISTORY_QUERY_FIELDS = [
    "id", "nvsn", "station", "startTime", "endTime", "errorCode",
    "iteration", "iterationFlg", "errorCodeLPY", "errorCodeAPY",
]

HISTORY_UPDATE_FIELDS = [
    "iteration", "iterationFlg", "errorCodeLPY", "errorCodeAPY",
]


# ============================================================
# Parser
# ============================================================

class SfcProcessParser(SfcEtlBase):
    """SFC Process file ETL."""

    flowType = "process"

    def __init__(
        self,
        mysqlConfig: Dict,
        database: str = DEFAULT_TARGET_DATABASE,
        **kwargs,
    ):
        super().__init__(mysqlConfig, database=database, **kwargs)
        # Sample-based schema by default (~100x faster).
        self.legacyTableBuildMode = ConfigManager.envBool(
            "SFC_PROCESS_LEGACY_TABLE_BUILD", False,
        )
        self.mysqlConfig = mysqlConfig

    # ------------------------------------------------------------
    # SfcEtlBase hooks: defaults / history fields
    # ------------------------------------------------------------

    # Process injects per-flow CSV defaults used by BatchWriter.writeChunk()
    # when a row lacks a given field (UNCHANGED defaults).
    def tempCsvDefaults(self) -> Dict[str, object]:
        return {"iteration": 0, "iterationFlg": "FPY"}

    # historyKeyFields() default in SfcEtlBase is already ("nvsn", "station"),
    # which matches the prior hard-coded behavior. We declare it explicitly
    # here for readability; behavior is identical.
    def historyKeyFields(self) -> Tuple[str, ...]:
        return ("nvsn", "station")

    # ------------------------------------------------------------
    # Required hook overrides (UNCHANGED business logic)
    # ------------------------------------------------------------

    def convertRow(self, rawRow: Dict, filename: str) -> Optional[Dict]:
        planningNvpn = normalizeNvpn(rawRow.get("PLANNING_NVPN"))
        nvpn = resolveNvpn(rawRow.get("NVPN"), planningNvpn)
        if not self.extractProduct(nvpn):
            return None

        errorCode = rawRow.get("ERRORCODE", "") or ""
        errorCodeDes = rawRow.get("ERRORCODE_DESCRIPTION")

        return {
            "csvFile":      SecurityUtils.sanitizeFilename(filename),
            "recordTime":   datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "nvsn":         rawRow.get("NVSN"),
            "nvpn":         nvpn,
            "facility":     filename.split("_")[0] if "_" in filename else "unknown",
            "lineName":     rawRow.get("LINE_NAME"),
            "stationId":    rawRow.get("STATIONID"),
            "station":      rawRow.get("STATION"),
            "stationName":  rawRow.get("STATIONNAME"),
            "startTime":    self.dateCache.parse(rawRow.get("START_TIME")),
            "endTime":      self.dateCache.parse(rawRow.get("END_TIME")),
            "result":       rawRow.get("RESULT"),
            "empId":        rawRow.get("EMPID") or rawRow.get("empId"),
            "errorCode":    errorCode if errorCode else None,
            "errorCodeDes": errorCodeDes[:200] if errorCodeDes else None,
            "ecid":         rawRow.get("ECID"),
            "otherSn":      rawRow.get("OTHER_SN"),
            "diag":         rawRow.get("DIAG"),
            "vbios":        rawRow.get("BIOS"),
            "interposer":   rawRow.get("INTERPOSER"),
            "bin":          rawRow.get("BIN"),
            "wo":           rawRow.get("WO"),
            "nvPbr":        rawRow.get("NVPBR"),
            "testLogName":  rawRow.get("TEST_LOG_NAME"),
            "da":           rawRow.get("DA"),
            "eco":          rawRow.get("ECO"),
            "dispositionCode": rawRow.get("BUILD_PHASE"),
            "mfgPn":        rawRow.get("MFG_PN"),
            "flagName":     rawRow.get("FLAG_NAME"),
            "planningNvpn": planningNvpn,
            "eol":          rawRow.get("EOL"),
            "iteration":    0,
            "iterationFlg": "FPY",
            "errorCodeLPY": "",
            "errorCodeAPY": "",
        }

    def dedupKey(self, row: Dict) -> tuple:
        return (row.get("nvsn"), row.get("station"), row.get("startTime"))

    def computeGroupKey(self, row: Dict) -> Optional[str]:
        return self.extractProduct(row.get("nvpn"))

    def targetTable(self, groupKey: str) -> str:
        """`{product}_process` via TableManager (sanitized)."""
        return TableManager.productTable(groupKey, "process")

    def tempCsvFields(self) -> tuple:
        return PROCESS_TEMP_CSV_FIELDS

    def mergeUpdateFields(self) -> tuple:
        mode = ConfigManager.envStr(
            "SFC_PROCESS_DUPLICATE_UPDATE_MODE", "full",
        )
        mode = str(mode).strip().lower()
        if mode == "full":
            return PROCESS_MERGE_UPDATE_FIELDS_FULL
        return PROCESS_MERGE_UPDATE_FIELDS_METRICS_ONLY

    def loadDataFieldsSql(self) -> str:
        return ",\n            ".join(PROCESS_LOAD_DATA_FIELDS)

    def computeMetrics(self, groupKey: str, rows: List[Dict]):
        # Deprecated; preserved to keep base-class contract.
        pass

    # ------------------------------------------------------------
    # History recompute (UNCHANGED — bit-for-bit)
    # ------------------------------------------------------------

    def recomputeHistory(
        self, groupKey: str, targetTable: str, currentRows: List[Dict],
    ):
        """
        Recompute iteration metrics; Fast Path when new rows append
        strictly after history.
        """
        if not currentRows:
            return

        recompute_mode = ConfigManager.envStr(
            "SFC_PROCESS_RECOMPUTE_MODE", "full",
        ).strip().lower()
        if recompute_mode in ("off", "none", "disabled"):
            Logger.info(
                "[%s] recomputeHistory skipped by SFC_PROCESS_RECOMPUTE_MODE=%s",
                groupKey, recompute_mode,
            )
            return

        keysToProcess = defaultdict(list)
        for row in currentRows:
            nvsn = row.get("nvsn")
            station = row.get("station")
            if nvsn and station:
                keysToProcess[(nvsn, station)].append(row)

        if not keysToProcess:
            return

        key_items = list(keysToProcess.items())
        max_keys_env = ConfigManager.envStr(
            "SFC_PROCESS_RECOMPUTE_MAX_KEYS", "",
        ).strip()
        if max_keys_env.isdigit():
            max_keys = max(1, int(max_keys_env))
            if len(key_items) > max_keys:
                Logger.info(
                    "[%s] recomputeHistory key limit active: %d -> %d",
                    groupKey, len(key_items), max_keys,
                )
                key_items = key_items[:max_keys]

        key_step_env = ConfigManager.envStr(
            "SFC_PROCESS_RECOMPUTE_KEY_STEP", "",
        ).strip()
        if key_step_env.isdigit():
            key_step = max(1, int(key_step_env))
            if key_step > 1 and len(key_items) > 1:
                orig = len(key_items)
                key_items = key_items[::key_step]
                Logger.info(
                    "[%s] recomputeHistory key step active: %d -> %d (step=%d)",
                    groupKey, orig, len(key_items), key_step,
                )

        Logger.info(
            "[%s] recomputeHistory: %d (nvsn, station) keys",
            groupKey, len(key_items),
        )

        fastPathCount = 0
        fullPathCount = 0
        totalUpdated = 0

        for (nvsn, station), currentSubRows in key_items:
            try:
                wasFastPath, updatedCount = self.recomputeOneKey(
                    targetTable, nvsn, station, currentSubRows,
                )
                if wasFastPath:
                    fastPathCount += 1
                else:
                    fullPathCount += 1
                totalUpdated += updatedCount
            except Exception as e:
                Logger.error(
                    "[%s] recomputeHistory failed for (%s, %s): %s",
                    groupKey, nvsn, station, e,
                )

        Logger.info(
            "[%s] recomputeHistory done: fastPath=%d, fullPath=%d, updated=%d",
            groupKey, fastPathCount, fullPathCount, totalUpdated,
        )

    # ------------------------------------------------------------
    # Dynamic table creation (UNCHANGED)
    # ------------------------------------------------------------

    def ensureTargetTable(self, tableName: str, sampleRows: List[Dict]):
        with self.tableEnsureLock:
            if tableName in self.ensuredTables:
                return

            try:
                from utilities.tablePool import SqlAlChemyTableType
            except ImportError:
                Logger.warn(
                    "AlChemyTablePool not available, skip ensureTargetTable"
                )
                self.ensuredTables.add(tableName)
                return

            pool = None
            try:
                rowsForSchema = (
                    sampleRows if self.legacyTableBuildMode
                    else (sampleRows[:2000] if sampleRows else None)
                )
                pool = buildTablePool(self.connectionPool)
                createdTable = pool.getTable(
                    dicts=rowsForSchema,
                    dbTable=tableName,
                    tableType=SqlAlChemyTableType.SFCPROCESS,
                )
                if createdTable is None:
                    raise RuntimeError(f"Failed to create table: {tableName}")
                if not tableExists(self.connectionPool, tableName):
                    raise RuntimeError(
                        f"Table {tableName} not found in "
                        f"{self.connectionPool.config['database']}"
                    )
                self.ensureEcidColumnLength(tableName, minLength=200)
                self.ensuredTables.add(tableName)
                Logger.info("Ensured process table: %s", tableName)
            finally:
                if pool is not None:
                    try:
                        pool.close()
                    except Exception:
                        pass

    def ensureEcidColumnLength(self, tableName: str, minLength: int = 200):
        tableQ = SecurityUtils.quoteIdentifier(tableName)
        with self.connectionPool.acquire() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(
                    """
                    SELECT character_maximum_length
                    FROM information_schema.columns
                    WHERE table_schema = DATABASE()
                      AND table_name = %s
                      AND column_name = 'ecid'
                    """,
                    (tableName,),
                )
                row = cursor.fetchone()
                if not row:
                    return

                currentLen = row[0]
                if currentLen is None or int(currentLen) >= int(minLength):
                    return

                cursor.execute(
                    f"ALTER TABLE {tableQ} MODIFY COLUMN `ecid` "
                    f"VARCHAR({int(minLength)}) NULL"
                )
                conn.commit()
                Logger.info(
                    "Expanded ecid length for %s: %s -> %s",
                    tableName, currentLen, minLength,
                )
            except Exception as e:
                try:
                    conn.rollback()
                except Exception:
                    pass
                Logger.warn(
                    "Failed expanding ecid length for %s: %s", tableName, e,
                )
            finally:
                cursor.close()

    # ------------------------------------------------------------
    # Business utilities (UNCHANGED — bit-for-bit)
    # ------------------------------------------------------------

    def extractProduct(self, nvpn: Optional[str]) -> Optional[str]:
        nvpn = normalizeNvpn(nvpn)
        if not isValidNvpn(nvpn):
            return None
        return nvpn.split("-")[1][1:]

    def computeIterationForGroup(self, processList: List[Dict]):
        sortedList = sorted(
            processList,
            key=lambda x: x.get("endTime") or datetime.datetime.min
        )

        errorCodeLPY = ""
        if len(sortedList) >= 1:
            lastError = sortedList[-1].get("errorCode") or ""
            errorCodeLPY = lastError[-40:] if len(lastError) > 40 else lastError

        errorCodeAPY = ""
        if len(sortedList) > 2:
            apyCodes = []
            for proc in sortedList[1:-1]:
                code = proc.get("errorCode")
                if code:
                    apyCodes.append(code)
            errorCodeAPY = ",".join(apyCodes)[:100]
        elif len(sortedList) == 2:
            secondCode = sortedList[1].get("errorCode")
            errorCodeAPY = secondCode if secondCode else ""
        elif len(sortedList) == 1:
            firstCode = sortedList[0].get("errorCode")
            errorCodeAPY = firstCode if firstCode else ""

        total = len(sortedList)
        for idx, row in enumerate(sortedList):
            row["iteration"] = idx
            if idx == 0:
                row["iterationFlg"] = "FPY"
            elif idx == total - 1 and total >= 2:
                row["iterationFlg"] = "LPY" if total >= 3 else "APY"
            else:
                row["iterationFlg"] = "APY"
            row["errorCodeLPY"] = errorCodeLPY
            row["errorCodeAPY"] = errorCodeAPY

    def recomputeOneKey(
        self, tableName: str, nvsn: str, station: str,
        currentRows: List[Dict],
    ) -> tuple:
        lock_mode = ConfigManager.envStr(
            "SFC_PROCESS_HISTORY_LOCK_MODE", "none",
        ).strip().lower()
        tableQ = SecurityUtils.quoteIdentifier(tableName)
        fieldsSql = ", ".join(
            SecurityUtils.quoteIdentifier(f) for f in HISTORY_QUERY_FIELDS
        )
        lock_sql = " FOR UPDATE" if lock_mode == "for_update" else ""
        sql = f"""
            SELECT {fieldsSql} FROM {tableQ}
            WHERE nvsn = %s AND station = %s
            ORDER BY endTime, id
            {lock_sql}
        """

        with self.connectionPool.acquire() as conn:
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            try:
                cursor.execute(sql, (nvsn, station))
                allRows = list(cursor.fetchall())
            finally:
                cursor.close()

        if not allRows:
            return (False, 0)

        if self.canFastPath(allRows, currentRows):
            updated = self.fastPathFix(tableName, allRows)
            return (True, updated)
        else:
            updated = self.fullPathRecompute(tableName, allRows)
            return (False, updated)

    def canFastPath(
        self, allRows: List[Dict], currentRows: List[Dict],
    ) -> bool:
        if not currentRows:
            return True

        currentMinEndTime = min(
            (r.get("endTime") for r in currentRows if r.get("endTime")),
            default=None,
        )
        if currentMinEndTime is None:
            return False

        currentStartTimes = set(
            r.get("startTime") for r in currentRows if r.get("startTime")
        )

        historyMaxEndTime = None
        for r in allRows:
            if r.get("startTime") in currentStartTimes:
                continue
            et = r.get("endTime")
            if et:
                if historyMaxEndTime is None or et > historyMaxEndTime:
                    historyMaxEndTime = et

        if historyMaxEndTime is None:
            return True

        return currentMinEndTime > historyMaxEndTime

    def fastPathFix(self, tableName: str, allRows: List[Dict]) -> int:
        # NOTE: intentionally delegates to fullPathRecompute (UNCHANGED).
        return self.fullPathRecompute(tableName, allRows)

    def fullPathRecompute(
        self, tableName: str, allRows: List[Dict],
    ) -> int:
        sortedRows = sorted(
            allRows,
            key=lambda x: x.get("endTime") or datetime.datetime.min
        )

        originalById = {r["id"]: dict(r) for r in sortedRows}
        self.computeIterationForGroup(sortedRows)

        changedRows = []
        for row in sortedRows:
            rowId = row["id"]
            original = originalById[rowId]
            if (row["iteration"] != original.get("iteration") or
                row["iterationFlg"] != original.get("iterationFlg") or
                row["errorCodeLPY"] != original.get("errorCodeLPY") or
                row["errorCodeAPY"] != original.get("errorCodeAPY")):
                changedRows.append(row)

        if not changedRows:
            return 0

        return self.batchUpdateRows(
            tableName, changedRows,
            updateFields=HISTORY_UPDATE_FIELDS,
            idField="id",
        )

    # ------------------------------------------------------------
    # Legacy column-order alignment (kept verbatim per Spec #4 —
    # no verified external reference; safe to retain.)
    # ------------------------------------------------------------

    def alignColumnOrder(self, tableName: str):
        tableQ = SecurityUtils.quoteIdentifier(tableName)

        with self.connectionPool.acquire() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(
                    """
                    SELECT column_name, column_type, is_nullable, extra
                    FROM information_schema.columns
                    WHERE table_schema = DATABASE() AND table_name = %s
                    ORDER BY ordinal_position
                    """,
                    (tableName,)
                )
                rows = cursor.fetchall()
                if not rows:
                    return

                existing = {
                    row[0]: {
                        "column_type": row[1],
                        "is_nullable": row[2],
                        "extra": row[3] or "",
                    }
                    for row in rows
                }

                previous = None
                alterClauses = []
                for colName in PROCESS_COLUMN_ORDER:
                    colMeta = existing.get(colName)
                    if not colMeta:
                        continue
                    nullSql = "NULL" if colMeta["is_nullable"] == "YES" else "NOT NULL"
                    extraSql = f" {colMeta['extra']}" if colMeta["extra"] else ""
                    positionSql = " FIRST" if previous is None else f" AFTER `{previous}`"
                    alterClauses.append(
                        f"MODIFY COLUMN `{colName}` {colMeta['column_type']} "
                        f"{nullSql}{extraSql}{positionSql}"
                    )
                    previous = colName

                if alterClauses:
                    try:
                        cursor.execute(
                            f"ALTER TABLE {tableQ} {', '.join(alterClauses)}"
                        )
                        conn.commit()
                    except Exception as e:
                        Logger.warn(
                            "Column align failed for %s: %s", tableName, e,
                        )
                        try:
                            conn.rollback()
                        except Exception:
                            pass
            finally:
                cursor.close()


# Backward-compatible class alias (some legacy importers may still use this).
ProcessEtl = SfcProcessParser


# ============================================================
# Main entry point
# ============================================================

def buildLogger():
    import logging
    logFile = os.path.join(
        "/tmp",
        f"sfc_process_etl_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}.log",
    )
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S',
        handlers=[
            logging.FileHandler(logFile, mode='a'),
            logging.StreamHandler(),
        ],
    )


def main():
    buildLogger()

    mysqlConfig = resolveMysqlConfig()
    etl = SfcProcessParser(mysqlConfig)
    etl.tempMgr.cleanupOrphanTables(etl.connectionPool, maxAgeMinutes=30)

    dirPath = "/mnt/HDZipPackage/"
    filePattern = r".+_Process_.+\.CSV$"

    useOrchestrator = ConfigManager.envBool("SFC_USE_ORCHESTRATOR", True)
    maxWorkers = ConfigManager.envInt("SFC_MAX_WORKERS", 4)

    if useOrchestrator:
        reports = etl.runDirectory(
            dirPath, filePattern,
            maxWorkers=maxWorkers,
            useOrchestrator=True,
        )
    else:
        files = workThroughDir(dirPath, append=filePattern)
        files = sorted(files, key=lambda x: os.path.basename(x), reverse=True)
        Logger.info("Found %s Process files", len(files))
        if runSfcFileBatch:
            reports = runSfcFileBatch(
                etl, files, mysqlConfig, collectReports=True,
            )
        else:
            reports = [etl.runFile(fp) for fp in files]

    success = sum(1 for r in reports if r.get("success"))
    failed = len(reports) - success
    Logger.info(
        "Process ETL finished: total=%s, success=%s, failed=%s",
        len(reports), success, failed,
    )

    try:
        etl.close()
    except Exception:
        pass


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        Logger.error("Fatal error: %s", e)
        Logger.error("%s", traceback.format_exc())
        sys.exit(1)
