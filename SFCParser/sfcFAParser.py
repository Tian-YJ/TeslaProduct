#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==========================================================
sfcFAParser.py
SFC FA file ETL (refactor V1.0)
==========================================================

Business rules (UNCHANGED — preserved bit-for-bit per Principle #1):
    - Field mapping: 31 fields (LOT -> loteCode keeps legacy script spelling).
    - Validation: NVSN must be 13 chars; NVPN must have >= 3 segments.
    - Dedup: (nvsn, faStartTime, faEndTime).
    - Grouping: none (all rows go to single table ProcessFA).
    - Business computation: none.
    - Post-processing: none.
    - faEndTime: explicit "N/A" -> None (kept; functionally redundant with
      DateTimeCache.INVALID_PATTERNS but retained per zero-change principle).

Refactor notes:
    - No business logic changes.
    - Uses Common new-name facades: Logger / ConfigManager / SecurityUtils.
      Legacy aliases remain importable from SFCParserCommon.
    - Parser standard structure (validateRow / transformRow / resolveTable /
      processChunk / merge) is exposed via SfcEtlBase shims.
==========================================================
"""

import os
import datetime
from typing import Optional, List, Dict

from SFCParserCommon import (
    # New unified facades
    Logger,
    ConfigManager,
    SecurityUtils,
    # Existing public symbols still re-used
    SfcEtlBase,
    ensureTableNative,
    ensureSourceVersionColumns,
    resolveMysqlConfig,
    DEFAULT_TARGET_DATABASE,
    normalizeNvpn,
    resolveNvpn,
)
from FilePathParser.FileUtility import workThroughDir
from SFCParser.sfcDataModel import ProcessFAModel

try:
    from sfcPerformanceMonitor import runSfcFileBatch
except ImportError:
    runSfcFileBatch = None

# Parser-local module logger (kept so external log filters that match on
# "sfcFAParser" continue to work). All log calls go through Logger.<level>.
_LOG_NAME = "sfcFAParser"
Logger.getLogger(_LOG_NAME)  # ensure registration


class SfcFAParser(SfcEtlBase):
    """FA file ETL."""

    flowType = "fa"

    # Target table (fixed single table — UNCHANGED).
    TARGET_TABLE = "ProcessFA"

    TEMP_CSV_FIELDS_TUPLE = (
        "csvFile", "facility", "nvsn", "recordTime",
        "productionFailTime", "station", "rStation",
        "productionErrorCode", "errorCodeDescription",
        "faErrorCode", "faErrorCodeDescription",
        "reasonCode", "reasonCodeDescription", "duty",
        "faStartTime", "faEndTime",
        "failComponentPN", "failSupplierComponentPN", "failComponentLocation",
        "dateCode", "loteCode",
        "employeeID", "nvpn", "nvbug", "status",
        "otherSN", "mfgPN", "mfgSN",
        "failComponentSN", "faRemark", "planningNVPN",
        "sourceFileTimeNs", "sourceFileTieBreak",
    )

    LOAD_DATA_FIELDS_TUPLE = (
        "csvFile", "facility", "nvsn", "recordTime",
        "@productionFailTime", "station", "rStation",
        "productionErrorCode", "errorCodeDescription",
        "faErrorCode", "faErrorCodeDescription",
        "reasonCode", "reasonCodeDescription", "duty",
        "@faStartTime", "@faEndTime",
        "failComponentPN", "failSupplierComponentPN", "failComponentLocation",
        "dateCode", "loteCode",
        "employeeID", "nvpn", "nvbug", "status",
        "otherSN", "mfgPN", "mfgSN",
        "failComponentSN", "faRemark", "planningNVPN",
        "sourceFileTimeNs", "sourceFileTieBreak",
    )

    MERGE_UPDATE_FIELDS_TUPLE = (
        "csvFile", "facility", "recordTime", "productionFailTime",
        "station", "rStation", "productionErrorCode",
        "errorCodeDescription", "faErrorCode", "faErrorCodeDescription",
        "reasonCode", "reasonCodeDescription", "duty",
        "failComponentPN", "failSupplierComponentPN", "failComponentLocation",
        "dateCode", "loteCode", "employeeID",
        "nvpn", "nvbug", "status",
        "otherSN", "mfgPN", "mfgSN",
        "failComponentSN", "faRemark", "planningNVPN",
        "sourceFileTimeNs", "sourceFileTieBreak",
    )

    # ------------------------------------------------------------
    # Required hook overrides (UNCHANGED business logic)
    # ------------------------------------------------------------

    def convertRow(self, rawRow: Dict, filename: str) -> Optional[Dict]:
        """Field mapping + validation."""
        nvsn = rawRow.get("NVSN")
        if not nvsn or len(nvsn) != 13:
            return None

        planningNvpn = normalizeNvpn(rawRow.get("PLANNING_NVPN"))
        nvpn = resolveNvpn(rawRow.get("NVPN"), planningNvpn)
        if nvpn is None:
            return None

        # Truncate productionErrorCode to 99.
        prodErrorCode = rawRow.get("ERRORCODE_PROD")
        if prodErrorCode:
            prodErrorCode = prodErrorCode[:99]

        # Truncate faErrorCode to 200.
        faErrorCode = rawRow.get("ERRORCODE_FA")
        if faErrorCode:
            faErrorCode = faErrorCode[:200]

        # faEndTime: set None when "N/A" (kept verbatim).
        faEndTimeRaw = rawRow.get("FA_END_TIME")
        if faEndTimeRaw == "N/A":
            faEndTime = None
        else:
            faEndTime = self.dateCache.parse(faEndTimeRaw)

        return {
            "csvFile":              SecurityUtils.sanitizeFilename(filename),
            "facility":             filename.split("_")[0] if "_" in filename else "unknown",
            "nvsn":                 nvsn,
            "recordTime":           datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "productionFailTime":   self.dateCache.parse(rawRow.get("PRODUCTION_FAIL_TIME")),
            "station":              rawRow.get("STATION"),
            "rStation":             rawRow.get("RSTATION"),
            "productionErrorCode":  prodErrorCode,
            "errorCodeDescription": rawRow.get("ERRORCODE_DESCRIPTION"),
            "faErrorCode":          faErrorCode,
            "faErrorCodeDescription": rawRow.get("ERRORCODE_DESCRIPTION_FA"),
            "reasonCode":           rawRow.get("REASONCODE"),
            "reasonCodeDescription": rawRow.get("REASON_DESCRIPTION"),
            "duty":                 rawRow.get("DUTY"),
            "faStartTime":          self.dateCache.parse(rawRow.get("FA_START_TIME")),
            "faEndTime":            faEndTime,
            "failComponentPN":      rawRow.get("FCOMPONENT"),
            "failSupplierComponentPN": rawRow.get("SFCOMPONENT"),
            "failComponentLocation": rawRow.get("FLOCATION"),
            "dateCode":             rawRow.get("DATECODE"),
            "loteCode":             rawRow.get("LOT"),
            "employeeID":           rawRow.get("EMPID"),
            "nvpn":                 nvpn,
            "nvbug":                rawRow.get("NVBUG"),
            "status":               rawRow.get("STATUS"),
            "otherSN":              rawRow.get("OTHER_SN"),
            "mfgPN":                rawRow.get("MFG_PN"),
            "mfgSN":                rawRow.get("MFG_SN"),
            "failComponentSN":      rawRow.get("FCOMPONENT_SN"),
            "faRemark":             rawRow.get("REMARK_FA"),
            "planningNVPN":         planningNvpn,
        }

    def dedupKey(self, row: Dict) -> tuple:
        """3-field deduplication key (UNCHANGED)."""
        return (
            row.get("nvsn"),
            row.get("faStartTime"),
            row.get("faEndTime"),
        )

    def computeGroupKey(self, row: Dict) -> Optional[str]:
        """No grouping; all rows go to ProcessFA."""
        return "all"

    def targetTable(self, groupKey: str) -> str:
        # Fixed table name; pass through SecurityUtils sanitization to satisfy
        # the "no raw f-string table assembly" rule. "ProcessFA" passes
        # through unchanged (all chars in [A-Za-z0-9_]).
        return SecurityUtils.sanitizeTableName(self.TARGET_TABLE)

    def tempCsvFields(self) -> tuple:
        return self.TEMP_CSV_FIELDS_TUPLE

    def mergeUpdateFields(self) -> tuple:
        return self.MERGE_UPDATE_FIELDS_TUPLE

    def duplicatePolicy(self) -> str:
        return "last_non_null"

    def preserveNullUpdates(self) -> bool:
        return True

    def sourceOrderedMerge(self) -> bool:
        return True

    def loadDataFieldsSql(self) -> str:
        return ",\n            ".join(self.LOAD_DATA_FIELDS_TUPLE)

    def ensureTargetTable(self, tableName: str, sampleRows: List[Dict]):
        with self.tableEnsureLock:
            if tableName in self.ensuredTables:
                return
            ensureTableNative(self.connectionPool, ProcessFAModel.__table__)
            ensureSourceVersionColumns(self.connectionPool, tableName)
            self.ensuredTables.add(tableName)
            Logger.info("Ensured FA table: %s", tableName)


# ============================================================
# Main entry point
# ============================================================

def main():
    import logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s',
    )

    mysqlConfig = resolveMysqlConfig()
    etl = SfcFAParser(mysqlConfig=mysqlConfig)
    etl.tempMgr.cleanupOrphanTables(etl.connectionPool, maxAgeMinutes=30)

    dirPath = "/mnt/HDZipPackage/"
    filePattern = r".*\w{3,5}_Fa_.+\.CSV$"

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
        files = sorted(
            files,
            key=lambda x: (
                os.path.basename(x).split("_")[2]
                if len(os.path.basename(x).split("_")) >= 3
                else os.path.basename(x)
            ),
            reverse=True,
        )
        Logger.info("Found %s FA files", len(files))
        if runSfcFileBatch:
            reports = runSfcFileBatch(
                etl, files, mysqlConfig, collectReports=True,
            )
        else:
            reports = [etl.runFile(fp) for fp in files]

    success = sum(1 for r in reports if r.get("success"))
    Logger.info(
        "sfcFAParser finished: total=%d, success=%d, failed=%d",
        len(reports), success, len(reports) - success,
    )

    try:
        etl.close()
    except Exception:
        pass


if __name__ == "__main__":
    main()
