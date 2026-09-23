#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==========================================================
sfcOrderParser.py
SFC Order file ETL (refactor V1.0)
==========================================================

Business rules (UNCHANGED — preserved bit-for-bit per Principle #1):
    - Field mapping: 17 fields.
    - Validation: NVPN must have >= 3 segments (count("-") > 2).
    - cDate: parse + strip microseconds (replace(microsecond=0)).
    - Dedup: (nvsn, wo, nvpbr, station, cDate).
    - Grouping: none (all rows go to single table OrderSFC).
    - Business computation: none.
    - Post-processing: none.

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
from SFCParser.sfcDataModel import OrderSFCModel

# sfcPerformanceMonitor backward-compatible entry
try:
    from sfcPerformanceMonitor import runSfcFileBatch
except ImportError:
    runSfcFileBatch = None

# Parser-local module logger (kept so external log filters that match on
# "sfcOrderParser" continue to work). All log calls go through Logger.<level>.
_LOG_NAME = "sfcOrderParser"
Logger.getLogger(_LOG_NAME)  # ensure registration


class SfcOrderParser(SfcEtlBase):
    """Order file ETL."""

    flowType = "order"

    # Target table (fixed single table — UNCHANGED).
    TARGET_TABLE = "OrderSFC"

    TEMP_CSV_FIELDS_TUPLE = (
        "csvFile", "nvsn", "wo", "recordTime", "facility", "cDate",
        "nvpn", "routing", "qty", "nvpo", "nvpbr", "station",
        "pn699", "buildPhase", "woComplete", "planningNVPN", "eol",
        "sourceFileTimeNs", "sourceFileTieBreak",
    )

    # Use @cDate for NULL handling during LOAD DATA.
    LOAD_DATA_FIELDS_TUPLE = (
        "csvFile", "nvsn", "wo", "recordTime", "facility", "@cDate",
        "nvpn", "routing", "qty", "nvpo", "nvpbr", "station",
        "pn699", "buildPhase", "woComplete", "planningNVPN", "eol",
        "sourceFileTimeNs", "sourceFileTieBreak",
    )

    # ON DUPLICATE UPDATE fields (exclude unique key nvsn/wo/nvpbr/station/cDate).
    MERGE_UPDATE_FIELDS_TUPLE = (
        "csvFile", "recordTime", "facility", "nvpn", "routing", "qty",
        "nvpo", "pn699", "buildPhase", "woComplete", "planningNVPN", "eol",
        "sourceFileTimeNs", "sourceFileTieBreak",
    )

    # ------------------------------------------------------------
    # Required hook overrides (UNCHANGED business logic)
    # ------------------------------------------------------------

    def convertRow(self, rawRow: Dict, filename: str) -> Optional[Dict]:
        """Field mapping + validation."""
        planningNvpn = normalizeNvpn(rawRow.get("PLANNING_NVPN"))
        nvpn = resolveNvpn(rawRow.get("NVPN"), planningNvpn)
        if nvpn is None:
            return None

        # cDate: parse + strip microseconds (preserved exactly).
        cDate = None
        rawCdate = rawRow.get("CDATE")
        if rawCdate:
            try:
                parsed = self.dateCache.parse(rawCdate)
                if parsed:
                    cDate = parsed.replace(microsecond=0)
            except Exception as e:
                Logger.error("Invalid CDATE: %s, err=%s", rawCdate, e)

        return {
            "csvFile":      SecurityUtils.sanitizeFilename(filename),
            "nvsn":         rawRow.get("NVSN"),
            "wo":           rawRow.get("WO"),
            "recordTime":   datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "facility":     filename.split("_")[0] if "_" in filename else "unknown",
            "cDate":        cDate,
            "nvpn":         nvpn,
            "routing":      rawRow.get("ROUTING"),
            "qty":          rawRow.get("QTY"),
            "nvpo":         rawRow.get("NVPO"),
            "nvpbr":        rawRow.get("NVPBR"),
            "station":      rawRow.get("STATION"),
            "pn699":        rawRow.get("699_PN"),
            "buildPhase":   rawRow.get("BUILD_PHASE"),
            "woComplete":   rawRow.get("WO_COMPLETE"),
            "planningNVPN": planningNvpn,
            "eol":          rawRow.get("EOL"),
        }

    def dedupKey(self, row: Dict) -> tuple:
        """5-field deduplication key (UNCHANGED)."""
        return (
            row.get("nvsn"),
            row.get("wo"),
            row.get("nvpbr"),
            row.get("station"),
            row.get("cDate"),
        )

    def computeGroupKey(self, row: Dict) -> Optional[str]:
        """No grouping; all rows go to OrderSFC."""
        return "all"

    def targetTable(self, groupKey: str) -> str:
        # Fixed table name; pass through TableManager-style sanitization via
        # SecurityUtils to satisfy the "no raw f-string table assembly" rule
        # even though there is no dynamic input here.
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
            ensureTableNative(self.connectionPool, OrderSFCModel.__table__)
            ensureSourceVersionColumns(self.connectionPool, tableName)
            self.ensuredTables.add(tableName)
            Logger.info("Ensured order table: %s", tableName)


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
    etl = SfcOrderParser(mysqlConfig=mysqlConfig)
    etl.tempMgr.cleanupOrphanTables(etl.connectionPool, maxAgeMinutes=30)

    dirPath = "/mnt/HDZipPackage/"
    filePattern = r".+_Order_.+\.CSV$"

    # Industrial path: concurrent processing via Orchestrator.
    useOrchestrator = ConfigManager.envBool("SFC_USE_ORCHESTRATOR", True)
    maxWorkers = ConfigManager.envInt("SFC_MAX_WORKERS", 4)

    if useOrchestrator:
        reports = etl.runDirectory(
            dirPath, filePattern,
            maxWorkers=maxWorkers,
            useOrchestrator=True,
        )
    else:
        # Compatible path (serial, same as legacy runSfcFileBatch).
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
        Logger.info("Found %s Order files", len(files))
        if runSfcFileBatch:
            reports = runSfcFileBatch(
                etl, files, mysqlConfig, collectReports=True,
            )
        else:
            reports = [etl.runFile(fp) for fp in files]

    success = sum(1 for r in reports if r.get("success"))
    Logger.info(
        "sfcOrderParser finished: total=%d, success=%d, failed=%d",
        len(reports), success, len(reports) - success,
    )

    try:
        etl.close()
    except Exception:
        pass


if __name__ == "__main__":
    main()
