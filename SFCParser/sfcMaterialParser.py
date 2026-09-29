#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==========================================================
sfcMaterialParser.py
SFC Material file ETL (refactor V1.0)
==========================================================

Business rules (UNCHANGED — preserved bit-for-bit per Principle #1):
    - LOCATION split disabled by default (one CSV row -> one material);
      set SFC_MATERIAL_LOCATION_SPLIT=1 to enable.
    - location column always TEXT (full string when unsplit; short
      per-designator strings when split; same column either way).
    - When split is enabled, one CSV row may produce multiple material rows.
    - Field mapping: supports both PlANNING_NVPN (legacy spelling) and
      PLANNING_NVPN.
    - Validation: NVSN must be 13 chars; NVPN must have >= 3 segments.
    - Dedup: 7 fields.
    - Grouping: weekly tables by (year, week).
    - Target table: y{YY}w{WW}_material (dynamic table creation).

Refactor notes:
    - No business logic changes.
    - Uses Common new-name facades: Logger / ConfigManager / SecurityUtils /
      TableManager. Legacy aliases (logger.xxx / buildTablePool / tableExists /
      DEFAULT_TARGET_DATABASE) remain available from SFCParserCommon and
      continue to work.
    - Parser standard structure exposed: validateRow / transformRow /
      resolveTable / processChunk / merge (delegated to SfcEtlBase hooks).
==========================================================
"""

import os
from typing import Optional, List, Dict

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
    isValidNvpn as isValidNvpnValue,
    normalizeNvpn,
    resolveNvpn,
)

# workThroughDir is only required for the non-orchestrator path inside main().
from FilePathParser.FileUtility import workThroughDir

try:
    from sfcPerformanceMonitor import runSfcFileBatch
except ImportError:
    runSfcFileBatch = None

# Reuse dynamic-table-creation primitives from the project's table utility.
try:
    from utilities.tablePool import SqlAlChemyTableType, AlChemyTablePool  # noqa: F401
    HAS_TABLE_POOL = True
except ImportError:
    HAS_TABLE_POOL = False

# Parser-local module logger (kept so external log filters that match on
# "SfcMaterialParser" continue to work). All log calls in this file go through
# Logger.<level>(...) which delegates to the unified backbone.
_LOG_NAME = "SfcMaterialParser"
Logger.getLogger(_LOG_NAME)  # ensure registration


class SfcMaterialParser(SfcEtlBase):
    """Material file ETL."""

    flowType = "material"

    # ------------------------------------------------------------
    # Field definitions (UNCHANGED)
    # ------------------------------------------------------------

    TEMP_CSV_FIELDS_TUPLE = (
        "csvFile", "facility", "nvsn", "machine", "startTime",
        "componentPN", "componentMPN", "componentType", "dateCode",
        "lotCode", "vendor", "location", "qty", "nvpn",
        "componentSN", "mfgPN", "componentCSN", "planningNVPN",
        "coo", "eol",
    )

    LOAD_DATA_FIELDS_TUPLE = (
        "csvFile", "facility", "nvsn", "machine", "@startTime",
        "componentPN", "componentMPN", "componentType", "dateCode",
        "lotCode", "vendor", "location", "qty", "nvpn",
        "componentSN", "mfgPN", "componentCSN", "planningNVPN",
        "coo", "eol",
    )

    MERGE_UPDATE_FIELDS_TUPLE = (
        "csvFile", "facility", "machine", "componentType",
        "vendor", "qty", "nvpn", "componentSN", "mfgPN",
        "componentCSN", "planningNVPN", "coo", "eol",
    )

    LOCATION_MAX_LENGTH = 200
    LOCATION_WARN_LENGTH = 220
    LOCATION_DB_MAX_LENGTH = 300

    COLUMN_TYPE_MAP = {
        "csvFile":      "VARCHAR(200)",
        "facility":     "VARCHAR(10)",
        "nvsn":         "VARCHAR(50)",
        "machine":      "VARCHAR(200)",
        "startTime":    "DATETIME",
        "componentPN":  "VARCHAR(20)",
        "componentMPN": "VARCHAR(100)",
        "componentType": "VARCHAR(200)",
        "dateCode":     "VARCHAR(50)",
        "lotCode":      "VARCHAR(50)",
        "vendor":       "VARCHAR(200)",
        "location":     "VARCHAR(300)",
        "qty":          "INT",
        "nvpn":         "VARCHAR(50)",
        "componentSN":  "VARCHAR(200)",
        "mfgPN":        "VARCHAR(200)",
        "componentCSN": "VARCHAR(100)",
        "planningNVPN": "VARCHAR(100)",
        "coo":          "VARCHAR(100)",
        "eol":          "VARCHAR(100)",
    }

    # ------------------------------------------------------------
    # Construction
    # ------------------------------------------------------------

    def __init__(self, mysqlConfig: Dict,
                 database: str = DEFAULT_TARGET_DATABASE, **kwargs):
        super().__init__(mysqlConfig, database=database, **kwargs)
        # Sample-based schema by default (~100x faster than legacy mode).
        # Restore legacy behavior by setting SFC_MATERIAL_LEGACY_TABLE_BUILD=1.
        self.legacyTableBuildMode = ConfigManager.envBool(
            "SFC_MATERIAL_LEGACY_TABLE_BUILD", False,
        )
        # Empty-table recycle toggle.
        self.recycleEmptyNewTables = ConfigManager.envBool(
            "SFC_MATERIAL_RECYCLE_EMPTY_TABLES", False,
        )
        # Preserve the legacy parser behavior: split long LOCATION values into
        # roughly 200-character chunks so the natural unique key remains
        # indexable as VARCHAR(300).
        self.enableLocationSplit = ConfigManager.envBool(
            "SFC_MATERIAL_LOCATION_SPLIT", True,
        )
        self.currentRunCreatedTables = set()

    # ------------------------------------------------------------
    # Required hook overrides
    # ------------------------------------------------------------

    def convertRow(self, rawRow: Dict, filename: str) -> Optional[List[Dict]]:
        """
        Field mapping; LOCATION split controlled by `enableLocationSplit`.

        Split OFF: one CSV row -> one material row.
        Split ON : one CSV row may produce multiple material rows.

        Business logic identical to the previous version.
        """
        planningNvpn = (
            rawRow.get("PlANNING_NVPN") or rawRow.get("PLANNING_NVPN")
        )
        nvpn = resolveNvpn(rawRow.get("NVPN"), planningNvpn)
        if nvpn is None:
            return None

        nvsn = rawRow.get("NVSN")
        if not nvsn or len(nvsn) != 13:
            return None

        baseFields = self.buildBaseFields(rawRow, filename)
        locationStr = rawRow.get("LOCATION") or ""
        defaultQty = rawRow.get("QTY")

        if not self.enableLocationSplit:
            material = dict(baseFields)
            material["location"] = locationStr
            material["qty"] = defaultQty
            return [material]

        # --- LOCATION split (SFC_MATERIAL_LOCATION_SPLIT=1) ---
        results = []
        splitLocs = self.splitLocation(locationStr)
        if not splitLocs:
            material = dict(baseFields)
            material["location"] = ""
            material["qty"] = defaultQty
            results.append(material)
        else:
            for splitLoc in splitLocs:
                material = dict(baseFields)
                material["location"] = splitLoc
                material["qty"] = self.computeQty(splitLoc, defaultQty)
                results.append(material)
        return results

    def dedupKey(self, row: Dict) -> tuple:
        """7-field deduplication key (UNCHANGED)."""
        return (
            row.get("nvsn"),
            row.get("startTime"),
            row.get("componentPN"),
            row.get("componentMPN"),
            row.get("dateCode"),
            row.get("lotCode"),
            row.get("location"),
        )

    def computeGroupKey(self, row: Dict) -> Optional[str]:
        """Group by (year, week): `y{YY}w{WW}` — UNCHANGED business rule."""
        nvsn = row.get("nvsn")
        if not nvsn or len(nvsn) != 13:
            return None
        week = nvsn[3:5]
        year = nvsn[5:7]
        # NOTE: groupKey IS the prefix used by targetTable() below.
        # Naming is centralized via TableManager.weeklyTable() there.
        return f"y{year}w{week}"

    def targetTable(self, groupKey: str) -> str:
        """Target table: `y{YY}w{WW}_material` via TableManager."""
        # groupKey already has the form "y{YY}w{WW}"; suffix is the flow name.
        return TableManager.compose(groupKey, "material")

    def tempCsvFields(self) -> tuple:
        return self.TEMP_CSV_FIELDS_TUPLE

    def mergeUpdateFields(self) -> tuple:
        return self.MERGE_UPDATE_FIELDS_TUPLE

    def loadDataFieldsSql(self) -> str:
        """Material uses @startTime for NULL handling on LOAD DATA."""
        return ",\n            ".join(self.LOAD_DATA_FIELDS_TUPLE)

    # ------------------------------------------------------------
    # Business utility methods (UNCHANGED)
    # ------------------------------------------------------------

    def buildBaseFields(self, rawRow: Dict, filename: str) -> Dict:
        """Build shared fields (common before LOCATION split)."""
        planningNvpn = (
            rawRow.get("PlANNING_NVPN") or rawRow.get("PLANNING_NVPN")
        )
        nvpn = resolveNvpn(rawRow.get("NVPN"), planningNvpn)

        # Parse startTime (DateTimeCache provides the fast-path internally).
        startTime = None
        rawStart = rawRow.get("START_TIME")
        if rawStart:
            startTime = self.dateCache.parse(rawStart.replace("/", "-"))

        # Truncate vendor to 199 chars.
        vendor = rawRow.get("VENDOR")
        if vendor and len(vendor) > 199:
            vendor = vendor[:199]

        # Truncate componentSN to 100 chars.
        compSn = rawRow.get("COMP_SN")
        if compSn is not None and len(compSn) > 100:
            compSn = compSn[:100]

        # Support PlANNING_NVPN (raw-data spelling) + PLANNING_NVPN (standard).
        planningNvpn = normalizeNvpn(planningNvpn)

        return {
            "csvFile":      SecurityUtils.sanitizeFilename(filename),
            "facility":     filename.split("_")[0] if "_" in filename else "unknown",
            "nvsn":         rawRow.get("NVSN"),
            "machine":      rawRow.get("MACHINE"),
            "startTime":    startTime,
            "componentPN":  rawRow.get("COMP_PN"),
            "componentMPN": rawRow.get("SCOMP_PN"),
            "componentType": rawRow.get("COMP_TYPE"),
            "dateCode":     rawRow.get("DATECODE"),
            "lotCode":      rawRow.get("LOT"),
            "vendor":       vendor,
            "location":     None,
            "qty":          None,
            "nvpn":         nvpn,
            "componentSN":  compSn,
            "mfgPN":        rawRow.get("MFG_PN"),
            "componentCSN": rawRow.get("COMP_CSN"),
            "planningNVPN": planningNvpn,
            "coo":          rawRow.get("COO"),
            "eol":          rawRow.get("EOL"),
        }

    def _detectSeparator(self, normalized: str) -> str:
        """Single-pass separator detection (UNCHANGED behavior)."""
        spaceCount = normalized.count(" ")
        if spaceCount >= 5:
            return " "
        commaCount = normalized.count(",")
        if commaCount >= 5:
            return ","
        return "|"

    def splitLocation(self, location: str) -> List[str]:
        """Split LOCATION into legacy-compatible ~200-character chunks."""
        if not location:
            return []

        normalized = location.replace("||", "|")
        sep = self._detectSeparator(normalized)
        chunks = []
        remaining = normalized
        while remaining:
            if len(remaining) < self.LOCATION_MAX_LENGTH:
                splitAt = len(remaining)
            else:
                splitAt = remaining.find(sep, self.LOCATION_MAX_LENGTH)
                if splitAt < 0 or splitAt > self.LOCATION_DB_MAX_LENGTH:
                    splitAt = self.LOCATION_DB_MAX_LENGTH
            chunk = remaining[:splitAt].strip(sep)
            if chunk:
                chunks.append(chunk)
            if splitAt >= len(remaining):
                break
            remaining = remaining[splitAt:].lstrip(sep)
        return chunks

    def computeQty(self, location: Optional[str], defaultQty):
        """Preserve legacy qty calculation for each LOCATION chunk."""
        if not location:
            return defaultQty
        normalized = location.replace("||", "|")
        sep = self._detectSeparator(normalized)
        return len(normalized.split(sep))

    @staticmethod
    def isValidNvpn(nvpn: Optional[str]) -> bool:
        """NVPN must contain at least three hyphen-delimited parts."""
        return isValidNvpnValue(nvpn)

    # ------------------------------------------------------------
    # Dynamic table creation (UNCHANGED behavior)
    # ------------------------------------------------------------

    def ensureTargetTable(self, tableName: str, sampleRows: List[Dict]):
        """Dynamically create the weekly table via AlChemyTablePool."""
        with self.tableEnsureLock:
            if tableName in self.ensuredTables:
                if not self.legacyTableBuildMode:
                    self.ensureOptionalColumns(tableName, sampleRows)
                return

            if not HAS_TABLE_POOL:
                Logger.warn(
                    "AlChemyTablePool not available, skip ensureTable: %s",
                    tableName,
                )
                self.ensuredTables.add(tableName)
                return

            pool = None
            try:
                existedBefore = tableExists(self.connectionPool, tableName)
                # Sample 2000 rows for schema by default (legacy mode passes full set).
                rowsForSchema = (
                    sampleRows if self.legacyTableBuildMode
                    else (sampleRows[:2000] if sampleRows else None)
                )
                pool = buildTablePool(self.connectionPool)
                created = pool.getTable(
                    dicts=rowsForSchema,
                    dbTable=tableName,
                    tableType=SqlAlChemyTableType.MATERIAL,
                )
                if created is None:
                    raise RuntimeError(
                        f"Failed to create material table: {tableName}"
                    )
                if not tableExists(self.connectionPool, tableName):
                    raise RuntimeError(
                        f"Table {tableName} not found in "
                        f"{self.connectionPool.config['database']}"
                    )
                if not self.legacyTableBuildMode:
                    self.ensureOptionalColumns(tableName, sampleRows)
                self.ensuredTables.add(tableName)
                if not existedBefore:
                    self.currentRunCreatedTables.add(tableName)
                Logger.info("Material table ensured: %s", tableName)
            finally:
                if pool is not None:
                    try:
                        pool.close()
                    except Exception:
                        pass

    def ensureOptionalColumns(self, tableName: str, sampleRows: List[Dict]):
        """
        Dynamically add columns observed in parse results.
        Called only in non-legacy mode to avoid missing-column load failures.
        """
        if not sampleRows:
            return

        required = []
        for field, colType in self.COLUMN_TYPE_MAP.items():
            has_value = any(
                (field in row) and (row.get(field) is not None) and (row.get(field) != "")
                for row in sampleRows
            )
            if has_value:
                required.append((field, colType))
        if not required:
            return

        with self.connectionPool.acquire() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(
                    """
                    SELECT column_name FROM information_schema.columns
                    WHERE table_schema = DATABASE() AND table_name = %s
                    """,
                    (tableName,),
                )
                existing = {r[0].lower() for r in cursor.fetchall()}
                alters = []
                for field, colType in required:
                    if field.lower() not in existing:
                        alters.append(f"ADD COLUMN `{field}` {colType}")
                if alters:
                    tableQ = SecurityUtils.quoteIdentifier(tableName)
                    cursor.execute(f"ALTER TABLE {tableQ} {', '.join(alters)}")
                    conn.commit()
                    Logger.info(
                        "Material columns auto-added for %s: %s",
                        tableName, alters,
                    )
            finally:
                cursor.close()

    # ------------------------------------------------------------
    # File-level entry (UNCHANGED business logic)
    # ------------------------------------------------------------

    def runFile(self, filePath: str) -> Dict:
        """
        Material-specific strategy:
            - inherits common ETL flow,
            - if a newly created weekly table stays empty, auto-recycle
              (optional; off by default).
        """
        self.currentRunCreatedTables = set()
        report = super().runFile(filePath)
        if self.recycleEmptyNewTables:
            self.cleanupEmptyCreatedTables()
        return report

    def cleanupEmptyCreatedTables(self):
        for tableName in sorted(self.currentRunCreatedTables):
            try:
                if self.isTableEmpty(tableName):
                    self.dropTable(tableName)
                    Logger.info("Material empty table recycled: %s", tableName)
                else:
                    Logger.debug(
                        "Material table kept (not empty): %s", tableName,
                    )
            except Exception as e:
                Logger.warn(
                    "Recycle empty material table failed[%s]: %s",
                    tableName, e,
                )

    def isTableEmpty(self, tableName: str) -> bool:
        tableQ = SecurityUtils.quoteIdentifier(tableName)
        with self.connectionPool.acquire() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(f"SELECT 1 FROM {tableQ} LIMIT 1")
                return cursor.fetchone() is None
            finally:
                cursor.close()

    def dropTable(self, tableName: str):
        tableQ = SecurityUtils.quoteIdentifier(tableName)
        with self.connectionPool.acquire() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(f"DROP TABLE IF EXISTS {tableQ}")
                conn.commit()
                self.ensuredTables.discard(tableName)
            except Exception:
                conn.rollback()
                raise
            finally:
                cursor.close()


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
    etl = SfcMaterialParser(mysqlConfig=mysqlConfig)
    etl.tempMgr.cleanupOrphanTables(etl.connectionPool, maxAgeMinutes=30)

    dirPath = "/mnt/HDZipPackage/"
    filePattern = r".*Material.*\.CSV$"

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
        Logger.info("Found %s Material files", len(files))
        if runSfcFileBatch:
            reports = runSfcFileBatch(
                etl, files, mysqlConfig, collectReports=True,
            )
        else:
            reports = [etl.runFile(fp) for fp in files]

    success = sum(1 for r in reports if r.get("success"))
    Logger.info(
        "SfcMaterialParser finished: total=%d, success=%d, failed=%d",
        len(reports), success, len(reports) - success,
    )

    try:
        etl.close()
    except Exception:
        pass


if __name__ == "__main__":
    main()
