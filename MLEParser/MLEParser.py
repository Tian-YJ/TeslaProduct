"""MLE 业务处理：JSON 字段映射、五表抽取与入库。通用 ETL 在 Common.py。"""

from __future__ import annotations

import argparse
import json
import os
import re
import time
from pathlib import Path
from typing import Any

import Common
from Common import (
    SOURCE_FILE_NAME_WIDTH,
    FieldWatchSpec,
    asBoolInt,
    asFloat,
    asInt,
    chunked,
    cleanSentinel,
    ensureSchema,
    executemany,
    joinList,
    loadJsonFile,
    mysqlConnect,
    parseLogicalPath,
    quoteIdent,
    quoteSqlString,
    sourceFileNameFromJob,
    stationFromPath,
    createdTimeFromPath,
    upsertRow,
)

LOGICAL_TABLES = (
    "boardChipInfo",
    "testInfo",
    "testPStateTarget",
    "testSensorData",
    "boardNvLink",
)

FIELD_WATCH_SPECS = (
    FieldWatchSpec("Tests[].Info", "testInfo", "scalar_columns",
                   skipKeys=frozenset({"PStateTargets"}),
                   keyMap={
                       "Gpu": "gpuIndex", "Device_Key": "deviceKey", "TestSeq": "testSeq",
                       "ParentTestSeq": "parentTestSeq", "Num": "num", "ParentNum": "parentNum",
                       "Name": "name", "VirtualTestName": "virtualTestName",
                       "VirtualTestDescription": "virtualTestDescription",
                       "StartingPState": "startingPState",
                   }),
    FieldWatchSpec("Tests[].Data", "testInfo", "scalar_columns",
                   skipKeys=frozenset({"SensorData", "PerfData"}),
                   keyMap={"StartTimeUs": "startTimeUs", "EndTimeUs": "endTimeUs", "Gflops": "gflops"}),
    FieldWatchSpec("Tests[].Results", "testInfo", "scalar_columns",
                   skipKeys=frozenset({"SensorSummary"}),
                   keyMap={
                       "DurationUs": "durationUs", "Rc": "rc", "RcText": "rcText",
                       "ProgressStep": "progressStep", "ProgressMaxSteps": "progressMaxSteps",
                       "Progress%": "progressPercent",
                   }),
    FieldWatchSpec("Tests[].Info.PStateTargets", "testPStateTarget", "scalar_columns",
                   keyMap={
                       "PcieSpeed": "pcieSpeed", "ClkM": "clkM", "ClkGpc": "clkGpc",
                       "ClkXbar": "clkXbar", "ClkSys": "clkSys", "ClkPwr": "clkPwr",
                       "ClkNvd": "clkNvd", "ClkPexGen": "clkPexGen", "NVVDD": "nvvdd", "MSVDD": "msvdd",
                   }),
    FieldWatchSpec("Data.PerfData[]", "testInfo", "scalar_columns",
                   keyMap={
                       "PercentSmThroughput": "perfSmThroughput", "AvgGpcClkMHz": "perfAvgGpcClkMhz",
                       "TimeTakenMs": "perfTimeTakenMs", "GFlops": "perfGflops",
                   }),
    FieldWatchSpec("SystemInfo", "boardChipInfo", "scalar_columns",
                   skipKeys=frozenset({"Chipset"}),
                   keyMap={
                       "Hostname": "hostName", "OS": "osName", "Kernel": "kernel",
                       "KernelDriver": "kernelDriver", "ModsVersion": "modsVersion",
                       "RMVersion": "rmVersion", "MlaVersion": "mlaVersion", "MleVersion": "mleVersion",
                   }),
    FieldWatchSpec("SystemInfo.Chipset", "boardChipInfo", "scalar_columns",
                   keyMap={"VID": "chipsetVid", "DID": "chipsetDid", "Aspm": "chipsetAspm"}),
    FieldWatchSpec("CommandLine", "boardChipInfo", "scalar_columns",
                   keyMap={"Script": "commandScript", "ScriptArgs": "commandArgs"}),
    FieldWatchSpec("FinalRcData", "boardChipInfo", "scalar_columns",
                   keyMap={
                       "RcNumber": "finalRc", "RcText": "finalRcText",
                       "VirtualTestName": "finalVirtualTestName",
                       "VirtualTestDescription": "finalVirtualTestDescription",
                   }),
    FieldWatchSpec("ModsHeader[]", "boardChipInfo", "scalar_columns",
                   skipKeys=frozenset({
                       "PciInfo", "RomInfo", "InitTemperaturesDegC",
                       "VfCurvesGenerationLatencySecs", "CpcMasks", "PacMask", "C2cHbiMask",
                       "EccEn", "PesMasks", "RopMasks", "TpcMasks", "L2Masks", "L2SliceMasks",
                       "PStates", "TpcGfxMasks",
                   }),
                   keyMap={
                       "Gpu": "gpu", "Device_Key": "deviceKey", "GpuName": "gpuName",
                       "Product": "product", "ProdSerialNum": "SerialNumber", "ChipName": "chipName",
                       "DeviceId": "deviceId", "DeviceType": "deviceType", "DisplayEn": "displayEn",
                       "MemorySizeMB": "memorySizeMb", "RamProtocol": "ramProtocol", "PDI": "pdi",
                       "ChipSkuFileVer": "chipSkuFileVer", "DevType": "devType", "PStateVer": "pStateVer",
                       "NVVDDmV": "nvvddMv", "GpcMask": "gpcMask", "FbpMask": "fbpMask",
                       "FbioMask": "fbioMask", "XpMask": "xpMask", "NvdecMask": "nvdecMask",
                       "NvencMask": "nvencMask", "NvjpgMask": "nvjpgMask", "OfaMask": "ofaMask",
                       "SyspipeMask": "syspipeMask", "PhysicalId": "physicalId",
                       "DramclkSpeedBinMHz": "dramclkSpeedBinMHz", "HsHubNvlMask": "hsHubNvlMask",
                       "HsHubMask": "hsHubMask", "SysltcMask": "sysltcMask",
                       "SyspipeGfxMask": "syspipeGfxMask", "GpcGfxMask": "gpcGfxMask",
                   }),
    FieldWatchSpec("ModsHeader[].PciInfo", "boardChipInfo", "scalar_columns",
                   keyMap={
                       "PciBDF": "pciBdf", "Domain": "pciDomain", "Bus": "pciBus",
                       "Device": "pciDevice", "Function": "pciFunction", "Width": "pciWidth",
                       "AslmSupport": "aslmSupport", "LinkSpeedGbps": "linkSpeedGbps",
                       "LinkBandwidthGbps": "linkBandwidthGbps", "Aspm": "aspm", "AspmCya": "aspmCya",
                   }),
    FieldWatchSpec("BoardInfo[]", "boardChipInfo", "scalar_columns",
                   skipKeys=frozenset({"ChipInfo"}),
                   keyMap={"BoardId": "boardId", "BoardSku": "boardSku"}),
    FieldWatchSpec("Tests[].Data.SensorData", None, "eav"),
    FieldWatchSpec("Tests[].Results.SensorSummary", None, "eav"),
    FieldWatchSpec("Units.SensorInfo", None, "eav"),
    FieldWatchSpec("GpuSummary[]", None, "catalog"),
    FieldWatchSpec("ModsRunsSummary[]", None, "catalog"),
    FieldWatchSpec("BoardInfo[].ChipInfo[]", None, "catalog"),
    FieldWatchSpec("BoardInfo[].ChipInfo[].DieInfo[]", None, "catalog"),
    FieldWatchSpec("BoardInfo[].ChipInfo[].InfoRom", None, "catalog"),
)
Common.fieldWatch.setSpecs(FIELD_WATCH_SPECS)


def _mergeWatch(row: dict[str, Any], specSuffix: str, obj: Any) -> None:
    extra = Common.fieldWatch.collect(specSuffix, obj if isinstance(obj, dict) else None)
    for key, value in extra.items():
        if key not in row or not Common._scalarHasStoredValue(row.get(key)):
            row[key] = value
PRODUCT_TOKEN_RE = re.compile(r"^(?:2)?G\d{3,4}$|^P\d{3,4}$", re.IGNORECASE)
PRODUCT_SEARCH_RE = re.compile(r"(?:2)?G\d{3,4}|P\d{3,4}", re.IGNORECASE)
PATTERN_HBM_SITE = re.compile(r"^HBM3_.+\(siteIdx\s*=\s*\d+\)\s*$")
PATTERN_BJT_OFFSET = re.compile(r"^.+-> BJT \d+ OFFSET$")
PATTERN_BJT = re.compile(r"^.+-> BJT \d+\s$")
PATTERN_HEX = re.compile(r"^0x[0-9A-Fa-f]+$")
PATTERN_CLK_QUAL = re.compile(r"^ClkGpc_(ClkSrc|TargetPLL|ActualPLL)$")
PATTERN_BARE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")
SENSOR_PATTERNS = (
    ("hbmSite", PATTERN_HBM_SITE),
    ("bjtOffset", PATTERN_BJT_OFFSET),
    ("bjt", PATTERN_BJT),
    ("hexUtil", PATTERN_HEX),
    ("clkQual", PATTERN_CLK_QUAL),
    ("bare", PATTERN_BARE),
)
# Failed valueText jobs that typically carry GpuSummary.NvLinkLinkInfo.
NVLINK_LOGICAL_RE = re.compile(r"Nvlink|NVLE|_NVL_|NvLink|C2C|nvlink", re.I)


def classifySensorName(name: str) -> str:
    for label, regex in SENSOR_PATTERNS:
        if regex.match(name):
            return label
    if name in {"Graphics", "FB", "Video"}:
        return "hexUtil"
    return "bare"



def _qualityCount(bucket: dict[str, Any], group: str, key: str, amount: int = 1) -> None:
    values = bucket.setdefault(group, {})
    values[key] = int(values.get(key) or 0) + int(amount)


def _qualityBucket() -> dict[str, Any]:
    return {
        "pointCount": 0, "nonNullCount": 0, "nullSeries": 0, "stored": 0,
        "missingFields": {}, "invalidFields": {}, "dropReasons": {},
    }

def isOffsetSensor(name: str) -> bool:
    return classifySensorName(name) == "bjtOffset" or "OFFSET" in name.upper()


def normalizeProductPrefix(raw: Any) -> str | None:
    """BoardInfo G520-0200 / PN 699-2G520-0200-xxx / 2G520 → G520."""
    if raw is None:
        return None
    text = str(raw).replace("\x00", "").strip()
    if not text:
        return None
    token = text.split("-")[0]
    if PRODUCT_TOKEN_RE.fullmatch(token):
        token = token.upper()
        return token[1:] if token.startswith("2G") else token
    parts = text.split("-")
    if len(parts) >= 2 and PRODUCT_TOKEN_RE.fullmatch(parts[1]):
        token = parts[1].upper()
        return token[1:] if token.startswith("2G") else token
    match = PRODUCT_SEARCH_RE.search(text)
    if not match:
        return None
    token = match.group(0).upper()
    return token[1:] if token.startswith("2G") else token


def productPrefixFromChip(chip: dict[str, Any]) -> str | None:
    for key in ("boardSku", "boardId", "rom699ProdPartNum", "romProductPartNum", "product"):
        prefix = normalizeProductPrefix(chip.get(key))
        if prefix:
            return prefix
    return None


def resolveProduct(extracted: dict[str, Any], pathCtx: dict[str, Any] | None = None) -> str:
    prefixes: list[str] = []
    for chip in extracted.get("boardChipInfo") or []:
        prefix = productPrefixFromChip(chip)
        if prefix:
            prefixes.append(prefix)
    unique = list(dict.fromkeys(prefixes))
    if len(unique) > 1:
        extracted.setdefault("issues", []).append({
            "issueType": "productPrefixMismatch",
            "jsonPath": "boardSku",
            "expected": unique[0],
            "actual": ",".join(unique),
        })
        return unique[0]
    if unique:
        return unique[0]
    pathPn = ((pathCtx or {}).get("board") or {}).get("productPn")
    prefix = normalizeProductPrefix(pathPn)
    if prefix:
        return prefix
    raise RuntimeError("cannot resolve product prefix for table naming")


def tableName(product: str, logical: str) -> str:
    name = f"{product}_{logical}"
    quoteIdent(name)
    return name


def tablesForProduct(product: str) -> dict[str, str]:
    return {logical: tableName(product, logical) for logical in LOGICAL_TABLES}


_WIDENED_SOURCE: set[str] = set()
_WIDENED_OVERFLOW: set[str] = set()
_RENAMED_GPU_INDEX = False
_RENAMED_PROD_SERIAL_NUM = False
_ENSURED_STATION = False
_STRIPPED_ZIP_ROOT = False
_RENAMED_CREATED_TIME = False
_ALIGNED_PRODUCT_TIMES = False
_DROPPED_BOARD_INFO = False
_ENSURED_TESTGPU_COLS = False
_ENSURED_SERIAL_INDEX = False
_DROPPED_TEST_FACILITY = False
_DROPPED_EMPTY_VIRTUAL_TEST_NAME = False
_ALIGNED_DIE_JSON = False
# Remaining ModsHeader / fields.md testGpu scalars not yet on boardChipInfo.
BOARD_CHIP_TESTGPU_COLS = (
    ("physicalId", "INT NULL"),
    ("dramclkSpeedBinMHz", "INT NULL"),
    ("cpcMasks", "TEXT NULL"),
    ("pacMask", "TEXT NULL"),
    ("c2cHbiMask", "TEXT NULL"),
    ("hsHubNvlMask", "VARCHAR(32) NULL"),
    ("hsHubMask", "VARCHAR(32) NULL"),
    ("sysltcMask", "VARCHAR(32) NULL"),
    ("syspipeGfxMask", "VARCHAR(32) NULL"),
    ("gpcGfxMask", "VARCHAR(32) NULL"),
    ("tpcGfxMasks", "TEXT NULL"),
    ("vfCurvesPmu", "DOUBLE NULL"),
    ("vfCurvesMaxPmu", "DOUBLE NULL"),
    ("vfCurvesMods", "DOUBLE NULL"),
)
OVERFLOW_COLS = (
    ("boardChipInfo", "finalRcText", 255, True),
    ("boardChipInfo", "finalVirtualTestName", 128, True),
    ("boardChipInfo", "finalVirtualTestDescription", 512, True),
    ("testInfo", "virtualTestName", 128, True),
    ("testInfo", "virtualTestDescription", 512, True),
    ("testSensorData", "valueText", 512, True),
)


def widenSourceFileName(tables: dict[str, str]) -> None:
    pending = [
        (logical, table)
        for logical, table in tables.items()
        if logical in {"boardChipInfo", "testInfo"} and table not in _WIDENED_SOURCE
    ]
    if not pending:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            for logical, table in pending:
                cur.execute(
                    "SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME='sourceFileName'",
                    (table,),
                )
                row = cur.fetchone()
                if not row:
                    _WIDENED_SOURCE.add(table)
                    continue
                width = int(row[0]) if row[0] is not None else 0
                if width < SOURCE_FILE_NAME_WIDTH:
                    nullable = "NOT NULL"
                    cur.execute(
                        f"ALTER TABLE {quoteIdent(table)} "
                        f"MODIFY sourceFileName VARCHAR({SOURCE_FILE_NAME_WIDTH}) {nullable}"
                    )
                _WIDENED_SOURCE.add(table)
        conn.commit()
    finally:
        conn.close()


def widenOverflowColumns(tables: dict[str, str]) -> None:
    pending = [
        (logical, col, width, nullable)
        for logical, col, width, nullable in OVERFLOW_COLS
        if logical in tables and f"{tables[logical]}.{col}" not in _WIDENED_OVERFLOW
    ]
    if not pending:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            for logical, col, width, nullable in pending:
                table = tables[logical]
                key = f"{table}.{col}"
                cur.execute(
                    "SELECT CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME=%s",
                    (table, col),
                )
                row = cur.fetchone()
                if not row:
                    _WIDENED_OVERFLOW.add(key)
                    continue
                current = int(row[0]) if row[0] is not None else 0
                if current < width:
                    nullsql = "NULL" if nullable else "NOT NULL"
                    cur.execute(
                        f"ALTER TABLE {quoteIdent(table)} "
                        f"MODIFY {quoteIdent(col)} VARCHAR({width}) {nullsql}"
                    )
                _WIDENED_OVERFLOW.add(key)
        conn.commit()
    finally:
        conn.close()


def _renameTableColumn(cur, table: str, old: str, new: str) -> None:
    cur.execute(
        "SELECT COUNT(*) FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME=%s",
        (table, new),
    )
    if int(cur.fetchone()[0]):
        return
    cur.execute(
        "SELECT COLUMN_TYPE, IS_NULLABLE FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME=%s",
        (table, old),
    )
    meta = cur.fetchone()
    if not meta:
        return
    colType, isNullable = meta
    nullsql = "NULL" if isNullable == "YES" else "NOT NULL"
    cur.execute(
        f"ALTER TABLE {quoteIdent(table)} "
        f"CHANGE {quoteIdent(old)} {quoteIdent(new)} {colType} {nullsql}"
    )
    print(f"[schema] {table}.{old} -> {new}", flush=True)


def alignGpuColumnNames() -> None:
    """boardChipInfo 列名改回 gpu（JSON Gpu）；testInfo 使用 gpuIndex。"""
    global _RENAMED_GPU_INDEX
    if _RENAMED_GPU_INDEX:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE() AND COLUMN_NAME='gpuIndex'
                  AND TABLE_NAME REGEXP '_boardChipInfo$'
                ORDER BY TABLE_NAME
                """
            )
            for table in [row[0] for row in cur.fetchall()]:
                _renameTableColumn(cur, table, "gpuIndex", "gpu")
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE() AND COLUMN_NAME='gpu'
                  AND TABLE_NAME REGEXP '_testInfo$'
                ORDER BY TABLE_NAME
                """
            )
            for table in [row[0] for row in cur.fetchall()]:
                _renameTableColumn(cur, table, "gpu", "gpuIndex")
        conn.commit()
        _RENAMED_GPU_INDEX = True
    finally:
        conn.close()


def renameBoardChipProdSerialNum() -> None:
    """boardChipInfo.prodSerialNum 改名为 SerialNumber；已入库行随列一起保留。"""
    global _RENAMED_PROD_SERIAL_NUM
    if _RENAMED_PROD_SERIAL_NUM:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE() AND COLUMN_NAME='prodSerialNum'
                  AND TABLE_NAME REGEXP '_boardChipInfo$'
                ORDER BY TABLE_NAME
                """
            )
            tables = [row[0] for row in cur.fetchall()]
            for table in tables:
                cur.execute(
                    "SELECT COUNT(*) FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME='SerialNumber'",
                    (table,),
                )
                hasNew = int(cur.fetchone()[0]) > 0
                cur.execute(
                    "SELECT COLUMN_TYPE, IS_NULLABLE FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME='prodSerialNum'",
                    (table,),
                )
                meta = cur.fetchone()
                if not meta:
                    continue
                colType, isNullable = meta
                nullsql = "NULL" if isNullable == "YES" else "NOT NULL"
                if hasNew:
                    cur.execute(
                        f"UPDATE {quoteIdent(table)} "
                        f"SET {quoteIdent('SerialNumber')}=COALESCE({quoteIdent('SerialNumber')}, {quoteIdent('prodSerialNum')}) "
                        f"WHERE {quoteIdent('prodSerialNum')} IS NOT NULL"
                    )
                    cur.execute(
                        f"ALTER TABLE {quoteIdent(table)} DROP COLUMN {quoteIdent('prodSerialNum')}"
                    )
                    print(f"[schema] {table}: merged prodSerialNum into SerialNumber", flush=True)
                    continue
                cur.execute(
                    f"ALTER TABLE {quoteIdent(table)} "
                    f"CHANGE {quoteIdent('prodSerialNum')} {quoteIdent('SerialNumber')} {colType} {nullsql}"
                )
                print(f"[schema] {table}.prodSerialNum -> SerialNumber", flush=True)
        conn.commit()
        _RENAMED_PROD_SERIAL_NUM = True
    finally:
        conn.close()


def ensureBoardChipStationColumn() -> None:
    """Add boardChipInfo.station; backfill from sourceFileName via L2 zip parse."""
    global _ENSURED_STATION
    if _ENSURED_STATION:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.TABLES
                WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME REGEXP '_boardChipInfo$'
                ORDER BY TABLE_NAME
                """
            )
            tables = [row[0] for row in cur.fetchall()]
            for table in tables:
                cur.execute(
                    "SELECT COUNT(*) FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME='station'",
                    (table,),
                )
                if not int(cur.fetchone()[0]):
                    cur.execute(
                        f"ALTER TABLE {quoteIdent(table)} "
                        f"ADD COLUMN {quoteIdent('station')} VARCHAR(32) NULL "
                        f"AFTER {quoteIdent('sourceFileName')}"
                    )
                    print(f"[schema] {table}: add station", flush=True)
                cur.execute(
                    "SELECT COUNT(*) FROM information_schema.STATISTICS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND INDEX_NAME='idx_station'",
                    (table,),
                )
                if not int(cur.fetchone()[0]):
                    cur.execute(
                        f"ALTER TABLE {quoteIdent(table)} "
                        f"ADD KEY idx_station ({quoteIdent('station')})"
                    )
            conn.commit()
            for table in tables:
                cur.execute(
                    f"SELECT id, sourceFileName FROM {quoteIdent(table)} "
                    f"WHERE {quoteIdent('station')} IS NULL"
                )
                updates = []
                for rowId, source in cur.fetchall():
                    station = stationFromPath(source)
                    if station:
                        updates.append((station, rowId))
                filled = 0
                for batch in chunked(updates, 400):
                    cur.executemany(
                        f"UPDATE {quoteIdent(table)} SET {quoteIdent('station')}=%s WHERE id=%s",
                        batch,
                    )
                    filled += len(batch)
                if filled:
                    print(f"[schema] {table}: backfill station {filled} rows", flush=True)
            conn.commit()
        _ENSURED_STATION = True
    finally:
        conn.close()


def stripStoredSourceFileNamePrefix() -> None:
    """Rewrite stored sourceFileName from /mnt/HDZipPackage/fxhc_... to fxhc_..."""
    global _STRIPPED_ZIP_ROOT
    if _STRIPPED_ZIP_ROOT:
        return
    root = str(Common.ZIP_PACKAGE_ROOT).replace("\\", "/").rstrip("/") + "/"
    start = len(root) + 1
    like = root + "%"
    conn = mysqlConnect()
    leftover = 0
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout = 180")
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE() AND COLUMN_NAME='sourceFileName'
                  AND (TABLE_NAME REGEXP '_boardChipInfo$' OR TABLE_NAME REGEXP '_testInfo$')
                ORDER BY TABLE_NAME
                """
            )
            tables = [row[0] for row in cur.fetchall()]
            for table in tables:
                filled = 0
                while True:
                    cur.execute(
                        f"SELECT id FROM {quoteIdent(table)} "
                        f"WHERE sourceFileName LIKE %s ORDER BY id LIMIT 400",
                        (like,),
                    )
                    ids = [row[0] for row in cur.fetchall()]
                    if not ids:
                        break
                    marks = ",".join(["%s"] * len(ids))
                    updated = False
                    lastErr = None
                    for attempt in range(8):
                        try:
                            cur.execute(
                                f"UPDATE {quoteIdent(table)} "
                                f"SET sourceFileName = SUBSTRING(sourceFileName, %s) "
                                f"WHERE id IN ({marks}) AND sourceFileName LIKE %s",
                                [start, *ids, like],
                            )
                            conn.commit()
                            filled += int(cur.rowcount or 0)
                            updated = True
                            break
                        except Exception as exc:
                            conn.rollback()
                            lastErr = exc
                            errno = exc.args[0] if exc.args else None
                            if errno != 1205:
                                raise
                            time.sleep(min(20, 2 ** attempt))
                    if not updated:
                        leftover += len(ids)
                        print(
                            f"[schema] {table}: strip prefix lock wait, leftover={len(ids)} {lastErr}",
                            flush=True,
                        )
                        break
                if filled:
                    print(
                        f"[schema] {table}: strip {root.rstrip('/')} from {filled} sourceFileName",
                        flush=True,
                    )
        if leftover == 0:
            _STRIPPED_ZIP_ROOT = True
    finally:
        conn.close()


def renameCreatedAtToCreatedTime() -> None:
    """createdAt → createdTime; boardChipInfo/testInfo values come from L2 zip testedAt."""
    global _RENAMED_CREATED_TIME
    if _RENAMED_CREATED_TIME:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout = 180")
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE() AND COLUMN_NAME='createdAt'
                  AND (TABLE_NAME REGEXP '_boardChipInfo$'
                    OR TABLE_NAME REGEXP '_testInfo$')
                ORDER BY TABLE_NAME
                """
            )
            for table in [row[0] for row in cur.fetchall()]:
                cur.execute(
                    "SELECT COUNT(*) FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME='createdTime'",
                    (table,),
                )
                if int(cur.fetchone()[0]):
                    continue
                cur.execute(
                    f"ALTER TABLE {quoteIdent(table)} "
                    f"CHANGE {quoteIdent('createdAt')} {quoteIdent('createdTime')} "
                    f"DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP"
                )
                print(f"[schema] {table}.createdAt -> createdTime", flush=True)
            conn.commit()
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.TABLES
                WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME REGEXP '_boardChipInfo$'
                ORDER BY TABLE_NAME
                """
            )
            for table in [row[0] for row in cur.fetchall()]:
                cur.execute(
                    "SELECT COUNT(*) FROM information_schema.STATISTICS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND INDEX_NAME='idx_createdTime'",
                    (table,),
                )
                if not int(cur.fetchone()[0]):
                    cur.execute(
                        f"ALTER TABLE {quoteIdent(table)} "
                        f"ADD KEY idx_createdTime ({quoteIdent('createdTime')})"
                    )
            conn.commit()
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE() AND COLUMN_NAME IN ('createdTime','sourceFileName')
                  AND (TABLE_NAME REGEXP '_boardChipInfo$' OR TABLE_NAME REGEXP '_testInfo$')
                GROUP BY TABLE_NAME
                HAVING SUM(COLUMN_NAME='createdTime') > 0 AND SUM(COLUMN_NAME='sourceFileName') > 0
                ORDER BY TABLE_NAME
                """
            )
            for table in [row[0] for row in cur.fetchall()]:
                filled = 0
                lastId = 0
                while True:
                    cur.execute(
                        f"SELECT id, sourceFileName, createdTime FROM {quoteIdent(table)} "
                        f"WHERE id > %s ORDER BY id LIMIT 400",
                        (lastId,),
                    )
                    rows = cur.fetchall()
                    if not rows:
                        break
                    lastId = rows[-1][0]
                    updates = []
                    for rowId, source, current in rows:
                        ts = createdTimeFromPath(source)
                        if ts is not None and current != ts:
                            updates.append((ts, rowId))
                    if updates:
                        cur.executemany(
                            f"UPDATE {quoteIdent(table)} SET {quoteIdent('createdTime')}=%s WHERE id=%s",
                            updates,
                        )
                        conn.commit()
                        filled += len(updates)
                if filled:
                    print(f"[schema] {table}: set createdTime from path {filled} rows", flush=True)
        _RENAMED_CREATED_TIME = True
    finally:
        conn.close()


def _hasColumn(cur, table: str, col: str) -> bool:
    cur.execute(
        "SELECT COUNT(*) FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME=%s",
        (table, col),
    )
    return int(cur.fetchone()[0]) > 0


def _execDdl(cur, sql: str) -> None:
    for attempt in range(8):
        try:
            cur.execute(sql)
            return
        except Exception as exc:
            errno = exc.args[0] if exc.args else None
            if errno != 1205 or attempt == 7:
                raise
            time.sleep(min(20, 2 ** attempt))


def _dropColumnInstant(cur, table: str, column: str) -> bool:
    """Drop a denormalized column. Never fall back to COPY/INPLACE on huge tables."""
    if not _hasColumn(cur, table, column):
        return False
    try:
        cur.execute(
            f"ALTER TABLE {quoteIdent(table)} "
            f"DROP COLUMN {quoteIdent(column)}, ALGORITHM=INSTANT"
        )
        print(f"[schema] {table}: drop {column} instant", flush=True)
        return True
    except Exception as exc:
        print(f"[schema] {table}: skip drop {column} ({exc})", flush=True)
        return False


def alignProductTimeColumns() -> None:
    """Keep createdTime on parent tables only; drop child copies. No full-table JOIN."""
    global _ALIGNED_PRODUCT_TIMES
    if _ALIGNED_PRODUCT_TIMES:
        return
    renameCreatedAtToCreatedTime()
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout = 300")
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE() AND COLUMN_NAME='updatedAt'
                  AND TABLE_NAME REGEXP
                    '_(boardChipInfo|testInfo|testPStateTarget|testSensorData|boardNvLink)$'
                ORDER BY TABLE_NAME
                """
            )
            for table in [row[0] for row in cur.fetchall()]:
                if _dropColumnInstant(cur, table, "updatedAt"):
                    continue
                _execDdl(
                    cur,
                    f"ALTER TABLE {quoteIdent(table)} DROP COLUMN {quoteIdent('updatedAt')}",
                )
                print(f"[schema] {table}: drop updatedAt", flush=True)
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.TABLES
                WHERE TABLE_SCHEMA=DATABASE()
                  AND TABLE_NAME REGEXP '_(boardChipInfo|testInfo)$'
                ORDER BY TABLE_NAME
                """
            )
            for table in [row[0] for row in cur.fetchall()]:
                if not _hasColumn(cur, table, "createdTime"):
                    _execDdl(
                        cur,
                        f"ALTER TABLE {quoteIdent(table)} "
                        f"ADD COLUMN {quoteIdent('createdTime')} DATETIME NULL",
                    )
                    print(f"[schema] {table}: add createdTime", flush=True)
                    continue
                cur.execute(
                    "SELECT IS_NULLABLE, COLUMN_DEFAULT FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME='createdTime'",
                    (table,),
                )
                meta = cur.fetchone()
                if meta and (meta[0] != "YES" or meta[1] is not None):
                    _execDdl(
                        cur,
                        f"ALTER TABLE {quoteIdent(table)} "
                        f"MODIFY {quoteIdent('createdTime')} DATETIME NULL",
                    )
            cur.execute(
                """
                SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE()
                  AND COLUMN_NAME IN ('createdTime', 'createdAt')
                  AND TABLE_NAME REGEXP '_(testPStateTarget|testSensorData|boardNvLink)$'
                ORDER BY TABLE_NAME, COLUMN_NAME
                """
            )
            for table, column in cur.fetchall():
                _dropColumnInstant(cur, table, column)
            conn.commit()
        _ALIGNED_PRODUCT_TIMES = True
    finally:
        conn.close()


def dropBoardInfoColumn() -> None:
    """boardInfo duplicates boardSku; keep BoardSku only."""
    global _DROPPED_BOARD_INFO
    if _DROPPED_BOARD_INFO:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout = 180")
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE() AND COLUMN_NAME='boardInfo'
                  AND TABLE_NAME REGEXP '_boardChipInfo$'
                ORDER BY TABLE_NAME
                """
            )
            for table in [row[0] for row in cur.fetchall()]:
                _execDdl(
                    cur,
                    f"ALTER TABLE {quoteIdent(table)} DROP COLUMN {quoteIdent('boardInfo')}",
                )
                print(f"[schema] {table}: drop boardInfo", flush=True)
        _DROPPED_BOARD_INFO = True
    finally:
        conn.close()


def ensureBoardChipTestGpuColumns() -> None:
    """Add remaining ModsHeader (testGpu) columns to existing boardChipInfo tables."""
    global _ENSURED_TESTGPU_COLS
    if _ENSURED_TESTGPU_COLS:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout = 180")
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.TABLES
                WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME REGEXP '_boardChipInfo$'
                ORDER BY TABLE_NAME
                """
            )
            tables = [row[0] for row in cur.fetchall()]
            for table in tables:
                cur.execute(
                    """
                    SELECT COLUMN_NAME FROM information_schema.COLUMNS
                    WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s
                    """,
                    (table,),
                )
                existing = {row[0] for row in cur.fetchall()}
                pending = [
                    (name, spec)
                    for name, spec in BOARD_CHIP_TESTGPU_COLS
                    if name not in existing
                ]
                if not pending:
                    continue
                after = "syspipeMask" if "syspipeMask" in existing else None
                parts = []
                for name, spec in pending:
                    clause = f"ADD COLUMN {quoteIdent(name)} {spec}"
                    if after:
                        clause += f" AFTER {quoteIdent(after)}"
                    parts.append(clause)
                    after = name
                _execDdl(cur, f"ALTER TABLE {quoteIdent(table)} " + ", ".join(parts))
                print(
                    f"[schema] {table}: add testGpu cols {', '.join(name for name, _ in pending)}",
                    flush=True,
                )
            conn.commit()
        _ENSURED_TESTGPU_COLS = True
    finally:
        conn.close()


def ensureBoardChipSerialNumberIndex() -> None:
    """WO -> SN join for GPU Test Summary uses boardChipInfo.SerialNumber."""
    global _ENSURED_SERIAL_INDEX
    if _ENSURED_SERIAL_INDEX:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout = 180")
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.TABLES
                WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME REGEXP '_boardChipInfo$'
                ORDER BY TABLE_NAME
                """
            )
            tables = [row[0] for row in cur.fetchall()]
            for table in tables:
                cur.execute(
                    """
                    SELECT COUNT(*) FROM information_schema.STATISTICS
                    WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s
                      AND INDEX_NAME='idx_serialNumber'
                    """,
                    (table,),
                )
                if int(cur.fetchone()[0]):
                    continue
                _execDdl(
                    cur,
                    f"ALTER TABLE {quoteIdent(table)} "
                    f"ADD KEY idx_serialNumber ({quoteIdent('SerialNumber')})",
                )
                print(f"[schema] {table}: add idx_serialNumber", flush=True)
            conn.commit()
        _ENSURED_SERIAL_INDEX = True
    finally:
        conn.close()


def dropTestInfoFacilityColumn() -> None:
    """Remove testInfo.facility; plant stays on Oplus / process, not MLE tests."""
    global _DROPPED_TEST_FACILITY
    if _DROPPED_TEST_FACILITY:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout = 180")
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE() AND COLUMN_NAME='facility'
                  AND TABLE_NAME REGEXP '_testInfo$'
                ORDER BY TABLE_NAME
                """
            )
            for table in [row[0] for row in cur.fetchall()]:
                _execDdl(
                    cur,
                    f"ALTER TABLE {quoteIdent(table)} DROP COLUMN {quoteIdent('facility')}",
                )
                print(f"[schema] {table}: drop facility", flush=True)
        _DROPPED_TEST_FACILITY = True
    finally:
        conn.close()


def dropEmptyTestInfoVirtualTestName() -> None:
    """Drop virtualTestName when a product table has the column but no real values."""
    global _DROPPED_EMPTY_VIRTUAL_TEST_NAME
    if _DROPPED_EMPTY_VIRTUAL_TEST_NAME:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout = 180")
            cur.execute(
                """
                SELECT TABLE_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE()
                  AND TABLE_NAME REGEXP '_testInfo$'
                  AND COLUMN_NAME='virtualTestName'
                ORDER BY TABLE_NAME
                """
            )
            for table in [row[0] for row in cur.fetchall()]:
                cur.execute(
                    f"SELECT 1 FROM {quoteIdent(table)} "
                    f"WHERE {quoteIdent('virtualTestName')} IS NOT NULL "
                    f"AND TRIM({quoteIdent('virtualTestName')}) <> '' LIMIT 1"
                )
                if cur.fetchone():
                    continue
                if _dropColumnInstant(cur, table, "virtualTestName"):
                    Common.fieldWatch._columns.pop(table, None)
            conn.commit()
        _DROPPED_EMPTY_VIRTUAL_TEST_NAME = True
    finally:
        conn.close()


_DIE_SPLIT_COL_RE = re.compile(
    r"^(die\d+(Avg|Min|GpcAvg)|outputDie\d+|nvvdd\d+)$"
)
_DIE_KEY_COL_RE = re.compile(r"^dieKey\d+$")


def alignDieTestColumns() -> None:
    """Keep one JSON column per die (dieKeyN). Drop exploded per-metric columns."""
    global _ALIGNED_DIE_JSON
    if _ALIGNED_DIE_JSON:
        return
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout = 180")
            cur.execute(
                """
                SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE
                FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA=DATABASE()
                  AND TABLE_NAME REGEXP '_testInfo$'
                  AND (
                    COLUMN_NAME REGEXP '^dieKey[0-9]+$'
                    OR COLUMN_NAME REGEXP '^die[0-9]+(Avg|Min|GpcAvg)$'
                    OR COLUMN_NAME REGEXP '^outputDie[0-9]+$'
                    OR COLUMN_NAME REGEXP '^nvvdd[0-9]+$'
                  )
                ORDER BY TABLE_NAME, COLUMN_NAME
                """
            )
            byTable: dict[str, list[tuple[str, str]]] = {}
            for table, column, dataType in cur.fetchall():
                byTable.setdefault(table, []).append((column, str(dataType or "").lower()))
            for table, cols in byTable.items():
                changed = False
                for column, _dataType in cols:
                    if _DIE_SPLIT_COL_RE.match(column):
                        if _dropColumnInstant(cur, table, column):
                            changed = True
                for column, dataType in cols:
                    if not _DIE_KEY_COL_RE.match(column):
                        continue
                    if dataType in {"json", "text", "longtext", "mediumtext"}:
                        continue
                    comment = quoteSqlString(
                        "JSON Dies[] 中 Die_Key 对应的一颗 die，值为该 die 的非空测试字段"
                    )
                    try:
                        cur.execute(
                            f"ALTER TABLE {quoteIdent(table)} "
                            f"MODIFY COLUMN {quoteIdent(column)} JSON NULL COMMENT {comment}"
                        )
                        print(f"[schema] {table}: {column} -> JSON", flush=True)
                        changed = True
                    except Exception as exc:
                        print(f"[schema] {table}: skip modify {column} ({exc})", flush=True)
                        if _dropColumnInstant(cur, table, column):
                            changed = True
                if changed:
                    Common.fieldWatch._columns.pop(table, None)
            conn.commit()
        _ALIGNED_DIE_JSON = True
    finally:
        conn.close()


def ensureProductSchema(product: str) -> None:
    tables = tablesForProduct(product)
    ensureSchema(ddlForProduct(product))
    alignGpuColumnNames()
    renameBoardChipProdSerialNum()
    ensureBoardChipStationColumn()
    stripStoredSourceFileNamePrefix()
    renameCreatedAtToCreatedTime()
    alignProductTimeColumns()
    dropBoardInfoColumn()
    ensureBoardChipTestGpuColumns()
    ensureBoardChipSerialNumberIndex()
    dropTestInfoFacilityColumn()
    alignDieTestColumns()
    widenSourceFileName(tables)
    widenOverflowColumns(tables)


def ddlForProduct(product: str) -> str:
    sql = DDL
    for logical in LOGICAL_TABLES:
        sql = sql.replace(
            f"CREATE TABLE IF NOT EXISTS {logical} ",
            f"CREATE TABLE IF NOT EXISTS {quoteIdent(tableName(product, logical))} ",
        )
    return sql


def isValidTest(row: dict[str, Any]) -> int:
    name = row.get("name") or ""
    num = row.get("num")
    testSeq = row.get("testSeq")
    parent = row.get("parentTestSeq")
    duration = row.get("durationUs") or 0
    rc = row.get("rc")
    if name == "SetPState":
        return 0
    if num == 0 and testSeq == parent and duration < 1_000_000:
        return 0
    if rc not in (None, 0):
        return 1
    if num not in (None, 0) and duration >= 1_000_000:
        return 1
    return 0


def _flagValues(args: str, flag: str) -> list[str]:
    return [m.group(1) for m in re.finditer(rf"(?:^|\s){re.escape(flag)}\s+(\S+)", args)]


def extractCommandLine(run: dict[str, Any]) -> dict[str, str | None]:
    cmd = run.get("CommandLine") or {}
    script = os.path.basename(str(cmd.get("Script") or "").strip()) or None
    args = cmd.get("ScriptArgs") or ""
    spec = None
    for flag in ("-readspec", "-spec"):
        values = _flagValues(args, flag)
        if values:
            spec = os.path.basename(values[0])
            if spec.lower().endswith(".spc"):
                spec = spec[:-4]
            break
    pci = _flagValues(args, "-only_pci_dev")
    return {"commandScript": script, "commandSpec": spec, "commandPciDev": pci[0] if pci else None}


def _boardRoot(report: dict[str, Any]) -> dict[str, Any]:
    boards = report.get("BoardInfo") or []
    return boards[0] if isinstance(boards, list) and boards else {}


def _firstChip(report: dict[str, Any], gpu: int) -> dict[str, Any]:
    chips = _boardRoot(report).get("ChipInfo") or []
    if not isinstance(chips, list):
        return {}
    for chip in chips:
        if chip.get("Gpu") == gpu:
            return chip
    return chips[0] if chips else {}


def _gpuSummary(run: dict[str, Any], gpu: int) -> dict[str, Any]:
    summaries = run.get("GpuSummary") or []
    if not isinstance(summaries, list):
        return {}
    for item in summaries:
        if item.get("Gpu") == gpu:
            return item
    return summaries[0] if summaries else {}


def extractBoardChip(report: dict[str, Any], run: dict[str, Any], header: dict[str, Any], sourceFileName: str) -> dict[str, Any]:
    gpuIndex = asInt(header.get("Gpu")) or 0
    pci = header.get("PciInfo") or {}
    rom = header.get("RomInfo") or {}
    temps = header.get("InitTemperaturesDegC") or {}
    vf = header.get("VfCurvesGenerationLatencySecs")
    if not isinstance(vf, dict):
        vf = {}
    cmd = extractCommandLine(run)
    root = _boardRoot(report)
    chip = _firstChip(report, gpuIndex)
    infoRom = chip.get("InfoRom") or {}
    summary = _gpuSummary(run, gpuIndex)
    finalRc = run.get("FinalRcData") or {}
    row = {
        "sourceFileName": sourceFileName,
        "runId": asInt(run.get("RunId")) or 0,
        "mleMode": asInt(run.get("MleMode")),
        **cmd,
        "gpu": gpuIndex,
        "deviceKey": asInt(header.get("Device_Key")),
        "gpuName": header.get("GpuName"),
        "product": header.get("Product"),
        "SerialNumber": header.get("ProdSerialNum"),
        "chipName": header.get("ChipName"),
        "deviceId": header.get("DeviceId"),
        "deviceType": asInt(header.get("DeviceType")),
        "displayEn": asBoolInt(header.get("DisplayEn")),
        "memorySizeMb": asInt(header.get("MemorySizeMB")),
        "ramProtocol": header.get("RamProtocol"),
        "pdi": header.get("PDI"),
        "chipSkuFileVer": asInt(header.get("ChipSkuFileVer")),
        "devType": header.get("DevType"),
        "boardId": root.get("BoardId"),
        "boardSku": root.get("BoardSku"),
        "chipRev": chip.get("ChipRev"),
        "secFuse": chip.get("SecFuse"),
        "skuId": chip.get("SkuId"),
        "ecid": chip.get("Ecid"),
        "rawEcid": chip.get("RawEcid"),
        "foundry": chip.get("Foundry"),
        "fbVendor": chip.get("FbVendor"),
        "hbmRev": chip.get("HbmRev"),
        "romObject": infoRom.get("Object"),
        "romBuildDate": infoRom.get("BuildDate"),
        "romMarketingName": cleanSentinel(infoRom.get("MarketingName")),
        "romSerialNumber": cleanSentinel(infoRom.get("SerialNumber")),
        "romMemoryPartId": cleanSentinel(infoRom.get("MemoryPartId")),
        "romMemoryDateCode": cleanSentinel(infoRom.get("MemoryDateCode")),
        "romProductPartNum": infoRom.get("ProductPartNum"),
        "rom699ProdPartNum": infoRom.get("699ProdPartNum"),
        "romVersion": rom.get("Version"),
        "romVariant": rom.get("Variant"),
        "romGuid": rom.get("Guid"),
        "pStateVer": asFloat(header.get("PStateVer")),
        "nvvddMv": asInt(header.get("NVVDDmV")),
        "gpcMask": None if header.get("GpcMask") is None else str(header.get("GpcMask")),
        "fbpMask": None if header.get("FbpMask") is None else str(header.get("FbpMask")),
        "fbioMask": None if header.get("FbioMask") is None else str(header.get("FbioMask")),
        "xpMask": None if header.get("XpMask") is None else str(header.get("XpMask")),
        "nvdecMask": None if header.get("NvdecMask") is None else str(header.get("NvdecMask")),
        "nvencMask": None if header.get("NvencMask") is None else str(header.get("NvencMask")),
        "nvjpgMask": None if header.get("NvjpgMask") is None else str(header.get("NvjpgMask")),
        "ofaMask": None if header.get("OfaMask") is None else str(header.get("OfaMask")),
        "syspipeMask": None if header.get("SyspipeMask") is None else str(header.get("SyspipeMask")),
        "physicalId": asInt(header.get("PhysicalId")),
        "dramclkSpeedBinMHz": asInt(header.get("DramclkSpeedBinMHz")),
        "cpcMasks": joinList(header.get("CpcMasks")),
        "pacMask": joinList(header.get("PacMask")),
        "c2cHbiMask": joinList(header.get("C2cHbiMask")),
        "hsHubNvlMask": None if header.get("HsHubNvlMask") is None else str(header.get("HsHubNvlMask")),
        "hsHubMask": None if header.get("HsHubMask") is None else str(header.get("HsHubMask")),
        "sysltcMask": None if header.get("SysltcMask") is None else str(header.get("SysltcMask")),
        "syspipeGfxMask": None if header.get("SyspipeGfxMask") is None else str(header.get("SyspipeGfxMask")),
        "gpcGfxMask": None if header.get("GpcGfxMask") is None else str(header.get("GpcGfxMask")),
        "tpcGfxMasks": joinList(header.get("TpcGfxMasks")),
        "vfCurvesPmu": asFloat(vf.get("Pmu")),
        "vfCurvesMaxPmu": asFloat(vf.get("MaxPmu")),
        "vfCurvesMods": asFloat(vf.get("Mods")),
        "eccEn": joinList(header.get("EccEn")),
        "pesMasks": joinList(header.get("PesMasks")),
        "ropMasks": joinList(header.get("RopMasks")),
        "tpcMasks": joinList(header.get("TpcMasks")),
        "l2Masks": joinList(header.get("L2Masks")),
        "l2SliceMasks": joinList(header.get("L2SliceMasks")),
        "pStates": joinList(header.get("PStates")),
        "pciBdf": pci.get("PciBDF"),
        "pciDomain": asInt(pci.get("Domain")),
        "pciBus": asInt(pci.get("Bus")),
        "pciDevice": asInt(pci.get("Device")),
        "pciFunction": asInt(pci.get("Function")),
        "pciWidth": asInt(pci.get("Width")),
        "aslmSupport": asBoolInt(pci.get("AslmSupport")),
        "linkSpeedGbps": asFloat(pci.get("LinkSpeedGbps")),
        "linkBandwidthGbps": asFloat(pci.get("LinkBandwidthGbps")),
        "aspm": pci.get("Aspm"),
        "aspmCya": pci.get("AspmCya"),
        "initGpuTemperatureDegC": asFloat(temps.get("Gpu")),
        "gpuSummaryStartTime": summary.get("StartTime"),
        "gpuSummaryEndTime": summary.get("EndTime"),
        "gpuSummaryDurationMs": asInt(summary.get("DurationMs")),
        "finalRc": asInt(summary.get("FinalRc") if summary.get("FinalRc") is not None else finalRc.get("RcNumber")),
        "finalRcText": finalRc.get("RcText"),
        "finalVirtualTestName": finalRc.get("VirtualTestName"),
        "finalVirtualTestDescription": finalRc.get("VirtualTestDescription"),
        "_summary": summary,
    }
    _mergeWatch(row, "SystemInfo", report.get("SystemInfo"))
    _mergeWatch(row, "SystemInfo.Chipset", (report.get("SystemInfo") or {}).get("Chipset"))
    _mergeWatch(row, "CommandLine", run.get("CommandLine"))
    _mergeWatch(row, "FinalRcData", finalRc)
    _mergeWatch(row, "ModsHeader[]", header)
    _mergeWatch(row, "ModsHeader[].PciInfo", pci)
    _mergeWatch(row, "BoardInfo[]", root)
    return row


def _dieMetricToken(name: str) -> str:
    return re.sub(r"[\s()]+", "_", str(name or "")).strip("_")


def _dieIndex(die: dict[str, Any], fallback: int) -> int | None:
    key = die.get("Die_Key")
    if isinstance(key, bool):
        return fallback
    if isinstance(key, int):
        return key
    if isinstance(key, float) and key.is_integer():
        return int(key)
    return fallback


def _dieMetricKind(name: str) -> str | None:
    """Classify a per-die sensor name without product-specific suffixes."""
    if not name or name in {"Die_Key", "Die"}:
        return None
    if isOffsetSensor(name) or "OFFSET" in name.upper():
        return None
    token = _dieMetricToken(name).upper()
    if not token:
        return None
    if token.startswith("NVVDD"):
        return "nvvdd"
    if "OUTPUT_DIE" in token:
        return "output"
    if re.search(r"DIE\d*_GPC_AVG", token):
        return "gpcAvg"
    if re.search(r"DIE\d*_GPC_MIN", token):
        return None
    if re.search(r"DIE\d*_AVG", token):
        return "avg"
    if re.search(r"DIE\d*_MIN", token):
        return "min"
    return None


def _dieJsonValue(payload: Any) -> Any:
    """Keep SensorSummary Min/Max/Avg, or summarize non-null series. Drop all-null."""
    if isinstance(payload, bool):
        return None
    if isinstance(payload, (int, float)):
        return float(payload)
    if isinstance(payload, dict) and any(key in payload for key in ("Min", "Max", "Avg")):
        out: dict[str, float] = {}
        for key in ("Min", "Max", "Avg"):
            value = asFloat(payload.get(key))
            if value is not None:
                out[key] = value
        return out or None
    if isinstance(payload, list):
        nums = [float(item) for item in payload if isinstance(item, (int, float)) and not isinstance(item, bool)]
        if not nums:
            return None
        return {"Min": min(nums), "Max": max(nums), "Avg": sum(nums) / len(nums)}
    return None


def extractDieTestColumns(
    sensorData: Any,
    sensorSummary: Any,
    metrics: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """One JSON column per die with data: dieKey0, dieKey1, ... Skip empty dies."""
    metrics = metrics if metrics is not None else {}
    dies = None
    if isinstance(sensorSummary, dict) and isinstance(sensorSummary.get("Dies"), list):
        dies = sensorSummary.get("Dies")
    if not dies and isinstance(sensorData, dict) and isinstance(sensorData.get("Dies"), list):
        dies = sensorData.get("Dies")
    if not isinstance(dies, list):
        _qualityCount(metrics, "missingFields", "Dies")
        return {}
    out: dict[str, Any] = {}
    metrics["pointCount"] = int(metrics.get("pointCount") or 0) + len(dies)
    for index, die in enumerate(dies):
        if not isinstance(die, dict):
            _qualityCount(metrics, "invalidFields", "dieNotObject")
            continue
        metrics["diesSeen"] = int(metrics.get("diesSeen") or 0) + 1
        if "Die_Key" not in die:
            _qualityCount(metrics, "missingFields", "Die_Key")
        dieKey = _dieIndex(die, index)
        if dieKey is None or dieKey < 0 or dieKey > 31:
            _qualityCount(metrics, "invalidFields", "Die_Key")
            continue
        payload: dict[str, Any] = {"Die_Key": dieKey}
        for key, raw in die.items():
            if key in {"Die_Key", "Die"}:
                continue
            if not _dieMetricKind(key):
                _qualityCount(metrics, "dropReasons", "unsupportedMetric")
                continue
            value = _dieJsonValue(raw)
            if value is None:
                if isinstance(raw, list) and not any(item is not None for item in raw):
                    metrics["nullSeries"] = int(metrics.get("nullSeries") or 0) + 1
                _qualityCount(metrics, "dropReasons", "nullOrInvalidValue")
                continue
            metrics["nonNullCount"] = int(metrics.get("nonNullCount") or 0) + 1
            payload[key] = value
        if len(payload) <= 1:
            _qualityCount(metrics, "dropReasons", "emptyDie")
            continue
        column = f"dieKey{dieKey}"
        text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        out[column] = text
        Common.fieldWatch.noteScalarColumn(
            "testInfo",
            column,
            text,
            comment=f"JSON Dies[] Die_Key={dieKey} 的一颗 die，值为该 die 解析后的非空测试字段",
            jsonPath="$.Tests[].Results.SensorSummary.Dies[]",
            jsonColumn=True,
        )
        metrics["stored"] = int(metrics.get("stored") or 0) + 1
    return out


def extractPstate(info: dict[str, Any]) -> dict[str, Any] | None:
    targets = info.get("PStateTargets")
    if not isinstance(targets, dict) or not targets:
        return None
    row = {
        "pcieSpeed": asFloat(targets.get("PcieSpeed")),
        "clkM": asFloat(targets.get("ClkM")),
        "clkGpc": asFloat(targets.get("ClkGpc")),
        "clkXbar": asFloat(targets.get("ClkXbar")),
        "clkSys": asFloat(targets.get("ClkSys")),
        "clkPwr": asFloat(targets.get("ClkPwr")),
        "clkNvd": asFloat(targets.get("ClkNvd")),
        "clkPexGen": asInt(targets.get("ClkPexGen")),
        "nvvdd": asFloat(targets.get("NVVDD")),
        "msvdd": asFloat(targets.get("MSVDD")),
    }
    _mergeWatch(row, "Tests[].Info.PStateTargets", targets)
    return row


def extractTests(
    run: dict[str, Any],
    sourceFileName: str,
    dieMetrics: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    testsOut: list[dict[str, Any]] = []
    pstates: list[dict[str, Any]] = []
    for test in run.get("Tests") or []:
        info = test.get("Info") or {}
        data = test.get("Data") or {}
        results = test.get("Results") or {}
        perf = {}
        rawPerf = data.get("PerfData")
        if isinstance(rawPerf, list) and rawPerf and isinstance(rawPerf[0], dict):
            perf = rawPerf[0]
        elif isinstance(rawPerf, dict):
            perf = rawPerf
        progress = results.get("Progress%")
        gpuIndex = asInt(info.get("Gpu")) or 0
        row = {
            "sourceFileName": sourceFileName,
            "runId": asInt(run.get("RunId")) or 0,
            "gpuIndex": gpuIndex,
            "deviceKey": asInt(info.get("Device_Key")),
            "testSeq": asInt(info.get("TestSeq")),
            "parentTestSeq": asInt(info.get("ParentTestSeq")),
            "num": asInt(info.get("Num")),
            "parentNum": asInt(info.get("ParentNum")),
            "name": info.get("Name") or "",
            "virtualTestName": info.get("VirtualTestName"),
            "virtualTestDescription": info.get("VirtualTestDescription"),
            "startingPState": info.get("StartingPState"),
            "startingPStateDesc": info.get("StartingPStateDesc"),
            "startTimeUs": asInt(data.get("StartTimeUs")),
            "endTimeUs": asInt(data.get("EndTimeUs")),
            "durationUs": asInt(results.get("DurationUs")),
            "rc": asInt(results.get("Rc")),
            "rcText": results.get("RcText"),
            "progressStep": asInt(results.get("ProgressStep")),
            "progressMaxSteps": asInt(results.get("ProgressMaxSteps")),
            "progressPercent": None if progress is None else str(progress),
            "gflops": asFloat(data.get("Gflops")),
            "perfSmThroughput": asFloat(perf.get("PercentSmThroughput")),
            "perfAvgGpcClkMhz": asFloat(perf.get("AvgGpcClkMHz")),
            "perfTimeTakenMs": asFloat(perf.get("TimeTakenMs")),
            "perfGflops": asFloat(perf.get("GFlops")),
            "_sensorData": data.get("SensorData"),
            "_sensorSummary": results.get("SensorSummary"),
        }
        _mergeWatch(row, "Tests[].Info", info)
        _mergeWatch(row, "Tests[].Data", data)
        _mergeWatch(row, "Tests[].Results", results)
        _mergeWatch(row, "Data.PerfData[]", perf)
        if Common._scalarHasStoredValue(row.get("virtualTestName")):
            Common.fieldWatch.noteScalarColumn(
                "testInfo",
                "virtualTestName",
                row["virtualTestName"],
                jsonPath="$.Tests[].Info.VirtualTestName",
            )
        row.update(extractDieTestColumns(
            data.get("SensorData"), results.get("SensorSummary"), dieMetrics
        ))
        row["isValidTest"] = isValidTest(row)
        testsOut.append(row)
        target = extractPstate(info)
        if target is not None:
            target["testSeq"] = row["testSeq"]
            target["gpuIndex"] = gpuIndex
            target["runId"] = row["runId"]
            pstates.append(target)
    return testsOut, pstates


def sensorUnitMap(run: dict[str, Any]) -> dict[str, str]:
    units = run.get("Units") or {}
    info = units.get("SensorInfo") if isinstance(units.get("SensorInfo"), dict) else None
    if info is None:
        info = {k: v for k, v in units.items() if isinstance(v, dict) and "Unit" in v}
    out: dict[str, str] = {}
    for name, payload in info.items():
        unit = payload.get("Unit") if isinstance(payload, dict) else None
        out[name] = "" if unit is None else str(unit)
    return out


def extractSensors(
    test: dict[str, Any],
    units: dict[str, str],
    metrics: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    metrics = metrics if metrics is not None else {}
    data = test.get("_sensorData")
    if not isinstance(data, dict):
        _qualityCount(metrics, "missingFields", "SensorData")
        return []
    timestamps = data.get("TestTimestampsUs")
    if not isinstance(timestamps, list):
        _qualityCount(metrics, "missingFields", "TestTimestampsUs")
        timestamps = []
    names = [name for name in units if name in data] or [n for n in data if n != "TestTimestampsUs"]
    rows: list[dict[str, Any]] = []
    for name in names:
        if isOffsetSensor(name):
            _qualityCount(metrics, "dropReasons", "offsetSensor")
            continue
        series = data.get(name)
        if not isinstance(series, list):
            _qualityCount(metrics, "invalidFields", str(name))
            continue
        metrics["seriesCount"] = int(metrics.get("seriesCount") or 0) + 1
        metrics["pointCount"] = int(metrics.get("pointCount") or 0) + len(series)
        nonNull = sum(1 for item in series if item is not None)
        metrics["nonNullCount"] = int(metrics.get("nonNullCount") or 0) + nonNull
        if nonNull == 0:
            metrics["nullSeries"] = int(metrics.get("nullSeries") or 0) + 1
        unit = units.get(name, "")
        if not unit:
            _qualityCount(metrics, "missingFields", f"unit:{name}")
        for index, raw in enumerate(series):
            if raw is None:
                _qualityCount(metrics, "dropReasons", "nullPoint")
                continue
            timestamp = timestamps[index] if index < len(timestamps) else None
            if timestamp is None:
                _qualityCount(metrics, "dropReasons", "missingTimestamp")
                continue
            point = {
                "sensorName": name, "sensorUnit": unit, "timestampUs": timestamp,
                "sourceIndex": index, "valueNumber": None, "valueText": None,
                "runId": test.get("runId"), "gpuIndex": test.get("gpuIndex"), "testSeq": test.get("testSeq"),
            }
            if isinstance(raw, (int, float)) and not isinstance(raw, bool):
                point["valueNumber"] = float(raw)
            elif isinstance(raw, (dict, list)):
                _qualityCount(metrics, "invalidFields", f"nested:{name}")
                _qualityCount(metrics, "dropReasons", "nestedValue")
                continue
            else:
                text = str(raw)
                if len(text) > 512:
                    _qualityCount(metrics, "invalidFields", f"tooLong:{name}")
                    _qualityCount(metrics, "dropReasons", "valueTextTooLong")
                    continue
                point["valueText"] = text
            rows.append(point)
            metrics["stored"] = int(metrics.get("stored") or 0) + 1
    return rows


def _nvlinkAsRecords(payload: Any) -> list[dict[str, Any]]:
    if payload is None:
        return []
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        if payload and all(str(key).isdigit() for key in payload):
            return [
                payload[key]
                for key in sorted(payload, key=lambda item: int(str(item)))
                if isinstance(payload[key], dict)
            ]
        return [payload]
    return []


def extractNvlink(
    summary: dict[str, Any],
    skipZeroCounters: bool = True,
    metrics: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Flatten GpuSummary NvLinkLinkInfo / NvLinkErrorCounterInfo into scalar boardNvLink rows.

    JSON lives on ModsRuns[].GpuSummary[] (run/GPU snapshot), not Tests[].
    PerLinkInfo and CounterData are arrays of objects and must be expanded;
    dumping them with str() overflows boardNvLink.valueText VARCHAR(255).
    """
    metrics = metrics if metrics is not None else {}
    rows: list[dict[str, Any]] = []
    if "NvLinkLinkInfo" not in summary:
        _qualityCount(metrics, "missingFields", "NvLinkLinkInfo")
    if "NvLinkErrorCounterInfo" not in summary:
        _qualityCount(metrics, "missingFields", "NvLinkErrorCounterInfo")

    def emit(section: str, linkName: str | None, field: str, value: Any, skipZero: bool) -> None:
        metrics["pointCount"] = int(metrics.get("pointCount") or 0) + 1
        if value is None:
            _qualityCount(metrics, "dropReasons", "nullValue")
            return
        metrics["nonNullCount"] = int(metrics.get("nonNullCount") or 0) + 1
        if isinstance(value, str) and value == "":
            _qualityCount(metrics, "dropReasons", "emptyText")
            return
        if isinstance(value, (dict, list)):
            _qualityCount(metrics, "invalidFields", str(field))
            _qualityCount(metrics, "dropReasons", "nestedValue")
            return
        if skipZero and isinstance(value, (int, float)) and not isinstance(value, bool) and float(value) == 0.0:
            _qualityCount(metrics, "dropReasons", "zeroCounter")
            return
        row = {
            "sourceSection": section,
            "linkName": None if linkName is None else str(linkName)[:64],
            "fieldName": str(field)[:64],
            "valueNumber": None,
            "valueText": None,
        }
        if isinstance(value, bool):
            row["valueNumber"] = 1.0 if value else 0.0
        elif isinstance(value, (int, float)):
            row["valueNumber"] = float(value)
        else:
            text = str(value)
            if len(text) > 255:
                _qualityCount(metrics, "invalidFields", f"tooLong:{field}")
                _qualityCount(metrics, "dropReasons", "valueTextTooLong")
                return
            row["valueText"] = text
        rows.append(row)
        metrics["stored"] = int(metrics.get("stored") or 0) + 1

    def emitFom(section: str, linkName: str, values: list[Any], skipZero: bool) -> None:
        for index, raw in enumerate(values):
            emit(section, linkName, f"FomValues.{index}", raw, skipZero)

    for infoIndex, info in enumerate(_nvlinkAsRecords(summary.get("NvLinkLinkInfo"))):
        deviceKey = str(infoIndex)
        for field in ("DeviceName", "NodeId", "Timestamp", "ChassisSlotNum", "TrayId"):
            emit("NvLinkLinkInfo", deviceKey, field, info.get(field), False)
        for linkIndex, link in enumerate(_nvlinkAsRecords(info.get("PerLinkInfo"))):
            nvId = link.get("NvLinkID")
            linkName = f"{deviceKey}:{nvId if nvId is not None else linkIndex}"
            for key, value in link.items():
                if key == "FomValues" and isinstance(value, list):
                    emitFom("NvLinkLinkInfo", linkName, value, False)
                    continue
                emit("NvLinkLinkInfo", linkName, key, value, False)

    for snapIndex, snap in enumerate(_nvlinkAsRecords(summary.get("NvLinkErrorCounterInfo"))):
        snapKey = str(snapIndex)
        skipZero = skipZeroCounters
        emit("NvLinkErrorCounterInfo", snapKey, "PrevTestSeq", snap.get("PrevTestSeq"), False)
        emit("NvLinkErrorCounterInfo", snapKey, "ElapsedTimeSec", snap.get("ElapsedTimeSec"), False)
        emit("NvLinkErrorCounterInfo", snapKey, "OverThreshold", snap.get("OverThreshold"), False)
        for item in _nvlinkAsRecords(snap.get("CounterData")):
            linkId = item.get("Link")
            linkKey = f"{snapKey}:{linkId if linkId is not None else 0}"
            emit("NvLinkErrorCounterInfo", linkKey, "OverThreshold", item.get("OverThreshold"), False)
            counters = item.get("Counters")
            if not isinstance(counters, list):
                continue
            for counter in counters:
                if not isinstance(counter, dict):
                    continue
                ctype = counter.get("Type")
                lane = counter.get("Lane")
                counterKey = f"{linkKey}:{ctype if ctype is not None else 'na'}:L{lane if lane is not None else ''}"
                for key, value in counter.items():
                    emit("NvLinkErrorCounterInfo", counterKey, key, value, skipZero and key == "Value")

    return rows


def extractReport(
    report: dict[str, Any],
    sourceFileName: str,
    pathCtx: dict[str, Any] | None = None,
    *,
    detectNotify: bool = True,
    includeChildren: bool = True,
    observeDetect: bool = True,
    sourceZip: str | None = None,
    sourceMle: str | None = None,
) -> dict[str, Any]:
    alerts: list[dict[str, Any]] = []
    quality = {
        "sensor": _qualityBucket(),
        "nvlink": _qualityBucket(),
        "die": _qualityBucket(),
        "tables": {},
    }
    chips: list[dict[str, Any]] = []
    tests: list[dict[str, Any]] = []
    pstates: list[dict[str, Any]] = []
    sensors: list[dict[str, Any]] = []
    nvlinks: list[dict[str, Any]] = []
    for run in report.get("ModsRuns") or []:
        units = sensorUnitMap(run)
        createdTime = createdTimeFromPath(sourceFileName)
        for header in run.get("ModsHeader") or []:
            chip = extractBoardChip(report, run, header, sourceFileName)
            chip["station"] = stationFromPath(sourceFileName)
            chip["createdTime"] = createdTime
            summary = chip.pop("_summary", {}) or {}
            if includeChildren:
                for row in extractNvlink(summary, metrics=quality["nvlink"]):
                    row["gpuIndex"] = chip["gpu"]
                    row["runId"] = chip["runId"]
                    nvlinks.append(row)
            chips.append(chip)
        runTests, runPstates = extractTests(run, sourceFileName, quality["die"])
        for test in runTests:
            test["createdTime"] = createdTime
            if includeChildren:
                for point in extractSensors(test, units, quality["sensor"]):
                    sensors.append(point)
            test.pop("_sensorData", None)
            test.pop("_sensorSummary", None)
        tests.extend(runTests)
        pstates.extend(runPstates)
    extracted = {
        "boardChipInfo": chips,
        "testInfo": tests,
        "testPStateTarget": pstates,
        "testSensorData": sensors,
        "boardNvLink": nvlinks,
        "reportVersion": report.get("ReportVersion"),
    }
    extracted["product"] = resolveProduct(extracted, pathCtx)
    if observeDetect:
        alerts = Common.fieldWatch.observeReport(
            report,
            notify=False,
            sourceName=sourceFileName,
            product=extracted["product"],
            sourceZip=sourceZip,
            sourceMle=sourceMle,
        )
    dedupeStarted = time.monotonic()
    for key in LOGICAL_TABLES:
        rawCount = len(extracted.get(key) or [])
        extracted[key] = dedupeRecords(extracted.get(key) or [])
        dedupedCount = len(extracted[key])
        quality["tables"][key] = {
            "raw": rawCount,
            "deduped": dedupedCount,
            "dedupeDropped": rawCount - dedupedCount,
        }
    quality["dedupeElapsedSec"] = round(time.monotonic() - dedupeStarted, 6)
    extracted["_quality"] = quality
    if detectNotify and alerts:
        try:
            import MLEParserMonitor
            MLEParserMonitor.notifyDetectAlerts(
                alerts,
                product=extracted.get("product"),
                sourceName=sourceFileName,
            )
        except Exception as exc:
            print(f"[detect] notify failed: {exc}", flush=True)
    return extracted


def dedupeRecords(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Drop records whose public key/value pairs are identical."""
    seen: set[str] = set()
    unique: list[dict[str, Any]] = []
    for row in rows:
        public = {key: value for key, value in row.items() if not str(key).startswith("_")}
        token = json.dumps(public, sort_keys=True, default=str, ensure_ascii=False)
        if token in seen:
            continue
        seen.add(token)
        unique.append(row)
    return unique


DDL = r"""
CREATE TABLE IF NOT EXISTS boardChipInfo (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  sourceFileName VARCHAR(512) NOT NULL,
  station VARCHAR(32),
  runId INT NOT NULL,
  mleMode INT,
  commandScript VARCHAR(255),
  commandSpec VARCHAR(255),
  commandPciDev VARCHAR(64),
  gpu INT NOT NULL,
  deviceKey INT,
  gpuName VARCHAR(128),
  product VARCHAR(128),
  SerialNumber VARCHAR(64),
  chipName VARCHAR(64),
  deviceId VARCHAR(32),
  deviceType INT,
  displayEn TINYINT,
  memorySizeMb INT,
  ramProtocol VARCHAR(32),
  pdi VARCHAR(64),
  chipSkuFileVer INT,
  devType VARCHAR(32),
  boardId VARCHAR(32),
  boardSku VARCHAR(64),
  chipRev VARCHAR(32),
  secFuse VARCHAR(32),
  skuId VARCHAR(32),
  ecid VARCHAR(128),
  rawEcid VARCHAR(64),
  foundry VARCHAR(32),
  fbVendor VARCHAR(32),
  hbmRev VARCHAR(32),
  romObject VARCHAR(128),
  romBuildDate VARCHAR(32),
  romMarketingName VARCHAR(128),
  romSerialNumber VARCHAR(64),
  romMemoryPartId VARCHAR(64),
  romMemoryDateCode VARCHAR(32),
  romProductPartNum VARCHAR(64),
  rom699ProdPartNum VARCHAR(64),
  romVersion VARCHAR(64),
  romVariant VARCHAR(64),
  romGuid VARCHAR(128),
  pStateVer DOUBLE,
  nvvddMv INT,
  gpcMask VARCHAR(32),
  fbpMask VARCHAR(32),
  fbioMask VARCHAR(32),
  xpMask VARCHAR(32),
  nvdecMask VARCHAR(32),
  nvencMask VARCHAR(32),
  nvjpgMask VARCHAR(32),
  ofaMask VARCHAR(32),
  syspipeMask VARCHAR(32),
  physicalId INT,
  dramclkSpeedBinMHz INT,
  cpcMasks TEXT,
  pacMask TEXT,
  c2cHbiMask TEXT,
  hsHubNvlMask VARCHAR(32),
  hsHubMask VARCHAR(32),
  sysltcMask VARCHAR(32),
  syspipeGfxMask VARCHAR(32),
  gpcGfxMask VARCHAR(32),
  tpcGfxMasks TEXT,
  vfCurvesPmu DOUBLE,
  vfCurvesMaxPmu DOUBLE,
  vfCurvesMods DOUBLE,
  eccEn TEXT,
  pesMasks TEXT,
  ropMasks TEXT,
  tpcMasks TEXT,
  l2Masks TEXT,
  l2SliceMasks TEXT,
  pStates TEXT,
  pciBdf VARCHAR(32),
  pciDomain INT,
  pciBus INT,
  pciDevice INT,
  pciFunction INT,
  pciWidth INT,
  aslmSupport TINYINT,
  linkSpeedGbps DOUBLE,
  linkBandwidthGbps DOUBLE,
  aspm VARCHAR(32),
  aspmCya VARCHAR(32),
  initGpuTemperatureDegC DOUBLE,
  gpuSummaryStartTime VARCHAR(64),
  gpuSummaryEndTime VARCHAR(64),
  gpuSummaryDurationMs BIGINT,
  finalRc INT,
  finalRcText VARCHAR(255),
  finalVirtualTestName VARCHAR(128),
  finalVirtualTestDescription VARCHAR(512),
  createdTime DATETIME NULL,
  UNIQUE KEY uk_board (sourceFileName, runId, gpu),
  KEY idx_station (station),
  KEY idx_createdTime (createdTime),
  KEY idx_serialNumber (SerialNumber)
);
CREATE TABLE IF NOT EXISTS testInfo (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  boardChipInfoId BIGINT NOT NULL,
  sourceFileName VARCHAR(512) NOT NULL,
  runId INT NOT NULL,
  gpuIndex INT NOT NULL,
  deviceKey INT,
  testSeq INT NOT NULL,
  parentTestSeq INT,
  num INT,
  parentNum INT,
  name VARCHAR(128) NOT NULL,
  virtualTestName VARCHAR(128),
  virtualTestDescription VARCHAR(512),
  startingPState VARCHAR(32),
  startingPStateDesc VARCHAR(32),
  startTimeUs BIGINT,
  endTimeUs BIGINT,
  durationUs BIGINT,
  rc INT,
  rcText VARCHAR(64),
  progressStep BIGINT,
  progressMaxSteps BIGINT,
  progressPercent VARCHAR(32),
  gflops DOUBLE,
  perfSmThroughput DOUBLE,
  perfAvgGpcClkMhz DOUBLE,
  perfTimeTakenMs DOUBLE,
  perfGflops DOUBLE,
  isValidTest TINYINT NOT NULL DEFAULT 0,
  createdTime DATETIME NULL,
  UNIQUE KEY uk_test (sourceFileName, runId, gpuIndex, testSeq),
  KEY idx_test_chip (boardChipInfoId)
);
CREATE TABLE IF NOT EXISTS testPStateTarget (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  testInfoId BIGINT NOT NULL,
  pcieSpeed DOUBLE,
  clkM DOUBLE,
  clkGpc DOUBLE,
  clkXbar DOUBLE,
  clkSys DOUBLE,
  clkPwr DOUBLE,
  clkNvd DOUBLE,
  clkPexGen INT,
  nvvdd DOUBLE,
  msvdd DOUBLE,
  UNIQUE KEY uk_pstate (testInfoId)
);
CREATE TABLE IF NOT EXISTS testSensorData (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  testInfoId BIGINT NOT NULL,
  sensorName VARCHAR(128) NOT NULL,
  sensorUnit VARCHAR(32),
  timestampUs BIGINT NOT NULL,
  valueNumber DOUBLE,
  valueText VARCHAR(512),
  sourceIndex INT NOT NULL,
  UNIQUE KEY uk_sensor (testInfoId, sensorName, sourceIndex),
  KEY idx_sensor_name (testInfoId, sensorName)
);
CREATE TABLE IF NOT EXISTS boardNvLink (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  boardChipInfoId BIGINT NOT NULL,
  sourceSection VARCHAR(64) NOT NULL,
  linkName VARCHAR(64),
  fieldName VARCHAR(64) NOT NULL,
  valueNumber DOUBLE,
  valueText VARCHAR(255),
  UNIQUE KEY uk_nvlink (boardChipInfoId, sourceSection, linkName, fieldName)
);
"""

CHIP_COLS = [
    "sourceFileName", "station", "runId", "mleMode", "commandScript", "commandSpec", "commandPciDev", "gpu",
    "deviceKey", "gpuName", "product", "SerialNumber", "chipName", "deviceId", "deviceType",
    "displayEn", "memorySizeMb", "ramProtocol", "pdi", "chipSkuFileVer", "devType",
    "boardId", "boardSku", "chipRev", "secFuse", "skuId", "ecid", "rawEcid", "foundry", "fbVendor",
    "hbmRev", "romObject", "romBuildDate", "romMarketingName", "romSerialNumber", "romMemoryPartId",
    "romMemoryDateCode", "romProductPartNum", "rom699ProdPartNum", "romVersion", "romVariant",
    "romGuid", "pStateVer", "nvvddMv", "gpcMask", "fbpMask", "fbioMask", "xpMask", "nvdecMask",
    "nvencMask", "nvjpgMask", "ofaMask", "syspipeMask",
    "physicalId", "dramclkSpeedBinMHz", "cpcMasks", "pacMask", "c2cHbiMask",
    "hsHubNvlMask", "hsHubMask", "sysltcMask", "syspipeGfxMask", "gpcGfxMask",
    "tpcGfxMasks", "vfCurvesPmu", "vfCurvesMaxPmu", "vfCurvesMods",
    "eccEn", "pesMasks", "ropMasks", "tpcMasks",
    "l2Masks", "l2SliceMasks", "pStates", "pciBdf", "pciDomain", "pciBus", "pciDevice", "pciFunction",
    "pciWidth", "aslmSupport", "linkSpeedGbps", "linkBandwidthGbps", "aspm", "aspmCya",
    "initGpuTemperatureDegC", "gpuSummaryStartTime", "gpuSummaryEndTime", "gpuSummaryDurationMs",
    "finalRc", "finalRcText", "finalVirtualTestName", "finalVirtualTestDescription", "createdTime",
]
TEST_COLS = [
    "boardChipInfoId", "sourceFileName", "runId", "gpuIndex", "deviceKey", "testSeq", "parentTestSeq",
    "num", "parentNum", "name", "virtualTestName", "virtualTestDescription", "startingPState",
    "startingPStateDesc", "startTimeUs",
    "endTimeUs", "durationUs", "rc", "rcText", "progressStep", "progressMaxSteps", "progressPercent",
    "gflops", "perfSmThroughput", "perfAvgGpcClkMhz", "perfTimeTakenMs", "perfGflops", "isValidTest",
    "createdTime",
]
PSTATE_COLS = ["testInfoId", "pcieSpeed", "clkM", "clkGpc", "clkXbar", "clkSys", "clkPwr", "clkNvd", "clkPexGen", "nvvdd", "msvdd"]
SENSOR_COLS = ["testInfoId", "sensorName", "sensorUnit", "timestampUs", "valueNumber", "valueText", "sourceIndex"]
NVLINK_COLS = ["boardChipInfoId", "sourceSection", "linkName", "fieldName", "valueNumber", "valueText"]


def _isMysqlLockWait(exc: BaseException) -> bool:
    args = getattr(exc, "args", ())
    if args and args[0] in {1205, 1213}:
        return True
    text = str(exc)
    return "Lock wait timeout" in text or "Deadlock found" in text


def _recordSqlWrite(
    stats: dict[str, Any],
    logical: str,
    rows: list[dict[str, Any]],
    cols: list[str],
    affected: int,
) -> None:
    table = stats.setdefault("tables", {}).setdefault(
        logical, {"submitted": 0, "affectedRows": 0, "nullCells": {}}
    )
    table["submitted"] += len(rows)
    table["affectedRows"] += int(affected or 0)
    nulls = table["nullCells"]
    for row in rows:
        for column in cols:
            if row.get(column) is None:
                nulls[column] = int(nulls.get(column) or 0) + 1
    stats["affectedRows"] = int(stats.get("affectedRows") or 0) + int(affected or 0)


def insertExtracted(
    extracted: dict[str, Any],
    metrics: dict[str, Any] | None = None,
) -> dict[str, Any]:
    product = extracted.get("product")
    if not product:
        raise RuntimeError("cannot insert without product prefix")
    sqlMetrics = metrics if metrics is not None else {}
    sqlMetrics.update({
        "retryCount": 0, "maxRetries": 6, "finalResult": "running",
        "affectedRows": 0, "tables": {}, "foreignKeySkips": {},
    })
    last: BaseException | None = None
    for attempt in range(6):
        try:
            result = _insertExtractedOnce(extracted)
            result["retryCount"] = attempt
            result["maxRetries"] = 6
            result["finalResult"] = "success"
            sqlMetrics.clear()
            sqlMetrics.update(result)
            return sqlMetrics
        except Exception as exc:
            last = exc
            sqlMetrics["retryCount"] = attempt
            sqlMetrics["lastError"] = str(exc)[:2000]
            if _isMysqlLockWait(exc) and attempt < 5:
                sqlMetrics["retryCount"] = attempt + 1
                time.sleep(2 * (attempt + 1))
                continue
            sqlMetrics["finalResult"] = "failed"
            raise
    if last:
        sqlMetrics["finalResult"] = "failed"
        raise last
    return sqlMetrics


def _insertExtractedOnce(extracted: dict[str, Any]) -> dict[str, Any]:
    tables = tablesForProduct(extracted["product"])
    stats: dict[str, Any] = {
        "product": extracted["product"],
        "affectedRows": 0,
        "tables": {},
        "foreignKeySkips": {},
    }

    def fkSkip(logical: str) -> None:
        skips = stats["foreignKeySkips"]
        skips[logical] = int(skips.get(logical) or 0) + 1

    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout=15")
            chipIds: dict[tuple, int] = {}
            chips = extracted.get("boardChipInfo") or []
            chipCols = Common.fieldWatch.insertColumns(tables["boardChipInfo"], CHIP_COLS, chips)
            chipAffected = 0
            for chip in chips:
                chipId = upsertRow(cur, tables["boardChipInfo"], chipCols, chip)
                chipAffected += int(cur.rowcount or 0)
                chipIds[(chip.get("sourceFileName"), chip.get("runId"), chip.get("gpu"))] = chipId
            _recordSqlWrite(stats, "boardChipInfo", chips, chipCols, chipAffected)

            testIds: dict[tuple, int] = {}
            sourceByTest: dict[tuple, str] = {}
            tests = extracted.get("testInfo") or []
            testCols = Common.fieldWatch.insertColumns(tables["testInfo"], TEST_COLS, tests)
            insertedTests: list[dict[str, Any]] = []
            testAffected = 0
            for test in tests:
                key = (test.get("sourceFileName"), test.get("runId"), test.get("gpuIndex"))
                test["boardChipInfoId"] = chipIds.get(key)
                if not test.get("boardChipInfoId"):
                    fkSkip("testInfo.boardChipInfoId")
                    continue
                testId = upsertRow(cur, tables["testInfo"], testCols, test)
                testAffected += int(cur.rowcount or 0)
                insertedTests.append(test)
                tkey = (test.get("sourceFileName"), test.get("runId"), test.get("gpuIndex"), test.get("testSeq"))
                testIds[tkey] = testId
                sourceByTest[(test.get("runId"), test.get("gpuIndex"), test.get("testSeq"))] = test.get("sourceFileName")
            _recordSqlWrite(stats, "testInfo", insertedTests, testCols, testAffected)

            pstates = extracted.get("testPStateTarget") or []
            pstateCols = Common.fieldWatch.insertColumns(tables["testPStateTarget"], PSTATE_COLS, pstates)
            insertedPstates: list[dict[str, Any]] = []
            pstateAffected = 0
            for pstate in pstates:
                source = sourceByTest.get((pstate.get("runId"), pstate.get("gpuIndex"), pstate.get("testSeq")))
                pstate["testInfoId"] = testIds.get((source, pstate.get("runId"), pstate.get("gpuIndex"), pstate.get("testSeq")))
                if not pstate.get("testInfoId"):
                    fkSkip("testPStateTarget.testInfoId")
                    continue
                upsertRow(cur, tables["testPStateTarget"], pstateCols, pstate)
                pstateAffected += int(cur.rowcount or 0)
                insertedPstates.append(pstate)
            _recordSqlWrite(stats, "testPStateTarget", insertedPstates, pstateCols, pstateAffected)

            sensorRows = []
            for point in extracted.get("testSensorData") or []:
                source = sourceByTest.get((point.get("runId"), point.get("gpuIndex"), point.get("testSeq")))
                tid = testIds.get((source, point.get("runId"), point.get("gpuIndex"), point.get("testSeq")))
                if not tid:
                    fkSkip("testSensorData.testInfoId")
                    continue
                point["testInfoId"] = tid
                sensorRows.append(point)
            sensorAffected = executemany(cur, tables["testSensorData"], SENSOR_COLS, sensorRows)
            _recordSqlWrite(stats, "testSensorData", sensorRows, SENSOR_COLS, sensorAffected)

            chipSource = extracted["boardChipInfo"][0]["sourceFileName"] if extracted.get("boardChipInfo") else None
            nvlinkRows = []
            for link in extracted.get("boardNvLink") or []:
                chipId = chipIds.get((chipSource, link.get("runId"), link.get("gpuIndex")))
                if not chipId:
                    fkSkip("boardNvLink.boardChipInfoId")
                    continue
                link["boardChipInfoId"] = chipId
                nvlinkRows.append(link)
            nvlinkAffected = executemany(cur, tables["boardNvLink"], NVLINK_COLS, nvlinkRows)
            _recordSqlWrite(stats, "boardNvLink", nvlinkRows, NVLINK_COLS, nvlinkAffected)
        conn.commit()
        return stats
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _updateJobMonitor(job: dict[str, Any], patch: dict[str, Any]) -> None:
    Common.updateJobMonitor(
        asInt(job.get("id")),
        patch,
        job.get("_queueDb") or Common.QUEUE_DB,
    )


def loadAndExtract(
    job: dict[str, Any],
    *,
    detectNotify: bool = True,
    includeChildren: bool = True,
    observeDetect: bool = True,
) -> dict[str, Any]:
    kind = job.get("kind")
    sourcePath = str(job.get("sourcePath") or "").strip()
    source = Path(sourcePath) if sourcePath else Path()
    logical = Common.normalizeNestedPath(job.get("logicalPath") or source.name)
    pathCtx = parseLogicalPath(logical)
    sourceName = sourceFileNameFromJob(sourcePath, logical)
    decodeMetrics: dict[str, Any] = {"success": False}
    decodeStarted = time.monotonic()
    _updateJobMonitor(job, {"stage": "decode", "decode": {"startedAt": Common.nowIso()}})
    try:
        if kind == "json":
            decodeMetrics["inputBytes"] = source.stat().st_size
            report = loadJsonFile(source)
            decodeMetrics["method"] = "json"
        else:
            spool = Path(job["spoolPath"])
            decodeMetrics["inputBytes"] = spool.stat().st_size
            raw = Common.decodeMleFile(spool)
            decodeMetrics["outputBytes"] = len(raw)
            report = Common.firstDocument(raw)
            decodeMetrics["method"] = "mla"
            if not sourceName:
                sourceName = pathCtx.get("mleName") or spool.name
        decodeMetrics["success"] = True
    except Exception as exc:
        decodeMetrics["error"] = str(exc)[:2000]
        raise
    finally:
        decodeMetrics["elapsedSec"] = round(time.monotonic() - decodeStarted, 6)
        _updateJobMonitor(job, {"decode": decodeMetrics})
    extractStarted = time.monotonic()
    _updateJobMonitor(job, {"stage": "extract", "extractStartedAt": Common.nowIso()})
    try:
        extracted = extractReport(
            report,
            sourceName,
            pathCtx,
            detectNotify=detectNotify,
            includeChildren=includeChildren,
            observeDetect=observeDetect,
            sourceZip=sourcePath,
            sourceMle=logical,
        )
    except Exception as exc:
        _updateJobMonitor(job, {
            "extract": {
                "success": False,
                "elapsedSec": round(time.monotonic() - extractStarted, 6),
                "error": str(exc)[:2000],
            }
        })
        raise
    _updateJobMonitor(job, {
        "extract": {
            "success": True,
            "elapsedSec": round(time.monotonic() - extractStarted, 6),
            "quality": extracted.get("_quality") or {},
        },
        "product": extracted.get("product"),
    })
    return extracted


def processJob(job: dict[str, Any], *, migrateSchema: bool = True) -> None:
    extracted = loadAndExtract(job)
    schemaStarted = time.monotonic()
    _updateJobMonitor(job, {"stage": "schema"})
    if migrateSchema:
        ensureProductSchema(extracted["product"])
    addedColumns = Common.fieldWatch.ensureProductColumns(tablesForProduct(extracted["product"]))
    _updateJobMonitor(job, {
        "schema": {
            "elapsedSec": round(time.monotonic() - schemaStarted, 6),
            "addedColumns": addedColumns,
        },
        "stage": "mysqlUpsert",
    })
    sqlMetrics: dict[str, Any] = {}
    sqlStarted = time.monotonic()
    try:
        insertExtracted(extracted, sqlMetrics)
    except Exception as exc:
        sqlMetrics["finalResult"] = "failed"
        sqlMetrics["lastError"] = str(exc)[:2000]
        _updateJobMonitor(job, {
            "sql": sqlMetrics,
            "mysqlElapsedSec": round(time.monotonic() - sqlStarted, 6),
        })
        raise
    _updateJobMonitor(job, {
        "sql": sqlMetrics,
        "mysqlElapsedSec": round(time.monotonic() - sqlStarted, 6),
        "stage": "mysqlStored",
    })


def iterNvlinkBackfillJobs(scheduler: Common.EtlScheduler):
    rows = scheduler.conn.execute(
        "SELECT * FROM etlJob WHERE kind='mle' AND status=? AND error LIKE '%valueText%'",
        (Common.STATUS_FAILED,),
    ).fetchall()
    for row in rows:
        logical = row["logicalPath"] or ""
        if not NVLINK_LOGICAL_RE.search(logical):
            continue
        spool = row["spoolPath"]
        if not spool or not Path(spool).is_file():
            continue
        yield dict(row)


def backfillNvlinkFromQueue(*, limit: int | None = None) -> dict[str, int]:
    """Re-insert failed NVLink mles into existing product tables (no worker lock).

    Files that overflowed valueText rolled back the whole transaction, so
    boardChipInfo for those sourceFileNames is usually missing. Upsert chips
    + flattened boardNvLink into the already-created {product}_* tables.
    """
    scheduler = Common.EtlScheduler()
    jobs = list(iterNvlinkBackfillJobs(scheduler))
    jobs.sort(key=lambda job: Path(job["spoolPath"]).stat().st_size)
    if limit is not None:
        jobs = jobs[:limit]
    print(f"[nvlink-backfill] candidates={len(jobs)}", flush=True)
    stats = {"stored": 0, "skipped": 0, "failed": 0, "nvlinkRows": 0}
    for index, job in enumerate(jobs, 1):
        jobId = int(job["id"])
        started = time.time()
        try:
            extracted = loadAndExtract(job)
            nlink = len(extracted.get("boardNvLink") or [])
            if nlink == 0:
                stats["skipped"] += 1
                print(f"[nvlink-backfill] {index}/{len(jobs)} skip-no-nvlink id={jobId}", flush=True)
                continue
            if not extracted.get("product"):
                raise RuntimeError("cannot resolve product")
            Common.fieldWatch.ensureProductColumns(tablesForProduct(extracted["product"]))
            insertExtracted(extracted)
            scheduler.setStatus(jobId, Common.STATUS_STORED)
            stats["stored"] += 1
            stats["nvlinkRows"] += nlink
            elapsed = time.time() - started
            print(
                f"[nvlink-backfill] {index}/{len(jobs)} stored id={jobId} "
                f"product={extracted['product']} chips={len(extracted.get('boardChipInfo') or [])} "
                f"nvlink={nlink} {elapsed:.1f}s",
                flush=True,
            )
        except Exception as exc:
            stats["failed"] += 1
            scheduler.setStatus(jobId, Common.STATUS_FAILED, error=str(exc)[:2000])
            print(f"[nvlink-backfill] {index}/{len(jobs)} fail id={jobId} {exc}", flush=True)
    return stats


def iterStoredMleJobs(scheduler: Common.EtlScheduler):
    rows = scheduler.conn.execute(
        "SELECT * FROM etlJob WHERE kind='mle' AND status=? ORDER BY id DESC",
        (Common.STATUS_STORED,),
    ).fetchall()
    for row in rows:
        spool = row["spoolPath"]
        if not spool or not Path(spool).is_file():
            continue
        yield dict(row)


WATCH_PATCH_SKIP = {
    "id", "boardChipInfoId", "sourceFileName", "runId", "gpuIndex", "gpu", "testSeq",
}


def _watchPatchValues(row: dict[str, Any], existing: set[str]) -> dict[str, Any]:
    """Keep extracted extras that already have a table column and a real value."""
    out: dict[str, Any] = {}
    for key, value in row.items():
        if str(key).startswith("_") or key in WATCH_PATCH_SKIP:
            continue
        if key not in existing:
            continue
        if isinstance(value, (dict, list)):
            value = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        if not Common._scalarHasStoredValue(value):
            continue
        out[str(key)] = value
    return out


def _patchAssignSql(column: str, value: Any) -> str:
    ident = quoteIdent(column)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return f"{ident}=COALESCE({ident}, %s)"
    return f"{ident}=IF({ident} IS NULL OR TRIM(CAST({ident} AS CHAR))='', %s, {ident})"


def _patchExistingRows(
    table: str,
    rows: list[dict[str, Any]],
    matchKeys: tuple[str, ...],
) -> dict[str, int]:
    existing = Common.fieldWatch.existingColumns(table)
    stats = {"rows": 0, "updated": 0, "missing": 0}
    last: BaseException | None = None
    for attempt in range(6):
        stats = {"rows": 0, "updated": 0, "missing": 0}
        conn = mysqlConnect()
        try:
            with conn.cursor() as cur:
                cur.execute("SET SESSION innodb_lock_wait_timeout=15")
                for row in rows:
                    patch = _watchPatchValues(row, existing)
                    if not patch:
                        continue
                    stats["rows"] += 1
                    matchVals = [row.get(key) for key in matchKeys]
                    whereSql = " AND ".join(f"{quoteIdent(key)}<=>%s" for key in matchKeys)
                    cur.execute(
                        f"SELECT id FROM {quoteIdent(table)} WHERE {whereSql} LIMIT 1",
                        matchVals,
                    )
                    if cur.fetchone() is None:
                        stats["missing"] += 1
                        continue
                    assigns = [_patchAssignSql(column, value) for column, value in patch.items()]
                    cur.execute(
                        f"UPDATE {quoteIdent(table)} SET {', '.join(assigns)} WHERE {whereSql}",
                        list(patch.values()) + matchVals,
                    )
                    stats["updated"] += 1
            conn.commit()
            return stats
        except Exception as exc:
            conn.rollback()
            last = exc
            if _isMysqlLockWait(exc) and attempt < 5:
                time.sleep(2 * (attempt + 1))
                continue
            raise
        finally:
            conn.close()
    if last:
        raise last
    return stats


def patchExtractedWatchColumns(extracted: dict[str, Any]) -> dict[str, int]:
    """Fill empty watch extras (virtualTestName, startingPStateDesc, JSON objects, dieKeyN)."""
    product = extracted.get("product")
    if not product:
        raise RuntimeError("cannot patch without product prefix")
    tables = tablesForProduct(product)
    tests = _patchExistingRows(
        tables["testInfo"],
        extracted.get("testInfo") or [],
        ("sourceFileName", "runId", "gpuIndex", "testSeq"),
    )
    chips = _patchExistingRows(
        tables["boardChipInfo"],
        extracted.get("boardChipInfo") or [],
        ("sourceFileName", "runId", "gpu"),
    )
    return {
        "tests": tests["rows"],
        "updated": tests["updated"],
        "missing": tests["missing"],
        "chipRows": chips["rows"],
        "chipUpdated": chips["updated"],
        "chipMissing": chips["missing"],
    }


def backfillDieVirtualFromQueue(*, limit: int | None = None) -> dict[str, int]:
    """Rescan stored mles; patch empty watch extras on testInfo/boardChipInfo; skip sensor insert."""
    dropBoardInfoColumn()
    alignDieTestColumns()
    Common.fieldWatch._columns.clear()
    scheduler = Common.EtlScheduler()
    jobs = list(iterStoredMleJobs(scheduler))
    if limit is not None:
        jobs = jobs[:limit]
    print(f"[die-virtual-backfill] candidates={len(jobs)}", flush=True)
    stats = {"stored": 0, "skipped": 0, "failed": 0, "updated": 0, "missing": 0, "chipUpdated": 0}
    for index, job in enumerate(jobs, 1):
        jobId = int(job["id"])
        started = time.time()
        try:
            extracted = loadAndExtract(
                job, detectNotify=False, includeChildren=False, observeDetect=False
            )
            if not extracted.get("product"):
                raise RuntimeError("cannot resolve product")
            tables = tablesForProduct(extracted["product"])
            Common.fieldWatch.ensureProductColumns(tables)
            widenOverflowColumns(tables)
            patch = patchExtractedWatchColumns(extracted)
            if patch["tests"] == 0 and patch["chipRows"] == 0:
                stats["skipped"] += 1
                print(
                    f"[die-virtual-backfill] {index}/{len(jobs)} skip-no-patch id={jobId} "
                    f"product={extracted['product']}",
                    flush=True,
                )
                continue
            stats["stored"] += 1
            stats["updated"] += patch["updated"]
            stats["missing"] += patch["missing"]
            stats["chipUpdated"] += patch["chipUpdated"]
            elapsed = time.time() - started
            print(
                f"[die-virtual-backfill] {index}/{len(jobs)} id={jobId} "
                f"product={extracted['product']} patchTests={patch['tests']} "
                f"updated={patch['updated']} missing={patch['missing']} "
                f"chipUpdated={patch['chipUpdated']} {elapsed:.1f}s",
                flush=True,
            )
        except Exception as exc:
            stats["failed"] += 1
            print(f"[die-virtual-backfill] {index}/{len(jobs)} fail id={jobId} {exc}", flush=True)
    return stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="MLE 业务入库；ETL 调度在 Common.EtlScheduler")
    parser.add_argument("input", nargs="*", help="zip/7z/mle/json 或目录；不传则扫今日全厂完整小时包")
    parser.add_argument("--chunk", type=int, default=Common.DEFAULT_CHUNK)
    parser.add_argument("--ensure-schema", action="store_true", dest="ensureSchema")
    parser.add_argument("--product", help="预建该产品表，例如 G520；不传则入库时按 JSON 产品名建表")
    parser.add_argument("--since", help="从该日开始扫盘，YYYY-MM-DD 或 today，默认 today")
    parser.add_argument(
        "--resume",
        action="store_true",
        help="不扫盘，只处理队列里 toUnpack/pending（含回收的 running）；用于路径修复后补跑",
    )
    parser.add_argument("--all-factories", action="store_true", dest="allFactories", help="扫描 /mnt/HDZipPackage 全部工厂 *_1h_zip")
    parser.add_argument("--log-type", default="", dest="logType", help="小时包类型前缀；不传则处理所有命名有效、完整且非空的小时 ZIP")
    parser.add_argument(
        "--backfill-nvlink",
        action="store_true",
        dest="backfillNvlink",
        help="从失败队列补 GpuSummary.NvLinkLinkInfo 到已有 {product}_boardNvLink，不抢 worker lock",
    )
    parser.add_argument(
        "--backfill-die-virtual",
        action="store_true",
        dest="backfillDieVirtual",
        help="重扫已入库 mle 的 spool，补空的 virtualTestName/startingPStateDesc/JSON extras/dieKeyN，不重插 sensor，不抢 worker lock",
    )
    parser.add_argument("--limit", type=int, default=None, help="配合 --backfill-* 只处理前 N 条")
    args = parser.parse_args(argv)
    if args.backfillDieVirtual:
        stats = backfillDieVirtualFromQueue(limit=args.limit)
        print(
            f"die-virtual-backfill files={stats['stored']} skipped={stats['skipped']} "
            f"failed={stats['failed']} updatedRows={stats['updated']} "
            f"chipUpdated={stats.get('chipUpdated', 0)} missingRows={stats['missing']}"
        )
        return 0 if stats["failed"] == 0 else 1
    if args.backfillNvlink:
        stats = backfillNvlinkFromQueue(limit=args.limit)
        print(
            f"nvlink-backfill stored={stats['stored']} skipped={stats['skipped']} "
            f"failed={stats['failed']} nvlinkRows={stats['nvlinkRows']}"
        )
        return 0 if stats["failed"] == 0 else 1
    if args.ensureSchema:
        if not args.product:
            raise SystemExit("--ensure-schema 需要 --product，例如 --product G520")
        prefix = normalizeProductPrefix(args.product)
        if not prefix:
            raise SystemExit(f"invalid product: {args.product}")
        ensureProductSchema(prefix)
        print("schema ok " + " ".join(tablesForProduct(prefix).values()))
        return 0
    Common.acquireWorkerLock()
    alignGpuColumnNames()
    renameBoardChipProdSerialNum()
    ensureBoardChipStationColumn()
    stripStoredSourceFileNamePrefix()
    renameCreatedAtToCreatedTime()
    alignProductTimeColumns()
    dropBoardInfoColumn()
    ensureBoardChipTestGpuColumns()
    ensureBoardChipSerialNumberIndex()
    dropTestInfoFacilityColumn()
    alignDieTestColumns()
    scheduler = Common.EtlScheduler(chunkSize=args.chunk)
    recovered = scheduler.resetStaleRunning()
    if recovered:
        print(f"[recover] reset {recovered} running jobs", flush=True)
    try:
        ingested = 0
        if args.resume and not args.input:
            print("[resume] skip scan; process existing toUnpack/pending queue", flush=True)
        elif args.input:
            for item in args.input:
                ingested += scheduler.ingestTree(Path(item))
        else:
            since = Common.parseSinceDate(args.since)
            zips = list(
                Common.iterHourlyZips(
                    since=since,
                    logTypePrefix=args.logType,
                )
            )
            print(
                f"[scan] since={since.isoformat()} factories={len(Common.FACTORY_FOLDERS)} "
                f"logType={(args.logType + '*') if args.logType else 'ALL'} zips={len(zips)}",
                flush=True,
            )
            ingested = scheduler.ingestPaths(zips)
        stats = scheduler.run(processJob)
        print(
            f"ingest={ingested} unpacked={stats['unpacked']} chunks={stats['chunks']} "
            f"stored={stats['stored']} failed={stats['failed']}"
        )
        return 0 if stats["failed"] == 0 else 1
    finally:
        Common.releaseWorkerLock()


if __name__ == "__main__":
    raise SystemExit(main())
