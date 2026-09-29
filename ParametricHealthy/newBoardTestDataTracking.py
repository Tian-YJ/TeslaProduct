#!/usr/bin/env python3
"""Export work-order, board, material, GPU MFG and MLE test facts.

The two source databases are queried independently. Keys are materialized in
Python and sent back through bounded IN batches; no cross-host SQL join is used.
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
import re
import sys
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence

DB_NAME = "TeslaDatabase"
DB_USER = "tesla"
DB_PASSWORD = "nvidia"
DB_PORT = 3306
HOST_50 = "10.23.200.50"
HOST_122 = "10.22.24.122"
DEFAULT_WORKORDER = "000400003032-1"
DEFAULT_BATCH_SIZE = 200
DEFAULT_LIMIT_SN = 200
DEFAULT_SN_CAP = 20_000
EMPTY_LOCATOR_TOKEN = "∅"
EXCEL_MAX_ROWS = 1_048_576

LOGGER = logging.getLogger("newBoardTestDataTracking")
PREFIX_PATTERN = re.compile(r"^G\d{3,4}$", re.IGNORECASE)
PREFIX_SEARCH_PATTERN = re.compile(r"(?:^|[^A-Z0-9])2?(G\d{3,4})(?!\d)", re.IGNORECASE)
WEEK_TABLE_PATTERN = re.compile(r"^y\d{2}w\d{2}_material$")
CONTROL_CHARACTER_PATTERN = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")

WORKORDER_FIELDS = [
    "WorkOrder", "Facility", "Product", "PN699", "productSku", "prefix",
    "PBR_BuiltDate", "BuildPhase", "Operation", "OperationSeq",
    "InitialOperation", "InputUnit", "OutputUnit", "firstPassYield",
    "AdjustedPassYield", "LastPassYield", "FirstIterationsPass",
    "InlineRetestPass", "FaReworkPass", "FailureBoardsAPY",
    "FailureBoardsLPY", "NVPBRNum",
]
WO_SN_FIELDS = [
    "WorkOrder", "SN", "prefix", "facility", "nvpn", "planningNvpn",
    "mfgPn", "process_start_max", "process_row_count", "material_week",
]
MFG_FIELDS = [
    "SN", "prefix", "station", "runId", "errorCode", "gpuIndex",
    "startTime", "endTime", "durationMs", "product", "ecid", "hostName",
    "boardID", "buildDate", "errorCodeText",
]
MATERIAL_FIELDS = [
    "SN", "material_week", "facility", "nvpn", "componentPN",
    "componentMPN", "componentType", "dateCode", "lotCode", "vendor",
    "location", "qty", "componentSN", "coo", "startTime",
]
SENSOR_FIELDS = [
    "SN", "prefix", "testInfoId", "station", "testName", "testNum",
    "testSeq", "testID", "runId", "gpuIndex", "errorCode", "startTime",
    "endTime", "duration", "product", "ecid", "sensor_name", "min_val",
    "avg_val", "max_val",
]
COVERAGE_FIELDS = [
    "WorkOrder", "SN", "prefix", "facility", "in_process", "in_material",
    "material_row_count", "in_mfg", "mfg_row_count", "in_testInfo",
    "testInfo_row_count", "in_sensor", "sensor_row_count",
]
UNIFIED_COMMON_FIELDS = [
    "locator_id", "fact_level", "WorkOrder", "Facility", "Product", "PN699",
    "productSku", "prefix", "PBR_BuiltDate", "BuildPhase", "SN", "nvpn",
    "process_facility", "material_week", "wo_InputUnit",
    "wo_firstPassYield", "wo_AdjustedPassYield", "wo_LastPassYield",
]
UNIFIED_Y_FIELDS = [
    "Operation", "OperationSeq", "InitialOperation", "InputUnit", "OutputUnit",
    "firstPassYield", "AdjustedPassYield", "LastPassYield",
    "FirstIterationsPass", "InlineRetestPass", "FaReworkPass",
    "FailureBoardsAPY", "FailureBoardsLPY",
]
UNIFIED_M_FIELDS = [
    "componentPN", "componentMPN", "componentType", "dateCode", "lotCode",
    "vendor", "location", "qty", "componentSN", "coo", "material_startTime",
]
UNIFIED_T_FIELDS = [
    "mfg_station", "mfg_runId", "mfg_errorCode", "mfg_gpuIndex",
    "mfg_startTime", "mfg_endTime", "mfg_durationMs", "mfg_product",
    "mfg_ecid", "testInfoId", "test_station", "testName", "testNum",
    "testSeq", "testID", "test_runId", "test_gpuIndex", "test_errorCode",
    "test_startTime",
]

FILE_WORKORDER_YIELD = "workorderYield.csv"
FILE_WORKORDER_SERIAL = "woSn.csv"
FILE_GPU_MFG_TEST = "gpuMfg.csv"
FILE_BOARD_MATERIAL = "material.csv"
FILE_TEST_SENSOR = "sensor.csv"
FILE_SERIAL_COVERAGE = "snCover.csv"
FILE_UNIFIED_FACT = "unified.csv"
FILE_CHAPTERS_XLSX = "chapters.xlsx"
LEGACY_OUTPUT_NAMES = (
    "01_workorder.csv",
    "02_wo_sn.csv",
    "03_mfg.csv",
    "04_material.csv",
    "05_sensor.csv",
    "coverage.csv",
    "workorder_yield.csv",
    "workorder_serial.csv",
    "gpu_mfg_test.csv",
    "board_material.csv",
    "test_sensor.csv",
    "serial_coverage.csv",
    "unified_fact.csv",
)


@dataclass(frozen=True)
class DatabaseConfig:
    host: str
    port: int
    user: str
    password: str
    database: str


class Database:
    def __init__(self, config: DatabaseConfig, label: str) -> None:
        self.config = config
        self.label = label
        self.connection: Any = None
        self.dict_cursor_class: Any = None
        self.driver_name = ""

    def connect(self) -> "Database":
        try:
            import pymysql

            self.driver_name = "pymysql"
            self.dict_cursor_class = pymysql.cursors.DictCursor
            self.connection = pymysql.connect(
                host=self.config.host,
                port=self.config.port,
                user=self.config.user,
                password=self.config.password,
                database=self.config.database,
                charset="utf8mb4",
                autocommit=True,
                connect_timeout=10,
                read_timeout=300,
                write_timeout=30,
            )
        except ImportError:
            try:
                import MySQLdb
                import MySQLdb.cursors
            except ImportError as exc:
                raise RuntimeError(
                    "MySQL driver not found; install pymysql or mysqlclient "
                    "(MySQLdb), or run in the Tesla Python environment"
                ) from exc

            self.driver_name = "MySQLdb"
            self.dict_cursor_class = MySQLdb.cursors.DictCursor
            self.connection = MySQLdb.connect(
                host=self.config.host,
                port=self.config.port,
                user=self.config.user,
                passwd=self.config.password,
                db=self.config.database,
                charset="utf8mb4",
                connect_timeout=10,
            )
            self.connection.autocommit(True)
        LOGGER.info("Connected to %s (%s) with %s", self.label, self.config.host, self.driver_name)
        return self

    def query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        if self.connection is None:
            raise RuntimeError(f"Database {self.label} is not connected")
        cursor = self.connection.cursor(self.dict_cursor_class)
        try:
            cursor.execute(sql, tuple(params or ()))
            return [dict(row) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def close(self) -> None:
        if self.connection is not None:
            self.connection.close()
            self.connection = None

    def __enter__(self) -> "Database":
        return self.connect()

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()


class ChapterOutputs:
    def __init__(self, out_dir: Path, write_sensor_csv: bool) -> None:
        self.out_dir = out_dir
        self.write_sensor_csv = write_sensor_csv
        self.handles: dict[str, Any] = {}
        self.csv_writers: dict[str, csv.DictWriter] = {}
        self.xlsx_workbook: Any = None
        self.xlsx_sheets: dict[str, Any] = {}
        self.xlsx_row_counts: dict[str, int] = {}
        self.xlsx_enabled = False
        self._xlsx_limit_warned = False
        self.field_map = {key: fields for key, _, _, fields in self.chapter_specs()}

    @staticmethod
    def chapter_specs() -> list[tuple[str, str, str, list[str]]]:
        return [
            ("01", FILE_WORKORDER_YIELD, "workorderYield", WORKORDER_FIELDS),
            ("02", FILE_WORKORDER_SERIAL, "woSn", WO_SN_FIELDS),
            ("03", FILE_GPU_MFG_TEST, "gpuMfg", MFG_FIELDS),
            ("04", FILE_BOARD_MATERIAL, "material", MATERIAL_FIELDS),
            ("05", FILE_TEST_SENSOR, "sensor", SENSOR_FIELDS),
        ]

    def __enter__(self) -> "ChapterOutputs":
        for key, file_name, _sheet_name, fields in self.chapter_specs():
            if key == "05" and not self.write_sensor_csv:
                continue
            handle = (self.out_dir / file_name).open("w", encoding="utf-8", newline="")
            writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            self.handles[key] = handle
            self.csv_writers[key] = writer

        try:
            from openpyxl import Workbook
        except ImportError:
            LOGGER.warning("openpyxl is unavailable; chapters.xlsx will not be written")
            return self

        self.xlsx_workbook = Workbook(write_only=True)
        for key, _file_name, sheet_name, fields in self.chapter_specs():
            sheet = self.xlsx_workbook.create_sheet(title=sheet_name)
            sheet.append(fields)
            self.xlsx_sheets[key] = sheet
            self.xlsx_row_counts[key] = 1
        self.xlsx_enabled = True
        return self

    def write(self, chapter: str, row: Mapping[str, Any]) -> None:
        writer = self.csv_writers.get(chapter)
        if writer is not None:
            writer.writerow(
                {field: csv_value(row.get(field)) for field in self.field_map[chapter]}
            )

        if not self.xlsx_enabled:
            return
        if self.xlsx_row_counts[chapter] >= EXCEL_MAX_ROWS:
            self.xlsx_enabled = False
            if not self._xlsx_limit_warned:
                LOGGER.warning(
                    "chapters.xlsx skipped because sheet %s exceeds Excel's row limit",
                    chapter,
                )
                self._xlsx_limit_warned = True
            return
        self.xlsx_sheets[chapter].append(
            [excel_value(row.get(column)) for column in self.field_map[chapter]]
        )
        self.xlsx_row_counts[chapter] += 1

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        for handle in self.handles.values():
            handle.close()
        if self.xlsx_workbook is None:
            return
        if exc_type is None and self.xlsx_enabled:
            self.xlsx_workbook.save(self.out_dir / FILE_CHAPTERS_XLSX)
            return
        for sheet in self.xlsx_sheets.values():
            try:
                sheet.close()
            except Exception:
                pass
        try:
            self.xlsx_workbook.close()
        except Exception:
            pass


class UnifiedOutput:
    def __init__(self, out_dir: Path, sensors: Sequence[str]) -> None:
        sensor_fields = [
            f"{sensor}_{stat}"
            for sensor in sensors
            for stat in ("min", "avg", "max")
        ]
        self.fields = (
            UNIFIED_COMMON_FIELDS
            + UNIFIED_Y_FIELDS
            + UNIFIED_M_FIELDS
            + UNIFIED_T_FIELDS
            + sensor_fields
        )
        if len(self.fields) != len(set(self.fields)):
            raise ValueError(f"Generated {FILE_UNIFIED_FACT} columns are not unique")
        self.handle = (out_dir / FILE_UNIFIED_FACT).open("w", encoding="utf-8", newline="")
        self.writer = csv.DictWriter(self.handle, fieldnames=self.fields, extrasaction="ignore")
        self.writer.writeheader()
        self.fact_counts: dict[str, int] = defaultdict(int)

    def blank_row(self) -> dict[str, Any]:
        return {field: "" for field in self.fields}

    def write(self, row: Mapping[str, Any]) -> None:
        self.writer.writerow({field: csv_value(row.get(field)) for field in self.fields})
        self.fact_counts[str(row.get("fact_level") or "")] += 1

    def __enter__(self) -> "UnifiedOutput":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.handle.close()


def csv_value(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, str):
        return value.replace("\x00", "")
    return value


def excel_value(value: Any) -> Any:
    value = csv_value(value)
    if isinstance(value, str):
        value = CONTROL_CHARACTER_PATTERN.sub("", value)
        if len(value) > 32_767:
            value = value[:32_767]
    return value


def chunks(items: Sequence[Any], size: int) -> Iterator[list[Any]]:
    if size <= 0:
        raise ValueError("batch size must be positive")
    for start in range(0, len(items), size):
        yield list(items[start : start + size])


def flatten_cli_values(values: Sequence[str] | None) -> list[str]:
    result: list[str] = []
    for value in values or ():
        for item in str(value).split(","):
            item = item.strip()
            if item and item not in result:
                result.append(item)
    return result


def placeholders(count: int) -> str:
    if count <= 0:
        raise ValueError("Cannot build an empty IN clause")
    return ",".join(["%s"] * count)


def quote_identifier(identifier: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_]+", identifier):
        raise ValueError(f"Unsafe SQL identifier: {identifier!r}")
    return f"`{identifier}`"


def normalize_prefix(value: str | None) -> str | None:
    if value is None:
        return None
    value = value.strip().upper()
    if not PREFIX_PATTERN.fullmatch(value):
        raise ValueError(f"Invalid prefix {value!r}; expected values such as G520 or G525")
    return value


def prefix_from_part_number(value: Any) -> str | None:
    if value is None:
        return None
    match = PREFIX_SEARCH_PATTERN.search(str(value).strip().upper())
    return match.group(1).upper() if match else None


def material_week_from_sn(serial_number: Any) -> str:
    serial = str(serial_number or "").strip()
    if len(serial) < 7 or not serial[3:7].isdigit():
        return ""
    week = int(serial[3:5])
    if week < 1 or week > 53:
        return ""
    return f"y{serial[5:7]}w{serial[3:5]}"


def decimal_value(value: Any) -> Decimal:
    if value is None:
        return Decimal("-Infinity")
    text = str(value).strip().replace(",", "")
    if not text:
        return Decimal("-Infinity")
    try:
        return Decimal(text)
    except InvalidOperation:
        return Decimal("-Infinity")


def natural_sequence(value: Any) -> tuple[int, Any]:
    numeric = decimal_value(value)
    if numeric.is_finite():
        return (0, numeric)
    return (1, str(value or ""))


def mysql_error_code(exc: BaseException) -> int | None:
    for argument in getattr(exc, "args", ()):
        if isinstance(argument, int):
            return argument
    return None


def optional_table_query(
    database: Database,
    sql: str,
    params: Sequence[Any],
    table_name: str,
) -> list[dict[str, Any]]:
    try:
        return database.query(sql, params)
    except Exception as exc:
        if mysql_error_code(exc) == 1146:
            LOGGER.warning(
                "Table %s is absent on %s; treating it as zero coverage",
                table_name,
                database.label,
            )
            return []
        raise


def parse_iso_date(raw: str | None, option_name: str) -> date | None:
    if not raw:
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError(f"{option_name} must use YYYY-MM-DD") from exc


def fetch_workorders(
    database: Database,
    workorders: Sequence[str],
    facilities: Sequence[str],
    products: Sequence[str],
    date_from: date | None,
    date_to: date | None,
    batch_size: int,
) -> list[dict[str, Any]]:
    selected = """
        SELECT
          id AS _id,
          RecordTime AS _record_time,
          WorkOrder, Facility, Product, PN699, productSku,
          PBR_BuiltDate, BuildPhase, Operation, OperationSeq, InitialOperation,
          InputUnit, OutputUnit, firstPassYield, AdjustedPassYield, LastPassYield,
          FirstIterationsPass, InlineRetestPass, FaReworkPass,
          FailureBoardsAPY, FailureBoardsLPY, NVPBRNum
        FROM WorkOrderYieldOplus
        WHERE WorkOrder IS NOT NULL AND WorkOrder <> ''
    """
    rows: list[dict[str, Any]] = []
    for batch in chunks(list(workorders), batch_size):
        sql = selected + f" AND WorkOrder IN ({placeholders(len(batch))})"
        params: list[Any] = list(batch)
        if facilities:
            sql += f" AND Facility IN ({placeholders(len(facilities))})"
            params.extend(facilities)
        if products:
            product_marks = placeholders(len(products))
            sql += (
                f" AND (Product IN ({product_marks}) OR PN699 IN ({product_marks}) "
                f"OR productSku IN ({product_marks}))"
            )
            params.extend(products)
            params.extend(products)
            params.extend(products)
        if date_from:
            sql += " AND PBR_BuiltDate >= %s"
            params.append(date_from.isoformat())
        if date_to:
            sql += " AND PBR_BuiltDate < %s"
            params.append((date_to + timedelta(days=1)).isoformat())
        rows.extend(database.query(sql, params))

    best_by_operation: dict[tuple[str, str], dict[str, Any]] = {}
    duplicate_count = 0
    for row in rows:
        key = (str(row.get("WorkOrder") or ""), str(row.get("Operation") or ""))
        previous = best_by_operation.get(key)
        rank = (
            str(row.get("_record_time") or ""),
            decimal_value(row.get("InputUnit")),
            int(row.get("_id") or 0),
        )
        if previous is None:
            best_by_operation[key] = row
            continue
        duplicate_count += 1
        previous_rank = (
            str(previous.get("_record_time") or ""),
            decimal_value(previous.get("InputUnit")),
            int(previous.get("_id") or 0),
        )
        if rank > previous_rank:
            best_by_operation[key] = row
    if duplicate_count:
        LOGGER.info("Collapsed %d duplicate WorkOrder/Operation rows", duplicate_count)

    order = {workorder: index for index, workorder in enumerate(workorders)}
    result = list(best_by_operation.values())
    result.sort(
        key=lambda row: (
            order.get(str(row.get("WorkOrder")), len(order)),
            natural_sequence(row.get("OperationSeq")),
            str(row.get("Operation") or ""),
        )
    )
    return result


def attach_prefixes(rows: list[dict[str, Any]], forced_prefix: str | None) -> None:
    candidates: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        derived = forced_prefix
        if derived is None:
            derived = prefix_from_part_number(row.get("Product"))
            if derived is None:
                derived = prefix_from_part_number(row.get("PN699"))
        row["prefix"] = derived
        if derived:
            candidates[str(row.get("WorkOrder") or "")].add(derived)

    unresolved: list[str] = []
    for row in rows:
        if row.get("prefix"):
            continue
        workorder = str(row.get("WorkOrder") or "")
        workorder_candidates = candidates.get(workorder, set())
        if len(workorder_candidates) == 1:
            row["prefix"] = next(iter(workorder_candidates))
        else:
            unresolved.append(workorder)
    if unresolved:
        raise RuntimeError(
            "Cannot derive product prefix for workorders: "
            + ", ".join(sorted(set(unresolved)))
            + "; pass --prefix explicitly"
        )


def workorder_prefix_pairs(
    workorder_rows: Sequence[Mapping[str, Any]],
    requested_workorders: Sequence[str],
    forced_prefix: str | None,
) -> list[tuple[str, str]]:
    pairs = {
        (str(row.get("WorkOrder") or ""), str(row.get("prefix") or ""))
        for row in workorder_rows
        if row.get("WorkOrder") and row.get("prefix")
    }
    if not pairs and forced_prefix:
        pairs = {(workorder, forced_prefix) for workorder in requested_workorders}
    return sorted(pairs)


def fetch_process_rows(
    database: Database,
    pairs: Sequence[tuple[str, str]],
    batch_size: int,
) -> list[dict[str, Any]]:
    workorders_by_prefix: dict[str, list[str]] = defaultdict(list)
    for workorder, prefix in pairs:
        if workorder not in workorders_by_prefix[prefix]:
            workorders_by_prefix[prefix].append(workorder)

    rows: list[dict[str, Any]] = []
    for prefix, workorders in sorted(workorders_by_prefix.items()):
        table_name = f"{prefix}_process"
        table = quote_identifier(table_name)
        wo_index = quote_identifier(f"ix_{table_name}_wo")
        for batch in chunks(workorders, batch_size):
            sql = f"""
                SELECT
                  wo AS WorkOrder,
                  nvsn AS SN,
                  MAX(facility) AS facility,
                  MAX(nvpn) AS nvpn,
                  MAX(planningNvpn) AS planningNvpn,
                  MAX(mfgPn) AS mfgPn,
                  MAX(startTime) AS process_start_max,
                  COUNT(*) AS process_row_count
                FROM {table} FORCE INDEX ({wo_index})
                WHERE wo IN ({placeholders(len(batch))})
                  AND nvsn IS NOT NULL AND nvsn <> ''
                GROUP BY wo, nvsn
            """
            queried = optional_table_query(database, sql, batch, table_name)
            for row in queried:
                row["prefix"] = prefix
                row["material_week"] = material_week_from_sn(row.get("SN"))
            rows.extend(queried)
    return rows


def select_latest_distinct_sns(
    rows: Sequence[dict[str, Any]],
    limit_sn: int,
    sn_cap: int,
) -> list[dict[str, Any]]:
    ordered = sorted(
        rows,
        key=lambda row: (
            row.get("process_start_max") is not None,
            str(row.get("process_start_max") or ""),
            str(row.get("WorkOrder") or ""),
            str(row.get("prefix") or ""),
        ),
        reverse=True,
    )
    distinct: list[dict[str, Any]] = []
    seen_sns: set[str] = set()
    duplicate_associations = 0
    for row in ordered:
        serial_number = str(row.get("SN") or "").strip()
        if serial_number in seen_sns:
            duplicate_associations += 1
            continue
        seen_sns.add(serial_number)
        row["SN"] = serial_number
        distinct.append(row)
    if duplicate_associations:
        LOGGER.warning(
            "Found %d older duplicate SN/workorder associations; kept each SN's latest association",
            duplicate_associations,
        )
    cap = min(sn_cap, limit_sn) if limit_sn > 0 else sn_cap
    return distinct[:cap]


def representative_workorder_rows(
    rows: Sequence[Mapping[str, Any]],
) -> tuple[dict[tuple[str, str], Mapping[str, Any]], dict[str, Mapping[str, Any]]]:
    by_pair: dict[tuple[str, str], Mapping[str, Any]] = {}
    by_workorder: dict[str, Mapping[str, Any]] = {}
    for row in rows:
        workorder = str(row.get("WorkOrder") or "")
        prefix = str(row.get("prefix") or "")
        pair = (workorder, prefix)
        if pair not in by_pair or decimal_value(row.get("InputUnit")) > decimal_value(
            by_pair[pair].get("InputUnit")
        ):
            by_pair[pair] = row
        if workorder not in by_workorder or decimal_value(row.get("InputUnit")) > decimal_value(
            by_workorder[workorder].get("InputUnit")
        ):
            by_workorder[workorder] = row
    return by_pair, by_workorder


def representative_for_process(
    process_row: Mapping[str, Any],
    by_pair: Mapping[tuple[str, str], Mapping[str, Any]],
    by_workorder: Mapping[str, Mapping[str, Any]],
) -> Mapping[str, Any]:
    workorder = str(process_row.get("WorkOrder") or "")
    prefix = str(process_row.get("prefix") or "")
    return by_pair.get((workorder, prefix)) or by_workorder.get(workorder) or {}


def fill_common_unified(
    output: UnifiedOutput,
    workorder_row: Mapping[str, Any],
    process_row: Mapping[str, Any] | None,
) -> dict[str, Any]:
    row = output.blank_row()
    row.update(
        {
            "WorkOrder": workorder_row.get("WorkOrder") or (process_row or {}).get("WorkOrder"),
            "Facility": workorder_row.get("Facility") or (process_row or {}).get("facility"),
            "Product": workorder_row.get("Product"),
            "PN699": workorder_row.get("PN699"),
            "productSku": workorder_row.get("productSku"),
            "prefix": (process_row or {}).get("prefix") or workorder_row.get("prefix"),
            "PBR_BuiltDate": workorder_row.get("PBR_BuiltDate"),
            "BuildPhase": workorder_row.get("BuildPhase"),
            "SN": (process_row or {}).get("SN"),
            "nvpn": (process_row or {}).get("nvpn"),
            "process_facility": (process_row or {}).get("facility"),
            "material_week": (process_row or {}).get("material_week"),
            "wo_InputUnit": workorder_row.get("InputUnit"),
            "wo_firstPassYield": workorder_row.get("firstPassYield"),
            "wo_AdjustedPassYield": workorder_row.get("AdjustedPassYield"),
            "wo_LastPassYield": workorder_row.get("LastPassYield"),
        }
    )
    return row


def locator_token(value: Any) -> str:
    if value is None or value == "":
        return EMPTY_LOCATOR_TOKEN
    return str(value)


def write_yield_facts(
    output: UnifiedOutput,
    workorder_rows: Sequence[Mapping[str, Any]],
) -> None:
    seen: set[str] = set()
    for source in workorder_rows:
        row = fill_common_unified(output, source, None)
        locator = f"Y|{locator_token(source.get('WorkOrder'))}|{locator_token(source.get('Operation'))}"
        if locator in seen:
            raise RuntimeError(f"Duplicate unified locator_id: {locator}")
        seen.add(locator)
        row.update(
            {
                "locator_id": locator,
                "fact_level": "Y",
                "Operation": source.get("Operation"),
                "OperationSeq": source.get("OperationSeq"),
                "InitialOperation": source.get("InitialOperation"),
                "InputUnit": source.get("InputUnit"),
                "OutputUnit": source.get("OutputUnit"),
                "firstPassYield": source.get("firstPassYield"),
                "AdjustedPassYield": source.get("AdjustedPassYield"),
                "LastPassYield": source.get("LastPassYield"),
                "FirstIterationsPass": source.get("FirstIterationsPass"),
                "InlineRetestPass": source.get("InlineRetestPass"),
                "FaReworkPass": source.get("FaReworkPass"),
                "FailureBoardsAPY": source.get("FailureBoardsAPY"),
                "FailureBoardsLPY": source.get("FailureBoardsLPY"),
            }
        )
        output.write(row)


def fetch_and_write_materials(
    database: Database,
    process_rows: Sequence[dict[str, Any]],
    representatives_by_pair: Mapping[tuple[str, str], Mapping[str, Any]],
    representatives_by_workorder: Mapping[str, Mapping[str, Any]],
    chapters: ChapterOutputs,
    unified: UnifiedOutput,
    material_counts: dict[str, int],
    batch_size: int,
) -> int:
    process_by_sn = {str(row["SN"]): row for row in process_rows}
    sns_by_week: dict[str, list[str]] = defaultdict(list)
    for row in process_rows:
        week = str(row.get("material_week") or "")
        if not week:
            LOGGER.warning("SN %s has no valid material week", row.get("SN"))
            continue
        sns_by_week[week].append(str(row["SN"]))

    material_total = 0
    for week, serial_numbers in sorted(sns_by_week.items()):
        table_name = f"{week}_material"
        if not WEEK_TABLE_PATTERN.fullmatch(table_name):
            raise ValueError(f"Unsafe material table name: {table_name}")
        table = quote_identifier(table_name)
        nvsn_index = quote_identifier(f"ix_{table_name}_nvsn")
        for batch in chunks(serial_numbers, batch_size):
            sql = f"""
                SELECT
                  nvsn AS SN, facility, nvpn, componentPN, componentMPN,
                  componentType, dateCode, lotCode, vendor, location, qty,
                  componentSN, coo, startTime
                FROM {table} FORCE INDEX ({nvsn_index})
                WHERE nvsn IN ({placeholders(len(batch))})
            """
            raw_material_rows = optional_table_query(database, sql, batch, table_name)
            material_by_locator: dict[tuple[str, str, str, str, str], dict[str, Any]] = {}
            for material in raw_material_rows:
                material_key = (
                    str(material.get("SN") or ""),
                    locator_token(material.get("componentPN")),
                    locator_token(material.get("location")),
                    locator_token(material.get("dateCode")),
                    locator_token(material.get("lotCode")),
                )
                previous = material_by_locator.get(material_key)
                if previous is None or (
                    material.get("startTime") is not None,
                    str(material.get("startTime") or ""),
                ) > (
                    previous.get("startTime") is not None,
                    str(previous.get("startTime") or ""),
                ):
                    material_by_locator[material_key] = material
            duplicate_count = len(raw_material_rows) - len(material_by_locator)
            if duplicate_count:
                LOGGER.info(
                    "Collapsed %d repeated BOM rows in %s by the prescribed M locator",
                    duplicate_count,
                    table_name,
                )
            material_rows = list(material_by_locator.values())
            locators_by_sn: dict[str, set[str]] = defaultdict(set)
            for material in material_rows:
                serial_number = str(material.get("SN") or "")
                process = process_by_sn.get(serial_number)
                if process is None:
                    raise RuntimeError(f"Material row returned for unrequested SN {serial_number}")
                material["material_week"] = week
                chapters.write("04", material)
                material_counts[serial_number] += 1
                material_total += 1

                representative = representative_for_process(
                    process, representatives_by_pair, representatives_by_workorder
                )
                row = fill_common_unified(unified, representative, process)
                locator = "M|{}|{}|{}|{}|{}|{}".format(
                    locator_token(process.get("WorkOrder")),
                    locator_token(serial_number),
                    locator_token(material.get("componentPN")),
                    locator_token(material.get("location")),
                    locator_token(material.get("dateCode")),
                    locator_token(material.get("lotCode")),
                )
                if locator in locators_by_sn[serial_number]:
                    raise RuntimeError(f"Duplicate unified locator_id: {locator}")
                locators_by_sn[serial_number].add(locator)
                row.update(
                    {
                        "locator_id": locator,
                        "fact_level": "M",
                        "componentPN": material.get("componentPN"),
                        "componentMPN": material.get("componentMPN"),
                        "componentType": material.get("componentType"),
                        "dateCode": material.get("dateCode"),
                        "lotCode": material.get("lotCode"),
                        "vendor": material.get("vendor"),
                        "location": material.get("location"),
                        "qty": material.get("qty"),
                        "componentSN": material.get("componentSN"),
                        "coo": material.get("coo"),
                        "material_startTime": material.get("startTime"),
                    }
                )
                unified.write(row)
    return material_total


def fetch_mfg_rows(
    database: Database,
    prefix: str,
    serial_numbers: Sequence[str],
) -> list[dict[str, Any]]:
    table_name = f"{prefix}_gpuMfgInfo"
    table = quote_identifier(table_name)
    serial_index = quote_identifier(f"ix_{table_name}_serialNumber")
    sql = f"""
        SELECT
          serialNumber AS SN, station, runId, errorCode, gpuIndex,
          startTime, endTime, durationMs, product, ecid, hostName, boardID,
          buildDate, errorCodeText
        FROM {table} FORCE INDEX ({serial_index})
        WHERE serialNumber IN ({placeholders(len(serial_numbers))})
    """
    raw_rows = optional_table_query(database, sql, serial_numbers, table_name)
    rows_by_locator: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for row in raw_rows:
        row["prefix"] = prefix
        row_key = (
            str(row.get("SN") or ""),
            locator_token(row.get("runId")),
            locator_token(row.get("gpuIndex")),
            locator_token(row.get("station")),
        )
        previous = rows_by_locator.get(row_key)
        if previous is None or (
            row.get("startTime") is not None,
            str(row.get("startTime") or ""),
            str(row.get("endTime") or ""),
        ) > (
            previous.get("startTime") is not None,
            str(previous.get("startTime") or ""),
            str(previous.get("endTime") or ""),
        ):
            rows_by_locator[row_key] = row
    duplicate_count = len(raw_rows) - len(rows_by_locator)
    if duplicate_count:
        LOGGER.info(
            "Collapsed %d repeated GPU MFG rows in %s by the prescribed T locator",
            duplicate_count,
            table_name,
        )
    return list(rows_by_locator.values())


def fetch_test_info_rows(
    database: Database,
    prefix: str,
    serial_numbers: Sequence[str],
) -> list[dict[str, Any]]:
    table_name = f"{prefix}_testInfo"
    table = quote_identifier(table_name)
    serial_index = quote_identifier(f"ix_{table_name}_serialNumber_errorCode")
    sql = f"""
        SELECT
          id AS testInfoId, serialNumber AS SN, station, testName, testNum,
          testSeq, testID, runId, gpuIndex, errorCode, startTime, endTime,
          duration, product, ecid
        FROM {table} FORCE INDEX ({serial_index})
        WHERE serialNumber IN ({placeholders(len(serial_numbers))})
    """
    rows = optional_table_query(database, sql, serial_numbers, table_name)
    for row in rows:
        row["prefix"] = prefix
    return rows


def fetch_sensor_rows(
    database: Database,
    prefix: str,
    test_info_ids: Sequence[Any],
    sensors: Sequence[str],
    id_batch_size: int,
) -> list[dict[str, Any]]:
    if not test_info_ids or not sensors:
        return []
    table_name = f"{prefix}_testParametric_sensor"
    table = quote_identifier(table_name)
    rows: list[dict[str, Any]] = []
    sensor_marks = placeholders(len(sensors))
    for id_batch in chunks(list(test_info_ids), id_batch_size):
        sql = f"""
            SELECT testInfoId, sensor_name, min_val, avg_val, max_val
            FROM {table} FORCE INDEX (testInfoId)
            WHERE testInfoId IN ({placeholders(len(id_batch))})
              AND sensor_name IN ({sensor_marks})
        """
        params = list(id_batch) + list(sensors)
        rows.extend(optional_table_query(database, sql, params, table_name))
    return rows


def test_fact_locator(
    process: Mapping[str, Any],
    mfg: Mapping[str, Any] | None,
    test: Mapping[str, Any] | None,
) -> str:
    return "T|{}|{}|{}|{}|{}|{}".format(
        locator_token(process.get("WorkOrder")),
        locator_token(process.get("SN")),
        locator_token((mfg or {}).get("runId")),
        locator_token((mfg or {}).get("gpuIndex")),
        locator_token((mfg or {}).get("station")),
        locator_token((test or {}).get("testInfoId")),
    )


def write_test_fact(
    unified: UnifiedOutput,
    process: Mapping[str, Any],
    representative: Mapping[str, Any],
    mfg: Mapping[str, Any] | None,
    test: Mapping[str, Any] | None,
    sensor_values: Mapping[str, Mapping[str, Mapping[str, Any]]],
    sensors: Sequence[str],
    locator: str,
) -> None:
    row = fill_common_unified(unified, representative, process)
    row.update(
        {
            "locator_id": locator,
            "fact_level": "T",
            "mfg_station": (mfg or {}).get("station"),
            "mfg_runId": (mfg or {}).get("runId"),
            "mfg_errorCode": (mfg or {}).get("errorCode"),
            "mfg_gpuIndex": (mfg or {}).get("gpuIndex"),
            "mfg_startTime": (mfg or {}).get("startTime"),
            "mfg_endTime": (mfg or {}).get("endTime"),
            "mfg_durationMs": (mfg or {}).get("durationMs"),
            "mfg_product": (mfg or {}).get("product"),
            "mfg_ecid": (mfg or {}).get("ecid"),
            "testInfoId": (test or {}).get("testInfoId"),
            "test_station": (test or {}).get("station"),
            "testName": (test or {}).get("testName"),
            "testNum": (test or {}).get("testNum"),
            "testSeq": (test or {}).get("testSeq"),
            "testID": (test or {}).get("testID"),
            "test_runId": (test or {}).get("runId"),
            "test_gpuIndex": (test or {}).get("gpuIndex"),
            "test_errorCode": (test or {}).get("errorCode"),
            "test_startTime": (test or {}).get("startTime"),
        }
    )
    values = sensor_values.get(str((test or {}).get("testInfoId")), {})
    for sensor in sensors:
        sensor_row = values.get(sensor, {})
        row[f"{sensor}_min"] = sensor_row.get("min_val")
        row[f"{sensor}_avg"] = sensor_row.get("avg_val")
        row[f"{sensor}_max"] = sensor_row.get("max_val")
    unified.write(row)


def fetch_and_write_tests(
    database: Database,
    process_rows: Sequence[dict[str, Any]],
    representatives_by_pair: Mapping[tuple[str, str], Mapping[str, Any]],
    representatives_by_workorder: Mapping[str, Mapping[str, Any]],
    chapters: ChapterOutputs,
    unified: UnifiedOutput,
    sensors: Sequence[str],
    batch_size: int,
    sensor_id_batch_size: int,
    mfg_counts: dict[str, int],
    test_counts: dict[str, int],
    sensor_counts: dict[str, int],
) -> int:
    process_by_prefix: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in process_rows:
        process_by_prefix[str(row["prefix"])].append(row)

    requested_sensor_by_casefold = {sensor.casefold(): sensor for sensor in sensors}
    test_fact_total = 0
    for prefix, prefix_process_rows in sorted(process_by_prefix.items()):
        for process_batch in chunks(prefix_process_rows, batch_size):
            serial_numbers = [str(row["SN"]) for row in process_batch]
            mfg_rows = fetch_mfg_rows(database, prefix, serial_numbers)
            test_rows = fetch_test_info_rows(database, prefix, serial_numbers)

            mfg_by_sn: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for mfg in mfg_rows:
                serial_number = str(mfg.get("SN") or "")
                mfg_by_sn[serial_number].append(mfg)
                mfg_counts[serial_number] += 1
                chapters.write("03", mfg)

            tests_by_sn: dict[str, list[dict[str, Any]]] = defaultdict(list)
            test_by_id: dict[str, dict[str, Any]] = {}
            for test in test_rows:
                serial_number = str(test.get("SN") or "")
                tests_by_sn[serial_number].append(test)
                test_counts[serial_number] += 1
                test_by_id[str(test.get("testInfoId"))] = test

            sensor_rows = fetch_sensor_rows(
                database,
                prefix,
                [test.get("testInfoId") for test in test_rows],
                sensors,
                sensor_id_batch_size,
            )
            sensor_values: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
            for sensor_row in sensor_rows:
                test_info_id = str(sensor_row.get("testInfoId"))
                test = test_by_id.get(test_info_id)
                if test is None:
                    raise RuntimeError(f"Sensor row returned for unrequested testInfoId {test_info_id}")
                requested_name = requested_sensor_by_casefold.get(
                    str(sensor_row.get("sensor_name") or "").casefold()
                )
                if requested_name is None:
                    continue
                if requested_name in sensor_values[test_info_id]:
                    raise RuntimeError(
                        f"Duplicate sensor row for testInfoId={test_info_id}, sensor={requested_name}"
                    )
                sensor_values[test_info_id][requested_name] = sensor_row
                sensor_counts[str(test.get("SN") or "")] += 1
                chapter_row = dict(test)
                chapter_row.update(sensor_row)
                chapter_row["sensor_name"] = requested_name
                chapters.write("05", chapter_row)

            for process in process_batch:
                serial_number = str(process["SN"])
                board_mfg_rows = mfg_by_sn.get(serial_number, [])
                board_test_rows = tests_by_sn.get(serial_number, [])
                if not board_mfg_rows and not board_test_rows:
                    continue
                representative = representative_for_process(
                    process, representatives_by_pair, representatives_by_workorder
                )
                seen_locators: set[str] = set()
                for mfg in board_mfg_rows or [None]:
                    for test in board_test_rows or [None]:
                        locator = test_fact_locator(process, mfg, test)
                        if locator in seen_locators:
                            raise RuntimeError(f"Duplicate unified locator_id: {locator}")
                        seen_locators.add(locator)
                        write_test_fact(
                            unified,
                            process,
                            representative,
                            mfg,
                            test,
                            sensor_values,
                            sensors,
                            locator,
                        )
                        test_fact_total += 1
    return test_fact_total


def write_coverage(
    out_dir: Path,
    process_rows: Sequence[Mapping[str, Any]],
    material_counts: Mapping[str, int],
    mfg_counts: Mapping[str, int],
    test_counts: Mapping[str, int],
    sensor_counts: Mapping[str, int],
    sensors_requested: bool,
) -> None:
    with (out_dir / FILE_SERIAL_COVERAGE).open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=COVERAGE_FIELDS)
        writer.writeheader()
        for process in process_rows:
            serial_number = str(process.get("SN") or "")
            material_count = int(material_counts.get(serial_number, 0))
            mfg_count = int(mfg_counts.get(serial_number, 0))
            test_count = int(test_counts.get(serial_number, 0))
            sensor_count = int(sensor_counts.get(serial_number, 0))
            writer.writerow(
                {
                    "WorkOrder": process.get("WorkOrder"),
                    "SN": serial_number,
                    "prefix": process.get("prefix"),
                    "facility": process.get("facility"),
                    "in_process": 1,
                    "in_material": int(material_count > 0),
                    "material_row_count": material_count,
                    "in_mfg": int(mfg_count > 0),
                    "mfg_row_count": mfg_count,
                    "in_testInfo": int(test_count > 0),
                    "testInfo_row_count": test_count,
                    "in_sensor": int(sensor_count > 0) if sensors_requested else "",
                    "sensor_row_count": sensor_count if sensors_requested else "",
                }
            )


def validate_sensor_names(sensors: Sequence[str]) -> None:
    casefolded: set[str] = set()
    fixed_columns = set(
        UNIFIED_COMMON_FIELDS + UNIFIED_Y_FIELDS + UNIFIED_M_FIELDS + UNIFIED_T_FIELDS
    )
    for sensor in sensors:
        if not sensor or CONTROL_CHARACTER_PATTERN.search(sensor):
            raise ValueError(f"Invalid sensor name: {sensor!r}")
        folded = sensor.casefold()
        if folded in casefolded:
            raise ValueError(f"Duplicate sensor name (case-insensitive): {sensor}")
        casefolded.add(folded)
        for stat in ("min", "avg", "max"):
            generated = f"{sensor}_{stat}"
            if generated in fixed_columns:
                raise ValueError(f"Sensor name creates duplicate unified column: {generated}")


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Extract WorkOrder -> distinct SN -> weekly material/GPU MFG/testInfo/sensor "
            f"data into chapter files, {FILE_SERIAL_COVERAGE} and a non-cartesian {FILE_UNIFIED_FACT}."
        )
    )
    parser.add_argument(
        "--workorders",
        nargs="+",
        default=[DEFAULT_WORKORDER],
        metavar="WO",
        help=(
            "Work orders, separated by spaces or commas. Defaults to the development "
            f"sample {DEFAULT_WORKORDER}."
        ),
    )
    parser.add_argument(
        "--prefix",
        help="Force one product prefix (for example G525); otherwise derive from Product/PN699.",
    )
    parser.add_argument(
        "--limit-wo",
        type=int,
        default=0,
        help="Keep only the first N requested workorders; 0 disables this limit.",
    )
    parser.add_argument(
        "--limit-sn",
        type=int,
        default=DEFAULT_LIMIT_SN,
        help="Development limit after newest distinct-SN ordering; use 0 for a formal run.",
    )
    parser.add_argument(
        "--sn-cap",
        type=int,
        default=DEFAULT_SN_CAP,
        help="Hard safety cap after newest distinct-SN ordering.",
    )
    parser.add_argument(
        "--sensors",
        nargs="*",
        default=[],
        metavar="NAME",
        help=(
            "Sensor whitelist, separated by spaces or commas. Without it, "
            f"{FILE_TEST_SENSOR} and T sensor columns are omitted."
        ),
    )
    parser.add_argument(
        "--facility",
        nargs="*",
        default=[],
        metavar="FACILITY",
        help="Optional exact Facility filters for WorkOrderYieldOplus.",
    )
    parser.add_argument(
        "--product",
        nargs="*",
        default=[],
        metavar="PART",
        help="Optional exact Product/PN699/productSku filters.",
    )
    parser.add_argument("--date-from", help="Optional inclusive PBR_BuiltDate lower bound, YYYY-MM-DD.")
    parser.add_argument("--date-to", help="Optional inclusive PBR_BuiltDate upper bound, YYYY-MM-DD.")
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help="SN/WO IN-clause batch size.",
    )
    parser.add_argument(
        "--test-sn-batch-size",
        type=int,
        default=50,
        help="SN IN-clause batch size for GPU MFG and testInfo queries.",
    )
    parser.add_argument(
        "--sensor-id-batch-size",
        type=int,
        default=80,
        help="testInfoId IN-clause batch size for sensor queries.",
    )
    parser.add_argument("--out", type=Path, help="Output directory. Default: the script directory.")
    parser.add_argument("--host-50", default=HOST_50, help=argparse.SUPPRESS)
    parser.add_argument("--host-122", default=HOST_122, help=argparse.SUPPRESS)
    parser.add_argument("--db-port", type=int, default=DB_PORT, help=argparse.SUPPRESS)
    parser.add_argument("--db-user", default=os.environ.get("TESLA_DB_USER", DB_USER), help=argparse.SUPPRESS)
    parser.add_argument("--db-password", default=os.environ.get("TESLA_DB_PASSWORD", DB_PASSWORD), help=argparse.SUPPRESS)
    parser.add_argument("--database", default=DB_NAME, help=argparse.SUPPRESS)
    parser.add_argument("--verbose", action="store_true", help="Enable detailed progress logging.")
    return parser


def validate_args(args: argparse.Namespace) -> None:
    if args.limit_wo < 0:
        raise ValueError("--limit-wo cannot be negative")
    if args.limit_sn < 0:
        raise ValueError("--limit-sn cannot be negative")
    if args.sn_cap <= 0:
        raise ValueError("--sn-cap must be positive")
    if args.batch_size <= 0:
        raise ValueError("--batch-size must be positive")
    if args.test_sn_batch_size <= 0:
        raise ValueError("--test-sn-batch-size must be positive")
    if args.sensor_id_batch_size <= 0:
        raise ValueError("--sensor-id-batch-size must be positive")


def output_directory(args: argparse.Namespace) -> Path:
    if args.out:
        path = args.out.expanduser().resolve()
    else:
        path = Path(__file__).resolve().parent
    path.mkdir(parents=True, exist_ok=True)
    return path


def remove_legacy_outputs(out_dir: Path) -> None:
    for name in LEGACY_OUTPUT_NAMES:
        path = out_dir / name
        if path.exists() or path.is_symlink():
            path.unlink()
            LOGGER.info("removed legacy output %s", path.name)


def run(args: argparse.Namespace) -> Path:
    validate_args(args)
    workorders = flatten_cli_values(args.workorders)
    facilities = flatten_cli_values(args.facility)
    products = flatten_cli_values(args.product)
    sensors = flatten_cli_values(args.sensors)
    validate_sensor_names(sensors)
    forced_prefix = normalize_prefix(args.prefix)
    date_from = parse_iso_date(args.date_from, "--date-from")
    date_to = parse_iso_date(args.date_to, "--date-to")
    if date_from and date_to and date_from > date_to:
        raise ValueError("--date-from cannot be later than --date-to")
    if not workorders:
        raise ValueError("At least one workorder is required")
    if args.limit_wo:
        workorders = workorders[: args.limit_wo]

    out_dir = output_directory(args)
    remove_legacy_outputs(out_dir)
    if not sensors:
        stale_sensor_csv = out_dir / FILE_TEST_SENSOR
        if stale_sensor_csv.exists():
            stale_sensor_csv.unlink()
    config_50 = DatabaseConfig(
        host=args.host_50,
        port=args.db_port,
        user=args.db_user,
        password=args.db_password,
        database=args.database,
    )
    config_122 = DatabaseConfig(
        host=args.host_122,
        port=args.db_port,
        user=args.db_user,
        password=args.db_password,
        database=args.database,
    )

    with Database(config_50, "50/yield+MLE") as database_50, Database(
        config_122, "122/process+material"
    ) as database_122:
        workorder_rows = fetch_workorders(
            database_50,
            workorders,
            facilities,
            products,
            date_from,
            date_to,
            args.batch_size,
        )
        attach_prefixes(workorder_rows, forced_prefix)
        pairs = workorder_prefix_pairs(workorder_rows, workorders, forced_prefix)
        if not pairs:
            raise RuntimeError("No WorkOrder/prefix pairs found; no process table can be selected")

        process_rows = fetch_process_rows(database_122, pairs, args.batch_size)
        process_rows = select_latest_distinct_sns(process_rows, args.limit_sn, args.sn_cap)
        process_by_sn = {str(row["SN"]): row for row in process_rows}
        if len(process_by_sn) != len(process_rows):
            raise RuntimeError("woSn grain violation: SN is not unique after selection")

        representatives_by_pair, representatives_by_workorder = representative_workorder_rows(
            workorder_rows
        )
        material_counts: dict[str, int] = defaultdict(int)
        mfg_counts: dict[str, int] = defaultdict(int)
        test_counts: dict[str, int] = defaultdict(int)
        sensor_counts: dict[str, int] = defaultdict(int)

        with ChapterOutputs(out_dir, write_sensor_csv=bool(sensors)) as chapters, UnifiedOutput(
            out_dir, sensors
        ) as unified:
            for row in workorder_rows:
                chapters.write("01", row)
            for row in process_rows:
                chapters.write("02", row)

            write_yield_facts(unified, workorder_rows)
            material_total = fetch_and_write_materials(
                database_122,
                process_rows,
                representatives_by_pair,
                representatives_by_workorder,
                chapters,
                unified,
                material_counts,
                args.batch_size,
            )
            test_fact_total = fetch_and_write_tests(
                database_50,
                process_rows,
                representatives_by_pair,
                representatives_by_workorder,
                chapters,
                unified,
                sensors,
                args.test_sn_batch_size,
                args.sensor_id_batch_size,
                mfg_counts,
                test_counts,
                sensor_counts,
            )

            if unified.fact_counts.get("Y", 0) != len(workorder_rows):
                raise RuntimeError("Integrity failure: unified Y count does not equal 01 count")
            if unified.fact_counts.get("M", 0) != material_total:
                raise RuntimeError("Integrity failure: unified M count does not equal 04 count")
            if unified.fact_counts.get("T", 0) != test_fact_total:
                raise RuntimeError("Integrity failure: unified T count is incorrect")

        write_coverage(
            out_dir,
            process_rows,
            material_counts,
            mfg_counts,
            test_counts,
            sensor_counts,
            bool(sensors),
        )

    LOGGER.info(
        "Complete: workorder_rows=%d, distinct_sns=%d, material_rows=%d, test_facts=%d",
        len(workorder_rows),
        len(process_rows),
        material_total,
        test_fact_total,
    )
    return out_dir


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_argument_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    try:
        out_dir = run(args)
    except Exception as exc:
        LOGGER.error("Export failed: %s", exc)
        if args.verbose:
            LOGGER.exception("Detailed failure")
        return 1
    print(out_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
