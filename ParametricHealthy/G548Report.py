#!/home/tesla_product/.pyenv/versions/tesla_env_3.10/bin/python
"""Generate a validated, decision-oriented G548 data-science report."""

from __future__ import annotations

import argparse
import csv
import hashlib
import html
import json
import logging
import math
import os
import textwrap
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.ticker import PercentFormatter

import extractDataTask as extraction


LOGGER = logging.getLogger("generateG548DataScienceReport")
CPU_GPU_INDEX = "100"
COLORS = {
    "Baseline": "#F59E0B",
    "Current": "#10B981",
    "good": "#10B981",
    "warning": "#F97316",
    "bad": "#F43F5E",
    "neutral": "#A855F7",
    "light": "#FDE68A",
    "teal": "#14B8A6",
    "pink": "#EC4899",
    "lime": "#84CC16",
}
EXPECTED_SCHEMAS = {
    "Yield.csv": extraction.YIELD_FIELDS,
    "workOrderSN.csv": extraction.WORKORDER_SN_FIELDS,
    "material.csv": extraction.MATERIAL_FIELDS,
    "gpuMfgInfo.csv": extraction.MFG_FIELDS,
    "testInfo.csv": extraction.TEST_FIELDS,
    "testSensorData.csv": extraction.SENSOR_FIELDS,
    "GpuMfgNvlink.csv": extraction.NVLINK_FIELDS,
    extraction.FOCUSED_FILENAME: extraction.FOCUSED_FIELDS,
    extraction.FOCUSED_ERROR_CODE_FILENAME: extraction.FOCUSED_ERROR_CODE_FIELDS,
    extraction.GPU_MFG_PARAMETRIC_FILENAME: extraction.GPU_MFG_PARAMETRIC_FIELDS,
}
BUSINESS_FIELDS = {
    "cohort", "WorkOrder", "SN", "Product", "PN699", "facility", "Facility", "nvpn",
    "PBR_BuiltDate", "BuildPhase", "Operation", "OperationSeq", "InitialOperation",
    "InputUnit", "OutputUnit", "firstPassYield", "AdjustedPassYield", "LastPassYield",
    "FirstIterationsPass", "InlineRetestPass", "FaReworkPass", "FailureBoardsAPY",
    "FailureBoardsLPY", "NVPBRNum", "planningNvpn", "mfgPn", "processStartTime",
    "processEndTime", "processRowCount", "processStation", "componentPN", "componentMPN",
    "componentType", "dateCode", "lotCode", "vendor", "location", "qty", "componentSN",
    "coo", "startTime", "endTime", "Station", "runId", "errorCode", "ErrorCode",
    "gpuIndex", "deviceType", "testStation", "testName", "testNum", "testSeq", "testID",
    "perfPoint", "parentTestSeq", "dieKey", "testErrorCode", "sensorName", "GPU_MIN",
    "gpu_AVG", "GPU_MAX", "link_id", "lane", "metric_name", "value_float", "sensor",
    "GpuAvg_MIN", "GpuAvg_AVG", "GpuAvg_MAX", "GpuOffsetMax_MIN", "GpuOffsetMax_AVG",
    "GpuOffsetMax_MAX", "productSku",
}
TECHNICAL_FIELDS = {
    "yieldRowId", "prefix", "comparisonKey", "sourceTable", "materialWeek", "historyEffectiveDate",
    "gpuMfgInfoId", "testInfoId", "recordKey", "mfgLogFile", "testExecutionKey",
}
DERIVED_FIELD_DEFINITIONS = {
    "workOrderCohort": ("Current or Baseline label retained on every WorkOrder analysis row", "Yield.csv + workOrderSN.csv"),
    "workOrderAnalysisKey": ("cohort|WorkOrder stable analysis key", "Yield.csv + workOrderSN.csv"),
    "analysisExcludedFlag": ("1 when a record is retained for traceability but excluded from statistics", "ErrorCode.csv"),
    "analysisExcludedReason": ("Business exclusion reason; ErrorCode 83 maps to C57 PCB 180-1G548-DFAD-C57", "ErrorCode.csv"),
    "cohortShare": ("Cohort board count / all boards in that cohort", "workOrderSN.csv"),
    "mixDeltaPp": ("Current cohort share minus Baseline cohort share, in percentage points", "workOrderSN.csv"),
    "populationStabilityIndex": ("Sum((Current share - Baseline share) * ln(Current share / Baseline share))", "workOrderSN.csv"),
    "weightedFPY": ("InputUnit-weighted firstPassYield", "Yield.csv"),
    "weightedAPY": ("InputUnit-weighted AdjustedPassYield", "Yield.csv"),
    "weightedLPY": ("InputUnit-weighted LastPassYield", "Yield.csv"),
    "yieldDeltaPp": ("Current weighted yield minus Baseline weighted yield, in percentage points", "Yield.csv"),
    "yieldLossBoards": ("max(InputUnit - OutputUnit, 0)", "Yield.csv"),
    "boardErrorRate": ("Distinct boards with an error / eligible distinct boards", "ErrorCode.csv + workOrderSN.csv"),
    "testFailureRate": ("Distinct boards with non-zero Test error / tested distinct boards", "testInfo.csv"),
    "rateDeltaPp": ("Current rate minus Baseline rate, in percentage points", "rate analysis"),
    "riskRatio": ("Smoothed Current rate / smoothed Baseline rate", "rate analysis"),
    "pValue": ("Two-proportion z-test p-value; descriptive because cohorts are observational", "rate analysis"),
    "qValue": ("Benjamini-Hochberg false-discovery-rate adjusted p-value", "rate analysis"),
    "baselineRobustZ": ("(Current median - Baseline median) / (1.4826 * Baseline MAD)", "testParametric.csv"),
    "baselineEnvelopeStatus": ("Current median position relative to Baseline P05-P95 envelope", "testParametric.csv"),
    "testDurationMinutes": ("(endTime - startTime) in minutes after validity filtering", "testInfo.csv"),
    "log10Ber": ("log10 of positive GPU_MAX BER", "gpuMfgParametric.csv"),
    "materialExposureRate": ("Distinct Current boards carrying a component lot / Current boards", "material.csv"),
    "materialErrorRiskRatio": ("Smoothed error rate among exposed boards / unexposed boards", "material.csv + ErrorCode.csv"),
    "cohortTransition": ("ErrorCode recurrence state from Baseline to Current, including new, persistent, no-longer-seen, and excluded", "gpuMfgInfo.csv + testInfo.csv"),
    "workOrderCount_Current": ("Distinct Current WorkOrders containing the facility/ErrorCode combination", "gpuMfgInfo.csv + testInfo.csv"),
    "coverageRate": ("Distinct boards with a valid fact / eligible distinct boards in the same facility and cohort", "analysis outputs"),
    "dataStatus": ("Explicit availability status so facilities with no valid duration or BER facts remain visible", "analysis outputs"),
    "analysisStatus": ("Rule-based interpretation label derived from effect size and data support", "analysis outputs"),
}
CHART_TITLES = {
    "00ExecutiveSummary.png": "Executive Summary",
    "01YieldSummary.png": "Yield Summary",
    "02YieldOperationDumbbell.png": "Operation-Level FPY Shift",
    "03YieldLossPareto.png": "Current Yield-Loss Pareto",
    "04FacilityFlowCoverage.png": "Facility FPY and Data Coverage",
    "05MfgErrorCodeTrend.png": "MFG ErrorCode Baseline-to-Current Trend",
    "06TestErrorCodeTrend.png": "Test ErrorCode Baseline-to-Current Trend",
    "07CohortMixShift.png": "G548 Board Distribution by Facility",
    "08SensorRobustShift.png": "Focused Sensor Robust Shift",
    "09AGpuAvgDistribution.png": "GpuAvg Distributions",
    "09BGpuOffsetMaxDistribution.png": "GpuOffsetMax Distributions",
    "10TestDuration.png": "Test Duration — All Facilities",
    "11NvlinkBerTrend.png": "NVLink BER Trend — All Facilities",
    "12MaterialLotRisk.png": "Material Lot Exposure and Risk",
    "13FacilityRiskOverview.png": "Facility Risk Overview",
    "14FacilityYield.png": "Facility FPY / APY / LPY",
    "15WorkOrderYield.png": "Current WorkOrder Yield",
}

HISTORICAL_GATE_NOTE = "Historical snapshot: the realtime 80% readiness gate does not apply; all eligible extracted records are analyzed."
ERROR_83_EXCLUSION_REASON = "C57_PCB_ERROR_83"
SENSOR_COLORS = {"Baseline": "#F59E0B", "Current": "#EF4444"}


def now_iso() -> str:
    return datetime.now().astimezone().isoformat()


def load_json(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"JSON root must be an object: {path}")
    return value


def write_json_atomic(path: Path, value: Mapping[str, Any]) -> None:
    temporary = path.with_suffix(path.suffix + ".part")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def write_frame_atomic(frame: pd.DataFrame, path: Path) -> None:
    temporary = path.with_suffix(path.suffix + ".part")
    frame.to_csv(temporary, index=False)
    os.replace(temporary, path)


def cohort_path(directory: Path, cohort: str, filename: str) -> Path:
    return directory / cohort.casefold() / filename


def read_frame(directory: Path, cohort: str, filename: str, usecols: Sequence[str] | None = None) -> pd.DataFrame:
    path = cohort_path(directory, cohort, filename)
    return pd.read_csv(path, dtype=str, keep_default_na=False, usecols=list(usecols) if usecols else None)


def as_number(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series.astype(str).str.replace(",", "", regex=False), errors="coerce")


def as_percent(series: pd.Series) -> pd.Series:
    text = series.astype(str).str.strip()
    has_percent = text.str.endswith("%")
    values = pd.to_numeric(text.str.rstrip("%"), errors="coerce")
    values.loc[has_percent] = values.loc[has_percent] / 100.0
    values.loc[~has_percent & (values > 1)] = values.loc[~has_percent & (values > 1)] / 100.0
    return values


def normalize_gpu_index(series: pd.Series) -> pd.Series:
    return series.astype(str).str.replace(r"\.0$", "", regex=True)


def safe_divide(numerator: float, denominator: float) -> float:
    return float(numerator / denominator) if denominator else float("nan")


def weighted_mean(values: pd.Series, weights: pd.Series) -> float:
    mask = values.notna() & weights.notna() & (weights > 0)
    if not mask.any():
        return float("nan")
    return float(np.average(values.loc[mask], weights=weights.loc[mask]))


def median_absolute_deviation(values: Sequence[float]) -> float:
    array = np.asarray(values, dtype=float)
    array = array[np.isfinite(array)]
    if not array.size:
        return float("nan")
    median = np.median(array)
    return float(np.median(np.abs(array - median)))


def wilson_interval(successes: int, total: int, z: float = 1.959963984540054) -> tuple[float, float]:
    if total <= 0:
        return float("nan"), float("nan")
    proportion = successes / total
    denominator = 1 + z * z / total
    center = (proportion + z * z / (2 * total)) / denominator
    margin = z * math.sqrt((proportion * (1 - proportion) + z * z / (4 * total)) / total) / denominator
    return max(0.0, center - margin), min(1.0, center + margin)


def two_proportion_pvalue(success_a: int, total_a: int, success_b: int, total_b: int) -> float:
    if total_a <= 0 or total_b <= 0:
        return float("nan")
    pooled = (success_a + success_b) / (total_a + total_b)
    variance = pooled * (1 - pooled) * (1 / total_a + 1 / total_b)
    if variance <= 0:
        return 1.0
    z_score = (success_a / total_a - success_b / total_b) / math.sqrt(variance)
    return math.erfc(abs(z_score) / math.sqrt(2))


def benjamini_hochberg(values: pd.Series) -> pd.Series:
    result = pd.Series(np.nan, index=values.index, dtype=float)
    valid = values.dropna().sort_values()
    if valid.empty:
        return result
    adjusted = valid.to_numpy(dtype=float) * len(valid) / np.arange(1, len(valid) + 1)
    adjusted = np.minimum.accumulate(adjusted[::-1])[::-1]
    result.loc[valid.index] = np.minimum(adjusted, 1.0)
    return result


def wrap_label(value: Any, width: int = 24) -> str:
    return "\n".join(textwrap.wrap(str(value), width=width, break_long_words=False))


def configure_plots() -> None:
    plt.rcParams.update({
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "axes.edgecolor": "#CBD5E1",
        "axes.labelcolor": "#334155",
        "axes.titlecolor": "#0F172A",
        "axes.titlesize": 16,
        "axes.titleweight": "bold",
        "font.size": 10,
        "xtick.color": "#475569",
        "ytick.color": "#475569",
        "grid.color": "#E2E8F0",
        "grid.alpha": 0.7,
        "legend.frameon": False,
        "savefig.facecolor": "white",
    })


def save_figure(figure: plt.Figure, path: Path) -> None:
    figure.savefig(path, dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(figure)


def file_integrity(path: Path, calculate_hash: bool) -> tuple[int, int, str]:
    byte_count = 0
    line_count = 0
    digest = hashlib.sha256() if calculate_hash else None
    with path.open("rb") as handle:
        while block := handle.read(8 * 1024 * 1024):
            byte_count += len(block)
            line_count += block.count(b"\n")
            if digest is not None:
                digest.update(block)
    return byte_count, max(0, line_count - 1), digest.hexdigest() if digest is not None else "not-calculated"


def add_validation(rows: list[dict[str, Any]], stage: str, cohort: str, table: str, check: str, passed: bool, evidence: str) -> None:
    rows.append({
        "stage": stage,
        "cohort": cohort,
        "table": table,
        "check": check,
        "result": "PASS" if passed else "FAIL",
        "evidence": evidence,
    })


def validate_artifacts(directory: Path, manifest: Mapping[str, Any], full_integrity: bool) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for cohort in ("Current", "Baseline"):
        for filename, expected_fields in EXPECTED_SCHEMAS.items():
            path = cohort_path(directory, cohort, filename)
            expected_meta = manifest["files"][cohort][filename]
            expected_rows = int(manifest["counts"][cohort][filename])
            exists = path.is_file()
            add_validation(rows, "artifact", cohort, filename, "file exists", exists, str(path))
            if not exists:
                continue
            actual_header = next(csv.reader([path.open("r", encoding="utf-8-sig", newline="").readline()]))
            cohort_expected = list(expected_fields)
            if cohort == "Baseline" and filename == "workOrderSN.csv":
                cohort_expected = [field for field in cohort_expected if field != "processEndTime"]
            if cohort == "Baseline" and filename in {"testInfo.csv", "testSensorData.csv", extraction.FOCUSED_FILENAME}:
                cohort_expected = [field for field in cohort_expected if field != "endTime"]
            add_validation(
                rows, "schema", cohort, filename, "header matches cohort schema",
                actual_header == cohort_expected,
                f"expected={len(cohort_expected)} fields; actual={len(actual_header)} fields",
            )
            stat_size = path.stat().st_size
            add_validation(
                rows, "artifact", cohort, filename, "byte size matches extraction manifest",
                stat_size == int(expected_meta["bytes"]),
                f"manifest={expected_meta['bytes']}; actual={stat_size}",
            )
            if full_integrity:
                LOGGER.info("Integrity scan %s %s", cohort, filename)
                byte_count, row_count, sha256 = file_integrity(path, calculate_hash=True)
                add_validation(rows, "integrity", cohort, filename, "row count matches extraction manifest", row_count == expected_rows, f"manifest={expected_rows}; actual={row_count}")
                add_validation(rows, "integrity", cohort, filename, "SHA-256 matches extraction manifest", sha256 == expected_meta["sha256"], f"actual={sha256}")
                add_validation(rows, "integrity", cohort, filename, "streamed bytes match file size", byte_count == stat_size, f"streamed={byte_count}; stat={stat_size}")

    target_date = pd.Timestamp(str(manifest["reportDate"]))
    process_frames = []
    process_keys: dict[str, set[str]] = {}
    for cohort in ("Current", "Baseline"):
        frame = read_frame(directory, cohort, "workOrderSN.csv")
        process_frames.append(frame)
        keys = set((frame["prefix"].astype(str) + "|" + frame["SN"].astype(str)).tolist())
        process_keys[cohort] = keys
        add_validation(rows, "scope", cohort, "workOrderSN.csv", "only G548 product prefix", set(frame["prefix"].str.upper()) == {"G548"}, f"prefixes={sorted(frame['prefix'].unique())}")
        add_validation(rows, "lineage", cohort, "workOrderSN.csv", "prefix plus SN is unique", not (frame["prefix"] + "|" + frame["SN"]).duplicated().any(), f"rows={len(frame)}; uniqueKeys={len(keys)}")
        reconstructed = frame["PN699"] + "|" + frame["nvpn"] + "|" + frame["facility"]
        add_validation(rows, "lineage", cohort, "workOrderSN.csv", "comparisonKey is reproducible", bool((reconstructed == frame["comparisonKey"]).all()), "comparisonKey=PN699|nvpn|facility")
        dates = pd.to_datetime(frame["historyEffectiveDate"], errors="coerce")
        date_rule = bool((dates == target_date).all()) if cohort == "Current" else bool((dates < target_date).all())
        add_validation(rows, "time", cohort, "workOrderSN.csv", "history effective date rule", date_rule, f"min={dates.min()}; max={dates.max()}")

    for cohort in ("Current", "Baseline"):
        mfg = read_frame(directory, cohort, "gpuMfgInfo.csv", ["prefix", "SN", "gpuMfgInfoId", "errorCode", "Station"])
        mfg_keys = mfg["prefix"] + "|" + mfg["SN"]
        add_validation(rows, "lineage", cohort, "gpuMfgInfo.csv", "all boards join to Process", set(mfg_keys).issubset(process_keys[cohort]), f"rows={len(mfg)}")
        add_validation(rows, "lineage", cohort, "gpuMfgInfo.csv", "primary IDs are unique", not mfg["gpuMfgInfoId"].duplicated().any(), f"ids={mfg['gpuMfgInfoId'].nunique()}")
        allowed = mfg["errorCode"].isin(["83", "140"]) | (mfg["Station"] == extraction.FOCUSED_GPU_MFG_STATION)
        add_validation(rows, "business filter", cohort, "gpuMfgInfo.csv", "MFG union filter is exact", bool(allowed.all()), "errorCode in {83,140} OR station=nvlinkTestSpec_concurrent")

        tests = read_frame(directory, cohort, "testInfo.csv")
        test_keys = tests["prefix"] + "|" + tests["SN"]
        add_validation(rows, "lineage", cohort, "testInfo.csv", "all boards join to Process", set(test_keys).issubset(process_keys[cohort]), f"rows={len(tests)}")
        add_validation(rows, "lineage", cohort, "testInfo.csv", "primary IDs are unique", not tests["testInfoId"].duplicated().any(), f"ids={tests['testInfoId'].nunique()}")
        test_rule = (
            tests["testStation"].isin(extraction.FOCUSED_TEST_STATIONS)
            & tests["testName"].isin(extraction.FOCUSED_TEST_NAMES)
            & (tests["testID"] == extraction.FOCUSED_TEST_ID)
            & (tests["perfPoint"] == extraction.FOCUSED_PERF_POINT)
        )
        add_validation(rows, "business filter", cohort, "testInfo.csv", "focused Test predicate is exact", bool(test_rule.all()), f"rows={len(tests)}")

        sensors = read_frame(directory, cohort, "testSensorData.csv")
        sensor_names = set(sensors["sensorName"].str.casefold())
        add_validation(rows, "lineage", cohort, "testSensorData.csv", "all Sensor parents exist in Test", set(sensors["testInfoId"]).issubset(set(tests["testInfoId"])), f"sensorRows={len(sensors)}; testIds={tests['testInfoId'].nunique()}")
        add_validation(rows, "business filter", cohort, "testSensorData.csv", "only focused sensors retained", sensor_names == {"gpuavg", "gpuoffsetmax"}, f"sensorNames={sorted(sensor_names)}")
        sensor_numeric = sensors[["GPU_MIN", "gpu_AVG", "GPU_MAX"]].apply(pd.to_numeric, errors="coerce")
        add_validation(rows, "quality", cohort, "testSensorData.csv", "each Sensor row has a numeric metric", bool(sensor_numeric.notna().any(axis=1).all()), f"validRows={int(sensor_numeric.notna().any(axis=1).sum())}")

        error_codes = read_frame(directory, cohort, "ErrorCode.csv")
        mapped = error_codes["ErrorCode"].map(extraction.FOCUSED_ERROR_COMPONENT_PNS)
        add_validation(rows, "business filter", cohort, "ErrorCode.csv", "error-to-PCB mapping is exact", bool((mapped == error_codes["componentPN"]).all()), f"rows={len(error_codes)}")

        focused = read_frame(directory, cohort, extraction.FOCUSED_FILENAME)
        focused_rule = (
            (focused["processStation"] == extraction.FOCUSED_PROCESS_STATION)
            & (focused["componentPN"] == extraction.FOCUSED_COMPONENT_PN)
            & focused["testInfoId"].isin(tests["testInfoId"])
        )
        add_validation(rows, "business filter", cohort, extraction.FOCUSED_FILENAME, "FCT plus C47 focused join is exact", bool(focused_rule.all()), f"rows={len(focused)}")

        nvlink = read_frame(directory, cohort, extraction.GPU_MFG_PARAMETRIC_FILENAME)
        nvlink_rule = (
            (nvlink["station"] == extraction.FOCUSED_GPU_MFG_STATION)
            & (nvlink["componentPN"] == extraction.FOCUSED_COMPONENT_PN)
            & nvlink["sensor"].isin(["raw_ber", "total_raw_ber"])
            & nvlink["gpuMfgInfoId"].isin(mfg["gpuMfgInfoId"])
        )
        add_validation(rows, "business filter", cohort, extraction.GPU_MFG_PARAMETRIC_FILENAME, "focused NVLink aggregation rule is exact", bool(nvlink_rule.all()), f"rows={len(nvlink)}")
    return pd.DataFrame(rows)


def build_field_catalog() -> pd.DataFrame:
    rows = []
    for filename, fields in EXPECTED_SCHEMAS.items():
        for position, field in enumerate(fields, start=1):
            category = "technical_lineage" if field in TECHNICAL_FIELDS else "business_actual"
            if field not in BUSINESS_FIELDS and field not in TECHNICAL_FIELDS:
                category = "business_actual"
            rows.append({
                "table": filename,
                "field": field,
                "position": position,
                "fieldClass": category,
                "definition": "Extracted source or retained business field" if category == "business_actual" else "Extraction lineage, stable join, or control field",
                "source": filename,
            })
    for field, (definition, source) in DERIVED_FIELD_DEFINITIONS.items():
        rows.append({"table": "analysis outputs", "field": field, "position": "", "fieldClass": "analysis_semantic", "definition": definition, "source": source})
    return pd.DataFrame(rows)


def build_data_lineage() -> pd.DataFrame:
    rows = [
        (1, "Yield scope", "Yield source", "WorkOrder, Facility, Product, Operation and raw yield columns", "Select G548 business-date rows; retain latest row per WorkOrder + Operation", "current/Yield.csv and baseline/Yield.csv"),
        (2, "Current board population", "Process source", "WorkOrder, SN, product, facility, station and process timestamps", "Join Current WorkOrders; historical business-date association; no realtime 80% gate", "current/workOrderSN.csv"),
        (3, "Baseline board population", "Process history", "Same business identifiers; legacy extracts may omit end timestamps", "Use eligible records before report date and latest 20,000 distinct boards", "baseline/workOrderSN.csv"),
        (4, "Material genealogy", "Material source", "component PN/MPN/type, vendor, date code, lot code, location and quantity", "Join eligible G548 SN; retain full raw genealogy", "material.csv"),
        (5, "MFG facts", "GPU MFG source", "station, run, GPU index/device type and error code", "Focused extract: ErrorCode 83/140 or nvlinkTestSpec_concurrent", "gpuMfgInfo.csv"),
        (6, "Test facts", "Test source", "station/name/ID/perf point/error/start/end and stable execution key", "Focused ThermalResistance predicate; Baseline has no endTime", "testInfo.csv"),
        (7, "Sensor facts", "Sensor source", "sensorName and GPU_MIN/gpu_AVG/GPU_MAX", "Join focused Test IDs; retain GpuAvg and GpuOffsetMax", "testSensorData.csv and testParametric.csv"),
        (8, "NVLink facts", "GPU MFG NVLink source", "link, lane, metric and BER values", "Join focused NVLink MFG rows; aggregate raw_ber and total_raw_ber", "GpuMfgNvlink.csv and gpuMfgParametric.csv"),
        (9, "Error 83 handling", "ErrorCode.csv", "ErrorCode and PCB mapping", "Retain raw code 83 mapped to 180-1G548-DFAD-C57; exclude from rates, Pareto, material association and alerts", "analysisExcludedFlag / analysisExcludedReason"),
        (10, "Yield semantics", "Yield.csv", "raw FPY/APY/LPY strings, InputUnit and OutputUnit", "Parse raw yield fields; aggregate with InputUnit weights; use OutputUnit/InputUnit only as LPY validation", "WorkOrderYield and FacilityYield"),
        (11, "Realtime readiness", "daily Process progress", "eligible-record coverage", "Only realtime daily reports require >80% extraction and analysis coverage; historical snapshots do not", "report metadata"),
    ]
    return pd.DataFrame(rows, columns=["step", "stage", "sourceSystem", "sourceFields", "selectionOrTransformation", "output"])


def analyze_cohort_mix(process: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, float]:
    facility = process.groupby(["cohort", "facility"], as_index=False)["SN"].nunique().rename(columns={"SN": "boardCount"})
    facility["cohortShare"] = facility["boardCount"] / facility.groupby("cohort")["boardCount"].transform("sum")
    pivot = facility.pivot(index="facility", columns="cohort", values="cohortShare").fillna(0)
    for cohort in ("Baseline", "Current"):
        if cohort not in pivot:
            pivot[cohort] = 0.0
    epsilon = 1e-6
    psi = float(np.sum((pivot["Current"] - pivot["Baseline"]) * np.log((pivot["Current"] + epsilon) / (pivot["Baseline"] + epsilon))))
    facility = facility.merge(
        pivot.assign(mixDeltaPp=(pivot["Current"] - pivot["Baseline"]) * 100)[["mixDeltaPp"]].reset_index(),
        on="facility", how="left",
    )
    key_counts = process.groupby(["cohort", "comparisonKey"], as_index=False)["SN"].nunique().rename(columns={"SN": "boardCount"})
    key_pivot = key_counts.pivot(index="comparisonKey", columns="cohort", values="boardCount").fillna(0).reset_index()
    for cohort in ("Baseline", "Current"):
        if cohort not in key_pivot:
            key_pivot[cohort] = 0
    key_pivot["keyStatus"] = np.select(
        [(key_pivot["Baseline"] > 0) & (key_pivot["Current"] > 0), key_pivot["Current"] > 0],
        ["CONTINUING", "NEW"], default="EXITED",
    )
    return facility, key_pivot, psi


def analyze_yield(yield_frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    frame = yield_frame.copy()
    for source, target in (("firstPassYield", "FPY"), ("AdjustedPassYield", "APY"), ("LastPassYield", "LPY")):
        frame[f"{target}Raw"] = frame[source].astype(str)
        frame[target] = as_percent(frame[source])
    frame["InputUnitNumeric"] = as_number(frame["InputUnit"])
    frame["OutputUnitNumeric"] = as_number(frame["OutputUnit"])
    frame["yieldLossBoards"] = (frame["InputUnitNumeric"] - frame["OutputUnitNumeric"]).clip(lower=0)
    frame["lpyValidationRatio"] = frame["OutputUnitNumeric"] / frame["InputUnitNumeric"].where(frame["InputUnitNumeric"] > 0)
    frame["lpyValidationDelta"] = frame["LPY"] - frame["lpyValidationRatio"]
    frame["Facility"] = frame["Facility"].astype(str).str.strip().replace("", "UNKNOWN")
    frame["workOrderCohort"] = frame["cohort"]
    frame["workOrderAnalysisKey"] = frame["cohort"].astype(str) + "|" + frame["WorkOrder"].astype(str)
    frame["validYieldWeightFlag"] = (frame["InputUnitNumeric"] > 0).astype(int)

    def aggregate(group_fields: list[str]) -> pd.DataFrame:
        rows = []
        for key, group in frame.groupby(group_fields, dropna=False):
            keys = key if isinstance(key, tuple) else (key,)
            row = dict(zip(group_fields, keys))
            row.update({
                "records": len(group),
                "effectiveWorkOrders": group.loc[group["validYieldWeightFlag"] == 1, "WorkOrder"].nunique(),
                "inputUnits": group["InputUnitNumeric"].sum(min_count=1),
                "outputUnits": group["OutputUnitNumeric"].sum(min_count=1),
                "weightedFPY": weighted_mean(group["FPY"], group["InputUnitNumeric"]),
                "weightedAPY": weighted_mean(group["APY"], group["InputUnitNumeric"]),
                "weightedLPY": weighted_mean(group["LPY"], group["InputUnitNumeric"]),
                "yieldLossBoards": group["yieldLossBoards"].sum(min_count=1),
                "missingFPYRows": int(group["FPY"].isna().sum()),
                "missingAPYRows": int(group["APY"].isna().sum()),
                "missingLPYRows": int(group["LPY"].isna().sum()),
                "invalidInputRows": int((~(group["InputUnitNumeric"] > 0)).sum()),
            })
            rows.append(row)
        return pd.DataFrame(rows)

    operation = aggregate(["cohort", "Operation"])
    facility = aggregate(["cohort", "Facility"])
    workorder = aggregate(["cohort", "Facility", "WorkOrder", "Operation"])
    workorder["workOrderCohort"] = workorder["cohort"]
    workorder["workOrderAnalysisKey"] = workorder["cohort"].astype(str) + "|" + workorder["WorkOrder"].astype(str)
    workorder["targetYield"] = 0.95
    workorder["belowTargetMetrics"] = (
        (workorder["weightedFPY"] < 0.95).astype(int)
        + (workorder["weightedAPY"] < 0.95).astype(int)
        + (workorder["weightedLPY"] < 0.95).astype(int)
    )

    wide = operation.pivot(index="Operation", columns="cohort", values=["weightedFPY", "weightedAPY", "weightedLPY", "inputUnits", "yieldLossBoards", "effectiveWorkOrders"])
    wide.columns = [f"{metric}_{cohort}" for metric, cohort in wide.columns]
    wide = wide.reset_index()
    required = [
        "weightedFPY_Baseline", "weightedFPY_Current", "weightedAPY_Baseline", "weightedAPY_Current",
        "weightedLPY_Baseline", "weightedLPY_Current", "inputUnits_Baseline", "inputUnits_Current",
        "yieldLossBoards_Baseline", "yieldLossBoards_Current", "effectiveWorkOrders_Baseline", "effectiveWorkOrders_Current",
    ]
    for column in required:
        if column not in wide:
            wide[column] = np.nan
    for metric in ("FPY", "APY", "LPY"):
        wide[f"{metric.lower()}DeltaPp"] = (wide[f"weighted{metric}_Current"] - wide[f"weighted{metric}_Baseline"]) * 100
    wide["analysisStatus"] = np.select(
        [wide["inputUnits_Current"] < 30, wide["fpyDeltaPp"] <= -2, wide["fpyDeltaPp"] >= 2],
        ["LOW_VOLUME", "DETERIORATED", "IMPROVED"], default="STABLE",
    )
    losses = operation.loc[operation["cohort"] == "Current"].sort_values("yieldLossBoards", ascending=False).copy()
    total_loss = losses["yieldLossBoards"].sum()
    losses["lossShare"] = losses["yieldLossBoards"] / total_loss if total_loss else 0.0
    losses["cumulativeLossShare"] = losses["lossShare"].cumsum()
    return wide.sort_values("inputUnits_Current", ascending=False), losses, workorder, facility


def summarize_yield(facility_yield: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for cohort, group in facility_yield.groupby("cohort", dropna=False):
        rows.append({
            "cohort": cohort,
            "inputUnits": group["inputUnits"].sum(min_count=1),
            "outputUnits": group["outputUnits"].sum(min_count=1),
            "weightedFPY": weighted_mean(group["weightedFPY"], group["inputUnits"]),
            "weightedAPY": weighted_mean(group["weightedAPY"], group["inputUnits"]),
            "weightedLPY": weighted_mean(group["weightedLPY"], group["inputUnits"]),
            "yieldLossBoards": group["yieldLossBoards"].sum(min_count=1),
            "effectiveWorkOrders": group["effectiveWorkOrders"].sum(min_count=1),
        })
    result = pd.DataFrame(rows)
    if not result.empty:
        result["physicalOutputRate"] = result["outputUnits"] / result["inputUnits"].replace(0, np.nan)
    return result


def rate_analysis(events: pd.DataFrame, denominators: pd.DataFrame, group_fields: Sequence[str], label: str) -> pd.DataFrame:
    denom = denominators.groupby(["cohort", *group_fields], as_index=False)["SN"].nunique().rename(columns={"SN": "eligibleBoards"})
    event = events.groupby(["cohort", *group_fields], as_index=False)["SN"].nunique().rename(columns={"SN": "eventBoards"})
    merged = denom.merge(event, on=["cohort", *group_fields], how="left")
    merged["eventBoards"] = merged["eventBoards"].fillna(0).astype(int)
    merged["rate"] = merged["eventBoards"] / merged["eligibleBoards"]
    intervals = merged.apply(lambda row: wilson_interval(int(row["eventBoards"]), int(row["eligibleBoards"])), axis=1)
    merged["rateCiLow"] = [value[0] for value in intervals]
    merged["rateCiHigh"] = [value[1] for value in intervals]
    wide = merged.pivot(index=list(group_fields), columns="cohort", values=["eligibleBoards", "eventBoards", "rate", "rateCiLow", "rateCiHigh"])
    wide.columns = [f"{metric}_{cohort}" for metric, cohort in wide.columns]
    wide = wide.reset_index()
    for metric in ("eligibleBoards", "eventBoards", "rate", "rateCiLow", "rateCiHigh"):
        for cohort in ("Baseline", "Current"):
            column = f"{metric}_{cohort}"
            if column not in wide:
                wide[column] = 0.0
    count_columns = [f"{metric}_{cohort}" for metric in ("eligibleBoards", "eventBoards") for cohort in ("Baseline", "Current")]
    wide[count_columns] = wide[count_columns].fillna(0)
    wide["rateDeltaPp"] = (wide["rate_Current"] - wide["rate_Baseline"]) * 100
    wide["riskRatio"] = ((wide["eventBoards_Current"] + 0.5) / (wide["eligibleBoards_Current"] + 1)) / ((wide["eventBoards_Baseline"] + 0.5) / (wide["eligibleBoards_Baseline"] + 1))
    wide["pValue"] = wide.apply(lambda row: two_proportion_pvalue(int(row["eventBoards_Current"]), int(row["eligibleBoards_Current"]), int(row["eventBoards_Baseline"]), int(row["eligibleBoards_Baseline"])), axis=1)
    wide["qValue"] = benjamini_hochberg(wide["pValue"])
    wide["analysisStatus"] = np.select(
        [(wide["qValue"] <= 0.05) & (wide["rateDeltaPp"] > 0), (wide["qValue"] <= 0.05) & (wide["rateDeltaPp"] < 0)],
        ["HIGHER", "LOWER"], default="NO_CLEAR_CHANGE",
    )
    wide["metric"] = label
    return wide.sort_values("rateDeltaPp", ascending=False)


def analyze_error_code_trends(mfg: pd.DataFrame, tests: pd.DataFrame) -> pd.DataFrame:
    source_specs = (
        ("MFG", mfg, "errorCode"),
        ("Test", tests, "testErrorCode"),
    )
    rows: list[dict[str, Any]] = []
    for source, source_frame, error_field in source_specs:
        data = source_frame.copy()
        data["facility"] = data["facility"].astype(str).str.strip().replace("", "UNKNOWN")
        data["normalizedErrorCode"] = data[error_field].astype(str).str.strip()
        eligible = data[["cohort", "facility", "SN"]].drop_duplicates()
        errors = data.loc[~data["normalizedErrorCode"].isin(["", "0", "nan", "None"])].copy()
        dimensions = errors[["facility", "normalizedErrorCode"]].drop_duplicates()
        for dimension in dimensions.itertuples(index=False):
            facility = str(dimension.facility)
            error_code = str(dimension.normalizedErrorCode)
            row: dict[str, Any] = {"source": source, "facility": facility, "errorCode": error_code}
            for cohort in ("Baseline", "Current"):
                denominator = eligible.loc[(eligible["cohort"] == cohort) & (eligible["facility"] == facility), "SN"].nunique()
                cohort_errors = errors.loc[
                    (errors["cohort"] == cohort)
                    & (errors["facility"] == facility)
                    & (errors["normalizedErrorCode"] == error_code)
                ]
                event_boards = cohort_errors["SN"].nunique()
                low, high = wilson_interval(int(event_boards), int(denominator))
                row[f"eligibleBoards_{cohort}"] = int(denominator)
                row[f"eventBoards_{cohort}"] = int(event_boards)
                row[f"errorEvents_{cohort}"] = int(len(cohort_errors))
                row[f"rate_{cohort}"] = safe_divide(event_boards, denominator)
                row[f"rateCiLow_{cohort}"] = low
                row[f"rateCiHigh_{cohort}"] = high
                workorders = sorted(value for value in cohort_errors["WorkOrder"].astype(str).unique() if value)
                row[f"workOrderCount_{cohort}"] = len(workorders)
                row[f"workOrders_{cohort}"] = ",".join(workorders[:12]) + (",…" if len(workorders) > 12 else "")
            row["rateDeltaPp"] = (row["rate_Current"] - row["rate_Baseline"]) * 100
            row["riskRatio"] = ((row["eventBoards_Current"] + 0.5) / (row["eligibleBoards_Current"] + 1)) / ((row["eventBoards_Baseline"] + 0.5) / (row["eligibleBoards_Baseline"] + 1))
            row["pValue"] = two_proportion_pvalue(row["eventBoards_Current"], row["eligibleBoards_Current"], row["eventBoards_Baseline"], row["eligibleBoards_Baseline"])
            rows.append(row)
    result = pd.DataFrame(rows)
    if result.empty:
        return result
    result["qValue"] = result.groupby("source", group_keys=False)["pValue"].apply(benjamini_hochberg)
    result["cohortTransition"] = np.select(
        [
            result["errorCode"].eq("83"),
            (result["eventBoards_Baseline"] > 0) & (result["eventBoards_Current"] == 0),
            (result["eventBoards_Baseline"] == 0) & (result["eventBoards_Current"] > 0),
            (result["qValue"] <= 0.05) & (result["rateDeltaPp"] > 0),
            (result["qValue"] <= 0.05) & (result["rateDeltaPp"] < 0),
        ],
        ["EXCLUDED_C57", "NOT_SEEN_IN_CURRENT", "NEW_IN_CURRENT", "SIGNIFICANTLY_HIGHER", "SIGNIFICANTLY_LOWER"],
        default="PERSISTING_NO_CLEAR_CHANGE",
    )
    result["analysisStatus"] = np.select(
        [result["cohortTransition"].eq("SIGNIFICANTLY_HIGHER"), result["cohortTransition"].eq("SIGNIFICANTLY_LOWER")],
        ["HIGHER", "LOWER"], default="NO_CLEAR_CHANGE",
    )
    result["baselineRankWithinFacility"] = result.groupby(["source", "facility"])["eventBoards_Baseline"].rank(method="dense", ascending=False).astype(int)
    result["currentRankWithinFacility"] = result.groupby(["source", "facility"])["eventBoards_Current"].rank(method="dense", ascending=False).astype(int)
    result["trendPriority"] = result[["eventBoards_Baseline", "eventBoards_Current"]].max(axis=1) + result["rateDeltaPp"].abs()
    return result.sort_values(["source", "trendPriority"], ascending=[True, False])


def analyze_station_errors(mfg: pd.DataFrame, tests: pd.DataFrame) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    sources = [
        (mfg, "MFG focused extract", "Station", "errorCode"),
        (tests, "Test focused extract", "testStation", "testErrorCode"),
    ]
    for frame, source, station_field, error_field in sources:
        if frame.empty:
            continue
        data = frame.copy()
        data["normalizedErrorCode"] = data[error_field].astype(str).str.strip()
        data["errorClass"] = np.select(
            [data["normalizedErrorCode"] == "0", data["normalizedErrorCode"] == "83", data["normalizedErrorCode"].isin(["", "nan", "None"])],
            ["PASS", "EXCLUDED_C57", "UNKNOWN"], default="FAIL",
        )
        for (cohort, facility, station), group in data.groupby(["cohort", "facility", station_field], dropna=False):
            classes = group.groupby("errorClass")["SN"].nunique()
            rows.append({
                "cohort": cohort,
                "facility": facility,
                "station": station,
                "sourceScope": source,
                "recordCount": len(group),
                "distinctBoards": group["SN"].nunique(),
                "passBoards": int(classes.get("PASS", 0)),
                "failBoards": int(classes.get("FAIL", 0)),
                "excludedError83Boards": int(classes.get("EXCLUDED_C57", 0)),
                "unknownErrorBoards": int(classes.get("UNKNOWN", 0)),
                "scopeLimitation": "Statistics describe the focused extraction only, not every production station.",
            })
    return pd.DataFrame(rows).sort_values(["sourceScope", "facility", "station", "cohort"])


def analyze_sensors(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    value_fields = ["GPU_MIN", "gpu_AVG", "GPU_MAX"]
    board = frame.copy()
    board[value_fields] = board[value_fields].apply(pd.to_numeric, errors="coerce")
    board["sensorFamily"] = board["sensorName"].astype(str).str.strip().replace({"gpuavg": "GpuAvg", "GPUAVG": "GpuAvg", "gpuoffsetmax": "GpuOffsetMax", "GPUOFFSETMAX": "GpuOffsetMax"})
    board.loc[board["sensorFamily"].str.casefold() == "gpuavg", "sensorFamily"] = "GpuAvg"
    board.loc[board["sensorFamily"].str.casefold() == "gpuoffsetmax", "sensorFamily"] = "GpuOffsetMax"
    group_fields = ["cohort", "WorkOrder", "SN", "facility", "testStation", "testName", "sensorFamily"]
    board = board.groupby(group_fields, as_index=False)[value_fields].median()
    long = board.melt(id_vars=group_fields, value_vars=value_fields, var_name="sourceMetric", value_name="value").dropna(subset=["value"])
    long["statistic"] = long["sourceMetric"].map({"GPU_MIN": "MIN", "gpu_AVG": "AVG", "GPU_MAX": "MAX"})
    long["metric"] = long["sensorFamily"] + "_" + long["statistic"]
    rows = []
    keys = ["facility", "testStation", "testName", "metric", "sensorFamily", "statistic"]
    for key, group in long.groupby(keys):
        samples = {cohort: group.loc[group["cohort"] == cohort, "value"].to_numpy(dtype=float) for cohort in ("Baseline", "Current")}
        if not len(samples["Baseline"]) or not len(samples["Current"]):
            continue
        baseline_median = float(np.median(samples["Baseline"]))
        current_median = float(np.median(samples["Current"]))
        baseline_mad = median_absolute_deviation(samples["Baseline"])
        scale = 1.4826 * baseline_mad
        robust_z = (current_median - baseline_median) / scale if scale > 0 else float("nan")
        p05, p95 = np.quantile(samples["Baseline"], [0.05, 0.95])
        status = "ABOVE_BASELINE_ENVELOPE" if current_median > p95 else "BELOW_BASELINE_ENVELOPE" if current_median < p05 else "WITHIN_BASELINE_ENVELOPE"
        rows.append({
            **dict(zip(keys, key)),
            "baselineBoards": len(samples["Baseline"]),
            "currentBoards": len(samples["Current"]),
            "baselineMedian": baseline_median,
            "currentMedian": current_median,
            "medianDelta": current_median - baseline_median,
            "baselineP05": float(p05),
            "baselineP95": float(p95),
            "baselineMAD": baseline_mad,
            "baselineRobustZ": robust_z,
            "baselineEnvelopeStatus": status,
            "analysisStatus": "REVIEW" if abs(robust_z) >= 3 or status != "WITHIN_BASELINE_ENVELOPE" else "STABLE",
        })
    shift = pd.DataFrame(rows)
    if not shift.empty:
        shift = shift.sort_values("baselineRobustZ", key=lambda value: value.abs(), ascending=False)
    return shift, long.sort_values(["sensorFamily", "statistic", "facility", "cohort", "WorkOrder", "SN"])


def summarize_sensors(sensor_long: pd.DataFrame) -> pd.DataFrame:
    group_fields = ["sensorFamily", "statistic", "metric", "facility", "cohort", "testStation", "testName"]
    summary = sensor_long.groupby(group_fields, as_index=False).agg(
        boardCount=("SN", "nunique"),
        workOrderCount=("WorkOrder", "nunique"),
        valueCount=("value", "size"),
        mean=("value", "mean"),
        standardDeviation=("value", "std"),
        minimum=("value", "min"),
        p25=("value", lambda values: values.quantile(0.25)),
        median=("value", "median"),
        p75=("value", lambda values: values.quantile(0.75)),
        maximum=("value", "max"),
    )
    comparison_keys = ["sensorFamily", "statistic", "metric", "facility", "testStation", "testName"]
    cohort_counts = summary.groupby(comparison_keys)["cohort"].transform("nunique")
    summary["comparisonStatus"] = np.where(cohort_counts == 2, "BASELINE_CURRENT_PAIRED", "SINGLE_GROUP_ONLY")
    summary["sampleSupport"] = np.select(
        [summary["boardCount"] < 5, summary["boardCount"] < 30],
        ["VERY_LOW_N", "LOW_N"], default="ADEQUATE_FOR_DESCRIPTIVE_VIEW",
    )
    return summary.sort_values(["sensorFamily", "statistic", "facility", "cohort"])


def analyze_test_duration(frame: pd.DataFrame, facilities: Sequence[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    data = frame.copy()
    data["startTimeParsed"] = pd.to_datetime(data["startTime"], errors="coerce")
    data["endTimeParsed"] = pd.to_datetime(data["endTime"], errors="coerce")
    data["testDurationMinutes"] = (data["endTimeParsed"] - data["startTimeParsed"]).dt.total_seconds() / 60.0
    data = data.loc[data["testDurationMinutes"].between(0, 24 * 60, inclusive="both")].copy()
    board = data.groupby(["cohort", "SN", "facility", "testStation", "testName"], as_index=False)["testDurationMinutes"].median()
    observed = board.groupby(["cohort", "facility"], as_index=False).agg(
        boards=("SN", "nunique"),
        medianMinutes=("testDurationMinutes", "median"),
        p05Minutes=("testDurationMinutes", lambda value: value.quantile(0.05)),
        p95Minutes=("testDurationMinutes", lambda value: value.quantile(0.95)),
    )
    grid = pd.MultiIndex.from_product([("Baseline", "Current"), sorted(set(map(str, facilities)))], names=["cohort", "facility"]).to_frame(index=False)
    summary = grid.merge(observed, on=["cohort", "facility"], how="left")
    summary["boards"] = summary["boards"].fillna(0).astype(int)
    summary["dataStatus"] = np.where(summary["boards"] > 0, "AVAILABLE", "NO_VALID_DURATION_DATA")
    return summary, board

def analyze_nvlink(frame: pd.DataFrame, process: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    data = frame.copy()
    data["GPU_MAX"] = pd.to_numeric(data["GPU_MAX"], errors="coerce")
    data = data.loc[data["GPU_MAX"] > 0].copy()
    data["log10Ber"] = np.log10(data["GPU_MAX"])
    board = data.groupby(["cohort", "SN", "facility", "sensor"], as_index=False).agg(GPU_MAX=("GPU_MAX", "max"), log10Ber=("log10Ber", "max"))
    observed = board.groupby(["cohort", "facility", "sensor"], as_index=False).agg(
        boards=("SN", "nunique"),
        medianBer=("GPU_MAX", "median"),
        p95Ber=("GPU_MAX", lambda value: value.quantile(0.95)),
        p99Ber=("GPU_MAX", lambda value: value.quantile(0.99)),
        maxBer=("GPU_MAX", "max"),
    )
    facilities = sorted(process["facility"].dropna().astype(str).unique())
    sensors = sorted(data["sensor"].dropna().astype(str).unique()) or ["raw_ber", "total_raw_ber"]
    grid = pd.MultiIndex.from_product([("Baseline", "Current"), facilities, sensors], names=["cohort", "facility", "sensor"]).to_frame(index=False)
    denominators = process.groupby(["cohort", "facility"], as_index=False)["SN"].nunique().rename(columns={"SN": "eligibleBoards"})
    summary = grid.merge(observed, on=["cohort", "facility", "sensor"], how="left").merge(denominators, on=["cohort", "facility"], how="left")
    summary["boards"] = summary["boards"].fillna(0).astype(int)
    summary["eligibleBoards"] = summary["eligibleBoards"].fillna(0).astype(int)
    summary["coverageRate"] = summary["boards"] / summary["eligibleBoards"].replace(0, np.nan)
    summary["dataStatus"] = np.where(summary["boards"] > 0, "AVAILABLE", "NO_BER_DATA")
    return summary, board

def analyze_material_exposure(material_comparison: pd.DataFrame, current_boards: int) -> pd.DataFrame:
    data = material_comparison.copy()
    for column in ("baselineBoardCount", "currentBoardCount", "boardDelta"):
        data[column] = pd.to_numeric(data[column], errors="coerce").fillna(0)
    invalid_tokens = {"", "n/a", "na", "nan", "none", "null"}
    valid_identifier = ~data["componentPN"].astype(str).str.strip().str.casefold().isin(invalid_tokens) & ~data["lotCode"].astype(str).str.strip().str.casefold().isin(invalid_tokens)
    data = data.loc[(data["currentBoardCount"] > 0) & valid_identifier].copy()
    data["lotStatus"] = np.where(data["baselineBoardCount"] > 0, "CONTINUING", "CURRENT_ONLY")
    data["materialExposureRate"] = data["currentBoardCount"] / current_boards if current_boards else np.nan
    data["label"] = data["componentPN"].astype(str) + " | " + data["lotCode"].astype(str)
    return data.sort_values(["currentBoardCount", "boardDelta"], ascending=False)


def analyze_material_error_association(directory: Path, error_boards: set[str], all_current_boards: set[str], minimum_boards: int, chunk_size: int) -> pd.DataFrame:
    path = cohort_path(directory, "Current", "material.csv")
    exposed: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    fields = ["SN", "facility", "componentPN", "lotCode"]
    invalid_tokens = {"", "n/a", "na", "nan", "none", "null"}
    for chunk in pd.read_csv(path, dtype=str, keep_default_na=False, usecols=fields, chunksize=chunk_size):
        component_valid = ~chunk["componentPN"].astype(str).str.strip().str.casefold().isin(invalid_tokens)
        lot_valid = ~chunk["lotCode"].astype(str).str.strip().str.casefold().isin(invalid_tokens)
        chunk = chunk.loc[component_valid & lot_valid].drop_duplicates(fields)
        for row in chunk.itertuples(index=False):
            exposed[(str(row.facility), str(row.componentPN), str(row.lotCode))].add(str(row.SN))
    facility_boards: dict[str, set[str]] = defaultdict(set)
    process = read_frame(directory, "Current", "workOrderSN.csv", ["SN", "facility"])
    for facility, group in process.groupby("facility"):
        facility_boards[str(facility)] = set(group["SN"].astype(str))
    rows = []
    for (facility, component, lot), boards in exposed.items():
        universe = facility_boards.get(facility, all_current_boards)
        boards &= universe
        if len(boards) < minimum_boards or len(boards) >= len(universe):
            continue
        unexposed = universe - boards
        exposed_errors = len(boards & error_boards)
        unexposed_errors = len(unexposed & error_boards)
        exposed_rate = safe_divide(exposed_errors, len(boards))
        unexposed_rate = safe_divide(unexposed_errors, len(unexposed))
        risk_ratio = ((exposed_errors + 0.5) / (len(boards) + 1)) / ((unexposed_errors + 0.5) / (len(unexposed) + 1))
        p_value = two_proportion_pvalue(exposed_errors, len(boards), unexposed_errors, len(unexposed))
        rows.append({
            "facility": facility,
            "componentPN": component,
            "lotCode": lot,
            "exposedBoards": len(boards),
            "exposedErrorBoards": exposed_errors,
            "unexposedBoards": len(unexposed),
            "unexposedErrorBoards": unexposed_errors,
            "exposedErrorRate": exposed_rate,
            "unexposedErrorRate": unexposed_rate,
            "materialErrorRiskRatio": risk_ratio,
            "log2RiskRatio": math.log2(risk_ratio) if risk_ratio > 0 else float("nan"),
            "pValue": p_value,
        })
    result = pd.DataFrame(rows)
    if result.empty:
        return result
    result["qValue"] = benjamini_hochberg(result["pValue"])
    result["analysisStatus"] = np.select(
        [(result["qValue"] <= 0.05) & (result["materialErrorRiskRatio"] > 1), (result["qValue"] <= 0.05) & (result["materialErrorRiskRatio"] < 1)],
        ["ELEVATED_ASSOCIATION", "LOWER_ASSOCIATION"], default="NO_CLEAR_ASSOCIATION",
    )
    return result.sort_values(["qValue", "materialErrorRiskRatio"], ascending=[True, False])


def build_material_risk_view(exposure: pd.DataFrame, association: pd.DataFrame) -> pd.DataFrame:
    exposure_view = exposure.groupby(["facility", "componentPN", "lotCode"], as_index=False).agg(
        baselineBoardCount=("baselineBoardCount", "sum"),
        currentBoardCount=("currentBoardCount", "sum"),
        boardDelta=("boardDelta", "sum"),
        materialExposureRate=("materialExposureRate", "sum"),
        lotStatus=("lotStatus", lambda values: "CURRENT_ONLY" if "CURRENT_ONLY" in set(values) else "CONTINUING"),
    )
    if association.empty:
        result = exposure_view.copy()
        result["materialErrorRiskRatio"] = np.nan
        result["exposedErrorRate"] = np.nan
        result["unexposedErrorRate"] = np.nan
        result["qValue"] = np.nan
        result["analysisStatus"] = "NO_ASSOCIATION_SUPPORT"
    else:
        result = exposure_view.merge(association, on=["facility", "componentPN", "lotCode"], how="left", suffixes=("", "_association"))
        result["analysisStatus"] = result["analysisStatus"].fillna("NO_ASSOCIATION_SUPPORT")
    result["label"] = result["facility"].astype(str) + " | " + result["componentPN"].astype(str) + " | " + result["lotCode"].astype(str)
    result["riskPriority"] = result["materialErrorRiskRatio"].fillna(1).clip(lower=1) * np.log1p(result["currentBoardCount"])
    return result.sort_values(["riskPriority", "currentBoardCount"], ascending=False)


def plot_facility_flow_coverage(quality: pd.DataFrame, facility_yield: pd.DataFrame, path: Path) -> None:
    metrics = ["materialCoverage", "mfgCoverage", "testCoverage"]
    coverage = quality.copy()
    coverage[metrics] = coverage[metrics].apply(pd.to_numeric, errors="coerce") * 100
    coverage = coverage.groupby(["cohort", "facility"], as_index=False)[metrics].mean()
    facilities = sorted(set(coverage["facility"].astype(str)) | set(facility_yield["Facility"].astype(str)))
    figure, axes = plt.subplots(2, 1, figsize=(max(15, len(facilities) * 2.2), 13), constrained_layout=True)
    positions = np.arange(len(facilities), dtype=float)
    width = 0.12
    metric_colors = {"materialCoverage": COLORS["pink"], "mfgCoverage": COLORS["teal"], "testCoverage": COLORS["lime"]}
    for cohort_index, cohort in enumerate(("Baseline", "Current")):
        cohort_data = coverage.loc[coverage["cohort"] == cohort].set_index("facility").reindex(facilities)
        for metric_index, metric in enumerate(metrics):
            offset = (cohort_index * 3 + metric_index - 2.5) * width
            bars = axes[0].bar(positions + offset, cohort_data[metric], width, color=metric_colors[metric], alpha=0.48 if cohort == "Baseline" else 0.95, hatch="//" if cohort == "Baseline" else None, label=f"{cohort} {metric.replace('Coverage', '')}")
            if cohort == "Current":
                axes[0].bar_label(bars, fmt="%.0f", fontsize=7, padding=1)
    axes[0].set_ylabel("Board coverage (%)")
    axes[0].set_ylim(0, 112)
    axes[0].set_title("04A Data Coverage — color = source, hatch = Baseline")
    axes[0].grid(axis="y")
    axes[0].legend(ncol=3, fontsize=8, loc="lower center")

    yield_pivot = facility_yield.pivot(index="Facility", columns="cohort", values="weightedFPY").reindex(facilities)
    bar_width = 0.36
    for cohort, offset in (("Baseline", -0.18), ("Current", 0.18)):
        values = yield_pivot[cohort] * 100 if cohort in yield_pivot else pd.Series(np.nan, index=facilities)
        bars = axes[1].bar(positions + offset, values, bar_width, color=COLORS[cohort], label=cohort)
        axes[1].bar_label(bars, fmt="%.1f", fontsize=8, padding=2)
    axes[1].axhline(95, color=COLORS["bad"], linestyle="--", linewidth=1.5, label="95% target")
    axes[1].set_ylabel("InputUnit-weighted FPY (%)")
    axes[1].set_ylim(0, 105)
    axes[1].set_title("04B Facility FPY — Baseline vs Current")
    axes[1].grid(axis="y")
    axes[1].legend(ncol=3, fontsize=8, loc="lower right")
    axes[1].set_xticks(positions, facilities)
    save_figure(figure, path)

def plot_cohort_mix(facility_mix: pd.DataFrame, psi: float, path: Path) -> None:
    pivot = facility_mix.pivot(index="facility", columns="cohort", values="cohortShare").fillna(0)
    pivot = pivot.sort_values("Current", ascending=True)
    positions = np.arange(len(pivot))
    figure, axis = plt.subplots(figsize=(11, max(6, len(pivot) * 0.65)), constrained_layout=True)
    axis.barh(positions - 0.18, pivot["Baseline"] * 100, height=0.34, color=COLORS["Baseline"], label="Baseline")
    axis.barh(positions + 0.18, pivot["Current"] * 100, height=0.34, color=COLORS["Current"], label="Current")
    axis.set_yticks(positions, pivot.index)
    axis.set_xlabel("Share of G548 boards within each comparison group (%)")
    axis.set_title("02 G548 Board Distribution by Facility: Baseline vs Current")
    axis.grid(axis="x")
    axis.legend(loc="lower right")
    save_figure(figure, path)


def plot_yield_summary(summary: pd.DataFrame, path: Path) -> None:
    data = summary.set_index("cohort").reindex(["Baseline", "Current"])
    figure, axes = plt.subplots(1, 3, figsize=(18, 6.5), constrained_layout=True)
    metrics = [("weightedFPY", "FPY", COLORS["pink"]), ("weightedAPY", "APY", COLORS["teal"]), ("weightedLPY", "LPY", COLORS["lime"])]
    positions = np.arange(len(metrics))
    for index, (field, label, color) in enumerate(metrics):
        baseline = data.loc["Baseline", field] * 100 if "Baseline" in data.index else np.nan
        current = data.loc["Current", field] * 100 if "Current" in data.index else np.nan
        axes[0].vlines(index, baseline, current, color=color, linewidth=7, alpha=0.5)
        axes[0].scatter(index, baseline, s=130, color=COLORS["Baseline"], edgecolor="white", linewidth=1.2, zorder=4)
        axes[0].scatter(index, current, s=150, color=COLORS["Current"], edgecolor="white", linewidth=1.2, zorder=4)
        axes[0].text(index, max(baseline, current) + 0.6, f"Δ {current-baseline:+.2f} pp", ha="center", fontsize=9, color=COLORS["bad"] if current < baseline else COLORS["good"])
    axes[0].axhline(95, color=COLORS["bad"], linestyle="--", linewidth=1.5)
    axes[0].set_xticks(positions, [item[1] for item in metrics])
    axes[0].set_ylabel("InputUnit-weighted yield (%)")
    axes[0].set_ylim(max(0, np.nanmin(data[[m[0] for m in metrics]].to_numpy(dtype=float)) * 100 - 5), 102)
    axes[0].set_title("Yield level and Baseline→Current shift")
    axes[0].grid(axis="y")

    cohorts = [value for value in ("Baseline", "Current") if value in data.index]
    x = np.arange(len(cohorts))
    width = 0.34
    input_bars = axes[1].bar(x - width / 2, data.loc[cohorts, "inputUnits"], width, color=COLORS["pink"], label="Input")
    output_bars = axes[1].bar(x + width / 2, data.loc[cohorts, "outputUnits"], width, color=COLORS["teal"], label="Output")
    axes[1].bar_label(input_bars, fmt="%.0f", fontsize=8)
    axes[1].bar_label(output_bars, fmt="%.0f", fontsize=8)
    axes[1].set_xticks(x, cohorts)
    axes[1].set_ylabel("Physical units")
    axes[1].set_title("Input / output volume")
    axes[1].legend()
    axes[1].grid(axis="y")

    losses = data.loc[cohorts, "yieldLossBoards"].fillna(0)
    colors = [COLORS[cohort] for cohort in cohorts]
    wedges, _, autotexts = axes[2].pie(losses, labels=cohorts, colors=colors, autopct=lambda value: f"{value:.1f}%", startangle=90, wedgeprops={"width": 0.42, "edgecolor": "white"})
    for item in autotexts:
        item.set_fontsize(9)
    axes[2].text(0, 0, f"{losses.sum():,.0f}\nloss boards", ha="center", va="center", fontweight="bold")
    axes[2].set_title("Yield-loss volume share")
    figure.suptitle("01 Yield Summary — levels, physical flow, and loss", fontsize=18, fontweight="bold")
    save_figure(figure, path)


def plot_yield_dumbbell(yield_analysis: pd.DataFrame, path: Path) -> None:
    data = yield_analysis.dropna(subset=["weightedFPY_Baseline", "weightedFPY_Current"]).copy().head(18)
    data = data.sort_values("weightedFPY_Current")
    figure, axis = plt.subplots(figsize=(12, max(7, len(data) * 0.48)), constrained_layout=True)
    positions = np.arange(len(data))
    axis.hlines(positions, data["weightedFPY_Baseline"] * 100, data["weightedFPY_Current"] * 100, color="#CBD5E1", linewidth=3)
    axis.scatter(data["weightedFPY_Baseline"] * 100, positions, color=COLORS["Baseline"], s=55, label="Baseline")
    axis.scatter(data["weightedFPY_Current"] * 100, positions, color=COLORS["Current"], s=65, label="Current")
    axis.set_yticks(positions, [wrap_label(value, 30) for value in data["Operation"]])
    axis.set_xlabel("Input-weighted FPY (%)")
    axis.set_title("02 Operation-Level FPY: Baseline vs Current")
    axis.grid(axis="x")
    axis.legend(loc="lower right")
    save_figure(figure, path)


def plot_yield_loss(losses: pd.DataFrame, path: Path) -> None:
    data = losses.loc[losses["yieldLossBoards"] > 0].head(15).copy()
    figure, axis = plt.subplots(figsize=(13, 8), constrained_layout=True)
    positions = np.arange(len(data))
    axis.bar(positions, data["yieldLossBoards"], color="#EF4444")
    axis.set_xticks(positions, [wrap_label(value, 18) for value in data["Operation"]], rotation=35, ha="right")
    axis.set_ylabel("Yield-loss boards")
    axis.set_title("03 Current Yield-Loss Pareto by Operation")
    axis.grid(axis="y")
    secondary = axis.twinx()
    secondary.plot(positions, data["cumulativeLossShare"] * 100, color="#10B981", marker="o", linewidth=2)
    secondary.set_ylabel("Cumulative share (%)")
    secondary.set_ylim(0, 105)
    save_figure(figure, path)


def plot_facility_yield(facility_yield: pd.DataFrame, path: Path) -> None:
    facilities = sorted(facility_yield["Facility"].dropna().astype(str).unique())
    figure, axes = plt.subplots(3, 1, figsize=(max(12, len(facilities) * 1.25), 14), constrained_layout=True)
    positions = np.arange(len(facilities))
    width = 0.36
    for axis, metric in zip(axes, ("weightedFPY", "weightedAPY", "weightedLPY")):
        pivot = facility_yield.pivot(index="Facility", columns="cohort", values=metric).reindex(facilities)
        for cohort, offset in (("Baseline", -width / 2), ("Current", width / 2)):
            values = pivot[cohort] * 100 if cohort in pivot else pd.Series(np.nan, index=facilities)
            bars = axis.bar(positions + offset, values, width, label=cohort, color=COLORS[cohort])
            axis.bar_label(bars, fmt="%.1f", fontsize=8, padding=2)
        axis.axhline(95, color=COLORS["bad"], linestyle="--", linewidth=1.5, label="95% target" if metric == "weightedFPY" else None)
        axis.set_ylabel(metric.replace("weighted", "") + " (%)")
        axis.set_ylim(0, 105)
        axis.grid(axis="y")
    axes[-1].set_xticks(positions, facilities, rotation=30, ha="right")
    axes[0].set_title("14 Facility Yield from Raw FPY / APY / LPY (InputUnit weighted)")
    handles, labels = axes[0].get_legend_handles_labels()
    axes[0].legend(handles, labels, loc="lower right")
    save_figure(figure, path)


def plot_workorder_yield(workorder_yield: pd.DataFrame, path: Path) -> None:
    data = workorder_yield.loc[workorder_yield["cohort"] == "Current"].copy()
    data = data.sort_values("inputUnits", ascending=False).head(25).sort_values("weightedFPY")
    data["label"] = data["Facility"].astype(str) + " | " + data["WorkOrder"].astype(str) + " | " + data["Operation"].astype(str)
    positions = np.arange(len(data))
    figure, axis = plt.subplots(figsize=(15, max(8, len(data) * 0.55)), constrained_layout=True)
    height = 0.22
    for index, (metric, color) in enumerate((("weightedFPY", "#2563EB"), ("weightedAPY", "#059669"), ("weightedLPY", "#7C3AED"))):
        axis.barh(positions + (index - 1) * height, data[metric] * 100, height, label=metric.replace("weighted", ""), color=color)
    axis.axvline(95, color=COLORS["bad"], linestyle="--", linewidth=1.5, label="95% target")
    axis.set_yticks(positions, [wrap_label(value, 42) for value in data["label"]])
    axis.set_xlabel("Yield (%)")
    axis.set_xlim(0, 105)
    axis.set_title("15 Current WorkOrder Yield — Highest InputUnit Rows")
    axis.grid(axis="x")
    axis.legend(loc="lower right")
    save_figure(figure, path)


def plot_error_code_trend(data: pd.DataFrame, source: str, path: Path, figure_label: str) -> None:
    frame = data.loc[data["source"] == source].copy()
    if frame.empty:
        figure, axis = plt.subplots(figsize=(12, 6), constrained_layout=True)
        axis.axis("off")
        axis.text(0.5, 0.55, f"{figure_label} {source} ErrorCode Trend", ha="center", fontsize=18, fontweight="bold")
        axis.text(0.5, 0.43, "No non-zero ErrorCode records", ha="center")
        save_figure(figure, path)
        return
    baseline_top = frame.sort_values(["eventBoards_Baseline", "eventBoards_Current"], ascending=False).head(14)
    current_new = frame.loc[frame["cohortTransition"].isin(["NEW_IN_CURRENT", "SIGNIFICANTLY_HIGHER"])].sort_values("eventBoards_Current", ascending=False).head(6)
    frame = pd.concat([baseline_top, current_new]).drop_duplicates(["facility", "errorCode"]).head(20)
    frame = frame.sort_values(["rate_Current", "rate_Baseline"])
    positions = np.arange(len(frame))
    figure, axis = plt.subplots(figsize=(18, max(10, len(frame) * 0.9)), constrained_layout=True)
    axis.hlines(positions, frame["rate_Baseline"] * 100, frame["rate_Current"] * 100, color=COLORS["light"], linewidth=5, alpha=0.9)
    axis.scatter(frame["rate_Baseline"] * 100, positions, s=55 + frame["eventBoards_Baseline"].clip(upper=200), color=COLORS["Baseline"], edgecolor="white", linewidth=0.8, label="Baseline rate")
    status_colors = frame["cohortTransition"].map({"NEW_IN_CURRENT": COLORS["bad"], "SIGNIFICANTLY_HIGHER": COLORS["bad"], "NOT_SEEN_IN_CURRENT": COLORS["good"], "SIGNIFICANTLY_LOWER": COLORS["good"], "EXCLUDED_C57": COLORS["warning"]}).fillna(COLORS["Current"])
    axis.scatter(frame["rate_Current"] * 100, positions, s=65 + frame["eventBoards_Current"].clip(upper=200), color=status_colors, edgecolor="white", linewidth=0.8, label="Current rate")
    labels = [f"{row.facility} | Error {row.errorCode}\nB={int(row.eventBoards_Baseline)} / C={int(row.eventBoards_Current)} boards · Current WO={int(row.workOrderCount_Current)}\n{row.cohortTransition}" for row in frame.itertuples(index=False)]
    axis.set_yticks(positions, labels, fontsize=9)
    axis.set_xlabel("Distinct-board ErrorCode rate (%)")
    axis.set_title(f"{figure_label} {source} ErrorCode by Facility — Baseline prevalence and Current WorkOrder recurrence")
    axis.grid(axis="x")
    axis.legend(loc="lower right")
    save_figure(figure, path)

def plot_sensor_shift(sensor_shift: pd.DataFrame, path: Path) -> None:
    data = sensor_shift.copy().head(20).sort_values("baselineRobustZ")
    data["label"] = data["facility"] + " | " + data["metric"].str.replace("_AVG", "", regex=False)
    colors = np.where(data["analysisStatus"] == "REVIEW", COLORS["bad"], COLORS["good"])
    figure, axis = plt.subplots(figsize=(11, max(6, len(data) * 0.6)), constrained_layout=True)
    axis.barh(np.arange(len(data)), data["baselineRobustZ"], color=colors)
    axis.axvline(-3, color=COLORS["warning"], linestyle="--", linewidth=1)
    axis.axvline(3, color=COLORS["warning"], linestyle="--", linewidth=1)
    axis.axvline(0, color="#0F172A", linewidth=0.8)
    axis.set_yticks(np.arange(len(data)), data["label"])
    axis.set_xlabel("Robust standardized median shift vs Baseline")
    axis.set_title("08 Focused Sensor Shift (Baseline MAD Scale)")
    axis.grid(axis="x")
    save_figure(figure, path)


def plot_sensor_distribution_family(sensor_long: pd.DataFrame, family: str, path: Path, figure_label: str) -> None:
    data = sensor_long.loc[sensor_long["sensorFamily"] == family].copy()
    statistics = [value for value in ("MIN", "AVG", "MAX") if value in set(data["statistic"])]
    facilities = sorted(data["facility"].dropna().astype(str).unique())
    figure_width = max(28, len(facilities) * 5.2)
    figure, axes = plt.subplots(len(statistics), 1, figsize=(figure_width, 7.6 * len(statistics)), constrained_layout=True, squeeze=False)
    base_positions = np.arange(len(facilities), dtype=float) * 1.4
    cohort_offsets = {"Baseline": -0.32, "Current": 0.32}
    for row_index, statistic in enumerate(statistics):
        axis = axes[row_index, 0]
        subset = data.loc[data["statistic"] == statistic]
        medians: dict[tuple[str, str], float] = {}
        for cohort in ("Baseline", "Current"):
            offset = cohort_offsets[cohort]
            values, positions = [], []
            for facility_index, facility in enumerate(facilities):
                sample = subset.loc[(subset["facility"] == facility) & (subset["cohort"] == cohort), "value"].dropna().to_numpy(dtype=float)
                if sample.size:
                    values.append(sample)
                    positions.append(base_positions[facility_index] + offset)
                    medians[(facility, cohort)] = float(np.median(sample))
            if values:
                artists = axis.boxplot(
                    values, positions=positions, widths=0.54, patch_artist=True, manage_ticks=False, showfliers=False,
                    whis=(1, 99),
                    medianprops={"color": "#7C2D12", "linewidth": 2.2},
                    boxprops={"linewidth": 1.4}, whiskerprops={"linewidth": 1.4}, capprops={"linewidth": 1.4},
                )
                for patch in artists["boxes"]:
                    patch.set_facecolor(SENSOR_COLORS[cohort])
                    patch.set_alpha(0.72)
        for facility_index, facility in enumerate(facilities):
            baseline = medians.get((facility, "Baseline"))
            current = medians.get((facility, "Current"))
            if baseline is not None and current is not None:
                connector_color = COLORS["teal"] if current <= baseline else COLORS["pink"]
                baseline_x = base_positions[facility_index] + cohort_offsets["Baseline"]
                current_x = base_positions[facility_index] + cohort_offsets["Current"]
                axis.plot([baseline_x, current_x], [baseline, current], color=connector_color, linewidth=3.2, alpha=0.92, zorder=4)
                axis.scatter([baseline_x], [baseline], marker="o", s=44, color=SENSOR_COLORS["Baseline"], edgecolor="white", linewidth=0.8, zorder=5)
                axis.scatter([current_x], [current], marker="D", s=48, color=SENSOR_COLORS["Current"], edgecolor="white", linewidth=0.8, zorder=5)
        labels = []
        for facility in facilities:
            baseline_n = subset.loc[(subset["facility"] == facility) & (subset["cohort"] == "Baseline"), "SN"].nunique()
            current_n = subset.loc[(subset["facility"] == facility) & (subset["cohort"] == "Current"), "SN"].nunique()
            baseline = medians.get((facility, "Baseline"))
            current = medians.get((facility, "Current"))
            median_delta = f"Δmedian={current - baseline:+.2f}" if baseline is not None and current is not None else "Δmedian=N/A"
            labels.append(f"{facility}\nB={baseline_n}, C={current_n}\n{median_delta}")
        axis.set_xticks(base_positions, labels, fontsize=12)
        axis.tick_params(axis="x", pad=9)
        axis.tick_params(axis="y", labelsize=11)
        axis.margins(x=0.04)
        axis.set_ylabel(f"{family}_{statistic}")
        visible_values = subset["value"].dropna().to_numpy(dtype=float)
        if visible_values.size:
            lower, upper = np.quantile(visible_values, [0.01, 0.99])
            if math.isfinite(lower) and math.isfinite(upper) and upper > lower:
                padding = (upper - lower) * 0.08
                axis.set_ylim(lower - padding, upper + padding)
        axis.set_title(f"{family} · {statistic} (P01–P99 view)", loc="left", fontsize=16, pad=10)
        axis.grid(axis="y")
    handles = [
        plt.Rectangle((0, 0), 1, 1, facecolor=SENSOR_COLORS["Baseline"], alpha=0.72, label="Baseline distribution"),
        plt.Rectangle((0, 0), 1, 1, facecolor=SENSOR_COLORS["Current"], alpha=0.72, label="Current distribution"),
        plt.Line2D([0], [0], color=COLORS["teal"], linewidth=3.2, marker="D", label="Median decreased: Baseline → Current"),
        plt.Line2D([0], [0], color=COLORS["pink"], linewidth=3.2, marker="D", label="Median increased: Baseline → Current"),
    ]
    axes[0, 0].legend(handles=handles, loc="upper right", fontsize=11)
    figure.suptitle(f"{figure_label} {family} by Facility — P01–P99 distributions and Baseline→Current median change", fontsize=22, fontweight="bold")
    save_figure(figure, path)


def plot_test_duration(board: pd.DataFrame, summary: pd.DataFrame, path: Path) -> None:
    facilities = sorted(summary["facility"].unique())
    columns = 3
    rows = max(1, math.ceil(len(facilities) / columns))
    figure, axes = plt.subplots(rows, columns, figsize=(18, 5.4 * rows), constrained_layout=True, squeeze=False)
    for axis, facility in zip(axes.flat, facilities):
        subset = board.loc[board["facility"] == facility]
        values, positions, colors = [], [], []
        for index, cohort in enumerate(("Baseline", "Current")):
            sample = subset.loc[subset["cohort"] == cohort, "testDurationMinutes"].dropna().to_numpy(dtype=float)
            if sample.size:
                values.append(sample)
                positions.append(index)
                colors.append(COLORS[cohort])
                axis.scatter(index, np.median(sample), marker="D", s=55, color=COLORS["pink"], edgecolor="white", zorder=4)
                axis.text(index, np.quantile(sample, .95), f"N={len(sample)}\nP50={np.median(sample):.3f}\nP95={np.quantile(sample,.95):.3f}", ha="center", va="bottom", fontsize=8)
            else:
                axis.text(index, 0.5, "NO DATA", transform=axis.get_xaxis_transform(), ha="center", color=COLORS["warning"], fontweight="bold")
        if values:
            artists = axis.boxplot(values, positions=positions, widths=0.55, showfliers=False, patch_artist=True, manage_ticks=False)
            for patch, color in zip(artists["boxes"], colors):
                patch.set_facecolor(color)
                patch.set_alpha(0.75)
        axis.set_xticks([0, 1], ["Baseline", "Current"])
        axis.set_title(facility)
        axis.set_ylabel("Minutes")
        axis.grid(axis="y")
    for axis in axes.flat[len(facilities):]:
        axis.axis("off")
    figure.suptitle("10 Test Duration by Facility — every facility shown, missing data explicit", fontsize=18, fontweight="bold")
    save_figure(figure, path)

def plot_nvlink_ber(board: pd.DataFrame, summary: pd.DataFrame, path: Path) -> None:
    sensors = sorted(summary["sensor"].unique())
    facilities = sorted(summary["facility"].unique())
    figure, axes = plt.subplots(len(sensors), 1, figsize=(max(16, len(facilities) * 2.4), 7 * len(sensors)), constrained_layout=True, squeeze=False)
    positions = np.arange(len(facilities), dtype=float)
    for axis, sensor in zip(axes[:, 0], sensors):
        data = board.loc[board["sensor"] == sensor]
        medians: dict[tuple[str, str], float] = {}
        for cohort, offset in (("Baseline", -0.22), ("Current", 0.22)):
            values, box_positions = [], []
            for facility_index, facility in enumerate(facilities):
                sample = data.loc[(data["facility"] == facility) & (data["cohort"] == cohort), "log10Ber"].dropna().to_numpy(dtype=float)
                if sample.size:
                    values.append(sample)
                    box_positions.append(positions[facility_index] + offset)
                    medians[(facility, cohort)] = float(np.median(sample))
            if values:
                artists = axis.boxplot(values, positions=box_positions, widths=0.36, showfliers=False, patch_artist=True, manage_ticks=False)
                for patch in artists["boxes"]:
                    patch.set_facecolor(COLORS[cohort])
                    patch.set_alpha(0.72)
        labels = []
        for facility_index, facility in enumerate(facilities):
            baseline = medians.get((facility, "Baseline"))
            current = medians.get((facility, "Current"))
            if baseline is not None and current is not None:
                axis.vlines(facility_index, baseline, current, color=COLORS["pink"] if current > baseline else COLORS["teal"], linewidth=5, alpha=0.8, zorder=4)
            baseline_n = int(summary.loc[(summary["sensor"] == sensor) & (summary["facility"] == facility) & (summary["cohort"] == "Baseline"), "boards"].sum())
            current_n = int(summary.loc[(summary["sensor"] == sensor) & (summary["facility"] == facility) & (summary["cohort"] == "Current"), "boards"].sum())
            labels.append(f"{facility}\nB={baseline_n}, C={current_n}")
            if baseline_n + current_n == 0:
                axis.text(facility_index, 0.5, "NO BER DATA", transform=axis.get_xaxis_transform(), ha="center", va="center", rotation=90, color=COLORS["warning"], fontsize=8)
        axis.set_xticks(positions, labels)
        axis.set_title(sensor, loc="left")
        axis.set_ylabel("log10(board maximum BER)")
        axis.grid(axis="y")
    figure.suptitle("11 NVLink BER — synchronized Baseline/Current facility trend with explicit coverage", fontsize=18, fontweight="bold")
    save_figure(figure, path)

def plot_material_risk(risk_view: pd.DataFrame, path: Path) -> None:
    associated = risk_view.loc[risk_view["materialErrorRiskRatio"].notna()].head(14)
    exposure_only = risk_view.loc[risk_view["materialErrorRiskRatio"].isna()].sort_values("currentBoardCount", ascending=False).head(max(0, 14 - len(associated)))
    data = pd.concat([associated, exposure_only]).drop_duplicates(["facility", "componentPN", "lotCode"]).head(14).sort_values("currentBoardCount")
    positions = np.arange(len(data))
    figure, axes = plt.subplots(1, 2, figsize=(20, max(9, len(data) * 0.72)), gridspec_kw={"width_ratios": [1.25, 1]}, constrained_layout=True)
    axes[0].barh(positions - 0.17, data["baselineBoardCount"], height=0.32, color=COLORS["Baseline"], label="Baseline exposed boards")
    axes[0].barh(positions + 0.17, data["currentBoardCount"], height=0.32, color=COLORS["Current"], label="Current exposed boards")
    axes[0].set_yticks(positions, [wrap_label(value, 42) for value in data["label"]])
    axes[0].set_xlabel("Distinct boards exposed")
    axes[0].set_title("Exposure volume and cohort continuity")
    axes[0].grid(axis="x")
    axes[0].legend()

    risk = data["materialErrorRiskRatio"]
    status_colors = data["analysisStatus"].map({"ELEVATED_ASSOCIATION": COLORS["bad"], "LOWER_ASSOCIATION": COLORS["good"], "NO_CLEAR_ASSOCIATION": COLORS["warning"], "NO_ASSOCIATION_SUPPORT": COLORS["light"]}).fillna(COLORS["neutral"])
    axes[1].barh(positions, risk.fillna(0), color=status_colors)
    axes[1].axvline(1, color=COLORS["pink"], linestyle="--", linewidth=2, label="Peer risk ratio = 1")
    for position, row in zip(positions, data.itertuples(index=False)):
        if pd.notna(row.materialErrorRiskRatio):
            axes[1].text(row.materialErrorRiskRatio, position, f" RR={row.materialErrorRiskRatio:.2f} · exposed error={row.exposedErrorRate:.1%} · q={row.qValue:.3g}", va="center", ha="left", fontsize=8)
        else:
            axes[1].text(0.03, position, "insufficient association support", va="center", fontsize=8, color=COLORS["neutral"])
    axes[1].set_yticks(positions, [str(value) for value in data["facility"]])
    axes[1].set_xlabel("MFG error risk ratio: exposed vs facility peers")
    axes[1].set_title("Screening-level material risk")
    axes[1].grid(axis="x")
    axes[1].legend()
    figure.suptitle("12 Material Lot Exposure + Risk — volume, continuity, error rate, RR and FDR", fontsize=18, fontweight="bold")
    save_figure(figure, path)

def plot_facility_overview(process: pd.DataFrame, quality: pd.DataFrame, errors: pd.DataFrame, path: Path) -> None:
    current_process = process.loc[process["cohort"] == "Current"]
    boards = current_process.groupby("facility")["SN"].nunique().rename("boards")
    error_boards = errors.loc[errors["cohort"] == "Current"].groupby("facility")["SN"].nunique().rename("errorBoards")
    coverage = quality.loc[quality["cohort"] == "Current"].copy()
    for column in ("materialCoverage", "mfgCoverage", "testCoverage"):
        coverage[column] = pd.to_numeric(coverage[column], errors="coerce")
    coverage["coverageScore"] = coverage[["materialCoverage", "mfgCoverage", "testCoverage"]].mean(axis=1)
    coverage = coverage.groupby("facility")["coverageScore"].mean()
    data = pd.concat([boards, error_boards, coverage], axis=1).fillna(0).reset_index()
    data["errorRate"] = data["errorBoards"] / data["boards"].replace(0, np.nan)
    figure, axis = plt.subplots(figsize=(10, 7), constrained_layout=True)
    sizes = 150 + 900 * data["boards"] / max(data["boards"].max(), 1)
    axis.scatter(data["coverageScore"] * 100, data["errorRate"] * 100, s=sizes, color=COLORS["Current"], alpha=0.72, edgecolor="white", linewidth=1.2)
    for row in data.itertuples(index=False):
        axis.annotate(f"{row.facility}\nN={int(row.boards)}", (row.coverageScore * 100, row.errorRate * 100), xytext=(6, 6), textcoords="offset points", fontsize=9)
    axis.set_xlabel("Average fact coverage (%)")
    axis.set_ylabel("Current MFG error-board rate (%)")
    axis.set_title("13 Facility Risk Overview (Bubble Size = Current Boards)")
    axis.grid(True)
    save_figure(figure, path)


def build_findings(
    validation: pd.DataFrame,
    psi: float,
    key_mix: pd.DataFrame,
    yield_analysis: pd.DataFrame,
    mfg_rates: pd.DataFrame,
    test_rates: pd.DataFrame,
    sensor_shift: pd.DataFrame,
    nvlink_summary: pd.DataFrame,
    material_exposure: pd.DataFrame,
    material_association: pd.DataFrame,
) -> pd.DataFrame:
    findings: list[dict[str, Any]] = []

    def add(priority: str, domain: str, title: str, evidence: str, interpretation: str, action: str) -> None:
        findings.append({"priority": priority, "domain": domain, "title": title, "evidence": evidence, "interpretation": interpretation, "recommendedAction": action})

    failed = validation.loc[validation["result"] == "FAIL"]
    add("P0" if not failed.empty else "INFO", "Data validation", "Extraction artifact validation", f"{len(validation) - len(failed)}/{len(validation)} checks passed", "Any failed check invalidates downstream interpretation." if not failed.empty else "Validated artifacts are internally consistent for the declared scope.", "Resolve failed checks before using analytical findings." if not failed.empty else "Retain manifests and validation outputs with the report.")
    continuing_current = key_mix.loc[key_mix["keyStatus"] == "CONTINUING", "Current"].sum()
    all_current = key_mix["Current"].sum()
    matched_share = safe_divide(continuing_current, all_current)
    add("P1" if psi >= 0.25 else "P2", "Comparability", "Current/Baseline product-facility mix differs", f"Facility PSI={psi:.3f}; {matched_share:.1%} of Current boards have a continuing comparison key", "Unadjusted cohort totals may mix operational change with population-mix change.", "Use operation/facility/product matched rows for decisions; treat portfolio totals as descriptive.")
    yield_signal = yield_analysis.dropna(subset=["fpyDeltaPp"]).sort_values("fpyDeltaPp").head(1)
    if not yield_signal.empty:
        row = yield_signal.iloc[0]
        yield_priority = "INFO" if row["inputUnits_Current"] < 30 else "P1" if row["fpyDeltaPp"] <= -2 else "P2"
        interpretation = "Low-volume result; do not operationally escalate without more units." if row["inputUnits_Current"] < 30 else "Negative shifts with meaningful volume are operational review candidates."
        add(yield_priority, "Yield", f"Largest operation FPY shift: {row['Operation']}", f"FPY delta={row['fpyDeltaPp']:.2f} pp; Current input={row['inputUnits_Current']:.0f}", interpretation, "Review the operation's failure modes and WorkOrders before attributing root cause.")
    mfg_signal = mfg_rates.sort_values("rateDeltaPp", ascending=False).head(1)
    if not mfg_signal.empty:
        row = mfg_signal.iloc[0]
        add("P1" if row["analysisStatus"] == "HIGHER" else "P2", "MFG errors", f"Largest normalized MFG error-rate change: {row['facility']} / code {row['ErrorCode']}", f"Delta={row['rateDeltaPp']:.2f} pp; RR={row['riskRatio']:.2f}; q={row['qValue']:.3g}", "Normalized board rates are more comparable than raw event counts.", "Drill into affected WorkOrders, GPU indices, and material exposures.")
    test_signal = test_rates.sort_values("rateDeltaPp", ascending=False).head(1)
    if not test_signal.empty:
        row = test_signal.iloc[0]
        add("P1" if row["analysisStatus"] == "HIGHER" else "P2", "Test", f"Largest Test failure-rate change: {row['facility']}", f"Delta={row['rateDeltaPp']:.2f} pp; RR={row['riskRatio']:.2f}; q={row['qValue']:.3g}", "Test failure changes should be interpreted with tested-board coverage.", "Review the non-zero error-code distribution and execution timing.")
    if not sensor_shift.empty:
        row = sensor_shift.iloc[0]
        add("P1" if row["analysisStatus"] == "REVIEW" else "P2", "Sensor", f"Largest robust sensor shift: {row['facility']} / {row['metric']}", f"Median delta={row['medianDelta']:.3f}; robust z={row['baselineRobustZ']:.2f}; {row['baselineEnvelopeStatus']}", "Robust effect size limits sensitivity to a small number of outliers.", "Confirm against engineering limits and stratify by WorkOrder before escalation.")
    if not nvlink_summary.empty:
        current = nvlink_summary.loc[nvlink_summary["cohort"] == "Current"].sort_values("p95Ber", ascending=False).head(1)
        if not current.empty:
            row = current.iloc[0]
            add("P2", "NVLink", f"Highest Current BER tail: {row['facility']} / {row['sensor']}", f"P95={row['p95Ber']:.3g}; P99={row['p99Ber']:.3g}; boards={int(row['boards'])}", "Tail metrics reveal degradation hidden by medians.", "Compare with specification limits and lane/link-level detail before disposition.")
    current_only = material_exposure.loc[material_exposure["lotStatus"] == "CURRENT_ONLY"]
    if not current_only.empty:
        row = current_only.iloc[0]
        add("P2", "Material", "Largest Current-only material lot exposure", f"{row['componentPN']} / {row['lotCode']}: {int(row['currentBoardCount'])} boards", "A new lot is an exposure signal, not evidence of causality.", "Use board-level association and genealogy review to prioritize lot checks.")
    significant_material = material_association.loc[material_association["analysisStatus"] == "ELEVATED_ASSOCIATION"]
    if not significant_material.empty:
        row = significant_material.iloc[0]
        add("P1", "Material", "Material lot associated with elevated MFG error rate", f"{row['facility']} / {row['componentPN']} / {row['lotCode']}: RR={row['materialErrorRiskRatio']:.2f}, q={row['qValue']:.3g}, exposed N={int(row['exposedBoards'])}", "Association is observational and may be confounded by WorkOrder or facility.", "Validate within matched WorkOrders and inspect upstream supplier/date-code context.")
    return pd.DataFrame(findings)


def plot_executive_summary(path: Path, report_date: str, manifest: Mapping[str, Any], validation: pd.DataFrame, findings: pd.DataFrame, psi: float) -> None:
    figure, axis = plt.subplots(figsize=(16, 9), constrained_layout=True)
    axis.axis("off")
    axis.text(0.02, 0.95, f"G548 Data Science Report — {report_date}", fontsize=24, fontweight="bold", color="#0F172A")
    axis.text(0.02, 0.90, "Validated Current-vs-Baseline analysis with normalized rates, robust statistics, and traceable semantic fields", fontsize=12, color="#475569")
    failed = int((validation["result"] == "FAIL").sum())
    cards = [
        ("Current boards", f"{int(manifest['currentDistinctSN']):,}"),
        ("Baseline boards", f"{int(manifest['baselineDistinctSN']):,}"),
        ("Validation", f"{len(validation) - failed}/{len(validation)} PASS"),
        ("Facility PSI", f"{psi:.3f}"),
    ]
    for index, (label, value) in enumerate(cards):
        left = 0.02 + index * 0.245
        axis.add_patch(plt.Rectangle((left, 0.70), 0.22, 0.14, facecolor="#F8FAFC", edgecolor="#CBD5E1", linewidth=1.2))
        axis.text(left + 0.018, 0.775, value, fontsize=21, fontweight="bold", color="#0F172A")
        axis.text(left + 0.018, 0.725, label, fontsize=10, color="#475569")
    axis.text(0.02, 0.63, "Priority findings", fontsize=15, fontweight="bold")
    for index, row in enumerate(findings.head(5).itertuples(index=False)):
        top = 0.57 - index * 0.105
        priority_color = COLORS["bad"] if row.priority == "P0" else COLORS["warning"] if row.priority == "P1" else COLORS["Current"]
        axis.text(0.025, top, row.priority, fontsize=10, fontweight="bold", color="white", bbox={"boxstyle": "round,pad=0.3", "facecolor": priority_color, "edgecolor": "none"})
        axis.text(0.085, top + 0.004, row.title, fontsize=12, fontweight="bold", color="#0F172A")
        axis.text(0.085, top - 0.034, textwrap.fill(row.evidence, width=115), fontsize=9.5, color="#475569")
        axis.text(0.085, top - 0.064, textwrap.fill(row.recommendedAction, width=115), fontsize=9.5, color="#334155")
    axis.text(0.02, 0.02, "Interpretation guardrail: statistical association is not causal proof. Confirm signals with engineering limits, WorkOrder context, and matched-population drill-downs.", fontsize=9.5, color="#64748B")
    save_figure(figure, path)


def dataframe_html(frame: pd.DataFrame, columns: Sequence[str], rows: int = 12, formats: Mapping[str, str] | None = None) -> str:
    selected = frame.loc[:, [column for column in columns if column in frame]].head(rows).copy()
    for column, formatter in (formats or {}).items():
        if column in selected:
            selected[column] = selected[column].map(lambda value: formatter.format(value) if pd.notna(value) else "")
    return selected.to_html(index=False, escape=True, border=0, classes="data-table")


def write_interactive_assets(
    output: Path,
    quality: pd.DataFrame,
    facility_mix: pd.DataFrame,
    yield_summary: pd.DataFrame,
    yield_analysis: pd.DataFrame,
    yield_losses: pd.DataFrame,
    error_code_trends: pd.DataFrame,
    sensor_shift: pd.DataFrame,
    sensor_long: pd.DataFrame,
    duration_summary: pd.DataFrame,
    nvlink_summary: pd.DataFrame,
    material_risk_view: pd.DataFrame,
    process: pd.DataFrame,
    eligible_errors: pd.DataFrame,
    facility_yield: pd.DataFrame,
    workorder_yield: pd.DataFrame,
) -> None:
    assets = output / "assets"
    assets.mkdir(parents=True, exist_ok=True)
    echarts_source = Path("/home/tesla_product/productMonitor/node_modules/echarts/dist/echarts.min.js")
    if not echarts_source.exists():
        raise FileNotFoundError(f"Local ECharts bundle not found: {echarts_source}")
    (assets / "echarts.min.js").write_bytes(echarts_source.read_bytes())

    def zoom(count: int, axis: str) -> list[dict[str, Any]]:
        if count <= 12:
            return []
        return [{"type": "inside", f"{axis}Index": 0}, {"type": "slider", f"{axis}Index": 0}]

    def bar_option(title: str, categories: list[str], series: list[dict[str, Any]], horizontal: bool = False, target: float | None = None) -> dict[str, Any]:
        configured = []
        for index, item in enumerate(series):
            entry = {"name": item["name"], "type": item.get("type", "bar"), "data": item["data"], "itemStyle": {"color": item.get("color", COLORS["Current"])}}
            if item.get("type") == "line":
                entry.update({"smooth": True, "symbolSize": 8, "lineStyle": {"width": 3}})
            if target is not None and index == 0:
                entry["markLine"] = {"silent": True, "symbol": "none", "lineStyle": {"color": COLORS["bad"], "type": "dashed"}, "data": [{"xAxis" if horizontal else "yAxis": target}]}
            configured.append(entry)
        category_axis = {"type": "category", "data": categories, "axisLabel": {"interval": 0, "overflow": "truncate", "width": 175, "rotate": 30 if not horizontal and len(categories) > 8 else 0}}
        value_axis = {"type": "value", "splitLine": {"lineStyle": {"color": "#FDE68A"}}}
        return {
            "title": {"text": title, "left": "center"}, "tooltip": {"trigger": "axis", "axisPointer": {"type": "shadow"}}, "legend": {"top": 35},
            "grid": {"left": 210 if horizontal else 75, "right": 45, "top": 85, "bottom": 105 if not horizontal else 55, "containLabel": True},
            "xAxis": value_axis if horizontal else category_axis, "yAxis": category_axis if horizontal else value_axis,
            "dataZoom": zoom(len(categories), "y" if horizontal else "x"), "series": configured,
        }

    specs: dict[str, Any] = {}
    summary = yield_summary.set_index("cohort").reindex(["Baseline", "Current"])
    specs["01YieldSummary"] = bar_option("01 Yield Summary", ["FPY", "APY", "LPY"], [
        {"name": "Baseline", "data": [(summary.loc["Baseline", field] * 100) for field in ("weightedFPY", "weightedAPY", "weightedLPY")], "color": COLORS["Baseline"]},
        {"name": "Current", "data": [(summary.loc["Current", field] * 100) for field in ("weightedFPY", "weightedAPY", "weightedLPY")], "color": COLORS["Current"]},
    ], target=95)

    operation = yield_analysis.head(24)
    specs["02YieldOperationDumbbell"] = bar_option("02 Operation FPY", operation["Operation"].astype(str).tolist(), [
        {"name": "Baseline", "data": (operation["weightedFPY_Baseline"] * 100).tolist(), "color": COLORS["Baseline"]},
        {"name": "Current", "data": (operation["weightedFPY_Current"] * 100).tolist(), "color": COLORS["Current"]},
    ], horizontal=True, target=95)

    losses = yield_losses.loc[yield_losses["yieldLossBoards"] > 0].head(20)
    specs["03YieldLossPareto"] = bar_option("03 Current Yield Loss", losses["Operation"].astype(str).tolist(), [
        {"name": "Loss boards", "data": losses["yieldLossBoards"].tolist(), "color": "#EF4444"},
        {"name": "Cumulative %", "data": (losses["cumulativeLossShare"] * 100).tolist(), "color": "#10B981", "type": "line"},
    ])

    facility_fpy = facility_yield.pivot(index="Facility", columns="cohort", values="weightedFPY").sort_index()
    specs["04FacilityFlowCoverage"] = bar_option("04 Facility FPY — Baseline vs Current", facility_fpy.index.astype(str).tolist(), [
        {"name": "Baseline FPY", "data": (facility_fpy.get("Baseline", pd.Series(index=facility_fpy.index, dtype=float)) * 100).tolist(), "color": COLORS["Baseline"]},
        {"name": "Current FPY", "data": (facility_fpy.get("Current", pd.Series(index=facility_fpy.index, dtype=float)) * 100).tolist(), "color": COLORS["Current"]},
    ], target=95)

    for source, number in (("MFG", "05"), ("Test", "06")):
        data = error_code_trends.loc[error_code_trends["source"] == source].head(25).copy()
        data["label"] = data["facility"].astype(str) + " | Error " + data["errorCode"].astype(str) + " | Current WO=" + data["workOrderCount_Current"].astype(str)
        specs[f"{number}{source.title()}ErrorCodeTrend"] = bar_option(f"{number} {source} ErrorCode Trend", data["label"].tolist(), [
            {"name": "Baseline board rate", "data": (data["rate_Baseline"] * 100).tolist(), "color": COLORS["Baseline"]},
            {"name": "Current board rate", "data": (data["rate_Current"] * 100).tolist(), "color": COLORS["Current"]},
        ], horizontal=True)

    mix = facility_mix.pivot(index="facility", columns="cohort", values="cohortShare").fillna(0)
    specs["07CohortMixShift"] = bar_option("07 Board Distribution by Facility", mix.index.astype(str).tolist(), [
        {"name": "Baseline", "data": (mix.get("Baseline", 0) * 100).tolist(), "color": COLORS["Baseline"]},
        {"name": "Current", "data": (mix.get("Current", 0) * 100).tolist(), "color": COLORS["Current"]},
    ], horizontal=True)

    shifts = sensor_shift.head(30).copy()
    shifts["label"] = shifts["facility"].astype(str) + " | " + shifts["metric"].astype(str)
    specs["08SensorRobustShift"] = bar_option("08 Sensor Robust Shift", shifts["label"].tolist(), [
        {"name": "Robust z", "data": shifts["baselineRobustZ"].tolist(), "color": COLORS["teal"]},
    ], horizontal=True)

    for family, key, title in (
        ("GpuAvg", "09AGpuAvgDistribution", "09A GpuAvg Distributions"),
        ("GpuOffsetMax", "09BGpuOffsetMaxDistribution", "09B GpuOffsetMax Distributions"),
    ):
        categories, values = [], []
        family_data = sensor_long.loc[sensor_long["sensorFamily"] == family]
        for group_key, group in family_data.groupby(["statistic", "facility", "cohort"], dropna=False):
            sample = pd.to_numeric(group["value"], errors="coerce").dropna()
            if sample.empty:
                continue
            categories.append(" | ".join(map(str, group_key)) + f" | N={len(sample)}")
            cohort = str(group_key[-1])
            values.append({"value": sample.quantile([.01, .25, .5, .75, .99]).tolist(), "itemStyle": {"color": SENSOR_COLORS[cohort], "borderColor": "#7C2D12", "borderWidth": 2, "opacity": .82}})
        specs[key] = {
            "title": {"text": title + " — P01–P99 view", "left": "center"}, "tooltip": {"trigger": "item"},
            "grid": {"left": 90, "right": 45, "top": 80, "bottom": 180}, "xAxis": {"type": "category", "data": categories, "axisLabel": {"rotate": 35, "interval": 0, "fontSize": 12}},
            "yAxis": {"type": "value", "scale": True}, "dataZoom": zoom(len(categories), "x"), "series": [{"type": "boxplot", "boxWidth": [24, 60], "data": values}],
        }

    duration = duration_summary.copy()
    duration["label"] = duration["facility"] + " | " + duration["cohort"] + " | " + duration["dataStatus"]
    specs["10TestDuration"] = bar_option("10 Test Duration — All Facilities", duration["label"].tolist(), [
        {"name": "P50 minutes", "data": duration["medianMinutes"].tolist(), "color": COLORS["teal"]},
        {"name": "P95 minutes", "data": duration["p95Minutes"].tolist(), "color": COLORS["pink"]},
    ], horizontal=True)

    nv = nvlink_summary.copy()
    nv["label"] = nv["sensor"] + " | " + nv["facility"] + " | " + nv["cohort"] + " | " + nv["dataStatus"]
    nv["log10MedianBer"] = np.log10(pd.to_numeric(nv["medianBer"], errors="coerce"))
    nv["log10P95Ber"] = np.log10(pd.to_numeric(nv["p95Ber"], errors="coerce"))
    specs["11NvlinkBerTrend"] = bar_option("11 NVLink BER — All Facilities", nv["label"].tolist(), [
        {"name": "log10 median BER", "data": nv["log10MedianBer"].tolist(), "color": COLORS["teal"]},
        {"name": "log10 P95 BER", "data": nv["log10P95Ber"].tolist(), "color": COLORS["pink"]},
    ], horizontal=True)

    material = material_risk_view.head(24).copy()
    specs["12MaterialLotRisk"] = bar_option("12 Material Lot Exposure + Risk", material["label"].tolist(), [
        {"name": "Current exposed boards", "data": material["currentBoardCount"].tolist(), "color": COLORS["Current"]},
        {"name": "Risk ratio", "data": material["materialErrorRiskRatio"].tolist(), "color": COLORS["bad"], "type": "line"},
    ], horizontal=True)

    current_process = process.loc[process["cohort"] == "Current"]
    boards = current_process.groupby("facility")["SN"].nunique().rename("boards")
    error_boards = eligible_errors.loc[eligible_errors["cohort"] == "Current"].groupby("facility")["SN"].nunique().rename("errorBoards")
    overview = pd.concat([boards, error_boards], axis=1).fillna(0).reset_index()
    overview["errorRate"] = overview["errorBoards"] / overview["boards"].replace(0, np.nan)
    specs["13FacilityRiskOverview"] = {"title": {"text": "13 Facility Risk Overview", "left": "center"}, "tooltip": {"trigger": "item"}, "xAxis": {"type": "value", "name": "Boards"}, "yAxis": {"type": "value", "name": "MFG error-board rate (%)"}, "series": [{"type": "scatter", "symbolSize": 30, "data": [{"name": str(row.facility), "value": [int(row.boards), row.errorRate * 100]} for row in overview.itertuples(index=False)]}]}

    fy = facility_yield.pivot(index="Facility", columns="cohort", values=["weightedFPY", "weightedAPY", "weightedLPY"])
    fy_series = []
    for cohort in ("Baseline", "Current"):
        for metric in ("weightedFPY", "weightedAPY", "weightedLPY"):
            values_series = fy[(metric, cohort)] if (metric, cohort) in fy else pd.Series(np.nan, index=fy.index)
            fy_series.append({"name": f"{cohort} {metric.replace('weighted', '')}", "data": (values_series * 100).tolist(), "color": COLORS[cohort]})
    specs["14FacilityYield"] = bar_option("14 Facility Yield", fy.index.astype(str).tolist(), fy_series, target=95)

    wo = workorder_yield.loc[workorder_yield["cohort"] == "Current"].sort_values("inputUnits", ascending=False).head(30).sort_values("weightedFPY")
    wo_labels = (wo["Facility"].astype(str) + " | " + wo["WorkOrder"].astype(str) + " | " + wo["Operation"].astype(str)).tolist()
    specs["15WorkOrderYield"] = bar_option("15 Current WorkOrder Yield", wo_labels, [
        {"name": "FPY", "data": (wo["weightedFPY"] * 100).tolist(), "color": COLORS["pink"]},
        {"name": "APY", "data": (wo["weightedAPY"] * 100).tolist(), "color": COLORS["teal"]},
        {"name": "LPY", "data": (wo["weightedLPY"] * 100).tolist(), "color": COLORS["lime"]},
    ], horizontal=True, target=95)

    def clean_json(value: Any) -> Any:
        if isinstance(value, dict):
            return {key: clean_json(item) for key, item in value.items()}
        if isinstance(value, list):
            return [clean_json(item) for item in value]
        if isinstance(value, (float, np.floating)) and not math.isfinite(float(value)):
            return None
        if isinstance(value, np.integer):
            return int(value)
        return value

    payload = json.dumps(clean_json(specs), ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    javascript = f"""const interactiveChartSpecs={payload};
const reportCharts=[];
for (const [id, option] of Object.entries(interactiveChartSpecs)) {{
  const element=document.getElementById('interactive-'+id);
  if (!element) continue;
  const chart=echarts.init(element, null, {{renderer:'canvas'}});
  chart.setOption(option);
  reportCharts.push(chart);
}}
window.addEventListener('resize',()=>reportCharts.forEach(chart=>chart.resize()));
"""
    (assets / "interactive-charts.js").write_text(javascript, encoding="utf-8")


def write_html_report(path: Path, report_date: str, generated_at: str, manifest: Mapping[str, Any], validation: pd.DataFrame, field_catalog: pd.DataFrame, findings: pd.DataFrame, tables: Mapping[str, pd.DataFrame]) -> None:
    wide_chart_names = {"05MfgErrorCodeTrend.png", "06TestErrorCodeTrend.png", "09AGpuAvgDistribution.png", "09BGpuOffsetMaxDistribution.png"}

    def chart_card(filename: str, title: str) -> str:
        wide_class = " wide" if filename in wide_chart_names else ""
        escaped_title = html.escape(title)
        if filename.startswith("00"):
            return f'<section class="chart-card{wide_class}"><h3>{escaped_title}</h3><a href="charts/{filename}"><img src="charts/{filename}" alt="{escaped_title}"></a></section>'
        chart_id = filename.removesuffix(".png")
        return f'<section class="chart-card{wide_class}"><h3>{escaped_title}</h3><div class="interactive-chart" id="interactive-{chart_id}"></div><a class="png-link" href="charts/{filename}">Open static PNG</a></section>'

    chart_cards = "\n".join(
        chart_card(filename, title) for filename, title in CHART_TITLES.items()
    )
    failed = int((validation["result"] == "FAIL").sum())
    finding_cards = "\n".join(
        f'<article class="finding {html.escape(str(row.priority).lower())}"><span>{html.escape(str(row.priority))}</span><h3>{html.escape(str(row.title))}</h3><p><strong>Evidence:</strong> {html.escape(str(row.evidence))}</p><p>{html.escape(str(row.interpretation))}</p><p><strong>Next:</strong> {html.escape(str(row.recommendedAction))}</p></article>'
        for row in findings.itertuples(index=False)
    )
    validation_table = dataframe_html(validation, ["stage", "cohort", "table", "check", "result", "evidence"], rows=200)
    yield_table = dataframe_html(tables["yield"], ["Operation", "weightedFPY_Baseline", "weightedFPY_Current", "fpyDeltaPp", "inputUnits_Current", "analysisStatus"], formats={"weightedFPY_Baseline": "{:.2%}", "weightedFPY_Current": "{:.2%}", "fpyDeltaPp": "{:.2f}", "inputUnits_Current": "{:.0f}"})
    mfg_table = dataframe_html(tables["mfg"], ["facility", "ErrorCode", "rate_Baseline", "rate_Current", "rateDeltaPp", "riskRatio", "qValue", "analysisStatus"], formats={"rate_Baseline": "{:.2%}", "rate_Current": "{:.2%}", "rateDeltaPp": "{:.2f}", "riskRatio": "{:.2f}", "qValue": "{:.3g}"})
    sensor_table = dataframe_html(tables["sensor"], ["facility", "metric", "baselineBoards", "currentBoards", "baselineMedian", "currentMedian", "medianDelta", "baselineRobustZ", "analysisStatus"], formats={"baselineMedian": "{:.3f}", "currentMedian": "{:.3f}", "medianDelta": "{:.3f}", "baselineRobustZ": "{:.2f}"})
    material_table = dataframe_html(tables["materialAssociation"], ["facility", "componentPN", "lotCode", "exposedBoards", "exposedErrorRate", "unexposedErrorRate", "materialErrorRiskRatio", "qValue", "analysisStatus"], formats={"exposedErrorRate": "{:.2%}", "unexposedErrorRate": "{:.2%}", "materialErrorRiskRatio": "{:.2f}", "qValue": "{:.3g}"}) if not tables["materialAssociation"].empty else "<p>No eligible material association rows.</p>"
    document = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>G548 Data Science Report — {html.escape(report_date)}</title>
<style>
body{{font-family:Arial,Helvetica,sans-serif;margin:0;background:#F8FAFC;color:#0F172A;line-height:1.45}}main{{max-width:1500px;margin:auto;padding:32px}}header{{background:linear-gradient(135deg,#0F172A,#1E3A8A);color:white;padding:34px;border-radius:16px}}header h1{{margin:0 0 8px;font-size:30px}}.meta{{color:#CBD5E1}}.summary-grid,.chart-grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(480px,1fr));gap:20px;margin-top:22px}}.metric{{background:white;padding:18px;border:1px solid #E2E8F0;border-radius:12px}}.metric strong{{display:block;font-size:25px}}.finding{{background:white;border-left:5px solid #2563EB;padding:16px 18px;margin:14px 0;border-radius:8px;box-shadow:0 2px 8px #0F172A12}}.finding.p0{{border-color:#DC2626}}.finding.p1{{border-color:#D97706}}.finding span{{font-weight:bold;color:#475569}}.finding h3{{margin:4px 0}}.chart-card{{background:white;border:1px solid #E2E8F0;border-radius:12px;padding:16px;overflow:hidden}}.chart-card img{{display:block;width:100%;height:auto;object-fit:contain}}.interactive-chart{{width:100%;height:540px}}.png-link{{display:inline-block;margin-top:8px;color:#2563EB}}h2{{margin-top:38px;border-bottom:2px solid #E2E8F0;padding-bottom:8px}}.table-wrap{{overflow:auto;background:white;border:1px solid #E2E8F0;border-radius:10px;padding:10px;margin:12px 0 24px}}.data-table{{border-collapse:collapse;width:100%;font-size:12px}}.data-table th,.data-table td{{padding:8px;border-bottom:1px solid #E2E8F0;text-align:left;vertical-align:top}}.data-table th{{position:sticky;top:0;background:#E2E8F0}}code{{background:#E2E8F0;padding:2px 5px;border-radius:4px}}.guardrail{{background:#FFF7ED;border:1px solid #FED7AA;padding:16px;border-radius:10px}}@media(max-width:700px){{main{{padding:12px}}.summary-grid,.chart-grid{{grid-template-columns:1fr}}}}
.chart-card.wide{{grid-column:1/-1}}.chart-card.wide .interactive-chart{{height:760px}}
</style></head><body><main>
<header><h1>G548 Data Science Report</h1><div>Business-date snapshot: {html.escape(report_date)}</div><div class="meta">Generated {html.escape(generated_at)} · Current vs latest-20K pre-date Baseline · Revision {manifest.get('revision')}</div></header>
<section class="summary-grid"><div class="metric"><span>Current boards</span><strong>{int(manifest['currentDistinctSN']):,}</strong></div><div class="metric"><span>Baseline boards</span><strong>{int(manifest['baselineDistinctSN']):,}</strong></div><div class="metric"><span>Validation</span><strong>{len(validation)-failed}/{len(validation)} PASS</strong></div><div class="metric"><span>Semantic fields</span><strong>{int((field_catalog['fieldClass']=='analysis_semantic').sum())}</strong></div></section>
<h2>Executive Findings</h2>{finding_cards}
<div class="guardrail"><strong>Scope and readiness:</strong> {html.escape(HISTORICAL_GATE_NOTE)} ErrorCode 83 / PCB 180-1G548-DFAD-C57 is retained for audit but excluded from statistical results. Station and sensor results reflect the focused extraction currently available, not every production station.</div>
<div class="guardrail"><strong>Interpretation guardrail:</strong> Statistical association is not causal proof. Baseline and Current have different facility/product mixes, so matched operation/facility/product analysis should drive decisions. Engineering specification limits remain the final authority for sensor and BER disposition.</div>
<h2>Visual Analysis</h2><div class="chart-grid">{chart_cards}</div>
<h2>Decision Tables</h2><h3>Yield shifts</h3><div class="table-wrap">{yield_table}</div><h3>MFG error rates</h3><div class="table-wrap">{mfg_table}</div><h3>Sensor shifts</h3><div class="table-wrap">{sensor_table}</div><h3>Material/error associations</h3><div class="table-wrap">{material_table}</div>
<h2>Validation Evidence</h2><p>The field catalog separates extracted business fields, technical lineage fields, and new analytical semantic fields. Full details are also available in <code>G548DataScienceReport.xlsx</code> and CSV outputs.</p><div class="table-wrap">{validation_table}</div>
</main><script src="assets/echarts.min.js"></script><script src="assets/interactive-charts.js"></script></body></html>"""
    temporary = path.with_suffix(".html.part")
    temporary.write_text(document, encoding="utf-8")
    os.replace(temporary, path)


def write_workbook(path: Path, tables: Mapping[str, pd.DataFrame]) -> None:
    temporary = path.with_suffix(".xlsx.part")
    with pd.ExcelWriter(temporary, engine="openpyxl") as writer:
        for name, frame in tables.items():
            frame.head(1_048_575).to_excel(writer, sheet_name=name[:31], index=False)
    os.replace(temporary, path)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def run(args: argparse.Namespace) -> int:
    configure_plots()
    directory = args.input_directory.resolve()
    output = (args.output_directory or directory / "dataScienceReport").resolve()
    charts = output / "charts"
    tables_directory = output / "tables"
    charts.mkdir(parents=True, exist_ok=True)
    tables_directory.mkdir(parents=True, exist_ok=True)
    manifest = load_json(directory / "extractionManifest.json")
    if manifest.get("status") != "complete":
        raise RuntimeError("Extraction manifest is not complete")
    if set(manifest.get("targetProductPrefixes", [])) != {"G548"}:
        raise RuntimeError(f"Expected G548-only extraction, found {manifest.get('targetProductPrefixes')}")

    LOGGER.info("Building field catalog and extraction lineage")
    field_catalog = build_field_catalog()
    data_lineage = build_data_lineage()
    LOGGER.info("Validating artifacts")
    validation = validate_artifacts(directory, manifest, args.full_integrity)
    if (validation["result"] == "FAIL").any() and not args.allow_validation_failures:
        write_frame_atomic(validation, tables_directory / "validationResults.csv")
        raise RuntimeError("Validation failed; see validationResults.csv")

    LOGGER.info("Loading analytical facts")
    process = pd.concat([read_frame(directory, cohort, "workOrderSN.csv") for cohort in ("Current", "Baseline")], ignore_index=True)
    yields = pd.concat([read_frame(directory, cohort, "Yield.csv") for cohort in ("Current", "Baseline")], ignore_index=True)
    errors = pd.concat([read_frame(directory, cohort, "ErrorCode.csv") for cohort in ("Current", "Baseline")], ignore_index=True)
    errors["analysisExcludedFlag"] = (errors["ErrorCode"].astype(str) == "83").astype(int)
    errors["analysisExcludedReason"] = np.where(errors["analysisExcludedFlag"] == 1, ERROR_83_EXCLUSION_REASON, "")
    eligible_errors = errors.loc[errors["analysisExcludedFlag"] == 0].copy()
    mfg = pd.concat([read_frame(directory, cohort, "gpuMfgInfo.csv") for cohort in ("Current", "Baseline")], ignore_index=True)
    tests = pd.concat([read_frame(directory, cohort, "testInfo.csv") for cohort in ("Current", "Baseline")], ignore_index=True)
    sensors = pd.concat([read_frame(directory, cohort, "testSensorData.csv") for cohort in ("Current", "Baseline")], ignore_index=True)
    nvlink = pd.concat([read_frame(directory, cohort, "gpuMfgParametric.csv") for cohort in ("Current", "Baseline")], ignore_index=True)
    quality = pd.read_csv(directory / "dataQualitySummary.csv", dtype=str, keep_default_na=False)
    material_comparison = pd.read_csv(directory / "materialComparison.csv", dtype=str, keep_default_na=False)

    LOGGER.info("Computing cohort and yield analyses")
    facility_mix, key_mix, psi = analyze_cohort_mix(process)
    yield_analysis, yield_losses, workorder_yield, facility_yield = analyze_yield(yields)
    yield_summary = summarize_yield(facility_yield)

    LOGGER.info("Computing MFG and Test ErrorCode Baseline-to-Current trends")
    error_code_trends = analyze_error_code_trends(mfg, tests)
    mfg_rates = error_code_trends.loc[error_code_trends["source"] == "MFG"].rename(columns={"errorCode": "ErrorCode"}).copy()
    test_rates = error_code_trends.loc[error_code_trends["source"] == "Test"].rename(columns={"errorCode": "ErrorCode"}).copy()
    station_analysis = analyze_station_errors(mfg, tests)

    LOGGER.info("Computing Sensor, timing, NVLink, and Material analyses")
    all_facilities = sorted(process["facility"].dropna().astype(str).unique())
    sensor_shift, sensor_long = analyze_sensors(sensors)
    sensor_facility_summary = summarize_sensors(sensor_long)
    duration_summary, duration_board = analyze_test_duration(tests, all_facilities)
    nvlink_summary, nvlink_board = analyze_nvlink(nvlink, process)
    current_boards = set(process.loc[process["cohort"] == "Current", "SN"].astype(str))
    material_exposure = analyze_material_exposure(material_comparison, len(current_boards))
    current_error_boards = set(eligible_errors.loc[eligible_errors["cohort"] == "Current", "SN"].astype(str))
    material_association = analyze_material_error_association(directory, current_error_boards, current_boards, args.minimum_material_boards, args.chunk_size)
    material_risk_view = build_material_risk_view(material_exposure, material_association)

    findings = build_findings(validation, psi, key_mix, yield_analysis, mfg_rates, test_rates, sensor_shift, nvlink_summary, material_exposure, material_association)

    LOGGER.info("Rendering charts")
    for stale_chart in charts.glob("*.png"):
        if stale_chart.name not in CHART_TITLES:
            stale_chart.unlink()
    plot_yield_summary(yield_summary, charts / "01YieldSummary.png")
    plot_yield_dumbbell(yield_analysis, charts / "02YieldOperationDumbbell.png")
    plot_yield_loss(yield_losses, charts / "03YieldLossPareto.png")
    plot_facility_flow_coverage(quality, facility_yield, charts / "04FacilityFlowCoverage.png")
    plot_error_code_trend(error_code_trends, "MFG", charts / "05MfgErrorCodeTrend.png", "05")
    plot_error_code_trend(error_code_trends, "Test", charts / "06TestErrorCodeTrend.png", "06")
    plot_cohort_mix(facility_mix, psi, charts / "07CohortMixShift.png")
    plot_sensor_shift(sensor_shift, charts / "08SensorRobustShift.png")
    plot_sensor_distribution_family(sensor_long, "GpuAvg", charts / "09AGpuAvgDistribution.png", "09A")
    plot_sensor_distribution_family(sensor_long, "GpuOffsetMax", charts / "09BGpuOffsetMaxDistribution.png", "09B")
    plot_test_duration(duration_board, duration_summary, charts / "10TestDuration.png")
    plot_nvlink_ber(nvlink_board, nvlink_summary, charts / "11NvlinkBerTrend.png")
    plot_material_risk(material_risk_view, charts / "12MaterialLotRisk.png")
    plot_facility_overview(process, quality, eligible_errors, charts / "13FacilityRiskOverview.png")
    plot_facility_yield(facility_yield, charts / "14FacilityYield.png")
    plot_workorder_yield(workorder_yield, charts / "15WorkOrderYield.png")
    plot_executive_summary(charts / "00ExecutiveSummary.png", str(manifest["reportDate"]), manifest, validation, findings, psi)

    output_tables = {
        "FieldCatalog": field_catalog,
        "DataLineage": data_lineage,
        "Validation": validation,
        "Findings": findings,
        "FacilityMix": facility_mix,
        "ComparisonKeyMix": key_mix,
        "YieldSummary": yield_summary,
        "YieldAnalysis": yield_analysis,
        "YieldLossPareto": yield_losses,
        "WorkOrderYield": workorder_yield,
        "FacilityYield": facility_yield,
        "MfgErrorRate": mfg_rates,
        "TestErrorRate": test_rates,
        "ErrorCodeTrend": error_code_trends,
        "ErrorExclusions": errors.loc[errors["analysisExcludedFlag"] == 1],
        "StationAnalysis": station_analysis,
        "TestFailureRate": test_rates,
        "SensorShift": sensor_shift,
        "SensorBoardValues": sensor_long,
        "SensorFacilitySummary": sensor_facility_summary,
        "TestDuration": duration_summary,
        "NvlinkBer": nvlink_summary,
        "MaterialExposure": material_exposure,
        "MaterialAssociation": material_association,
        "MaterialRiskView": material_risk_view,
    }
    for name, frame in output_tables.items():
        write_frame_atomic(frame, tables_directory / f"{name}.csv")
    workbook = output / "G548DataScienceReport.xlsx"
    write_workbook(workbook, output_tables)
    generated_at = now_iso()
    write_interactive_assets(
        output, quality, facility_mix, yield_summary, yield_analysis, yield_losses, error_code_trends, sensor_shift, sensor_long,
        duration_summary, nvlink_summary, material_risk_view, process, eligible_errors, facility_yield, workorder_yield,
    )
    write_html_report(
        output / "index.html", str(manifest["reportDate"]), generated_at, manifest, validation, field_catalog, findings,
        {"yield": yield_analysis, "mfg": mfg_rates, "sensor": sensor_shift, "materialAssociation": material_association},
    )
    readme = f"""# G548 Data Science Report — {manifest['reportDate']}

Open `index.html` for the visual report and `G548DataScienceReport.xlsx` for complete decision tables.

## Analytical approach

- Validates file integrity, declared schemas, G548 scope, stable joins, focused business filters, and derived-table parent relationships.
- Separates extracted business fields, technical lineage fields, and analysis semantic fields in `tables/FieldCatalog.csv`.
- Uses raw FPY/APY/LPY fields with InputUnit-weighted aggregation; OutputUnit/InputUnit is validation only. Every WorkOrder row retains its Current/Baseline cohort label and a stable cohort|WorkOrder key.
- Excludes ErrorCode 83 / PCB 180-1G548-DFAD-C57 from statistical rates, Pareto, material association, and alerts while retaining all excluded rows for audit.
- {HISTORICAL_GATE_NOTE}
- Places the overall InputUnit-weighted FPY/APY/LPY summary at chart 01 and pairs facility coverage with a Baseline-to-Current facility FPY comparison.
- Tracks every non-zero MFG and Test ErrorCode by facility from Baseline to Current, including Current WorkOrder recurrence and explicit transition status.
- Separates GpuAvg and GpuOffsetMax into dedicated tall distribution views with median trend connectors; duration and BER views retain every facility and label missing data explicitly.
- Uses distinct-board error rates with Wilson confidence intervals, FDR adjustment, robust sensor boxplots/shifts, BER tail statistics, and board-level material association analysis; placeholder material identifiers such as N/A are excluded from lot-risk ranking.
- Treats Current-vs-Baseline differences as observational. Cohort-mix shift is measured explicitly and causal conclusions require engineering and WorkOrder-level confirmation.

Generated: {generated_at}
"""
    (output / "README.md").write_text(readme, encoding="utf-8")

    outputs = [path for path in output.rglob("*") if path.is_file() and path.name != "analysisManifest.json"]
    analysis_manifest = {
        "schemaVersion": "1.0",
        "status": "complete",
        "reportDate": manifest["reportDate"],
        "generatedAt": generated_at,
        "sourceExtractionRevision": manifest.get("revision"),
        "sourceExtractionManifestSha256": sha256_file(directory / "extractionManifest.json"),
        "validation": {"checks": len(validation), "passed": int((validation["result"] == "PASS").sum()), "failed": int((validation["result"] == "FAIL").sum()), "fullIntegrity": bool(args.full_integrity)},
        "analysis": {"facilityPopulationStabilityIndex": psi, "chartCount": len(CHART_TITLES), "semanticFieldCount": int((field_catalog["fieldClass"] == "analysis_semantic").sum()), "minimumMaterialBoards": args.minimum_material_boards, "historical80PercentGateApplied": False, "error83ExcludedFromStatistics": True},
        "files": {str(path.relative_to(output)): {"bytes": path.stat().st_size, "sha256": sha256_file(path)} for path in sorted(outputs)},
    }
    write_json_atomic(output / "analysisManifest.json", analysis_manifest)
    LOGGER.info("Report complete: %s", output)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input_directory", type=Path)
    parser.add_argument("--output-directory", type=Path)
    parser.add_argument("--chunk-size", type=int, default=200_000)
    parser.add_argument("--minimum-material-boards", type=int, default=20)
    parser.add_argument("--full-integrity", action="store_true", help="Stream every artifact to verify row counts and SHA-256 hashes")
    parser.add_argument("--allow-validation-failures", action="store_true")
    parser.add_argument("--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=getattr(logging, args.log_level), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        return run(args)
    except Exception:
        LOGGER.exception("G548 data-science report generation failed")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
