#!/home/tesla_product/.pyenv/versions/3.10.14/envs/tesla_env_3.10/bin/python
"""Generate PNG ParametricHealthy reports from extracted CSV files."""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import re
import sqlite3
import sys
import tempfile
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.ticker import PercentFormatter


LOGGER = logging.getLogger("generateTwoWeekReport")
defaultChunkSize = 100_000
defaultTopN = 15
defaultMinLotSample = 20
sensorColumns = ("GPU_MIN", "gpu_AVG", "GPU_MAX")
commonTestSensorColumns = (
    "WorkOrder",
    "SN",
    "facility",
    "nvpn",
    "processStartTime",
)
requiredFiles = (
    "Yield.csv",
    "workOrderSN.csv",
    "material.csv",
    "gpuMfgInfo.csv",
    "testInfo.csv",
    "testSensorData.csv",
    "GpuMfgNvlink.csv",
)
COLORS = {
    "blue": "#3B82F6",
    "cyan": "#06B6D4",
    "green": "#10B981",
    "amber": "#F59E0B",
    "red": "#EF4444",
    "purple": "#8B5CF6",
    "slate": "#475569",
    "light": "#E2E8F0",
}


@dataclass(frozen=True)
class PeriodWindow:
    label: str
    startDate: date
    endDate: date


periodWindows: tuple[PeriodWindow, ...] = ()


@dataclass
class ScanMetrics:
    sourceRows: dict[str, int] = field(default_factory=dict)
    targetRows: dict[str, int] = field(default_factory=dict)
    sourceSns: dict[str, set[str]] = field(default_factory=dict)
    targetSns: dict[str, set[str]] = field(default_factory=dict)
    missing: dict[str, dict[str, int]] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)



class PrioritySampler:
    def __init__(self, capacity: int, seed: int = 20261009) -> None:
        self.capacity = capacity
        self.generator = np.random.default_rng(seed)
        self.values: dict[Any, np.ndarray] = {}
        self.priorities: dict[Any, np.ndarray] = {}

    def add(self, key: Any, values: Iterable[Any]) -> None:
        array = pd.to_numeric(pd.Series(values), errors="coerce").dropna().to_numpy(dtype=float)
        array = array[np.isfinite(array)]
        if array.size == 0:
            return
        priorities = self.generator.random(array.size)
        if key in self.values:
            array = np.concatenate((self.values[key], array))
            priorities = np.concatenate((self.priorities[key], priorities))
        if array.size > self.capacity:
            selected = np.argpartition(priorities, -self.capacity)[-self.capacity :]
            array = array[selected]
            priorities = priorities[selected]
        self.values[key] = array
        self.priorities[key] = priorities

    def get(self, key: Any) -> np.ndarray:
        return self.values.get(key, np.array([], dtype=float))

    def keys(self) -> Iterable[Any]:
        return self.values.keys()


def buildArgumentParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Generate PNG report outputs."
    )
    parser.add_argument("--input", required=True, type=Path, help="Directory containing the seven CSV files.")
    parser.add_argument("--output", type=Path, help="Output directory; default: INPUT/report.")
    parser.add_argument("--weeks", nargs="*", help="Target ISO weeks such as y26w39 y26w40.")
    parser.add_argument(
        "--baseline-start",
        dest="baselineStart",
        type=date.fromisoformat,
        help="Inclusive baseline start date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--baseline-end",
        dest="baselineEnd",
        type=date.fromisoformat,
        help="Inclusive baseline end date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--comparison-start",
        dest="comparisonStart",
        type=date.fromisoformat,
        help="Inclusive comparison start date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--comparison-end",
        dest="comparisonEnd",
        type=date.fromisoformat,
        help="Inclusive comparison end date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--period-start",
        dest="periodStart",
        type=date.fromisoformat,
        help="Inclusive single-period start date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--period-end",
        dest="periodEnd",
        type=date.fromisoformat,
        help="Inclusive single-period end date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--week-mode",
        dest="weekMode",
        choices=("directory", "strict"),
        default="directory",
        help="directory keeps full-source quality context; strict limits all analysis to target weeks.",
    )
    parser.add_argument("--chunk-size", dest="chunkSize", type=int, default=defaultChunkSize)
    parser.add_argument("--top-n", dest="topN", type=int, default=defaultTopN)
    parser.add_argument("--min-lot-sample", dest="minLotSample", type=int, default=defaultMinLotSample)
    parser.add_argument("--verbose", action="store_true")
    return parser


def csvPath(inputDir: Path, name: str) -> Path:
    path = inputDir / name
    if not path.is_file():
        raise FileNotFoundError(f"Required input is missing: {path}")
    return path


def readCsv(path: Path, **kwargs: Any) -> pd.DataFrame:
    options = {
        "dtype": str,
        "keep_default_na": False,
        "low_memory": False,
    }
    options.update(kwargs)
    return pd.read_csv(path, **options)


def iterCsv(path: Path, chunkSize: int, usecols: Sequence[str] | None = None) -> Iterator[pd.DataFrame]:
    yield from pd.read_csv(
        path,
        dtype=str,
        keep_default_na=False,
        chunksize=chunkSize,
        usecols=usecols,
        low_memory=False,
    )


def inferWeeks(inputDir: Path) -> list[str]:
    matches = re.findall(r"y(\d{2})w(\d{1,2})|(?<![a-z0-9])w(\d{1,2})", inputDir.name, re.IGNORECASE)
    weeks: list[str] = []
    currentYear = ""
    for year, fullWeek, shortWeek in matches:
        if year:
            currentYear = year
            week = fullWeek
        else:
            week = shortWeek
        if currentYear and week:
            label = f"y{currentYear}w{int(week):02d}"
            if label not in weeks:
                weeks.append(label)
    if len(weeks) < 2:
        raise ValueError(
            "Could not infer two target weeks from the input directory; pass --weeks yYYwWW yYYwWW."
        )
    return weeks


def weekSortKey(label: str) -> tuple[int, int]:
    match = re.fullmatch(r"y(\d{2})w(\d{2})", str(label), re.IGNORECASE)
    if not match:
        return (-1, -1)
    return int(match.group(1)), int(match.group(2))


def addTimeColumns(frame: pd.DataFrame, sourceColumn: str, prefix: str = "") -> pd.DataFrame:
    parsed = pd.to_datetime(frame[sourceColumn], errors="coerce")
    iso = parsed.dt.isocalendar()
    frame[f"{prefix}Date"] = parsed.dt.strftime("%Y-%m-%d").fillna("")
    isoWeeks = np.where(
        parsed.notna(),
        "y" + (iso["year"] % 100).astype("Int64").astype(str).str.zfill(2) + "w" + iso["week"].astype("Int64").astype(str).str.zfill(2),
        "",
    )
    frame[f"{prefix}IsoWeek"] = isoWeeks
    if prefix == "report" and periodWindows:
        labels = pd.Series("", index=frame.index, dtype="object")
        for window in periodWindows:
            start = pd.Timestamp(window.startDate)
            endExclusive = pd.Timestamp(window.endDate + timedelta(days=1))
            labels.loc[(parsed >= start) & (parsed < endExclusive)] = window.label
        frame[f"{prefix}Week"] = labels
    else:
        frame[f"{prefix}Week"] = isoWeeks
    frame[f"{prefix}Weekday"] = parsed.dt.weekday.fillna(-1).astype(int)
    return frame


def productPrefix(series: pd.Series) -> pd.Series:
    return series.str.extract(r"(G\d{3,4})", flags=re.IGNORECASE, expand=False).fillna("UNKNOWN").str.upper()


def parsePercent(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series.astype(str).str.strip().str.rstrip("%"), errors="coerce")


def weightedAverage(values: pd.Series, weights: pd.Series) -> float:
    mask = values.notna() & weights.notna() & (weights > 0)
    if not mask.any():
        return float("nan")
    return float(np.average(values[mask], weights=weights[mask]))


def safeRate(numerator: float, denominator: float) -> float:
    if denominator <= 0:
        return float("nan")
    return numerator / denominator



def combineGroupFrames(frames: list[pd.DataFrame], keys: Sequence[str], sums: Sequence[str]) -> pd.DataFrame:
    if not frames:
        return pd.DataFrame(columns=[*keys, *sums])
    combined = pd.concat(frames, ignore_index=True)
    return combined.groupby(list(keys), dropna=False, as_index=False)[list(sums)].sum()


def groupSetUpdate(store: dict[tuple[str, ...], set[str]], frame: pd.DataFrame, keys: Sequence[str]) -> None:
    for key, group in frame.groupby(list(keys), dropna=False):
        normalized = key if isinstance(key, tuple) else (key,)
        store[tuple(str(item) for item in normalized)].update(group["SN"].astype(str))


def logCombination(total: int, selected: int) -> float:
    if selected < 0 or selected > total:
        return float("-inf")
    return math.lgamma(total + 1) - math.lgamma(selected + 1) - math.lgamma(total - selected + 1)


def fisherExactTwoSided(a: int, b: int, c: int, d: int) -> float:
    rowOne = a + b
    rowTwo = c + d
    columnOne = a + c
    total = rowOne + rowTwo
    if total == 0:
        return float("nan")
    low = max(0, rowOne - (total - columnOne))
    high = min(rowOne, columnOne)
    logDenominator = logCombination(total, rowOne)
    logs = np.array(
        [
            logCombination(columnOne, value)
            + logCombination(total - columnOne, rowOne - value)
            - logDenominator
            for value in range(low, high + 1)
        ],
        dtype=float,
    )
    observedIndex = a - low
    if observedIndex < 0 or observedIndex >= len(logs):
        return float("nan")
    maximum = float(np.max(logs))
    probabilities = np.exp(logs - maximum)
    observed = probabilities[observedIndex]
    return float(probabilities[probabilities <= observed * (1 + 1e-12)].sum() / probabilities.sum())


def wilsonInterval(successes: int, total: int, z: float = 1.959963984540054) -> tuple[float, float]:
    if total <= 0:
        return float("nan"), float("nan")
    proportion = successes / total
    denominator = 1 + z * z / total
    center = (proportion + z * z / (2 * total)) / denominator
    radius = z * math.sqrt((proportion * (1 - proportion) + z * z / (4 * total)) / total) / denominator
    return max(0.0, center - radius), min(1.0, center + radius)


def loadCohort(inputDir: Path, targetWeeks: Sequence[str], metrics: ScanMetrics) -> pd.DataFrame:
    cohort = readCsv(csvPath(inputDir, "workOrderSN.csv"))
    required = {"WorkOrder", "SN", "facility", "nvpn", "processStartTime", "materialWeek"}
    missing = required - set(cohort.columns)
    if missing:
        raise ValueError(f"workOrderSN.csv missing columns: {sorted(missing)}")
    addTimeColumns(cohort, "processStartTime", "report")
    cohort["productPrefix"] = productPrefix(cohort["nvpn"])
    cohort = cohort.sort_values("processStartTime").drop_duplicates("SN", keep="last")
    cohort["inTargetWeek"] = cohort["reportWeek"].isin(targetWeeks)
    metrics.sourceRows["workOrderSN"] = len(cohort)
    metrics.targetRows["workOrderSN"] = int(cohort["inTargetWeek"].sum())
    metrics.sourceSns["workOrderSN"] = set(cohort["SN"])
    metrics.targetSns["workOrderSN"] = set(cohort.loc[cohort["inTargetWeek"], "SN"])
    return cohort


def analyzeYield(
    inputDir: Path,
    targetWeeks: Sequence[str],
    cohort: pd.DataFrame,
    metrics: ScanMetrics,
) -> dict[str, pd.DataFrame]:
    frame = readCsv(csvPath(inputDir, "Yield.csv"))
    sourceRows = len(frame)
    addTimeColumns(frame, "PBR_BuiltDate", "report")
    for column in ("firstPassYield", "AdjustedPassYield", "LastPassYield"):
        frame[column] = parsePercent(frame[column])
    frame["InputUnit"] = pd.to_numeric(frame["InputUnit"], errors="coerce")
    frame["OutputUnit"] = pd.to_numeric(frame["OutputUnit"], errors="coerce")
    frame["productPrefix"] = productPrefix(frame["Product"])
    if periodWindows:
        assignments = cohort.loc[
            cohort["reportWeek"].isin(targetWeeks), ["WorkOrder", "reportWeek"]
        ].drop_duplicates()
        frame = frame.drop(columns="reportWeek").merge(
            assignments, on="WorkOrder", how="inner"
        )
    target = frame[frame["reportWeek"].isin(targetWeeks)].copy()
    metrics.sourceRows["Yield"] = sourceRows
    metrics.targetRows["Yield"] = len(target)
    metrics.sourceSns["Yield"] = set()
    metrics.targetSns["Yield"] = set()

    weeklyRows: list[dict[str, Any]] = []
    for week in targetWeeks:
        group = target[target["reportWeek"] == week]
        weeklyRows.append(
            {
                "reportWeek": week,
                "yieldRows": len(group),
                "workOrders": group["WorkOrder"].nunique(),
                "inputUnits": group["InputUnit"].sum(),
                "weightedFPY": weightedAverage(group["firstPassYield"], group["InputUnit"]) / 100,
                "weightedAPY": weightedAverage(group["AdjustedPassYield"], group["InputUnit"]) / 100,
                "weightedLPY": weightedAverage(group["LastPassYield"], group["InputUnit"]) / 100,
                "dateStart": group["reportDate"].replace("", np.nan).min(),
                "dateEnd": group["reportDate"].replace("", np.nan).max(),
            }
        )
    weekly = pd.DataFrame(weeklyRows)

    operationRows: list[dict[str, Any]] = []
    for (week, operation), group in target.groupby(["reportWeek", "Operation"], dropna=False):
        operationRows.append(
            {
                "reportWeek": week,
                "Operation": operation or "(blank)",
                "rows": len(group),
                "workOrders": group["WorkOrder"].nunique(),
                "inputUnits": group["InputUnit"].sum(),
                "weightedFPY": weightedAverage(group["firstPassYield"], group["InputUnit"]) / 100,
                "weightedAPY": weightedAverage(group["AdjustedPassYield"], group["InputUnit"]) / 100,
                "weightedLPY": weightedAverage(group["LastPassYield"], group["InputUnit"]) / 100,
                "estimatedFirstPassLoss": (
                    group["InputUnit"] * (100 - group["firstPassYield"]) / 100
                ).sum(),
            }
        )
    operation = pd.DataFrame(
        operationRows,
        columns=[
            "reportWeek",
            "Operation",
            "rows",
            "workOrders",
            "inputUnits",
            "weightedFPY",
            "weightedAPY",
            "weightedLPY",
            "estimatedFirstPassLoss",
        ],
    )
    loss = operation.sort_values("estimatedFirstPassLoss", ascending=False).reset_index(drop=True)

    latestWeek = targetWeeks[-1]
    latestRows = target[target["reportWeek"] == latestWeek]
    latestWeekday = int(latestRows["reportWeekday"].max()) if not latestRows.empty else -1
    wtdRows: list[dict[str, Any]] = []
    for week in targetWeeks:
        group = target[(target["reportWeek"] == week) & (target["reportWeekday"] <= latestWeekday)]
        wtdRows.append(
            {
                "reportWeek": week,
                "throughIsoWeekday": latestWeekday + 1 if latestWeekday >= 0 else "",
                "yieldRows": len(group),
                "inputUnits": group["InputUnit"].sum(),
                "weightedFPY": weightedAverage(group["firstPassYield"], group["InputUnit"]) / 100,
                "weightedAPY": weightedAverage(group["AdjustedPassYield"], group["InputUnit"]) / 100,
                "weightedLPY": weightedAverage(group["LastPassYield"], group["InputUnit"]) / 100,
            }
        )
    wtd = pd.DataFrame(wtdRows)

    detailColumns = [
        "reportWeek",
        "reportDate",
        "WorkOrder",
        "Facility",
        "Product",
        "productPrefix",
        "Operation",
        "InputUnit",
        "OutputUnit",
        "firstPassYield",
        "AdjustedPassYield",
        "LastPassYield",
    ]
    return {
        "YieldWeekly": weekly,
        "YieldWTD": wtd,
        "YieldOperation": operation.sort_values(["reportWeek", "weightedFPY"]),
        "YieldLoss": loss,
        "YieldDetail": target[detailColumns].sort_values(["reportWeek", "WorkOrder", "Operation"]),
    }


def analyzeMfg(
    inputDir: Path,
    targetWeeks: Sequence[str],
    metrics: ScanMetrics,
) -> tuple[pd.DataFrame, dict[tuple[str, str], set[str]]]:
    frame = readCsv(csvPath(inputDir, "gpuMfgInfo.csv"))
    addTimeColumns(frame, "processStartTime", "report")
    frame["productPrefix"] = productPrefix(frame["nvpn"])
    target = frame[frame["reportWeek"].isin(targetWeeks)].copy()
    metrics.sourceRows["gpuMfgInfo"] = len(frame)
    metrics.targetRows["gpuMfgInfo"] = len(target)
    metrics.sourceSns["gpuMfgInfo"] = set(frame["SN"])
    metrics.targetSns["gpuMfgInfo"] = set(target["SN"])
    metrics.missing["gpuMfgInfo"] = {
        column: int((frame[column] == "").sum()) for column in frame.columns if column in {"mfgStation", "runId", "mfgErrorCode"}
    }
    coverage: dict[tuple[str, str], set[str]] = defaultdict(set)
    groupSetUpdate(coverage, target, ("reportWeek", "facility"))
    errors = target[~target["mfgErrorCode"].isin(("", "0"))].copy()
    errors.rename(columns={"mfgErrorCode": "errorCode", "mfgStation": "station"}, inplace=True)
    errors["source"] = "MFG"
    errors["sfcStation"] = errors["station"]
    errors["testStation"] = ""
    errors["testName"] = ""
    columns = [
        "source",
        "reportWeek",
        "reportDate",
        "WorkOrder",
        "SN",
        "facility",
        "nvpn",
        "productPrefix",
        "sfcStation",
        "testStation",
        "testName",
        "station",
        "errorCode",
        "gpuIndex",
        "runId",
    ]
    return errors[columns], coverage



def analyzeTestAndSensor(
    inputDir: Path,
    targetWeeks: Sequence[str],
    chunkSize: int,
    metrics: ScanMetrics,
) -> tuple[
    pd.DataFrame,
    dict[tuple[str, str], set[str]],
    pd.DataFrame,
    PrioritySampler,
    list[tuple[str, str, str, str]],
]:
    testPath = csvPath(inputDir, "testInfo.csv")
    sensorPath = csvPath(inputDir, "testSensorData.csv")
    testIterator = iterCsv(testPath, chunkSize)
    sensorIterator = iterCsv(sensorPath, chunkSize)
    errors: list[pd.DataFrame] = []
    summaryFrames: list[pd.DataFrame] = []
    comboFrames: list[pd.DataFrame] = []
    coverage: dict[tuple[str, str], set[str]] = defaultdict(set)
    sourceSns: set[str] = set()
    targetSns: set[str] = set()
    sourceRows = 0
    targetRows = 0
    alignmentMismatches = 0
    testSensorFlagMissing = 0
    sensorMissing = {column: 0 for column in sensorColumns}
    sampler = PrioritySampler(50_000)

    for chunkNumber, (test, sensor) in enumerate(zip(testIterator, sensorIterator), start=1):
        if len(test) != len(sensor):
            raise RuntimeError(f"Test/Sensor row count differs in chunk {chunkNumber}: {len(test)} != {len(sensor)}")
        sourceRows += len(test)
        sourceSns.update(test["SN"])
        mismatch = np.zeros(len(test), dtype=bool)
        for column in commonTestSensorColumns:
            mismatch |= test[column].to_numpy() != sensor[column].to_numpy()
        alignmentMismatches += int(mismatch.sum())
        testSensorFlagMissing += int((test["sensor"] == "").sum())
        addTimeColumns(test, "processStartTime", "report")
        test["productPrefix"] = productPrefix(test["nvpn"])
        targetMask = test["reportWeek"].isin(targetWeeks)
        targetTest = test.loc[targetMask].copy()
        targetSensor = sensor.loc[targetMask].copy()
        if targetTest.empty:
            continue
        targetRows += len(targetTest)
        targetSns.update(targetTest["SN"])
        groupSetUpdate(coverage, targetTest, ("reportWeek", "facility"))

        errorMask = ~targetTest["testErrorCode"].isin(("", "0"))
        if errorMask.any():
            error = targetTest.loc[errorMask].copy()
            error.rename(columns={"testErrorCode": "errorCode"}, inplace=True)
            error["source"] = "Test"
            error["station"] = error["testStation"]
            errors.append(
                error[
                    [
                        "source",
                        "reportWeek",
                        "reportDate",
                        "WorkOrder",
                        "SN",
                        "facility",
                        "nvpn",
                        "productPrefix",
                        "sfcStation",
                        "testStation",
                        "testName",
                        "station",
                        "errorCode",
                        "testNum",
                        "testSeq",
                        "testID",
                        "perfPoint",
                    ]
                ]
            )

        working = targetTest[
            [
                "reportWeek",
                "reportDate",
                "facility",
                "nvpn",
                "productPrefix",
                "testStation",
                "testName",
            ]
        ].reset_index(drop=True)
        targetSensor = targetSensor.reset_index(drop=True)
        for column in sensorColumns:
            working[column] = pd.to_numeric(targetSensor[column], errors="coerce")
            sensorMissing[column] += int(working[column].isna().sum())
        working["rows"] = 1
        for column in sensorColumns:
            working[f"{column}Valid"] = working[column].notna().astype(int)
        summary = (
            working.groupby(["reportWeek", "reportDate", "facility", "nvpn", "productPrefix"], as_index=False)
            .agg(
                rows=("rows", "sum"),
                gpuMinValid=("GPU_MINValid", "sum"),
                gpuAvgValid=("gpu_AVGValid", "sum"),
                gpuMaxValid=("GPU_MAXValid", "sum"),
            )
        )
        summaryFrames.append(summary)
        combo = (
            working.groupby(
                ["reportWeek", "facility", "nvpn", "productPrefix", "testStation", "testName"],
                as_index=False,
            )
            .agg(rows=("rows", "sum"), gpuAvgValid=("gpu_AVGValid", "sum"))
        )
        comboFrames.append(combo)
        for (reportDate, metric), group in working.melt(
            id_vars=["reportDate"], value_vars=list(sensorColumns), var_name="metric", value_name="value"
        ).groupby(["reportDate", "metric"]):
            sampler.add(("reportDate", reportDate, metric), group["value"])
        for (week, metric), group in working.melt(
            id_vars=["reportWeek"], value_vars=list(sensorColumns), var_name="metric", value_name="value"
        ).groupby(["reportWeek", "metric"]):
            sampler.add(("reportWeek", week, metric), group["value"])

        if chunkNumber % 5 == 0:
            LOGGER.info("Test/Sensor scan: %s rows", f"{sourceRows:,}")

    try:
        next(testIterator)
        raise RuntimeError("testInfo.csv has more chunks than testSensorData.csv")
    except StopIteration:
        pass
    try:
        next(sensorIterator)
        raise RuntimeError("testSensorData.csv has more chunks than testInfo.csv")
    except StopIteration:
        pass

    errorFrame = pd.concat(errors, ignore_index=True) if errors else pd.DataFrame()
    summary = combineGroupFrames(
        summaryFrames,
        ("reportWeek", "reportDate", "facility", "nvpn", "productPrefix"),
        ("rows", "gpuMinValid", "gpuAvgValid", "gpuMaxValid"),
    )
    combo = combineGroupFrames(
        comboFrames,
        ("reportWeek", "facility", "nvpn", "productPrefix", "testStation", "testName"),
        ("rows", "gpuAvgValid"),
    )
    combo["coverageRate"] = combo["gpuAvgValid"] / combo["rows"].replace(0, np.nan)
    comboTotals = (
        combo.groupby(["facility", "nvpn", "testStation", "testName"], as_index=False)["gpuAvgValid"]
        .sum()
        .sort_values("gpuAvgValid", ascending=False)
    )
    selectedCombos = [tuple(row) for row in comboTotals.head(6)[["facility", "nvpn", "testStation", "testName"]].itertuples(index=False, name=None)]

    metrics.sourceRows["testInfo"] = sourceRows
    metrics.targetRows["testInfo"] = targetRows
    metrics.sourceRows["testSensorData"] = sourceRows
    metrics.targetRows["testSensorData"] = targetRows
    metrics.sourceSns["testInfo"] = sourceSns
    metrics.targetSns["testInfo"] = targetSns
    metrics.sourceSns["testSensorData"] = sourceSns.copy()
    metrics.targetSns["testSensorData"] = targetSns.copy()
    metrics.missing["testInfo"] = {"sensor": testSensorFlagMissing}
    metrics.missing["testSensorData"] = sensorMissing
    metrics.notes.append(f"Test/Sensor common-field row mismatches: {alignmentMismatches:,}")
    if alignmentMismatches:
        metrics.warnings.append(f"Test/Sensor has {alignmentMismatches:,} row-alignment mismatches.")
    if testSensorFlagMissing == sourceRows:
        metrics.warnings.append(
            "testInfo.sensor is blank for every row; Sensor coverage is calculated from testSensorData numeric values."
        )

    return errorFrame, coverage, summary, sampler, selectedCombos


def collectSelectedComboSamples(
    inputDir: Path,
    targetWeeks: Sequence[str],
    selectedCombos: Sequence[tuple[str, str, str, str]],
    chunkSize: int,
) -> tuple[PrioritySampler, pd.DataFrame]:
    sampler = PrioritySampler(4_000, seed=20261010)
    if not selectedCombos:
        return sampler, pd.DataFrame()
    selected = set(selectedCombos)
    comboIds = {combo: f"C{index + 1}" for index, combo in enumerate(selectedCombos)}
    testIterator = iterCsv(csvPath(inputDir, "testInfo.csv"), chunkSize)
    sensorIterator = iterCsv(csvPath(inputDir, "testSensorData.csv"), chunkSize)
    for test, sensor in zip(testIterator, sensorIterator):
        addTimeColumns(test, "processStartTime", "report")
        mask = test["reportWeek"].isin(targetWeeks)
        test = test.loc[mask].reset_index(drop=True)
        sensor = sensor.loc[mask].reset_index(drop=True)
        if test.empty:
            continue
        keys = list(zip(test["facility"], test["nvpn"], test["testStation"], test["testName"]))
        selectedMask = np.array([key in selected for key in keys], dtype=bool)
        if not selectedMask.any():
            continue
        test = test.loc[selectedMask].reset_index(drop=True)
        sensor = sensor.loc[selectedMask].reset_index(drop=True)
        keys = [key for key, keep in zip(keys, selectedMask) if keep]
        test["comboId"] = [comboIds[key] for key in keys]
        for column in sensorColumns:
            test[column] = pd.to_numeric(sensor[column], errors="coerce")
        for (comboId, week), group in test.groupby(["comboId", "reportWeek"]):
            for metric in sensorColumns:
                sampler.add(("combo", comboId, week, metric), group[metric])
    mapping = pd.DataFrame(
        [
            {
                "comboId": comboIds[combo],
                "facility": combo[0],
                "nvpn": combo[1],
                "testStation": combo[2],
                "testName": combo[3],
            }
            for combo in selectedCombos
        ]
    )
    return sampler, mapping


def buildErrorTables(errors: pd.DataFrame) -> dict[str, pd.DataFrame]:
    if errors.empty:
        empty = pd.DataFrame(columns=["source", "reportWeek", "errorCode", "eventCount", "uniqueSN"])
        return {"ErrorPareto": empty, "ErrorStation": empty, "ErrorDetail": errors}
    pareto = (
        errors.groupby(["source", "reportWeek", "errorCode"], as_index=False)
        .agg(eventCount=("SN", "size"), uniqueSN=("SN", "nunique"))
        .sort_values(["source", "reportWeek", "uniqueSN", "eventCount"], ascending=[True, True, False, False])
    )
    station = (
        errors.groupby(
            ["source", "reportWeek", "facility", "nvpn", "errorCode", "sfcStation", "testStation", "testName"],
            dropna=False,
            as_index=False,
        )
        .agg(eventCount=("SN", "size"), uniqueSN=("SN", "nunique"))
        .sort_values(["uniqueSN", "eventCount"], ascending=False)
    )
    return {
        "ErrorPareto": pareto,
        "ErrorStation": station,
        "ErrorDetail": errors.sort_values(["source", "reportWeek", "errorCode", "facility", "SN"]),
    }


def analyzeMaterial(
    inputDir: Path,
    outputDir: Path,
    targetWeeks: Sequence[str],
    chunkSize: int,
    minLotSample: int,
    testSns: set[str],
    errorSns: set[str],
    errorDetail: pd.DataFrame,
    metrics: ScanMetrics,
) -> dict[str, pd.DataFrame]:
    materialPath = csvPath(inputDir, "material.csv")
    sourceRows = 0
    targetRows = 0
    sourceSns: set[str] = set()
    targetSns: set[str] = set()
    missing = defaultdict(int)
    outputDir.mkdir(parents=True, exist_ok=True)
    tempParent = outputDir / ".tmp"
    tempParent.mkdir(exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="material_", dir=tempParent) as tempName:
        databasePath = Path(tempName) / "material.sqlite"
        connection = sqlite3.connect(databasePath)
        connection.execute("PRAGMA journal_mode=OFF")
        connection.execute("PRAGMA synchronous=OFF")
        connection.execute("PRAGMA temp_store=FILE")
        connection.execute(
            "CREATE TABLE material ("
            "SN TEXT, reportWeek TEXT, facility TEXT, nvpn TEXT, componentPN TEXT, "
            "location TEXT, dateCode TEXT, lotCode TEXT, testCovered INTEGER, errorHit INTEGER)"
        )
        insertSql = "INSERT INTO material VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        for chunkNumber, chunk in enumerate(iterCsv(materialPath, chunkSize), start=1):
            sourceRows += len(chunk)
            sourceSns.update(chunk["SN"])
            for column in ("vendor", "location", "dateCode", "lotCode", "componentPN"):
                missing[column] += int((chunk[column] == "").sum())
            addTimeColumns(chunk, "processStartTime", "report")
            target = chunk[chunk["reportWeek"].isin(targetWeeks)].copy()
            if target.empty:
                continue
            targetRows += len(target)
            targetSns.update(target["SN"])
            target["testCovered"] = target["SN"].isin(testSns).astype(int)
            target["errorHit"] = target["SN"].isin(errorSns).astype(int)
            columns = [
                "SN",
                "reportWeek",
                "facility",
                "nvpn",
                "componentPN",
                "location",
                "dateCode",
                "lotCode",
                "testCovered",
                "errorHit",
            ]
            connection.executemany(insertSql, target[columns].itertuples(index=False, name=None))
            if chunkNumber % 5 == 0:
                connection.commit()
                LOGGER.info("Material scan: %s rows", f"{sourceRows:,}")
        connection.commit()
        connection.execute("CREATE INDEX material_group ON material(reportWeek, facility, nvpn, componentPN, lotCode)")
        connection.execute("CREATE INDEX material_sn ON material(SN)")

        risk = pd.read_sql_query(
            """
            SELECT reportWeek, facility, nvpn, componentPN, dateCode, lotCode,
                   COUNT(DISTINCT SN) AS boardCount,
                   COUNT(DISTINCT CASE WHEN testCovered = 1 THEN SN END) AS testedBoards,
                   COUNT(DISTINCT CASE WHEN testCovered = 1 AND errorHit = 1 THEN SN END) AS errorBoards
            FROM material
            WHERE lotCode <> '' AND componentPN <> ''
            GROUP BY reportWeek, facility, nvpn, componentPN, dateCode, lotCode
            """,
            connection,
        )
        baseline = pd.read_sql_query(
            """
            SELECT reportWeek, facility, nvpn, componentPN,
                   COUNT(DISTINCT CASE WHEN testCovered = 1 THEN SN END) AS peerTestedBoards,
                   COUNT(DISTINCT CASE WHEN testCovered = 1 AND errorHit = 1 THEN SN END) AS peerErrorBoards
            FROM material
            WHERE componentPN <> ''
            GROUP BY reportWeek, facility, nvpn, componentPN
            """,
            connection,
        )
        dateCode = pd.read_sql_query(
            """
            SELECT reportWeek, facility, nvpn, componentPN, dateCode,
                   COUNT(DISTINCT SN) AS boardCount,
                   COUNT(DISTINCT CASE WHEN testCovered = 1 THEN SN END) AS testedBoards,
                   COUNT(DISTINCT CASE WHEN testCovered = 1 AND errorHit = 1 THEN SN END) AS errorBoards
            FROM material
            WHERE dateCode <> ''
            GROUP BY reportWeek, facility, nvpn, componentPN, dateCode
            ORDER BY boardCount DESC
            """,
            connection,
        )
        lotCode = pd.read_sql_query(
            """
            SELECT reportWeek, facility, nvpn, componentPN, lotCode,
                   COUNT(DISTINCT SN) AS boardCount,
                   COUNT(DISTINCT CASE WHEN testCovered = 1 THEN SN END) AS testedBoards,
                   COUNT(DISTINCT CASE WHEN testCovered = 1 AND errorHit = 1 THEN SN END) AS errorBoards
            FROM material
            WHERE lotCode <> ''
            GROUP BY reportWeek, facility, nvpn, componentPN, lotCode
            ORDER BY boardCount DESC
            """,
            connection,
        )
        withoutLocation = int(
            connection.execute(
                "SELECT COUNT(*) FROM ("
                "SELECT DISTINCT SN, nvpn, componentPN, dateCode, lotCode FROM material)"
            ).fetchone()[0]
        )

        risk = risk.merge(baseline, on=["reportWeek", "facility", "nvpn", "componentPN"], how="left")
        resultRows: list[dict[str, Any]] = []
        for row in risk.itertuples(index=False):
            tested = int(row.testedBoards)
            errors = int(row.errorBoards)
            peerTested = int(row.peerTestedBoards)
            peerErrors = int(row.peerErrorBoards)
            otherTested = max(0, peerTested - tested)
            otherErrors = max(0, peerErrors - errors)
            rate = safeRate(errors, tested)
            otherRate = safeRate(otherErrors, otherTested)
            low, high = wilsonInterval(errors, tested)
            riskRatio = float("nan")
            fisherP = float("nan")
            if tested >= minLotSample and otherTested > 0:
                riskRatio = ((errors + 0.5) / (tested + 1)) / ((otherErrors + 0.5) / (otherTested + 1))
                fisherP = fisherExactTwoSided(
                    errors,
                    tested - errors,
                    otherErrors,
                    otherTested - otherErrors,
                )
            resultRows.append(
                {
                    **row._asdict(),
                    "errorRate": rate,
                    "wilsonLow": low,
                    "wilsonHigh": high,
                    "otherTestedBoards": otherTested,
                    "otherErrorBoards": otherErrors,
                    "otherErrorRate": otherRate,
                    "riskRatio": riskRatio,
                    "fisherP": fisherP,
                    "eligible": tested >= minLotSample and otherTested > 0,
                }
            )
        riskResult = pd.DataFrame(resultRows)
        if not riskResult.empty:
            riskResult.sort_values(
                ["eligible", "fisherP", "riskRatio", "testedBoards"],
                ascending=[False, True, False, False],
                inplace=True,
                na_position="last",
            )

        suspectRows: list[pd.DataFrame] = []
        candidates = riskResult[riskResult["eligible"]].head(25)
        for candidate in candidates.itertuples(index=False):
            query = (
                "SELECT DISTINCT SN FROM material WHERE reportWeek=? AND facility=? AND nvpn=? "
                "AND componentPN=? AND dateCode=? AND lotCode=? AND errorHit=1"
            )
            sns = [
                value[0]
                for value in connection.execute(
                    query,
                    (
                        candidate.reportWeek,
                        candidate.facility,
                        candidate.nvpn,
                        candidate.componentPN,
                        candidate.dateCode,
                        candidate.lotCode,
                    ),
                ).fetchall()
            ]
            if not sns:
                continue
            trace = errorDetail[errorDetail["SN"].isin(sns)].copy()
            if trace.empty:
                continue
            trace.insert(0, "lotCode", candidate.lotCode)
            trace.insert(0, "dateCode", candidate.dateCode)
            trace.insert(0, "componentPN", candidate.componentPN)
            trace.insert(0, "riskRatio", candidate.riskRatio)
            suspectRows.append(trace)
        suspect = pd.concat(suspectRows, ignore_index=True) if suspectRows else pd.DataFrame()
        connection.close()

    try:
        tempParent.rmdir()
    except OSError:
        pass

    for frame in (dateCode, lotCode):
        frame["errorRate"] = frame["errorBoards"] / frame["testedBoards"].replace(0, np.nan)

    metrics.sourceRows["material"] = sourceRows
    metrics.targetRows["material"] = targetRows
    metrics.sourceSns["material"] = sourceSns
    metrics.targetSns["material"] = targetSns
    metrics.missing["material"] = dict(missing)
    locationCollapses = max(0, targetRows - withoutLocation)
    metrics.notes.append(
        f"Removing location would collapse at least {locationCollapses:,} target material rows ({safeRate(locationCollapses, targetRows):.1%})."
    )
    return {
        "MaterialRisk": riskResult,
        "MaterialDateCode": dateCode,
        "MaterialLotCode": lotCode,
        "MaterialTrace": suspect,
    }


def analyzeNvlink(
    inputDir: Path,
    targetWeeks: Sequence[str],
    cohort: pd.DataFrame,
    mfgErrors: pd.DataFrame,
    chunkSize: int,
    metrics: ScanMetrics,
) -> dict[str, pd.DataFrame]:
    path = csvPath(inputDir, "GpuMfgNvlink.csv")
    chunks: list[pd.DataFrame] = []
    sourceRows = 0
    sourceSns: set[str] = set()
    targetRows = 0
    targetSns: set[str] = set()
    for chunk in iterCsv(path, chunkSize):
        sourceRows += len(chunk)
        sourceSns.update(chunk["SN"])
        addTimeColumns(chunk, "processStartTime", "report")
        target = chunk[chunk["reportWeek"].isin(targetWeeks)].copy()
        if target.empty:
            continue
        targetRows += len(target)
        targetSns.update(target["SN"])
        target["value_float"] = pd.to_numeric(target["value_float"], errors="coerce")
        target["productPrefix"] = productPrefix(target["nvpn"])
        chunks.append(target)
    frame = pd.concat(chunks, ignore_index=True) if chunks else pd.DataFrame()
    cohortCounts = cohort[cohort["reportWeek"].isin(targetWeeks)].groupby("reportWeek")["SN"].nunique()
    coverageRows = []
    for week in targetWeeks:
        weekRows = frame[frame["reportWeek"] == week] if not frame.empty else pd.DataFrame()
        uniqueSns = weekRows["SN"].nunique() if not weekRows.empty else 0
        denominator = int(cohortCounts.get(week, 0))
        coverageRows.append(
            {
                "reportWeek": week,
                "cohortSN": denominator,
                "nvlinkSN": uniqueSns,
                "coverageRate": safeRate(uniqueSns, denominator),
                "rows": len(weekRows),
            }
        )
    coverage = pd.DataFrame(coverageRows)
    if frame.empty:
        metricSummary = pd.DataFrame()
        anomalies = pd.DataFrame()
    else:
        metricSummary = (
            frame.groupby(["reportWeek", "facility", "nvpn", "metric_name"], as_index=False)
            .agg(
                rows=("value_float", "size"),
                uniqueSN=("SN", "nunique"),
                minimum=("value_float", "min"),
                median=("value_float", "median"),
                p95=("value_float", lambda values: values.quantile(0.95)),
                p99=("value_float", lambda values: values.quantile(0.99)),
                maximum=("value_float", "max"),
                nonZero=("value_float", lambda values: int((values != 0).sum())),
            )
            .sort_values(["reportWeek", "rows"], ascending=[True, False])
        )
        thresholds = (
            frame.groupby(["reportWeek", "nvpn", "metric_name"])["value_float"]
            .quantile(0.99)
            .rename("p99Threshold")
            .reset_index()
        )
        anomaly = frame.merge(thresholds, on=["reportWeek", "nvpn", "metric_name"], how="left")
        anomaly = anomaly[
            anomaly["value_float"].notna()
            & anomaly["p99Threshold"].notna()
            & (anomaly["value_float"] > anomaly["p99Threshold"])
        ].copy()
        if not anomaly.empty:
            mfgBySn = (
                mfgErrors.groupby("SN", as_index=False)
                .agg(
                    mfgErrorCodes=("errorCode", lambda values: ",".join(sorted(set(map(str, values))))),
                    mfgStations=("station", lambda values: ",".join(sorted(set(map(str, values))))),
                )
            )
            anomaly = anomaly.merge(mfgBySn, on="SN", how="left")
            anomaly["ratioToP99"] = anomaly["value_float"] / anomaly["p99Threshold"].replace(0, np.nan)
            anomalies = anomaly.sort_values("ratioToP99", ascending=False)[
                [
                    "reportWeek",
                    "facility",
                    "nvpn",
                    "SN",
                    "metric_name",
                    "link_id",
                    "lane",
                    "value_float",
                    "p99Threshold",
                    "ratioToP99",
                    "mfgErrorCodes",
                    "mfgStations",
                ]
            ]
        else:
            anomalies = pd.DataFrame()

    metrics.sourceRows["GpuMfgNvlink"] = sourceRows
    metrics.targetRows["GpuMfgNvlink"] = targetRows
    metrics.sourceSns["GpuMfgNvlink"] = sourceSns
    metrics.targetSns["GpuMfgNvlink"] = targetSns
    return {
        "NVLinkCoverage": coverage,
        "NVLinkMetrics": metricSummary,
        "NVLinkAnomalies": anomalies,
    }


def buildFacilityTable(
    cohort: pd.DataFrame,
    targetWeeks: Sequence[str],
    metrics: ScanMetrics,
    mfgCoverage: Mapping[tuple[str, str], set[str]],
    testCoverage: Mapping[tuple[str, str], set[str]],
    sensorSummary: pd.DataFrame,
    errors: pd.DataFrame,
) -> pd.DataFrame:
    cohortSets: dict[tuple[str, str], set[str]] = defaultdict(set)
    groupSetUpdate(cohortSets, cohort[cohort["reportWeek"].isin(targetWeeks)], ("reportWeek", "facility"))
    materialSets: dict[tuple[str, str], set[str]] = defaultdict(set)
    materialMeta = cohort[cohort["SN"].isin(metrics.targetSns.get("material", set()))]
    groupSetUpdate(materialSets, materialMeta, ("reportWeek", "facility"))
    sensorGroup = (
        sensorSummary.groupby(["reportWeek", "facility"], as_index=False)[["rows", "gpuAvgValid"]].sum()
        if not sensorSummary.empty
        else pd.DataFrame(columns=["reportWeek", "facility", "rows", "gpuAvgValid"])
    )
    sensorLookup = {
        (row.reportWeek, row.facility): (int(row.rows), int(row.gpuAvgValid))
        for row in sensorGroup.itertuples(index=False)
    }
    errorLookup: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    if not errors.empty:
        for key, group in errors.groupby(["source", "reportWeek", "facility"]):
            errorLookup[key].update(group["SN"])
    rows = []
    facilities = sorted(cohort.loc[cohort["reportWeek"].isin(targetWeeks), "facility"].unique())
    for week in targetWeeks:
        for facility in facilities:
            key = (week, facility)
            cohortSns = cohortSets[key]
            if not cohortSns:
                continue
            testSns = testCoverage.get(key, set())
            mfgSns = mfgCoverage.get(key, set())
            sensorRows, sensorValid = sensorLookup.get(key, (0, 0))
            rows.append(
                {
                    "reportWeek": week,
                    "facility": facility,
                    "cohortSN": len(cohortSns),
                    "materialSN": len(materialSets.get(key, set())),
                    "materialCoverage": safeRate(len(materialSets.get(key, set())), len(cohortSns)),
                    "mfgSN": len(mfgSns),
                    "mfgCoverage": safeRate(len(mfgSns), len(cohortSns)),
                    "testSN": len(testSns),
                    "testCoverage": safeRate(len(testSns), len(cohortSns)),
                    "sensorRows": sensorRows,
                    "sensorValidRows": sensorValid,
                    "sensorCoverage": safeRate(sensorValid, sensorRows),
                    "mfgErrorSN": len(errorLookup.get(("MFG", week, facility), set())),
                    "testErrorSN": len(errorLookup.get(("Test", week, facility), set())),
                    "testErrorBoardRate": safeRate(
                        len(errorLookup.get(("Test", week, facility), set())), len(testSns)
                    ),
                }
            )
    return pd.DataFrame(rows)



def savePlaceholder(path: Path, title: str, message: str) -> None:
    figure, axis = plt.subplots(figsize=(12, 5))
    axis.axis("off")
    axis.text(0.5, 0.62, title, ha="center", va="center", fontsize=18, weight="bold")
    axis.text(0.5, 0.42, message, ha="center", va="center", fontsize=12, color=COLORS["slate"])
    figure.tight_layout()
    figure.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(figure)


def chartYieldWeekly(weekly: pd.DataFrame, path: Path, reportLabel: str = "") -> None:
    yieldColumns = ["weightedFPY", "weightedAPY", "weightedLPY"]
    values = weekly[yieldColumns].to_numpy(dtype=float) if not weekly.empty else np.array([])
    if weekly.empty or not np.isfinite(values).any():
        savePlaceholder(path, "Yield Trend", "No Yield rows in target weeks")
        return
    figure, axis = plt.subplots(figsize=(12, 6))
    annotationOffsets = {
        "weightedFPY": (0, -18),
        "weightedAPY": (0, 8),
        "weightedLPY": (0, 24),
    }
    for column, label, color in (
        ("weightedFPY", "FPY", COLORS["blue"]),
        ("weightedAPY", "APY", COLORS["amber"]),
        ("weightedLPY", "LPY", COLORS["purple"]),
    ):
        axis.plot(weekly["reportWeek"], weekly[column] * 100, marker="o", linewidth=2.5, label=label, color=color)
        for x, value in zip(weekly["reportWeek"], weekly[column]):
            if pd.notna(value):
                axis.annotate(
                    f"{value:.3%}",
                    (x, value * 100),
                    xytext=annotationOffsets[column],
                    textcoords="offset points",
                    ha="center",
                    bbox={"facecolor": "white", "edgecolor": "none", "alpha": 0.85, "pad": 1},
                )
    targetYield = 95.0
    axis.axhline(targetYield, color=COLORS["green"], linestyle="--", linewidth=2, label="Target 95%")
    title = "Operation-weighted Yield Trend"
    if reportLabel:
        title += f"\n{reportLabel}"
    axis.set_title(title)
    axis.set_ylabel("Yield (%)")
    axis.grid(axis="y", alpha=0.25)
    axis.legend(ncol=4, loc="lower right")
    minimum = np.nanmin(values) * 100
    axis.set_ylim(max(0, min(minimum - 1, targetYield - 0.2)), 100.2)
    figure.tight_layout()
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartYieldHeatmap(operation: pd.DataFrame, targetWeeks: Sequence[str], path: Path) -> None:
    if operation.empty:
        savePlaceholder(path, "Yield Operation Heatmap", "No operation-level Yield rows")
        return
    ranked = (
        operation.groupby("Operation")["inputUnits"].sum().sort_values(ascending=False).head(25).index
    )
    pivot = operation[operation["Operation"].isin(ranked)].pivot(index="Operation", columns="reportWeek", values="weightedFPY")
    pivot = pivot.reindex(columns=targetWeeks).sort_index()
    figure, axis = plt.subplots(figsize=(10, max(6, len(pivot) * 0.35)))
    image = axis.imshow(pivot.to_numpy(dtype=float) * 100, aspect="auto", cmap="RdYlGn", vmin=90, vmax=100)
    axis.set_xticks(range(len(pivot.columns)), labels=pivot.columns)
    axis.set_yticks(range(len(pivot.index)), labels=pivot.index)
    axis.set_title("FPY by Operation and Week (Top input-volume operations)")
    for rowIndex in range(len(pivot.index)):
        for columnIndex in range(len(pivot.columns)):
            value = pivot.iloc[rowIndex, columnIndex]
            if pd.notna(value):
                axis.text(columnIndex, rowIndex, f"{value:.1%}", ha="center", va="center", fontsize=8)
    figure.colorbar(image, ax=axis, label="FPY (%)")
    figure.tight_layout()
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartYieldLoss(loss: pd.DataFrame, path: Path, topN: int) -> None:
    data = loss.head(topN).sort_values("estimatedFirstPassLoss")
    if data.empty:
        savePlaceholder(path, "Top Yield Loss", "No Yield loss rows")
        return
    labels = data["reportWeek"] + " | " + data["Operation"].astype(str)
    figure, axis = plt.subplots(figsize=(12, max(6, len(data) * 0.42)))
    axis.barh(labels, data["estimatedFirstPassLoss"], color=COLORS["red"])
    axis.set_title("Top Estimated First-pass Loss")
    axis.set_xlabel("Estimated units lost at first pass")
    axis.grid(axis="x", alpha=0.25)
    figure.tight_layout()
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartErrorPareto(pareto: pd.DataFrame, source: str, path: Path, topN: int) -> None:
    data = pareto[pareto["source"] == source].copy()
    if data.empty:
        savePlaceholder(path, f"{source} Error Pareto", "No non-zero errors in target weeks")
        return
    data["label"] = data["reportWeek"] + " | " + data["errorCode"].astype(str)
    data = data.sort_values(["uniqueSN", "eventCount"], ascending=False).head(topN).sort_values("uniqueSN")
    figure, axis = plt.subplots(figsize=(12, max(6, len(data) * 0.42)))
    axis.barh(data["label"], data["uniqueSN"], color=COLORS["blue"], label="Unique SN")
    axis.set_xlabel("Unique boards")
    axis.set_title(f"{source} Top Error Codes — board count first")
    eventAxis = axis.twiny()
    eventAxis.scatter(data["eventCount"], range(len(data)), color=COLORS["red"], marker="D", label="Events")
    eventAxis.set_xlabel("Events")
    axis.grid(axis="x", alpha=0.2)
    figure.tight_layout()
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartErrorFacilityHeatmap(errorDetail: pd.DataFrame, path: Path) -> None:
    if errorDetail.empty:
        savePlaceholder(path, "Error × Facility", "No non-zero errors")
        return
    topCodes = errorDetail.groupby("errorCode")["SN"].nunique().sort_values(ascending=False).head(12).index
    data = errorDetail[errorDetail["errorCode"].isin(topCodes)]
    pivot = data.pivot_table(index="errorCode", columns="facility", values="SN", aggfunc="nunique", fill_value=0)
    figure, axis = plt.subplots(figsize=(12, max(5, len(pivot) * 0.45)))
    image = axis.imshow(pivot.to_numpy(dtype=float), aspect="auto", cmap="Blues")
    axis.set_xticks(range(len(pivot.columns)), labels=pivot.columns, rotation=30, ha="right")
    axis.set_yticks(range(len(pivot.index)), labels=pivot.index)
    axis.set_title("Top Error Codes × Facility (Unique SN)")
    for rowIndex in range(len(pivot.index)):
        for columnIndex in range(len(pivot.columns)):
            value = int(pivot.iloc[rowIndex, columnIndex])
            axis.text(columnIndex, rowIndex, str(value), ha="center", va="center", fontsize=8)
    figure.colorbar(image, ax=axis, label="Unique SN")
    figure.tight_layout()
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartFacilityComparison(facility: pd.DataFrame, path: Path) -> None:
    if facility.empty:
        savePlaceholder(path, "Facility Comparison", "No facility data")
        return
    data = facility.copy()
    data["label"] = data["reportWeek"] + " | " + data["facility"]
    data = data.sort_values(["reportWeek", "cohortSN"], ascending=[True, False])
    x = np.arange(len(data))
    width = 0.22
    figure, axis = plt.subplots(figsize=(max(12, len(data) * 0.75), 6))
    axis.bar(x - width, data["materialCoverage"] * 100, width, label="Material", color=COLORS["green"])
    axis.bar(x, data["testCoverage"] * 100, width, label="Test", color=COLORS["blue"])
    axis.bar(x + width, data["sensorCoverage"] * 100, width, label="Sensor values", color=COLORS["amber"])
    axis.set_xticks(x, labels=data["label"], rotation=35, ha="right")
    axis.set_ylim(0, 105)
    axis.set_ylabel("Coverage (%)")
    axis.set_title("Facility Coverage Comparison")
    axis.legend(ncol=3)
    axis.grid(axis="y", alpha=0.2)
    figure.tight_layout()
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartSensorDaily(sampler: PrioritySampler, targetWeeks: Sequence[str], path: Path) -> None:
    dates = sorted({key[1] for key in sampler.keys() if key[0] == "reportDate" and key[1]})
    if not dates:
        savePlaceholder(path, "Sensor Daily Boxplots", "No valid Sensor values")
        return
    figure, axes = plt.subplots(3, 1, figsize=(max(14, len(dates) * 0.8), 14), sharex=True)
    for axis, metric, color in zip(axes, sensorColumns, (COLORS["cyan"], COLORS["blue"], COLORS["purple"])):
        values = [sampler.get(("reportDate", reportDate, metric)) for reportDate in dates]
        axis.boxplot(values, showfliers=False, patch_artist=True, boxprops={"facecolor": color, "alpha": 0.55})
        axis.set_ylabel(metric)
        axis.grid(axis="y", alpha=0.2)
    axes[0].set_title("Daily Sensor Distribution — sampled for visualization")
    axes[-1].set_xticks(range(1, len(dates) + 1), labels=dates, rotation=40, ha="right")
    figure.tight_layout()
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartSensorCombo(
    sampler: PrioritySampler,
    mapping: pd.DataFrame,
    targetWeeks: Sequence[str],
    path: Path,
) -> None:
    if mapping.empty:
        savePlaceholder(path, "Sensor Stratified Boxplots", "No stable product/test combinations")
        return
    comboIds = mapping["comboId"].tolist()
    metricSpecs = (("GPU_MAX", "GPU_MAX"), ("gpu_AVG", "GPU_AVG"), ("GPU_MIN", "GPU_MIN"))
    figure, axes = plt.subplots(
        len(metricSpecs),
        1,
        figsize=(max(16, len(comboIds) * 3.2), 16),
        sharex=True,
    )
    colors = [COLORS["blue"], COLORS["amber"]]
    labelPositions = []
    dimensionLabels = []
    mappingById = mapping.set_index("comboId")
    for comboIndex, comboId in enumerate(comboIds):
        center = comboIndex * (len(targetWeeks) + 1)
        row = mappingById.loc[comboId]
        labelPositions.append(center + (len(targetWeeks) + 1) / 2)
        dimensionLabels.append(
            "\n".join(
                (
                    f"Facility: {row['facility']}",
                    f"Product: {row['nvpn']}",
                    f"Test Station: {row['testStation']}",
                    f"Test Name: {row['testName']}",
                )
            )
        )
    for axis, (dataMetric, displayMetric) in zip(axes, metricSpecs):
        positions = []
        values = []
        boxColors = []
        for comboIndex, comboId in enumerate(comboIds):
            center = comboIndex * (len(targetWeeks) + 1)
            for weekIndex, week in enumerate(targetWeeks):
                sample = sampler.get(("combo", comboId, week, dataMetric))
                if sample.size:
                    positions.append(center + weekIndex + 1)
                    values.append(sample)
                    boxColors.append(colors[weekIndex % len(colors)])
        if values:
            artists = axis.boxplot(values, positions=positions, widths=0.7, showfliers=False, patch_artist=True)
            for patch, color in zip(artists["boxes"], boxColors):
                patch.set_facecolor(color)
                patch.set_alpha(0.55)
        axis.set_ylabel(displayMetric)
        axis.grid(axis="y", alpha=0.2)
        axis.set_title(displayMetric, loc="left", fontweight="bold")
    axes[-1].set_xticks(labelPositions, labels=dimensionLabels, fontsize=8)
    figure.suptitle("GPU_MAX, GPU_AVG, and GPU_MIN Distribution by Facility + Product + Test Combination")
    handles = [plt.Line2D([0], [0], color=colors[index % len(colors)], lw=8) for index in range(len(targetWeeks))]
    axes[0].legend(handles, targetWeeks, ncol=len(targetWeeks), loc="upper right")
    axes[-1].set_xlabel("Stable comparison dimensions")
    figure.tight_layout(rect=(0, 0, 1, 0.98))
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartMaterialRisk(risk: pd.DataFrame, path: Path, topN: int) -> None:
    data = risk[risk["eligible"] & risk["riskRatio"].notna()].head(topN).copy() if not risk.empty else pd.DataFrame()
    if data.empty:
        savePlaceholder(path, "Material Lot Risk", "No lot meets the minimum tested-board threshold")
        return
    data["label"] = (
        data["componentPN"].astype(str)
        + " | "
        + data["lotCode"].astype(str)
        + " | "
        + data["reportWeek"].astype(str)
    )
    data = data.sort_values("riskRatio")
    figure, axis = plt.subplots(figsize=(13, max(6, len(data) * 0.45)))
    colors = np.where(data["fisherP"] < 0.05, COLORS["red"], COLORS["amber"])
    axis.barh(data["label"], data["riskRatio"], color=colors)
    axis.axvline(1, color=COLORS["slate"], linestyle="--", linewidth=1.5)
    axis.set_xlabel("Risk ratio vs peer boards (Haldane corrected)")
    axis.set_title("Screening-level Material Lot Risk")
    axis.grid(axis="x", alpha=0.2)
    figure.tight_layout()
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartMaterialHeatmap(risk: pd.DataFrame, path: Path) -> None:
    if risk.empty:
        savePlaceholder(path, "ComponentPN × Lot", "No material risk rows")
        return
    eligible = risk[risk["testedBoards"] >= 20].copy()
    if eligible.empty:
        savePlaceholder(path, "ComponentPN × Lot", "No material groups with at least 20 tested boards")
        return
    topComponents = eligible.groupby("componentPN")["testedBoards"].sum().sort_values(ascending=False).head(12).index
    topLots = eligible.groupby("lotCode")["testedBoards"].sum().sort_values(ascending=False).head(15).index
    data = eligible[eligible["componentPN"].isin(topComponents) & eligible["lotCode"].isin(topLots)]
    pivot = data.pivot_table(index="componentPN", columns="lotCode", values="errorRate", aggfunc="max")
    figure, axis = plt.subplots(figsize=(16, max(6, len(pivot) * 0.55)))
    masked = np.ma.masked_invalid(pivot.to_numpy(dtype=float) * 100)
    image = axis.imshow(masked, aspect="auto", cmap="YlOrRd")
    axis.set_xticks(range(len(pivot.columns)), labels=pivot.columns, rotation=45, ha="right")
    axis.set_yticks(range(len(pivot.index)), labels=pivot.index)
    axis.set_title("ComponentPN × Lot Error-hit Rate (tested boards)")
    figure.colorbar(image, ax=axis, label="Error-hit rate (%)")
    figure.tight_layout()
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartNvlinkCoverage(coverage: pd.DataFrame, path: Path) -> None:
    if coverage.empty:
        savePlaceholder(path, "NVLink Coverage", "No NVLink rows")
        return
    figure, axis = plt.subplots(figsize=(10, 6))
    bars = axis.bar(coverage["reportWeek"], coverage["coverageRate"] * 100, color=COLORS["purple"])
    for bar, value, count in zip(bars, coverage["coverageRate"], coverage["nvlinkSN"]):
        if pd.notna(value):
            axis.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 1, f"{value:.1%}\n{count:,} SN", ha="center")
    axis.set_ylim(0, max(35, float((coverage["coverageRate"] * 100).max()) + 10))
    axis.set_ylabel("Cohort SN coverage (%)")
    axis.set_title("NVLink Coverage — interpret distributions with caution")
    axis.grid(axis="y", alpha=0.2)
    figure.tight_layout()
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def loadExtractionMetrics(inputDir: Path) -> dict[str, Any]:
    path = inputDir / "extractionMetrics.json"
    if not path.is_file():
        return {}
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        LOGGER.warning("Could not read extraction metrics from %s: %s", path, exc)
        return {}
    return loaded if isinstance(loaded, dict) else {}


def buildComparisonSummary(
    cohort: pd.DataFrame, targetPeriods: Sequence[str]
) -> pd.DataFrame:
    windowByLabel = {window.label: window for window in periodWindows}
    rows: list[dict[str, Any]] = []
    for period in targetPeriods:
        group = cohort[cohort["reportWeek"] == period]
        window = windowByLabel.get(period)
        rows.append(
            {
                "period": period,
                "startDate": window.startDate.isoformat() if window else "",
                "endDate": window.endDate.isoformat() if window else "",
                "workOrders": int(group["WorkOrder"].replace("", np.nan).nunique()),
                "distinctSN": int(group["SN"].replace("", np.nan).nunique()),
                "cohortRows": len(group),
            }
        )
    return pd.DataFrame(rows)


def chartComparisonSummary(
    summary: pd.DataFrame,
    extractionMetrics: Mapping[str, Any],
    path: Path,
) -> None:
    if summary.empty:
        savePlaceholder(path, "Baseline / Comparison Summary", "No cohort rows in the requested periods")
        return
    figure, axis = plt.subplots(figsize=(14, 8))
    axis.axis("off")
    figure.suptitle("ParametricHealthy — Biweekly Comparison Summary", fontsize=22, fontweight="bold", y=0.96)
    colors = (COLORS["slate"], COLORS["blue"], COLORS["purple"], COLORS["green"])
    positions = np.linspace(0.15, 0.85, len(summary))
    for index, row in enumerate(summary.itertuples(index=False)):
        axis.text(
            positions[index],
            0.68,
            f"{row.period}\n{row.startDate} — {row.endDate}\n\n"
            f"WorkOrders\n{row.workOrders:,}\n\nDistinct SN\n{row.distinctSN:,}",
            transform=axis.transAxes,
            ha="center",
            va="center",
            fontsize=16,
            linespacing=1.35,
            bbox={"boxstyle": "round,pad=1.1", "facecolor": colors[index % len(colors)], "alpha": 0.12, "edgecolor": colors[index % len(colors)], "linewidth": 2},
        )
    counts = extractionMetrics.get("counts", {}) if extractionMetrics else {}
    timings = extractionMetrics.get("timingsSeconds", {}) if extractionMetrics else {}
    baseline = summary.iloc[0]
    comparison = summary.iloc[-1]
    workOrderDelta = int(comparison["workOrders"] - baseline["workOrders"])
    snDelta = int(comparison["distinctSN"] - baseline["distinctSN"])
    elapsed = timings.get("total")
    extractedRows = counts.get("totalDataRows")
    elapsedText = f"{float(elapsed):.3f}s" if elapsed is not None else "n/a"
    rowsText = f"{int(extractedRows):,}" if extractedRows is not None else "n/a"
    detail = (
        f"Comparison − Baseline: WorkOrders {workOrderDelta:+,}  |  Distinct SN {snDelta:+,}"
        f"\nExtraction elapsed: {elapsedText}  |  Extracted data rows: {rowsText}"
    )
    axis.text(
        0.5,
        0.18,
        detail,
        transform=axis.transAxes,
        ha="center",
        va="center",
        fontsize=14,
        color=COLORS["slate"],
        bbox={"boxstyle": "round,pad=0.8", "facecolor": COLORS["light"], "alpha": 0.45, "edgecolor": "none"},
    )
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def generateCharts(
    tables: Mapping[str, pd.DataFrame],
    chartsDir: Path,
    targetWeeks: Sequence[str],
    topN: int,
    sensorSampler: PrioritySampler,
    comboSampler: PrioritySampler,
    comboMapping: pd.DataFrame,
    extractionMetrics: Mapping[str, Any],
    currentOnly: bool = False,
    reportLabel: str = "",
) -> list[Path]:
    chartsDir.mkdir(parents=True, exist_ok=True)
    definitions = [
        ("01YieldWeekly.png", lambda path: chartYieldWeekly(tables["YieldWeekly"], path, reportLabel)),
        ("02YieldOperationHeatmap.png", lambda path: chartYieldHeatmap(tables["YieldOperation"], targetWeeks, path)),
        ("03YieldLoss.png", lambda path: chartYieldLoss(tables["YieldLoss"], path, topN)),
        ("04TestErrorPareto.png", lambda path: chartErrorPareto(tables["ErrorPareto"], "Test", path, topN)),
        ("05MfgErrorPareto.png", lambda path: chartErrorPareto(tables["ErrorPareto"], "MFG", path, topN)),
        ("06ErrorFacilityHeatmap.png", lambda path: chartErrorFacilityHeatmap(tables["ErrorDetail"], path)),
        ("07FacilityComparison.png", lambda path: chartFacilityComparison(tables["FacilityComparison"], path)),
        ("08SensorDailyBoxplots.png", lambda path: chartSensorDaily(sensorSampler, targetWeeks, path)),
        ("09SensorStratifiedBoxplots.png", lambda path: chartSensorCombo(comboSampler, comboMapping, targetWeeks, path)),
        ("10MaterialLotRisk.png", lambda path: chartMaterialRisk(tables["MaterialRisk"], path, topN)),
        ("11ComponentLotHeatmap.png", lambda path: chartMaterialHeatmap(tables["MaterialRisk"], path)),
        ("12NvlinkCoverage.png", lambda path: chartNvlinkCoverage(tables["NVLinkCoverage"], path)),
    ]
    if not currentOnly:
        definitions.insert(0, ("00ComparisonSummary.png", lambda path: chartComparisonSummary(tables["ComparisonSummary"], extractionMetrics, path)))
    paths: list[Path] = []
    for name, writer in definitions:
        path = chartsDir / name
        writer(path)
        paths.append(path)
        LOGGER.info("Chart: %s", path.name)
    return paths



def run(args: argparse.Namespace) -> Path:
    global periodWindows

    runStarted = time.perf_counter()
    inputDir = args.input.expanduser().resolve()
    outputDir = (args.output or inputDir / "report").expanduser().resolve()
    outputDir.mkdir(parents=True, exist_ok=True)
    for name in requiredFiles:
        csvPath(inputDir, name)
    comparisonDateArguments = (
        args.baselineStart,
        args.baselineEnd,
        args.comparisonStart,
        args.comparisonEnd,
    )
    periodDateArguments = (args.periodStart, args.periodEnd)
    if any(value is not None for value in comparisonDateArguments) and not all(
        value is not None for value in comparisonDateArguments
    ):
        raise ValueError("All four baseline/comparison date arguments are required together")
    if any(value is not None for value in periodDateArguments) and not all(
        value is not None for value in periodDateArguments
    ):
        raise ValueError("--period-start and --period-end are required together")
    if all(value is not None for value in comparisonDateArguments) and all(
        value is not None for value in periodDateArguments
    ):
        raise ValueError("Single-period dates cannot be combined with comparison dates")
    currentOnly = False
    if all(value is not None for value in periodDateArguments):
        if args.weeks:
            raise ValueError("--weeks cannot be combined with explicit period dates")
        if args.periodStart > args.periodEnd:
            raise ValueError("Period start date must not be after its end date")
        if (args.periodEnd - args.periodStart).days != 13:
            raise ValueError("Period must contain exactly 14 calendar days")
        periodWindows = (
            PeriodWindow("Current", args.periodStart, args.periodEnd),
        )
        targetWeeks = ["Current"]
        currentOnly = True
        LOGGER.info("Target period: Current %s..%s", args.periodStart, args.periodEnd)
    elif all(value is not None for value in comparisonDateArguments):
        if args.weeks:
            raise ValueError("--weeks cannot be combined with explicit baseline/comparison dates")
        if args.baselineStart > args.baselineEnd or args.comparisonStart > args.comparisonEnd:
            raise ValueError("Each period start date must not be after its end date")
        if (args.baselineEnd - args.baselineStart).days != 13:
            raise ValueError("Baseline must contain exactly 14 calendar days")
        if (args.comparisonEnd - args.comparisonStart).days != 13:
            raise ValueError("Comparison must contain exactly 14 calendar days")
        if args.baselineEnd + timedelta(days=1) != args.comparisonStart:
            raise ValueError("Baseline and comparison periods must be adjacent")
        periodWindows = (
            PeriodWindow("Baseline", args.baselineStart, args.baselineEnd),
            PeriodWindow("Comparison", args.comparisonStart, args.comparisonEnd),
        )
        targetWeeks = [window.label for window in periodWindows]
        LOGGER.info(
            "Target periods: Baseline %s..%s; Comparison %s..%s; mode=%s",
            args.baselineStart,
            args.baselineEnd,
            args.comparisonStart,
            args.comparisonEnd,
            args.weekMode,
        )
    else:
        periodWindows = ()
        targetWeeks = list(args.weeks or inferWeeks(inputDir))
        targetWeeks = sorted(dict.fromkeys(targetWeeks), key=weekSortKey)
        if len(targetWeeks) < 2:
            raise ValueError("At least two target weeks are required")
        LOGGER.info("Target weeks: %s; mode=%s", ", ".join(targetWeeks), args.weekMode)
    metrics = ScanMetrics()

    cohort = loadCohort(inputDir, targetWeeks, metrics)
    targetCohort = cohort[cohort["reportWeek"].isin(targetWeeks)]
    if targetCohort.empty:
        raise RuntimeError("No cohort SN falls in the requested processStartTime weeks")
    yieldTables = analyzeYield(inputDir, targetWeeks, cohort, metrics)
    mfgErrors, mfgCoverage = analyzeMfg(inputDir, targetWeeks, metrics)
    (
        testErrors,
        testCoverage,
        sensorSummary,
        sensorSampler,
        selectedCombos,
    ) = analyzeTestAndSensor(inputDir, targetWeeks, args.chunkSize, metrics)
    LOGGER.info("Collecting Sensor samples for %d stable combinations", len(selectedCombos))
    comboSampler, comboMapping = collectSelectedComboSamples(
        inputDir, targetWeeks, selectedCombos, args.chunkSize
    )
    errors = pd.concat([mfgErrors, testErrors], ignore_index=True, sort=False)
    errorTables = buildErrorTables(errors)
    materialTables = analyzeMaterial(
        inputDir,
        outputDir,
        targetWeeks,
        args.chunkSize,
        args.minLotSample,
        metrics.targetSns.get("testInfo", set()),
        set(errors["SN"]) if not errors.empty else set(),
        errors,
        metrics,
    )
    nvlinkTables = analyzeNvlink(
        inputDir,
        targetWeeks,
        cohort,
        mfgErrors,
        args.chunkSize,
        metrics,
    )
    facility = buildFacilityTable(
        cohort,
        targetWeeks,
        metrics,
        mfgCoverage,
        testCoverage,
        sensorSummary,
        errors,
    )
    comparisonSummary = buildComparisonSummary(targetCohort, targetWeeks)
    for row in comparisonSummary.itertuples(index=False):
        LOGGER.info(
            "%s %s..%s: workorders=%d distinctSN=%d",
            row.period,
            row.startDate,
            row.endDate,
            row.workOrders,
            row.distinctSN,
        )
    tables: dict[str, pd.DataFrame] = {
        "ComparisonSummary": comparisonSummary,
        "FacilityComparison": facility,
        **yieldTables,
        **errorTables,
        **materialTables,
        **nvlinkTables,
    }
    for note in metrics.notes:
        LOGGER.info(note)
    for warning in metrics.warnings:
        LOGGER.warning(warning)

    chartsDir = outputDir / "charts"
    extractionMetrics = loadExtractionMetrics(inputDir)
    reportLabel = ""
    if currentOnly:
        counts = extractionMetrics.get("counts", {})
        actualSn = counts.get(
            "actualDistinctSerialNumbers", counts.get("distinctSerialNumbers", 0)
        )
        selectedSn = counts.get(
            "selectedDistinctSerialNumbers", counts.get("distinctSerialNumbers", 0)
        )
        snCap = counts.get("snCap", 20_000)
        reportLabel = (
            f"Non-ISO 14D: {args.periodStart} through {args.periodEnd} | "
            f"actualSN={actualSn:,} selectedSN={selectedSn:,} snCap={snCap:,}"
        )
    charts = generateCharts(
        tables,
        chartsDir,
        targetWeeks,
        args.topN,
        sensorSampler,
        comboSampler,
        comboMapping,
        extractionMetrics,
        currentOnly=currentOnly,
        reportLabel=reportLabel,
    )
    LOGGER.info(
        "PNG reports: %s; charts=%d elapsed=%.3fs",
        chartsDir,
        len(charts),
        time.perf_counter() - runStarted,
    )
    return chartsDir


def main(argv: Sequence[str] | None = None) -> int:
    parser = buildArgumentParser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    try:
        chartsDir = run(args)
    except Exception as exc:
        LOGGER.error("Report generation failed: %s", exc)
        if args.verbose:
            LOGGER.exception("Details")
        return 1
    print(chartsDir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
