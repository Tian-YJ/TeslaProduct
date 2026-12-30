#!/home/tesla_product/.pyenv/versions/tesla_env_3.10/bin/python
"""Generate a daily Current-versus-Baseline comparison report."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import sqlite3
import statistics
import tempfile
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

LOGGER = logging.getLogger("generateReport")
ROOT = Path(__file__).resolve().parent
CPU_GPU_INDEX = "100"
SENSOR_METRICS = ("GPU_MIN", "gpu_AVG", "GPU_MAX")
COLORS = {"Baseline": "#64748B", "Current": "#2563EB", "bad": "#DC2626", "good": "#059669", "amber": "#D97706"}
CHART_FILES = (
    "00DailyComparisonSummary.png", "01YieldDaily.png", "02YieldOperationComparison.png",
    "03YieldLossComparison.png", "04TestErrorComparison.png", "05MfgErrorComparison.png",
    "06ErrorFacilityComparison.png", "07FacilityCoverageComparison.png",
    "08SensorFacilityComparison.png", "09SensorTrendComparison.png",
    "10MaterialLotComparison.png", "11ComponentLotHeatmap.png",
    "12NvlinkCoverageComparison.png",
)
COMPARISON_FILES = (
    "dailyFactSummary.csv", "sensorBoardFacts.csv", "sensorComparison.csv",
    "errorComparison.csv", "materialComparison.csv", "dataQualitySummary.csv",
)


class MedianAggregate:
    def __init__(self) -> None:
        self.values: list[float] = []

    def step(self, value: Any) -> None:
        if value is None:
            return
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return
        if np.isfinite(numeric):
            self.values.append(numeric)

    def finalize(self) -> float | None:
        return float(statistics.median(self.values)) if self.values else None


def nowIso() -> str:
    return datetime.now().astimezone().isoformat()


def loadJson(path: Path) -> dict[str, Any]:
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise ValueError(f"JSON root must be an object: {path}")
    return loaded


def writeJsonAtomic(path: Path, payload: Mapping[str, Any]) -> None:
    temporary = path.with_suffix(path.suffix + ".part")
    temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def sha256File(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def writeFrameAtomic(frame: pd.DataFrame, path: Path) -> None:
    temporary = path.with_suffix(path.suffix + ".part")
    frame.to_csv(temporary, index=False)
    os.replace(temporary, path)


def readFrame(path: Path, fields: Sequence[str] | None = None) -> pd.DataFrame:
    if not path.exists() or path.stat().st_size == 0:
        return pd.DataFrame(columns=list(fields or ()))
    return pd.read_csv(path, dtype=str, keep_default_na=False, usecols=list(fields) if fields else None)


def iterFrames(path: Path, fields: Sequence[str], chunkSize: int) -> Iterable[pd.DataFrame]:
    if not path.exists() or path.stat().st_size == 0:
        return
    for frame in pd.read_csv(path, dtype=str, keep_default_na=False, usecols=list(fields), chunksize=chunkSize):
        yield frame


def numericSeries(frame: pd.DataFrame, name: str) -> pd.Series:
    return pd.to_numeric(frame[name], errors="coerce")


def savePlaceholder(path: Path, title: str, message: str) -> None:
    figure, axis = plt.subplots(figsize=(14, 7))
    axis.axis("off")
    axis.text(0.5, 0.62, title, ha="center", fontsize=22, fontweight="bold")
    axis.text(0.5, 0.42, message, ha="center", fontsize=13, color="#64748B")
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def saveBarChart(frame: pd.DataFrame, path: Path, title: str, labelColumn: str, valueColumns: Sequence[str], ylabel: str) -> None:
    if frame.empty:
        savePlaceholder(path, title, "No eligible data")
        return
    plot = frame.head(20).copy()
    positions = np.arange(len(plot))
    width = 0.8 / max(1, len(valueColumns))
    figure, axis = plt.subplots(figsize=(max(14, len(plot) * 0.75), 8))
    for index, column in enumerate(valueColumns):
        axis.bar(positions + index * width, pd.to_numeric(plot[column], errors="coerce").fillna(0), width, label=column)
    axis.set_xticks(positions + width * (len(valueColumns) - 1) / 2, plot[labelColumn].astype(str), rotation=40, ha="right")
    axis.set_ylabel(ylabel)
    axis.set_title(title, fontweight="bold")
    axis.grid(axis="y", alpha=0.2)
    axis.legend()
    figure.tight_layout()
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def cohortPath(directory: Path, cohort: str, filename: str) -> Path:
    if cohort != "Current":
        return directory / "baseline" / filename
    currentPath = directory / "current" / filename
    return currentPath if currentPath.exists() else directory / filename


def observedGpuFacts(directory: Path, cohort: str, chunkSize: int) -> pd.DataFrame:
    indexBySn: dict[tuple[str, str, str, str, str], set[str]] = defaultdict(set)
    cpuRows: dict[tuple[str, str, str, str, str], int] = defaultdict(int)
    unknownRows: dict[tuple[str, str, str, str, str], int] = defaultdict(int)
    fields = ["SN", "PN699", "nvpn", "facility", "gpuIndex", "deviceType"]
    for frame in iterFrames(cohortPath(directory, cohort, "gpuMfgInfo.csv"), fields, chunkSize):
        for row in frame.itertuples(index=False):
            key = (cohort, str(row.SN), str(row.PN699), str(row.nvpn), str(row.facility))
            gpuIndex = str(row.gpuIndex).removesuffix(".0")
            if str(row.deviceType) == "GPU" and gpuIndex != CPU_GPU_INDEX:
                indexBySn[key].add(gpuIndex)
            elif str(row.deviceType) == "CPU" or gpuIndex == CPU_GPU_INDEX:
                cpuRows[key] += 1
            else:
                unknownRows[key] += 1
    rows = []
    for key in sorted(set(indexBySn) | set(cpuRows) | set(unknownRows)):
        indices = sorted(indexBySn.get(key, set()), key=lambda value: int(value) if value.lstrip("-").isdigit() else 999999)
        rows.append({
            "cohort": key[0], "SN": key[1], "PN699": key[2], "nvpn": key[3], "facility": key[4],
            "observedGpuCount": len(indices), "observedGpuIndices": ",".join(indices),
            "hasCpuRecord": int(cpuRows.get(key, 0) > 0), "cpuRecordCount": cpuRows.get(key, 0),
            "unknownDeviceRows": unknownRows.get(key, 0),
            "gpuCountStatus": "UNKNOWN" if not indices else "OBSERVED",
        })
    return pd.DataFrame(rows)


def loadSensorsIntoSqlite(connection: sqlite3.Connection, directory: Path, cohort: str, chunkSize: int) -> dict[str, int]:
    fields = [
        "SN", "PN699", "nvpn", "facility", "testStation", "testName", "testSeq",
        "gpuIndex", "deviceType", "testInfoId", "testExecutionKey", "sensorName", *SENSOR_METRICS,
    ]
    insertSql = "INSERT INTO sensor VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
    counts = {"databaseRows": 0, "gpuRows": 0, "cpuRowsExcluded": 0, "unknownRowsExcluded": 0, "validGpuAvg": 0}
    for frame in iterFrames(cohortPath(directory, cohort, "testSensorData.csv"), fields, chunkSize):
        counts["databaseRows"] += len(frame)
        frame = frame.loc[frame["sensorName"].str.casefold() == "gpuavg"].copy()
        normalized = frame["gpuIndex"].str.replace(r"\.0$", "", regex=True)
        cpuMask = (frame["deviceType"] == "CPU") | (normalized == CPU_GPU_INDEX)
        gpuMask = (frame["deviceType"] == "GPU") & (normalized != CPU_GPU_INDEX) & (normalized != "")
        counts["cpuRowsExcluded"] += int(cpuMask.sum())
        counts["unknownRowsExcluded"] += int((~cpuMask & ~gpuMask).sum())
        selected = frame.loc[gpuMask].copy()
        counts["gpuRows"] += len(selected)
        selected["gpuIndex"] = normalized.loc[gpuMask]
        for metric in SENSOR_METRICS:
            selected[metric] = pd.to_numeric(selected[metric], errors="coerce")
        counts["validGpuAvg"] += int(selected["gpu_AVG"].notna().sum())
        records = []
        for row in selected.itertuples(index=False):
            records.append((
                cohort, str(row.SN), str(row.PN699), str(row.nvpn), str(row.facility),
                str(row.testStation), str(row.testName), str(row.testSeq), str(row.gpuIndex),
                str(row.testInfoId), str(row.testExecutionKey),
                None if pd.isna(row.GPU_MIN) else float(row.GPU_MIN),
                None if pd.isna(row.gpu_AVG) else float(row.gpu_AVG),
                None if pd.isna(row.GPU_MAX) else float(row.GPU_MAX),
                1,
            ))
        connection.executemany(insertSql, records)
    connection.commit()
    return counts


def buildSensorFacts(directory: Path, temporaryDirectory: Path, chunkSize: int) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, dict[str, int]]]:
    temporaryDirectory.mkdir(parents=True, exist_ok=True)
    databasePath = temporaryDirectory / "sensorAggregation.sqlite"
    if databasePath.exists():
        databasePath.unlink()
    connection = sqlite3.connect(databasePath)
    connection.create_aggregate("median", 1, MedianAggregate)
    connection.execute("PRAGMA journal_mode=OFF")
    connection.execute("PRAGMA synchronous=OFF")
    connection.execute("PRAGMA temp_store=FILE")
    connection.execute("""
        CREATE TABLE sensor (
            cohort TEXT,SN TEXT,PN699 TEXT,nvpn TEXT,facility TEXT,testStation TEXT,
            testName TEXT,testSeq TEXT,gpuIndex TEXT,testInfoId TEXT,testExecutionKey TEXT,
            GPU_MIN REAL,gpu_AVG REAL,GPU_MAX REAL,rowCount INTEGER
        )
    """)
    quality = {}
    for cohort in ("Baseline", "Current"):
        quality[cohort] = loadSensorsIntoSqlite(connection, directory, cohort, chunkSize)
    connection.execute("CREATE INDEX sensorGroup ON sensor(cohort,SN,PN699,nvpn,facility,testStation,testName,testSeq,gpuIndex)")
    connection.execute("""
        CREATE TABLE gpuLevel AS
        SELECT cohort,SN,PN699,nvpn,facility,testStation,testName,testSeq,gpuIndex,
               COUNT(DISTINCT testInfoId) AS databaseTestRecords,
               COUNT(DISTINCT testExecutionKey) AS testExecutions,
               median(GPU_MIN) AS gpuMinMedian,median(gpu_AVG) AS gpuAvgMedian,
               median(GPU_MAX) AS gpuMaxMedian
        FROM sensor
        GROUP BY cohort,SN,PN699,nvpn,facility,testStation,testName,testSeq,gpuIndex
    """)
    boardFacts = pd.read_sql_query("""
        SELECT cohort,SN,PN699,nvpn,facility,testStation,testName,testSeq,
               COUNT(DISTINCT gpuIndex) AS observedGpuCount,
               SUM(databaseTestRecords) AS databaseTestRecords,
               SUM(testExecutions) AS testExecutions,
               MIN(gpuMinMedian) AS boardGpuMin,
               median(gpuAvgMedian) AS boardGpuAvg,
               MAX(gpuMaxMedian) AS boardGpuMax
        FROM gpuLevel
        GROUP BY cohort,SN,PN699,nvpn,facility,testStation,testName,testSeq
    """, connection)
    connection.close()
    try:
        databasePath.unlink()
        temporaryDirectory.rmdir()
    except OSError:
        pass
    if boardFacts.empty:
        return boardFacts, pd.DataFrame(), quality
    longFacts = boardFacts.melt(
        id_vars=["cohort", "SN", "PN699", "nvpn", "facility", "testStation", "testName", "testSeq", "observedGpuCount", "databaseTestRecords", "testExecutions"],
        value_vars=["boardGpuMin", "boardGpuAvg", "boardGpuMax"],
        var_name="metric", value_name="value",
    ).dropna(subset=["value"])
    summary = longFacts.groupby(
        ["cohort", "PN699", "nvpn", "facility", "testStation", "testName", "testSeq", "metric"],
        dropna=False,
    ).agg(
        boardCount=("SN", "nunique"), sampleCount=("value", "size"), median=("value", "median"),
        mean=("value", "mean"), p05=("value", lambda values: values.quantile(0.05)),
        p95=("value", lambda values: values.quantile(0.95)),
    ).reset_index()
    keys = ["PN699", "nvpn", "facility", "testStation", "testName", "testSeq", "metric"]
    baseline = summary[summary["cohort"] == "Baseline"].drop(columns="cohort").add_prefix("baseline")
    current = summary[summary["cohort"] == "Current"].drop(columns="cohort").add_prefix("current")
    baseline.rename(columns={f"baseline{key}": key for key in keys}, inplace=True)
    current.rename(columns={f"current{key}": key for key in keys}, inplace=True)
    comparison = baseline.merge(current, on=keys, how="outer")
    comparison.rename(columns={
        "baselineboardCount": "baselineBoardCount",
        "baselinesampleCount": "baselineSampleCount",
        "baselinemedian": "baselineMedian",
        "baselinemean": "baselineMean",
        "baselinep05": "baselineP05",
        "baselinep95": "baselineP95",
        "currentboardCount": "currentBoardCount",
        "currentsampleCount": "currentSampleCount",
        "currentmedian": "currentMedian",
        "currentmean": "currentMean",
        "currentp05": "currentP05",
        "currentp95": "currentP95",
    }, inplace=True)
    comparison["status"] = np.select(
        [comparison["baselineBoardCount"].notna() & comparison["currentBoardCount"].notna(), comparison["currentBoardCount"].notna()],
        ["CONTINUING", "NEW"], default="EXITED",
    )
    comparison["medianDrift"] = comparison["currentMedian"] - comparison["baselineMedian"]
    comparison["p95Drift"] = comparison["currentP95"] - comparison["baselineP95"]
    return boardFacts, comparison, quality


def aggregateErrors(directory: Path, chunkSize: int) -> pd.DataFrame:
    eventCounts: dict[tuple[str, str, str, str, str, str], int] = defaultdict(int)
    boardSets: dict[tuple[str, str, str, str, str, str], set[str]] = defaultdict(set)
    specifications = (
        ("MFG", "gpuMfgInfo.csv", "errorCode"),
        ("Test", "testInfo.csv", "testErrorCode"),
    )
    for cohort in ("Baseline", "Current"):
        for source, filename, errorColumn in specifications:
            fields = ["SN", "PN699", "nvpn", "facility", errorColumn]
            for frame in iterFrames(cohortPath(directory, cohort, filename), fields, chunkSize):
                errors = frame[(frame[errorColumn] != "") & (frame[errorColumn] != "0")].copy()
                if errors.empty:
                    continue
                for row in errors.itertuples(index=False):
                    key = (cohort, source, str(row.PN699), str(row.nvpn), str(row.facility), str(getattr(row, errorColumn)))
                    eventCounts[key] += 1
                    boardSets[key].add(str(row.SN))
    allErrors = pd.DataFrame([
        {
            "cohort": key[0], "source": key[1], "PN699": key[2], "nvpn": key[3],
            "facility": key[4], "errorCode": key[5], "errorEvents": count,
            "errorBoards": len(boardSets[key]),
        }
        for key, count in eventCounts.items()
    ], columns=["cohort", "source", "PN699", "nvpn", "facility", "errorCode", "errorEvents", "errorBoards"])
    keys = ["source", "PN699", "nvpn", "facility", "errorCode"]
    baseline = allErrors[allErrors["cohort"] == "Baseline"].drop(columns="cohort").add_prefix("baseline")
    current = allErrors[allErrors["cohort"] == "Current"].drop(columns="cohort").add_prefix("current")
    baseline.rename(columns={f"baseline{key}": key for key in keys}, inplace=True)
    current.rename(columns={f"current{key}": key for key in keys}, inplace=True)
    result = baseline.merge(current, on=keys, how="outer")
    for name in ("baselineerrorEvents", "baselineerrorBoards", "currenterrorEvents", "currenterrorBoards"):
        if name not in result:
            result[name] = 0
        result[name] = pd.to_numeric(result[name], errors="coerce").fillna(0).astype(int)
    result["eventDelta"] = result["currenterrorEvents"] - result["baselineerrorEvents"]
    return result


def aggregateMaterials(directory: Path, chunkSize: int) -> pd.DataFrame:
    boardSets: dict[tuple[str, str, str, str, str, str, str], set[str]] = defaultdict(set)
    fields = ["SN", "PN699", "nvpn", "facility", "componentPN", "dateCode", "lotCode"]
    for cohort in ("Baseline", "Current"):
        for frame in iterFrames(cohortPath(directory, cohort, "material.csv"), fields, chunkSize):
            valid = frame[(frame["componentPN"] != "") & (frame["lotCode"] != "")]
            if valid.empty:
                continue
            for row in valid.itertuples(index=False):
                key = (cohort, str(row.PN699), str(row.nvpn), str(row.facility), str(row.componentPN), str(row.dateCode), str(row.lotCode))
                boardSets[key].add(str(row.SN))
    allMaterials = pd.DataFrame([
        {
            "cohort": key[0], "PN699": key[1], "nvpn": key[2], "facility": key[3],
            "componentPN": key[4], "dateCode": key[5], "lotCode": key[6],
            "boardCount": len(serialNumbers),
        }
        for key, serialNumbers in boardSets.items()
    ])
    if allMaterials.empty:
        return pd.DataFrame(columns=["PN699", "nvpn", "facility", "componentPN", "dateCode", "lotCode", "baselineBoardCount", "currentBoardCount", "boardDelta"])
    keys = ["PN699", "nvpn", "facility", "componentPN", "dateCode", "lotCode"]
    result = allMaterials.pivot_table(index=keys, columns="cohort", values="boardCount", aggfunc="sum", fill_value=0).reset_index()
    result.rename(columns={"Baseline": "baselineBoardCount", "Current": "currentBoardCount"}, inplace=True)
    for name in ("baselineBoardCount", "currentBoardCount"):
        if name not in result:
            result[name] = 0
    result["boardDelta"] = result["currentBoardCount"] - result["baselineBoardCount"]
    return result.sort_values("currentBoardCount", ascending=False)


def coverageSummary(directory: Path, cohort: str, gpuFacts: pd.DataFrame, sensorQuality: Mapping[str, int]) -> pd.DataFrame:
    cohortRows = readFrame(cohortPath(directory, cohort, "workOrderSN.csv"))
    if cohortRows.empty:
        return pd.DataFrame()
    totalByKey = cohortRows.groupby(["PN699", "nvpn", "facility"], dropna=False)["SN"].nunique().rename("distinctSN").reset_index()
    facts = (("material.csv", "materialCoverage"), ("gpuMfgInfo.csv", "mfgCoverage"), ("testInfo.csv", "testCoverage"))
    result = totalByKey
    for filename, outputName in facts:
        coveredSets: dict[tuple[str, str, str], set[str]] = defaultdict(set)
        for frame in iterFrames(cohortPath(directory, cohort, filename), ["SN", "PN699", "nvpn", "facility"], 100_000):
            for row in frame.itertuples(index=False):
                coveredSets[(str(row.PN699), str(row.nvpn), str(row.facility))].add(str(row.SN))
        covered = pd.DataFrame([
            {"PN699": key[0], "nvpn": key[1], "facility": key[2], "covered": len(serialNumbers)}
            for key, serialNumbers in coveredSets.items()
        ], columns=["PN699", "nvpn", "facility", "covered"])
        result = result.merge(covered, on=["PN699", "nvpn", "facility"], how="left")
        result[outputName] = result["covered"].fillna(0) / result["distinctSN"].replace(0, np.nan)
        result.drop(columns="covered", inplace=True)
    observed = gpuFacts.groupby(["PN699", "nvpn", "facility"], dropna=False).agg(observedGpuBoards=("SN", "nunique"), medianObservedGpuCount=("observedGpuCount", "median"), cpuBoards=("hasCpuRecord", "sum")).reset_index() if not gpuFacts.empty else pd.DataFrame()
    if not observed.empty:
        result = result.merge(observed, on=["PN699", "nvpn", "facility"], how="left")
    result.insert(0, "cohort", cohort)
    result["sensorDatabaseRows"] = int(sensorQuality.get("databaseRows", 0))
    result["sensorGpuRows"] = int(sensorQuality.get("gpuRows", 0))
    result["sensorCpuRowsExcluded"] = int(sensorQuality.get("cpuRowsExcluded", 0))
    return result


def yieldFacts(directory: Path) -> pd.DataFrame:
    frames = []
    for cohort in ("Baseline", "Current"):
        frame = readFrame(cohortPath(directory, cohort, "Yield.csv"))
        if frame.empty:
            continue
        for column in ("firstPassYield", "AdjustedPassYield", "LastPassYield", "InputUnit", "OutputUnit"):
            frame[column] = pd.to_numeric(frame[column], errors="coerce")
        frame["cohort"] = cohort
        frames.append(frame)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def chartSummary(path: Path, reportDate: str, dailySummary: pd.DataFrame, manifest: Mapping[str, Any], quality: pd.DataFrame) -> None:
    figure, axis = plt.subplots(figsize=(16, 9))
    axis.axis("off")
    axis.text(0.02, 0.94, f"Parametric Healthy Daily Comparison — {reportDate}", fontsize=24, fontweight="bold")
    axis.text(0.02, 0.88, "Current facts compared with rolling latest-20K same-product baseline", fontsize=13, color="#475569")
    currentSn = int(manifest.get("currentDistinctSN", 0))
    baselineSn = int(manifest.get("baselineDistinctSN", 0))
    workorders = len(manifest.get("workOrders", manifest.get("newWorkOrders", [])))
    cpuExcluded = int(quality.loc[quality["cohort"] == "Current", "sensorCpuRowsExcluded"].sum()) if not quality.empty else 0
    cards = [("WorkOrders", workorders), ("Current SN", currentSn), ("Baseline SN", baselineSn), ("CPU Sensor Rows Excluded", cpuExcluded)]
    for index, (label, value) in enumerate(cards):
        left = 0.02 + index * 0.24
        axis.add_patch(plt.Rectangle((left, 0.67), 0.21, 0.14, facecolor="#F8FAFC", edgecolor="#CBD5E1"))
        axis.text(left + 0.02, 0.76, f"{value:,}", fontsize=24, fontweight="bold", color="#0F172A")
        axis.text(left + 0.02, 0.70, label, fontsize=11, color="#475569")
    axis.text(0.02, 0.58, "Confirmed rules", fontsize=15, fontweight="bold")
    rules = [
        "Product comparison key: PN699 + nvpn + facility",
        "Current: all actual SN; analysis starts after every new WorkOrder reaches 80% tested-SN coverage",
        "Baseline: newest distinct 20,000 SN per product key; use all when history is insufficient",
        "gpuIndex=100 is CPU: retained in raw facts and excluded from all GPU statistics and charts",
        "No process-relative time window is applied to material, MFG, testInfo, or Sensor facts",
    ]
    for index, rule in enumerate(rules):
        axis.text(0.04, 0.52 - index * 0.065, f"• {rule}", fontsize=12, color="#1E293B")
    figure.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartYield(yieldFrame: pd.DataFrame, reportDirectory: Path) -> None:
    if yieldFrame.empty:
        savePlaceholder(reportDirectory / "01YieldDaily.png", "Daily Yield", "No Yield data")
        savePlaceholder(reportDirectory / "02YieldOperationComparison.png", "Yield Operation Comparison", "No Yield data")
        savePlaceholder(reportDirectory / "03YieldLossComparison.png", "Yield Loss Comparison", "No Yield data")
        return
    operation = yieldFrame.groupby(["cohort", "Operation"], dropna=False).agg(firstPassYield=("firstPassYield", "median"), adjustedPassYield=("AdjustedPassYield", "median"), lastPassYield=("LastPassYield", "median"), inputUnit=("InputUnit", "sum"), outputUnit=("OutputUnit", "sum")).reset_index()
    daily = operation.groupby("cohort", as_index=False).agg(firstPassYield=("firstPassYield", "median"), adjustedPassYield=("adjustedPassYield", "median"), lastPassYield=("lastPassYield", "median"))
    saveBarChart(daily.assign(label=daily["cohort"]), reportDirectory / "01YieldDaily.png", "01 Yield Daily — Baseline vs Current", "label", ["firstPassYield", "adjustedPassYield", "lastPassYield"], "Yield")
    pivot = operation.pivot_table(index="Operation", columns="cohort", values="firstPassYield", aggfunc="median").reset_index().fillna(0)
    for cohort in ("Baseline", "Current"):
        if cohort not in pivot:
            pivot[cohort] = 0
    saveBarChart(pivot.sort_values("Current", ascending=False), reportDirectory / "02YieldOperationComparison.png", "02 FPY by Operation", "Operation", ["Baseline", "Current"], "Median FPY")
    loss = operation.copy()
    loss["yieldLoss"] = (loss["inputUnit"] - loss["outputUnit"]).clip(lower=0)
    lossPivot = loss.pivot_table(index="Operation", columns="cohort", values="yieldLoss", aggfunc="sum").reset_index().fillna(0)
    for cohort in ("Baseline", "Current"):
        if cohort not in lossPivot:
            lossPivot[cohort] = 0
    saveBarChart(lossPivot.sort_values("Current", ascending=False), reportDirectory / "03YieldLossComparison.png", "03 Yield Loss by Operation", "Operation", ["Baseline", "Current"], "Boards")


def chartErrors(errors: pd.DataFrame, reportDirectory: Path) -> None:
    for source, filename, title in (("Test", "04TestErrorComparison.png", "04 Test Error Comparison"), ("MFG", "05MfgErrorComparison.png", "05 MFG Error Comparison")):
        selected = errors[errors["source"] == source].copy() if not errors.empty else pd.DataFrame()
        if selected.empty:
            savePlaceholder(reportDirectory / filename, title, "No non-zero errors")
            continue
        selected["label"] = selected["errorCode"].astype(str) + " | " + selected["facility"].astype(str)
        selected.sort_values("currenterrorEvents", ascending=False, inplace=True)
        saveBarChart(selected, reportDirectory / filename, title, "label", ["baselineerrorEvents", "currenterrorEvents"], "Error events")
    if errors.empty:
        savePlaceholder(reportDirectory / "06ErrorFacilityComparison.png", "06 Error Facility Comparison", "No non-zero errors")
        return
    facility = errors.groupby("facility", as_index=False)[["baselineerrorEvents", "currenterrorEvents"]].sum().sort_values("currenterrorEvents", ascending=False)
    saveBarChart(facility, reportDirectory / "06ErrorFacilityComparison.png", "06 Errors by Facility", "facility", ["baselineerrorEvents", "currenterrorEvents"], "Error events")


def chartCoverage(summary: pd.DataFrame, reportDirectory: Path) -> None:
    if summary.empty:
        savePlaceholder(reportDirectory / "07FacilityCoverageComparison.png", "07 Facility Coverage", "No coverage data")
        return
    data = summary.groupby(["cohort", "facility"], as_index=False)[["materialCoverage", "mfgCoverage", "testCoverage"]].mean()
    data["coverage"] = data[["materialCoverage", "mfgCoverage", "testCoverage"]].mean(axis=1) * 100
    pivot = data.pivot_table(index="facility", columns="cohort", values="coverage", aggfunc="mean").reset_index().fillna(0)
    for cohort in ("Baseline", "Current"):
        if cohort not in pivot:
            pivot[cohort] = 0
    saveBarChart(pivot, reportDirectory / "07FacilityCoverageComparison.png", "07 Facility Fact Coverage", "facility", ["Baseline", "Current"], "Coverage (%)")


def chartSensors(boardFacts: pd.DataFrame, comparison: pd.DataFrame, reportDirectory: Path) -> None:
    if boardFacts.empty:
        savePlaceholder(reportDirectory / "08SensorFacilityComparison.png", "08 Sensor Facility Comparison", "No valid GPU Sensor data")
        savePlaceholder(reportDirectory / "09SensorTrendComparison.png", "09 Sensor Baseline/Current Trend", "No valid GPU Sensor data")
        return
    longFacts = boardFacts.melt(
        id_vars=["cohort", "SN", "PN699", "nvpn", "facility", "testStation", "testName", "testSeq"],
        value_vars=["boardGpuMin", "boardGpuAvg", "boardGpuMax"], var_name="metric", value_name="value",
    ).dropna(subset=["value"])
    topCondition = comparison[comparison["status"] == "CONTINUING"].sort_values("currentBoardCount", ascending=False).head(1)
    if topCondition.empty:
        savePlaceholder(reportDirectory / "08SensorFacilityComparison.png", "08 Sensor Facility Comparison", "No matched Baseline/Current condition")
        savePlaceholder(reportDirectory / "09SensorTrendComparison.png", "09 Sensor Baseline/Current Trend", "No matched Baseline/Current condition")
        return
    condition = topCondition.iloc[0]
    mask = np.ones(len(longFacts), dtype=bool)
    for field in ("PN699", "nvpn", "testStation", "testName", "testSeq", "metric"):
        mask &= longFacts[field].astype(str).to_numpy() == str(condition[field])
    selected = longFacts.loc[mask].copy()
    figure, axis = plt.subplots(figsize=(max(14, selected["facility"].nunique() * 2.5), 8))
    labels, values, colors = [], [], []
    for facility in sorted(selected["facility"].unique()):
        for cohort in ("Baseline", "Current"):
            sample = selected[(selected["facility"] == facility) & (selected["cohort"] == cohort)]["value"].to_numpy(dtype=float)
            if sample.size:
                labels.append(f"{facility}\n{cohort}")
                values.append(sample)
                colors.append(COLORS[cohort])
    artists = axis.boxplot(values, labels=labels, showfliers=False, patch_artist=True) if values else None
    if artists:
        for patch, color in zip(artists["boxes"], colors):
            patch.set_facecolor(color)
            patch.set_alpha(0.65)
    axis.set_title("08 Same Product/Test Across Facilities — Baseline vs Current", fontweight="bold")
    axis.grid(axis="y", alpha=0.2)
    figure.tight_layout()
    figure.savefig(reportDirectory / "08SensorFacilityComparison.png", dpi=160, bbox_inches="tight")
    plt.close(figure)
    selected["group"] = selected["facility"].astype(str) + " | " + selected["cohort"].astype(str)
    medians = selected.groupby("group", as_index=False)["value"].median().sort_values("value", ascending=False)
    saveBarChart(medians, reportDirectory / "09SensorTrendComparison.png", "09 Same Facility/Product Baseline vs Current", "group", ["value"], str(condition["metric"]))


def chartMaterials(materials: pd.DataFrame, reportDirectory: Path) -> None:
    if materials.empty:
        savePlaceholder(reportDirectory / "10MaterialLotComparison.png", "10 Material Lot Comparison", "No material facts")
        savePlaceholder(reportDirectory / "11ComponentLotHeatmap.png", "11 Component/Lot Heatmap", "No material facts")
        return
    data = materials.head(20).copy()
    data["label"] = data["componentPN"].astype(str) + " | " + data["lotCode"].astype(str)
    saveBarChart(data, reportDirectory / "10MaterialLotComparison.png", "10 Material Lot Board Counts", "label", ["baselineBoardCount", "currentBoardCount"], "Distinct boards")
    pivot = data.pivot_table(index="componentPN", columns="lotCode", values="currentBoardCount", aggfunc="sum", fill_value=0)
    figure, axis = plt.subplots(figsize=(max(12, len(pivot.columns) * 0.8), max(6, len(pivot.index) * 0.6)))
    image = axis.imshow(pivot.to_numpy(dtype=float), aspect="auto", cmap="Blues")
    axis.set_xticks(range(len(pivot.columns)), pivot.columns, rotation=40, ha="right")
    axis.set_yticks(range(len(pivot.index)), pivot.index)
    axis.set_title("11 Current Component/Lot Board Coverage", fontweight="bold")
    figure.colorbar(image, ax=axis, label="Boards")
    figure.tight_layout()
    figure.savefig(reportDirectory / "11ComponentLotHeatmap.png", dpi=160, bbox_inches="tight")
    plt.close(figure)


def chartNvlink(directory: Path, reportDirectory: Path, chunkSize: int) -> None:
    rows = []
    for cohort in ("Baseline", "Current"):
        workorders = readFrame(cohortPath(directory, cohort, "workOrderSN.csv"), ["SN", "facility"])
        total = workorders.groupby("facility")["SN"].nunique() if not workorders.empty else pd.Series(dtype=float)
        coveredSns: dict[str, set[str]] = defaultdict(set)
        for frame in iterFrames(
            cohortPath(directory, cohort, "GpuMfgNvlink.csv"),
            ["SN", "facility"],
            chunkSize,
        ):
            for facility, group in frame.groupby("facility"):
                coveredSns[str(facility)].update(group["SN"].astype(str))
        for facility, count in total.items():
            coveredCount = len(coveredSns.get(str(facility), set()))
            rows.append({"cohort": cohort, "facility": facility, "coverage": coveredCount / count * 100 if count else 0})
    frame = pd.DataFrame(rows)
    if frame.empty:
        savePlaceholder(reportDirectory / "12NvlinkCoverageComparison.png", "12 NVLink Coverage", "No cohort facts")
        return
    pivot = frame.pivot_table(index="facility", columns="cohort", values="coverage", aggfunc="mean").reset_index().fillna(0)
    for cohort in ("Baseline", "Current"):
        if cohort not in pivot:
            pivot[cohort] = 0
    saveBarChart(pivot, reportDirectory / "12NvlinkCoverageComparison.png", "12 NVLink Coverage", "facility", ["Baseline", "Current"], "Coverage (%)")


def writeWorkbook(directory: Path, frames: Mapping[str, pd.DataFrame]) -> Path:
    path = directory / "ParametricHealthy.xlsx"
    temporary = path.with_suffix(".xlsx.part")
    with pd.ExcelWriter(temporary, engine="openpyxl") as writer:
        for name, frame in frames.items():
            frame.head(1_048_575).to_excel(writer, sheet_name=name[:31], index=False)
    os.replace(temporary, path)
    return path


def runReport(args: argparse.Namespace) -> int:
    directory = args.input_directory.resolve()
    manifestPath = directory / "extractionManifest.json"
    if not manifestPath.exists():
        raise FileNotFoundError(f"Missing extraction manifest: {manifestPath}")
    extractionManifest = loadJson(manifestPath)
    if extractionManifest.get("status") != "complete":
        raise RuntimeError("Extraction is not complete")
    reportDirectory = directory / "report"
    reportDirectory.mkdir(parents=True, exist_ok=True)
    gpuFacts = pd.concat([
        observedGpuFacts(directory, "Baseline", args.chunk_size),
        observedGpuFacts(directory, "Current", args.chunk_size),
    ], ignore_index=True)
    boardFacts, sensorComparison, sensorQuality = buildSensorFacts(directory, directory / ".reportTemporary", args.chunk_size)
    qualityFrames = []
    for cohort in ("Baseline", "Current"):
        cohortGpuFacts = gpuFacts[gpuFacts["cohort"] == cohort] if not gpuFacts.empty else pd.DataFrame()
        qualityFrames.append(coverageSummary(directory, cohort, cohortGpuFacts, sensorQuality.get(cohort, {})))
    quality = pd.concat([frame for frame in qualityFrames if not frame.empty], ignore_index=True) if any(not frame.empty for frame in qualityFrames) else pd.DataFrame()
    errors = aggregateErrors(directory, args.chunk_size)
    materials = aggregateMaterials(directory, args.chunk_size)
    yieldFrame = yieldFacts(directory)
    summary = quality.copy()
    writeFrameAtomic(summary, directory / "dailyFactSummary.csv")
    writeFrameAtomic(boardFacts, directory / "sensorBoardFacts.csv")
    writeFrameAtomic(sensorComparison, directory / "sensorComparison.csv")
    writeFrameAtomic(errors, directory / "errorComparison.csv")
    writeFrameAtomic(materials, directory / "materialComparison.csv")
    writeFrameAtomic(quality, directory / "dataQualitySummary.csv")
    reportDate = str(extractionManifest.get("reportDate") or directory.name)
    chartSummary(reportDirectory / "00DailyComparisonSummary.png", reportDate, summary, extractionManifest, quality)
    chartYield(yieldFrame, reportDirectory)
    chartErrors(errors, reportDirectory)
    chartCoverage(summary, reportDirectory)
    chartSensors(boardFacts, sensorComparison, reportDirectory)
    chartMaterials(materials, reportDirectory)
    chartNvlink(directory, reportDirectory, args.chunk_size)
    workbook = writeWorkbook(directory, {
        "DailySummary": summary, "SensorBoardFacts": boardFacts,
        "SensorComparison": sensorComparison, "ErrorComparison": errors,
        "MaterialComparison": materials, "DataQuality": quality,
    })
    outputs = [directory / name for name in COMPARISON_FILES] + [reportDirectory / name for name in CHART_FILES] + [workbook]
    reportManifest = {
        "schemaVersion": "2.0", "status": "complete", "reportDate": reportDate,
        "generatedAt": nowIso(), "sourceExtractionManifest": sha256File(manifestPath),
        "reportMode": extractionManifest.get("reportMode"),
        "revision": extractionManifest.get("revision", 1),
        "revisionReason": extractionManifest.get("revisionReason", "initialReport"),
        "isLateRevision": extractionManifest.get("isLateRevision", False),
        "noBusinessData": extractionManifest.get("noBusinessData", False),
        "sensorRule": "testInfoId counts database rows; testExecutionKey identifies parsed executions; retests use per-GPU median",
        "boardAggregation": {"boardGpuMin": "minimum of per-GPU retest medians", "boardGpuAvg": "median of per-GPU retest medians", "boardGpuMax": "maximum of per-GPU retest medians"},
        "cpuRule": "gpuIndex=100 excluded from all GPU board facts, comparisons, and charts",
        "files": {str(path.relative_to(directory)): {"bytes": path.stat().st_size, "sha256": sha256File(path)} for path in outputs},
    }
    writeJsonAtomic(directory / "reportManifest.json", reportManifest)
    LOGGER.info("Report complete: %s", directory)
    return 0


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input_directory", nargs="?", type=Path, default=ROOT / date.today().isoformat())
    parser.add_argument("--chunk-size", type=int, default=100_000)
    parser.add_argument("--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = buildParser().parse_args(argv)
    logging.basicConfig(level=getattr(logging, args.log_level), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        return runReport(args)
    except Exception:
        LOGGER.exception("Daily report generation failed")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
