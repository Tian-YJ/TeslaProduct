#!/home/tesla_product/.pyenv/versions/tesla_env_3.10/bin/python
"""Keep the daily extraction and report pipeline alive with safe retries."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import logging
import os
import signal
import subprocess
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence

LOGGER = logging.getLogger("keepAliveTask")
ROOT = Path(__file__).resolve().parent
SCRIPT_DIRECTORY = Path(__file__).resolve().parent
STOP_REQUESTED = False


def nowIso() -> str:
    return datetime.now().astimezone().isoformat()


def loadJson(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    loaded = json.loads(path.read_text(encoding="utf-8"))
    return loaded if isinstance(loaded, dict) else {}


def writeJsonAtomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".part")
    temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def handleSignal(signalNumber: int, frame: Any) -> None:
    global STOP_REQUESTED
    STOP_REQUESTED = True
    LOGGER.info("Received signal %d; stopping after the current subprocess", signalNumber)


def runCommand(command: Sequence[str], timeoutSeconds: int) -> int:
    LOGGER.info("Run: %s", " ".join(command))
    completed = subprocess.run(list(command), cwd=ROOT, check=False, timeout=timeoutSeconds or None)
    return int(completed.returncode)


def reportComplete(outputDirectory: Path) -> bool:
    manifestPath = outputDirectory / "reportManifest.json"
    return manifestPath.exists() and loadJson(manifestPath).get("status") == "complete"


def fileSha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def watchExistingOutput(args: argparse.Namespace, heartbeatPath: Path, targetDate: str) -> str:
    outputDirectory = (args.output_root / targetDate).resolve()
    extractionManifestPath = outputDirectory / "extractionManifest.json"
    extractionManifest = loadJson(extractionManifestPath)
    if extractionManifest.get("status") != "complete":
        raise RuntimeError(f"Complete extraction manifest not found: {extractionManifestPath}")
    extractionManifestSha256 = fileSha256(extractionManifestPath)
    reportManifest = loadJson(outputDirectory / "reportManifest.json")
    reportIsCurrent = (
        reportManifest.get("status") == "complete"
        and reportManifest.get("revision") == extractionManifest.get("revision")
        and reportManifest.get("sourceExtractionManifest") == extractionManifestSha256
    )
    if reportIsCurrent and not args.force_report:
        writeJsonAtomic(heartbeatPath, {
            "pid": os.getpid(), "status": "complete", "mode": "watchExistingOutput",
            "targetDate": targetDate, "revision": extractionManifest.get("revision"),
            "outputDirectory": str(outputDirectory), "updatedAt": nowIso(),
        })
        return "complete"
    writeJsonAtomic(heartbeatPath, {
        "pid": os.getpid(), "status": "reporting", "mode": "watchExistingOutput",
        "targetDate": targetDate, "revision": extractionManifest.get("revision"),
        "outputDirectory": str(outputDirectory), "updatedAt": nowIso(),
    })
    reportCommand = [
        args.python, str(SCRIPT_DIRECTORY / "generateReport.py"), str(outputDirectory),
        "--chunk-size", str(args.chunk_size), "--log-level", args.log_level,
    ]
    reportCode = runCommand(reportCommand, args.command_timeout)
    if reportCode != 0:
        raise RuntimeError(f"Report generation exited with code {reportCode}")
    writeJsonAtomic(heartbeatPath, {
        "pid": os.getpid(), "status": "complete", "mode": "watchExistingOutput",
        "targetDate": targetDate, "revision": extractionManifest.get("revision"),
        "outputDirectory": str(outputDirectory), "updatedAt": nowIso(),
    })
    return "complete"


def runCycle(args: argparse.Namespace, stateDirectory: Path, heartbeatPath: Path, targetDate: str | None = None, businessDateReport: bool = False) -> str:
    targetDate = targetDate or args.target_date or date.today().isoformat()
    if args.watch_existing_output:
        return watchExistingOutput(args, heartbeatPath, targetDate)
    extractionCommand = [
        args.python, str(SCRIPT_DIRECTORY / "extractDataTask.py"),
        "--target-date", targetDate,
        "--output-root", str(args.output_root),
        "--state-directory", str(stateDirectory),
        "--baseline-cap", str(args.baseline_cap),
        "--progress-threshold", str(args.progress_threshold),
        "--batch-size", str(args.batch_size),
        "--log-level", args.log_level,
    ]
    for workorder in args.workorder:
        extractionCommand.extend(["--workorder", workorder])
    if businessDateReport:
        extractionCommand.append("--business-date-report")
    if args.force_extraction or businessDateReport:
        extractionCommand.append("--force")
    writeJsonAtomic(heartbeatPath, {
        "pid": os.getpid(), "status": "extracting", "targetDate": targetDate,
        "cycleStartedAt": nowIso(), "updatedAt": nowIso(),
    })
    extractionCode = runCommand(extractionCommand, args.command_timeout)
    lastRun = loadJson(stateDirectory / "lastExtractionRun.json")
    extractionStatus = str(lastRun.get("status") or "unknown")
    if extractionCode == 3 or extractionStatus == "waitingForEightyPercent":
        writeJsonAtomic(heartbeatPath, {
            "pid": os.getpid(), "status": "waitingForEightyPercent", "targetDate": targetDate,
            "progress": lastRun.get("progress", []), "updatedAt": nowIso(),
        })
        return "waitingForEightyPercent"
    if extractionCode != 0:
        raise RuntimeError(f"Extraction exited with code {extractionCode}")
    if extractionStatus == "noNewWorkOrder":
        writeJsonAtomic(heartbeatPath, {
            "pid": os.getpid(), "status": "idleNoNewWorkOrder", "targetDate": targetDate,
            "updatedAt": nowIso(),
        })
        return "idleNoNewWorkOrder"
    outputValue = lastRun.get("outputDirectory")
    if not outputValue:
        raise RuntimeError("Extraction completed without outputDirectory in lastExtractionRun.json")
    outputDirectory = Path(str(outputValue)).resolve()
    if reportComplete(outputDirectory) and not args.force_report:
        writeJsonAtomic(heartbeatPath, {
            "pid": os.getpid(), "status": "complete", "targetDate": targetDate,
            "outputDirectory": str(outputDirectory), "updatedAt": nowIso(),
        })
        return "complete"
    writeJsonAtomic(heartbeatPath, {
        "pid": os.getpid(), "status": "reporting", "targetDate": targetDate,
        "outputDirectory": str(outputDirectory), "updatedAt": nowIso(),
    })
    reportCommand = [
        args.python, str(SCRIPT_DIRECTORY / "generateReport.py"), str(outputDirectory),
        "--chunk-size", str(args.chunk_size), "--log-level", args.log_level,
    ]
    reportCode = runCommand(reportCommand, args.command_timeout)
    if reportCode != 0:
        raise RuntimeError(f"Report generation exited with code {reportCode}")
    writeJsonAtomic(heartbeatPath, {
        "pid": os.getpid(), "status": "complete", "targetDate": targetDate,
        "outputDirectory": str(outputDirectory), "updatedAt": nowIso(),
    })
    return "complete"



def reconciliationDates(args: argparse.Namespace) -> list[date]:
    today = date.today()
    if args.reconcile_from:
        startDate = date.fromisoformat(args.reconcile_from)
    elif args.reconcile_lookback_days:
        startDate = today - timedelta(days=args.reconcile_lookback_days - 1)
    else:
        return []
    endDate = date.fromisoformat(args.reconcile_through) if args.reconcile_through else today
    if endDate < startDate:
        raise ValueError("reconcile-through must be on or after reconcile-from")
    if endDate > today:
        raise ValueError("reconcile-through cannot be in the future")
    return [startDate + timedelta(days=offset) for offset in range((endDate - startDate).days + 1)]


def runRequestedCycle(args: argparse.Namespace, stateDirectory: Path, heartbeatPath: Path) -> str:
    businessDates = reconciliationDates(args)
    if not businessDates:
        return runCycle(args, stateDirectory, heartbeatPath)
    results = []
    for businessDate in businessDates:
        if STOP_REQUESTED:
            break
        targetDate = businessDate.isoformat()
        try:
            status = runCycle(args, stateDirectory, heartbeatPath, targetDate, True)
            lastRun = loadJson(stateDirectory / "lastExtractionRun.json")
            results.append({
                "reportDate": targetDate, "status": status,
                "dataChanged": lastRun.get("dataChanged"), "revision": lastRun.get("revision"),
                "revisionReason": lastRun.get("revisionReason"), "workOrderCount": lastRun.get("workOrderCount"),
                "sourceWorkOrderCount": lastRun.get("sourceWorkOrderCount"),
                "addedWorkOrders": lastRun.get("addedWorkOrders", []),
                "removedWorkOrders": lastRun.get("removedWorkOrders", []),
                "lateWorkOrders": lastRun.get("lateWorkOrders", []),
                "noBusinessData": lastRun.get("noBusinessData", False),
                "outputDirectory": lastRun.get("outputDirectory"),
                "pendingWorkOrders": lastRun.get("pendingWorkOrders", []),
                "missingProcessWorkOrders": lastRun.get("missingProcessWorkOrders", []),
            })
        except Exception as error:
            LOGGER.exception("Business-date report failed for %s", targetDate)
            results.append({"reportDate": targetDate, "status": "error", "error": str(error)})
    if any(result["status"] == "error" for result in results):
        summaryStatus = "error"
    elif any(result["status"] == "waitingForEightyPercent" for result in results):
        summaryStatus = "waitingForEightyPercent"
    else:
        summaryStatus = "complete"
    summary = {
        "status": summaryStatus, "generatedAt": nowIso(),
        "fromDate": businessDates[0].isoformat(), "throughDate": businessDates[-1].isoformat(),
        "datesRequested": len(businessDates), "datesProcessed": len(results), "results": results,
    }
    writeJsonAtomic(stateDirectory / "dailyReportTaskSummary.json", summary)
    writeJsonAtomic(heartbeatPath, {"pid": os.getpid(), **summary, "updatedAt": nowIso()})
    return summaryStatus


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--watch-existing-output", action="store_true")
    parser.add_argument("--interval-seconds", type=int, default=300)
    parser.add_argument("--command-timeout", type=int, default=0)
    parser.add_argument("--target-date")
    parser.add_argument("--reconcile-from")
    parser.add_argument("--reconcile-through")
    parser.add_argument("--reconcile-lookback-days", type=int, default=0)
    parser.add_argument("--output-root", type=Path, default=ROOT)
    parser.add_argument("--state-directory", type=Path)
    parser.add_argument("--python", default=sys.executable)
    parser.add_argument("--baseline-cap", type=int, default=20_000)
    parser.add_argument("--progress-threshold", type=float, default=0.80)
    parser.add_argument("--batch-size", type=int, default=200)
    parser.add_argument("--chunk-size", type=int, default=100_000)
    parser.add_argument("--workorder", action="append", default=[])
    parser.add_argument("--force-extraction", action="store_true")
    parser.add_argument("--force-report", action="store_true")
    parser.add_argument("--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = buildParser().parse_args(argv)
    logging.basicConfig(level=getattr(logging, args.log_level), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if args.interval_seconds <= 0 or args.command_timeout < 0:
        raise ValueError("Interval must be positive and timeout cannot be negative")
    if args.reconcile_lookback_days < 0:
        raise ValueError("reconcile-lookback-days cannot be negative")
    if args.reconcile_from and args.reconcile_lookback_days:
        raise ValueError("Use either reconcile-from or reconcile-lookback-days")
    if args.reconcile_through and not args.reconcile_from:
        raise ValueError("reconcile-through requires reconcile-from")
    if args.watch_existing_output and (args.reconcile_from or args.reconcile_lookback_days):
        raise ValueError("watch-existing-output cannot be combined with reconciliation")
    stateDirectory = (args.state_directory or args.output_root / "dailyState").resolve()
    stateDirectory.mkdir(parents=True, exist_ok=True)
    heartbeatPath = stateDirectory / "keepAliveHeartbeat.json"
    lockPath = stateDirectory / ".keepAliveTask.lock"
    signal.signal(signal.SIGTERM, handleSignal)
    signal.signal(signal.SIGINT, handleSignal)
    with lockPath.open("a+") as lockHandle:
        try:
            fcntl.flock(lockHandle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            LOGGER.info("Another keepAliveTask process is already active")
            return 0
        while not STOP_REQUESTED:
            started = datetime.now().astimezone()
            try:
                status = runRequestedCycle(args, stateDirectory, heartbeatPath)
                LOGGER.info("Cycle completed with status %s", status)
                if args.once and status == "error":
                    return 1
            except subprocess.TimeoutExpired as error:
                LOGGER.exception("Subprocess timed out: %s", error)
                writeJsonAtomic(heartbeatPath, {"pid": os.getpid(), "status": "error", "error": str(error), "updatedAt": nowIso()})
                if args.once:
                    return 1
            except Exception as error:
                LOGGER.exception("Pipeline cycle failed")
                writeJsonAtomic(heartbeatPath, {"pid": os.getpid(), "status": "error", "error": str(error), "updatedAt": nowIso()})
                if args.once:
                    return 1
            if args.once or STOP_REQUESTED:
                break
            nextRun = started + timedelta(seconds=args.interval_seconds)
            heartbeat = loadJson(heartbeatPath)
            heartbeat["nextRunAt"] = nextRun.isoformat()
            heartbeat["updatedAt"] = nowIso()
            writeJsonAtomic(heartbeatPath, heartbeat)
            while not STOP_REQUESTED and datetime.now().astimezone() < nextRun:
                time.sleep(min(5, max(0.1, (nextRun - datetime.now().astimezone()).total_seconds())))
    heartbeat = loadJson(heartbeatPath)
    heartbeat["status"] = "stopped"
    heartbeat["updatedAt"] = nowIso()
    writeJsonAtomic(heartbeatPath, heartbeat)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
