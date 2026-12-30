#!/usr/bin/env python3
import argparse
import json
import logging
import os
import smtplib
import subprocess
import time
from datetime import datetime
from email.message import EmailMessage
from pathlib import Path


LOGGER = logging.getLogger("detachedExtractionTask")


def loadJson(path):
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def writeJsonAtomic(path, payload):
    temporaryPath = path.with_suffix(path.suffix + ".tmp")
    with temporaryPath.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    temporaryPath.replace(path)


def manifestsComplete(outputDirectory):
    paths = [
        outputDirectory / "extractionManifest.json",
        outputDirectory / "reportManifest.json",
    ]
    try:
        return all(loadJson(path).get("status") == "complete" for path in paths)
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return False


def isMatchingExtraction(commandLine, targetDate):
    arguments = [argument.decode("utf-8", errors="replace") for argument in commandLine.split(b"\0") if argument]
    if not arguments:
        return False
    scriptNames = {Path(argument).name for argument in arguments}
    if "extractDataTask.py" in scriptNames:
        return "--target-date" in arguments and targetDate in arguments
    if "keepAliveTask.py" in scriptNames:
        return "--reconcile-from" in arguments and targetDate in arguments
    return False


def matchingExtractionPids(targetDate):
    matches = []
    ownPid = os.getpid()
    for processDirectory in Path("/proc").iterdir():
        if not processDirectory.name.isdigit() or int(processDirectory.name) == ownPid:
            continue
        try:
            commandLine = (processDirectory / "cmdline").read_bytes()
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue
        if isMatchingExtraction(commandLine, targetDate):
            matches.append(int(processDirectory.name))
    return sorted(matches)


def waitForExistingExtraction(targetDate, outputDirectory, intervalSeconds):
    previousPids = None
    while True:
        if manifestsComplete(outputDirectory):
            return
        pids = matchingExtractionPids(targetDate)
        if not pids:
            return
        if pids != previousPids:
            LOGGER.info("Waiting for existing extraction processes: %s", ",".join(map(str, pids)))
            previousPids = pids
        time.sleep(intervalSeconds)


def loadWorkorders(path):
    workorders = [line.strip() for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not workorders:
        raise RuntimeError(f"No WorkOrders found in {path}")
    return workorders


def runExtraction(args, workorders):
    command = [
        args.python,
        str(args.repository / "keepAliveTask.py"),
        "--once",
        "--reconcile-from",
        args.target_date,
        "--reconcile-through",
        args.target_date,
        "--workorder",
        ",".join(workorders),
        "--output-root",
        ".",
        "--state-directory",
        str(args.state_directory),
        "--log-level",
        "INFO",
    ]
    LOGGER.info("Starting detached extraction for %s (%d WorkOrders)", args.target_date, len(workorders))
    completed = subprocess.run(command, cwd=args.repository, check=False)
    if completed.returncode != 0:
        raise RuntimeError(f"Extraction exited with code {completed.returncode}")


def sendCompletionEmail(args, workorderCount, outputDirectory):
    if args.email_marker.exists():
        LOGGER.info("Completion email was already sent: %s", args.email_marker)
        return

    extractionManifest = loadJson(outputDirectory / "extractionManifest.json")
    reportManifest = loadJson(outputDirectory / "reportManifest.json")
    completedAt = datetime.now().astimezone().isoformat(timespec="seconds")
    message = EmailMessage()
    message["Subject"] = args.email_subject or f"[ParametricHealthy] {args.target_date} extraction complete"
    message["From"] = args.email_from
    message["To"] = args.email_to
    message.set_content(
        "\n".join(
            [
                f"{args.target_date} 的新增 WorkOrder 数据提取与报告生成已完成。",
                "",
                f"完成时间: {completedAt}",
                f"WorkOrder 数: {workorderCount}",
                f"输出目录: {outputDirectory}",
                f"提取状态: {extractionManifest.get('status')}",
                f"报告状态: {reportManifest.get('status')}",
                "",
                f"Current GpuMfgNvlink.csv: {extractionManifest.get('counts', {}).get('Current', {}).get('GpuMfgNvlink.csv', 0)} rows",
                f"Current gpuMfgParametric.csv: {extractionManifest.get('counts', {}).get('Current', {}).get('gpuMfgParametric.csv', 0)} rows",
                f"Baseline GpuMfgNvlink.csv: {extractionManifest.get('counts', {}).get('Baseline', {}).get('GpuMfgNvlink.csv', 0)} rows",
                f"Baseline gpuMfgParametric.csv: {extractionManifest.get('counts', {}).get('Baseline', {}).get('gpuMfgParametric.csv', 0)} rows",
            ]
        )
    )
    with smtplib.SMTP(args.smtp_host, args.smtp_port, timeout=60) as smtp:
        smtp.send_message(message)
    writeJsonAtomic(
        args.email_marker,
        {
            "status": "sent",
            "sentAt": completedAt,
            "recipient": args.email_to,
            "subject": message["Subject"],
        },
    )
    LOGGER.info("Completion email sent to %s", args.email_to)


def parseArguments():
    parser = argparse.ArgumentParser(description="Run one extraction independently and send a completion email")
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--target-date", required=True)
    parser.add_argument("--workorder-file", type=Path, required=True)
    parser.add_argument("--state-directory", type=Path, required=True)
    parser.add_argument("--python", required=True)
    parser.add_argument("--smtp-host", default="smtp.nvidia.com")
    parser.add_argument("--smtp-port", type=int, default=25)
    parser.add_argument("--email-from", default="tesla_product@nvidia.com")
    parser.add_argument("--email-to", required=True)
    parser.add_argument("--email-subject")
    parser.add_argument("--email-marker", type=Path, required=True)
    parser.add_argument("--poll-interval", type=int, default=30)
    return parser.parse_args()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parseArguments()
    args.repository = args.repository.resolve()
    args.workorder_file = args.workorder_file.resolve()
    args.state_directory = args.state_directory.resolve()
    args.email_marker = args.email_marker.resolve()
    outputDirectory = args.repository / args.target_date
    workorders = loadWorkorders(args.workorder_file)

    waitForExistingExtraction(args.target_date, outputDirectory, args.poll_interval)
    if not manifestsComplete(outputDirectory):
        runExtraction(args, workorders)
    if not manifestsComplete(outputDirectory):
        raise RuntimeError("Extraction returned without complete extraction and report manifests")
    sendCompletionEmail(args, len(workorders), outputDirectory)


if __name__ == "__main__":
    main()
