"""Summarize final NvlinkPulsy BER records from SFC-matched station archives."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from io import BytesIO
import json
import os
from pathlib import Path
import re
from statistics import quantiles
import sys
from tempfile import NamedTemporaryFile
from zipfile import BadZipFile, ZipFile

FACILITY_DIRS = {
    "FXHC": "fxhc_1h_zip", "FXG": "fxg_1h_zip", "WIN2": "wistron2_1h_zip",
    "FXHT": "fxht_1h_zip", "WIDT": "widt_1h_zip",
}
PHYSICAL_LINK_COUNT = 18
PCB_PART_NUMBER = "900-2G548-0081-000"
PCB_SUPPLIERS = {
    "UMT": "UMT", "UMTCKS": "UMT", "UMTCLC2": "UMT", "UNIMICRON": "UMT",
    "VGT": "VGT", "VICTORYGIA": "VGT",
}
ARCHIVE_ROOTS = tuple(map(Path, ("/data/zip", "/data2/zip", "/mnt/HDZipPackage")))
MAX_STATION_ARCHIVE = 96 * 1024**2
MAX_MODS_LOG = 8 * 1024**2
MODS_LOG = re.compile(r"(?:^|/)NvlinkPulsy/mods\.log$", re.IGNORECASE)
HEADER = re.compile(r"\bNvLink (?P<phase>.*?)errors on GPU (?P<gpu>\d+)\b.*?\bLink (?P<link>\d+)\s*:", re.IGNORECASE)
READING = re.compile(r"^\s*(FecLane0RawBer|FecLane1RawBer|FecTotalRawBer)\s+.*?Bit Error Rate.*?:\s*([0-9.eE+-]+)")
METRICS = {"FecLane0RawBer": "lane0", "FecLane1RawBer": "lane1", "FecTotalRawBer": "total"}
RECORDED_LIMIT = re.compile(r"\(([0-9.eE+-]+)\)")


def final_measurements(text, *, include_limits=False):
    """Keep the last final counter for each GPU, physical link, and metric."""
    values = {}
    device_link = None
    for line in text.splitlines():
        header = HEADER.search(line)
        if header:
            device_link = (int(header["gpu"]), int(header["link"])) if not header["phase"].strip() else None
            continue
        if device_link is None:
            continue
        match = READING.match(line)
        if match:
            value = float(match[2])
            if 0 <= value <= 1:
                limit_match = RECORDED_LIMIT.search(line, match.end())
                limit = float(limit_match[1]) if limit_match else None
                if limit is not None and not 0 <= limit <= 1:
                    limit = None
                values[(*device_link, METRICS[match[1]])] = (value, limit) if include_limits else value
    return values


def archive_path(record):
    filename = Path(record["outer"]).name
    match = re.fullmatch(r"[A-Z0-9]+_TestData_GC\d+_(20\d{6})\d{2}_20\d{8}\.zip", filename, re.IGNORECASE)
    if not match:
        return None
    day = match[1]
    suffix = Path(FACILITY_DIRS[record["facility"]], day[:4], day[4:6], day[6:8], filename)
    return next((root / suffix for root in ARCHIVE_ROOTS if (root / suffix).is_file()), None)


def read_archive(record):
    source = archive_path(record)
    if source is None:
        return record, {}, "archive unavailable"
    try:
        with ZipFile(source) as archive:
            entries = [entry for entry in archive.infolist()
                       if Path(entry.filename).name == record["inner"] and entry.file_size <= MAX_STATION_ARCHIVE]
            if len(entries) != 1:
                return record, {}, "station archive unavailable or ambiguous"
            station = BytesIO(archive.read(entries[0]))
        with ZipFile(station) as station_archive:
            logs = [entry for entry in station_archive.infolist()
                    if MODS_LOG.search(entry.filename) and entry.file_size <= MAX_MODS_LOG]
            if len(logs) != 1:
                return record, {}, "base NvlinkPulsy log unavailable or ambiguous"
            values = final_measurements(station_archive.read(logs[0]).decode("utf-8", "replace"), include_limits=True)
    except (OSError, BadZipFile, RuntimeError, ValueError):
        return record, {}, "archive unreadable"
    return record, values, "matched" if values else "final counters unavailable"


def archived_candidates(snapshot):
    for week, entry in snapshot.get("nvlinkPassArchiveWeeks", {}).items():
        limits = Counter()
        for match in entry.get("archiveMatches", []):
            site = match["facility"]
            if site in FACILITY_DIRS and limits[site] < 12:
                limits[site] += 1
                yield {
                    "week": week, "facility": site, "outcome": "PASS",
                    "outer": Path(match["sourceZip"]).name, "inner": Path(match["testLogName"]).name,
                }


def summarizes(records, *, by_supplier=False):
    metrics = defaultdict(list)
    coverage = defaultdict(Counter)
    rejected = Counter()
    outside_links = defaultdict(set)
    sources = defaultdict(list)
    with ThreadPoolExecutor(max_workers=3) as readers:
        for record, values, status in readers.map(read_archive, records):
            week, site, outcome = (record[key] for key in ("week", "facility", "outcome"))
            in_scope = {(gpu, link, metric): value for (gpu, link, metric), value in values.items()
                        if gpu in (0, 1) and 0 <= link < PHYSICAL_LINK_COUNT}
            if not in_scope:
                rejected[week, site, status] += 1
                continue
            group = record["supplier"] if by_supplier else site
            coverage[week][group, site, outcome] += 1
            sources[week].append(record)
            outside_links[week].update(link for gpu, link, metric in values if gpu in (0, 1) and link >= PHYSICAL_LINK_COUNT)
            for (gpu, link, metric), value in in_scope.items():
                metrics[week, outcome, group, gpu, link, metric].append(value)

    results = {week: {
        "rows": [], "coverage": [
            {"facility": site, "outcome": outcome, "archives": count, **({"supplier": group} if by_supplier else {})}
            for (group, site, outcome), count in sorted(counts.items())
        ],
        "outsideLinks": sorted(outside_links[week]), "sources": sources[week],
        "queriedAt": datetime.now(timezone.utc).isoformat(),
    } for week, counts in coverage.items()}
    for (week, outcome, group, gpu, link, metric), observations in sorted(metrics.items()):
        data = [value for value, _ in observations]
        limited = [(value, limit) for value, limit in observations if limit is not None]
        quartiles = quantiles(data, n=4, method="inclusive") if len(data) > 1 else data * 3
        results[week]["rows"].append({
            "outcome": outcome, ("supplier" if by_supplier else "facility"): group,
            "gpu": gpu, "link": link, "metric": metric,
            "samples": len(data), "values": [min(data), *quartiles, max(data)],
            "recordedLimits": sorted({limit for _, limit in limited}),
            "samplesWithLimit": len(limited),
            "aboveRecordedLimit": sum(value > limit for value, limit in limited),
        })
    for (week, site, reason), count in sorted(rejected.items()):
        print(week, site, reason, count)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path,
                        default=Path.home() / "DatabricksResults/G548_Weekly_Test_Distributions.json")
    inputs = parser.add_mutually_exclusive_group()
    inputs.add_argument("--include-archived-passes", action="store_true")
    inputs.add_argument("--pcb-comparison", action="store_true",
                        help="Aggregate a manifest with PCB vendors verified against SFC material records")
    args = parser.parse_args()
    complete = args.snapshot.read_bytes()
    snapshot = json.loads(complete)
    if snapshot["timeZone"] != "Asia/Shanghai":
        raise ValueError("Station sample weeks use Asia/Shanghai.")
    manifest = json.load(sys.stdin)
    if args.include_archived_passes:
        manifest.extend(archived_candidates(snapshot))
    sources = {}
    for record in manifest:
        if date.fromisoformat(record["week"]).weekday() != 0:
            raise ValueError("A station sample week must start on Monday.")
        if record["facility"] not in FACILITY_DIRS or record["outcome"] not in ("PASS", "FAIL"):
            raise ValueError("Unknown site or station outcome.")
        if args.pcb_comparison:
            vendor = record.get("pcbVendor")
            if vendor not in PCB_SUPPLIERS or PCB_PART_NUMBER not in record["inner"].split("_"):
                raise ValueError("PCB comparison requires a verified supplier and its matching board part number.")
            record = {**record, "supplier": PCB_SUPPLIERS[vendor]}
        key = (record["week"], record["facility"], record["inner"])
        if key in sources:
            previous = sources[key]
            if (previous["outcome"], previous.get("supplier")) != (record["outcome"], record.get("supplier")):
                raise ValueError("Conflicting outcomes or suppliers for the same station archive.")
        sources.setdefault(key, record)
    results = summarizes(sources.values(), by_supplier=args.pcb_comparison)
    if not results:
        raise ValueError("No final link measurements were found in the matched archives.")
    weeks = snapshot.setdefault("nvlinkCrossSiteWeeks", {})
    for week, entry in results.items():
        if args.pcb_comparison:
            weeks.setdefault(week, {})["pcbComparison"] = {"partNumber": PCB_PART_NUMBER, **entry}
        else:
            weeks.setdefault(week, {}).update(entry)
    encoded = (json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n").encode()
    with NamedTemporaryFile(dir=args.snapshot.parent, prefix=".nvlink-cross-site-", delete=False) as temporary:
        staging = Path(temporary.name)
        temporary.write(encoded)
        temporary.flush()
        os.fsync(temporary.fileno())
    try:
        if args.snapshot.read_bytes() != complete:
            raise RuntimeError("The weekly snapshot was updated during aggregation.")
        staging.replace(args.snapshot)
    finally:
        staging.unlink(missing_ok=True)
    for week, entry in sorted(results.items()):
        print(week, "measurement groups:", len(entry["rows"]), "coverage:", entry["coverage"],
              "additional source links:", entry["outsideLinks"])


if __name__ == "__main__":
    main()
