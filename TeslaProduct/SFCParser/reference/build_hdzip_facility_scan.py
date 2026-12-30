#!/usr/bin/env python3
"""Write HDZipPackage_facility_scan_YYYYMMDD.csv under this directory."""
from __future__ import annotations

import csv
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path("/mnt/HDZipPackage")
HERE = Path(__file__).resolve().parent
TZ = timezone(timedelta(hours=8))
ALIASES = {"wistron2_1h_zip": "WIN2", "wistron_1h_zip": "WISTRON"}


def facility_hint(name: str) -> str:
    low = name.lower()
    if low in ALIASES:
        return ALIASES[low]
    if low.endswith("_1h_zip"):
        return name[:-7].upper()
    if low.endswith("_sfc"):
        return name[:-4].upper()
    return name.upper()


def kind_of(name: str) -> str:
    low = name.lower()
    if low.endswith("_1h_zip"):
        return "1h_zip"
    if low.endswith("_sfc"):
        return "sfc"
    return "other"


def scan_day(entry: Path, scan_day: str) -> tuple[int, str]:
    y, m, d = scan_day.split("-")
    kind = kind_of(entry.name)
    day_dir = entry / y / m / d
    if not day_dir.is_dir():
        return 0, ""
    if kind == "1h_zip":
        files = sorted(p for p in day_dir.iterdir() if p.is_file() and p.suffix.lower() == ".zip")
    elif kind == "sfc":
        files = sorted(p for p in day_dir.rglob("*.csv") if p.is_file())
    else:
        files = sorted(p for p in day_dir.rglob("*") if p.is_file())
    if not files:
        return 0, ""
    return len(files), files[0].relative_to(ROOT).as_posix()


def main() -> int:
    today = datetime.now(TZ).date().isoformat()
    yesterday = (datetime.now(TZ).date() - timedelta(days=1)).isoformat()
    out = HERE / f"HDZipPackage_facility_scan_{today.replace('-', '')}.csv"
    if not ROOT.is_dir():
        print(f"missing {ROOT}", file=sys.stderr)
        return 1
    entries = sorted(p for p in ROOT.iterdir() if p.is_dir() and not p.name.startswith("__"))
    rows = []
    for scan_date in (today, yesterday):
        y, m, d = scan_date.split("-")
        for entry in entries:
            count, sample = scan_day(entry, scan_date)
            rows.append({
                "source_root": str(ROOT),
                "entry_name": entry.name,
                "kind": kind_of(entry.name),
                "facility": facility_hint(entry.name),
                "scan_date": scan_date,
                "file_count": count,
                "relative_day_path": f"{entry.name}/{y}/{m}/{d}",
                "sample_file": sample,
            })
    fields = list(rows[0].keys())
    with out.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    print(out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())