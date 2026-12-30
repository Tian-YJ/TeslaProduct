
"""Load G548 snapshots and Databricks test observations into local PostgreSQL."""

import argparse
import csv
import json
import re
from datetime import datetime, timezone
from pathlib import Path

from .databricks_backup import insert_versions, json_bytes, psql, snapshot_versions, version


SNAPSHOTS = {
    "daily_distributions": "G548_Daily_Test_Distributions.json",
    "weekly_distributions": "G548_Weekly_Test_Distributions.json",
    "yield": "G548_Yield.json",
}
SOURCE_TABLES = {
    "g548_thermal_checkpoint": "edsp_odp_unified.testlogs_brd_analytics_silver.sxm_thermalresistance_summary",
    "g548_hbm_error_detail": "edsp_odp_unified.testlogs_slm_analytics_silver.hbm_fact",
}
ARCHIVE_PATH = re.compile(r"(?:^|/)([^/:]+[.]zip):(.+)$", re.IGNORECASE)
SQL_PATH = Path(__file__).resolve().parents[1] / "deploy/g548_analytics.sql"


def load_reconciliation(path):
    if path is None:
        return {}
    found = {}
    with path.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            if row["databricks_status"] != "exact_path_match":
                continue
            key = row["outer_zip"], row["member_chain"]
            evidence = {
                "remote_zip_path": row["remote_zip_path"],
                "member_chain": row["member_chain"],
                "mle_crc32": row["mle_crc32"] or None,
            }
            if key in found and found[key] != evidence:
                raise ValueError(f"Conflicting source evidence for {key[0]}")
            found[key] = evidence
    return found


def live_version(path, reconciliation):
    extract = json.loads(path.read_text(encoding="utf-8"))
    fields = extract["fields"]
    rows = extract["rows"]
    dataset = extract["dataset"]
    source = SOURCE_TABLES[dataset]
    if extract["source_table"] != source or len(rows) != extract["row_count"]:
        raise ValueError(f"Inconsistent source or row count in {path}")
    if len(set(fields)) != len(fields) or "log_path" not in fields:
        raise ValueError(f"Invalid source fields in {path}")

    evidence_fields = ("remote_zip_path", "member_chain", "mle_crc32")
    for row in rows:
        if set(row) != set(fields):
            raise ValueError(f"Inconsistent source columns in {path}")
        if not isinstance(row["log_path"], str) or not isinstance(row.get("product"), str) or "-2G548-" not in row["product"].upper():
            raise ValueError(f"Out-of-scope product or missing source path in {path}")
        match = ARCHIVE_PATH.search(row["log_path"])
        if not match or match[1] not in extract["outer_zips"]:
            raise ValueError(f"Out-of-scope outer ZIP in {path}")
        row.update(dict.fromkeys(evidence_fields))
        row.update(reconciliation.get(match.groups(), {}))

    return version(
        dataset, "outer_zips/" + ",".join(sorted(extract["outer_zips"])),
        (*fields, *evidence_fields), sorted(rows, key=json_bytes),
        {"kind": "live", "tables": [source], "statement_id": extract["statement_id"]},
        extract["observed_at"],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-root", type=Path, default=Path.home() / "DatabricksResults")
    parser.add_argument("--extract", type=Path, action="append", default=[])
    parser.add_argument("--reconciliation", type=Path)
    args = parser.parse_args()

    # Refresh the same versioned source records used by the backup process.
    snapshots = []
    for kind, filename in SNAPSHOTS.items():
        snapshots.extend(snapshot_versions(kind, args.snapshot_root / filename, None))
    reconciliation = load_reconciliation(args.reconciliation)
    extracts = [live_version(path, reconciliation) for path in args.extract]
    insert_versions([*snapshots, *extracts])

    psql(SQL_PATH.read_text(encoding="utf-8"))
    print(psql("""
SELECT b.dataset, count(o.source_row), count(o.remote_zip_path)
FROM g548_analytics.current_batch b
JOIN g548_analytics.test_observation o USING (batch_id)
GROUP BY b.dataset ORDER BY b.dataset;
"""))
    print(f"Validated {len(extracts)} Databricks extracts at {datetime.now(timezone.utc).isoformat()}")


if __name__ == "__main__":
    main()
