"""Back up the G548 Weekly page as queryable local PostgreSQL data."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from getpass import getpass
import json
from pathlib import Path

import httpx

from .config import load_settings
from .databricks_backup import insert_versions, psql, version


STATIONS = ("AST", "FLA", "FCT", "FC2", "IOT", "IST", "FPF", "NVL")
PAGE_DATASET = "g548_weekly_page"
SQL_PATH = Path(__file__).resolve().parents[1] / "deploy/g548_weekly_postgres.sql"


def week_ids(selected, length):
    year, week = selected.split("-W")
    monday = date.fromisocalendar(int(year), int(week), 1)
    result = []
    for lag in range(length - 1, -1, -1):
        stamp = (monday - timedelta(weeks=lag)).isocalendar()
        result.append(f"{stamp.year}-W{stamp.week:02d}")
    if result[-1] != selected:
        raise ValueError("Expected a canonical ISO week such as 2026-W50.")
    return result


def capture(client, requested_week):
    route = "/api/products/G548/weekly/"

    def read(path, **params):
        return client.get(route + path, params=params).raise_for_status().json()

    weekly_yield = read("yield", **({"week": requested_week} if requested_week else {}))
    selected = weekly_yield["weekId"]
    if requested_week and requested_week != selected:
        raise ValueError("The portal returned a different report week.")
    before = read("refresh-status", week=selected)["publishedAt"]
    tasks = [
        ("yield_trends", station) for station in STATIONS
    ] + [
        ("thermal", None), ("nvlink-cross-site", None), ("nvlink-lane-ber", None), ("test-distributions", None),
    ]

    def fetch(task):
        path, station = task
        return task, read("yield-trend", week=selected, station=station) if station else read(path, week=selected)

    page = {"yield": weekly_yield, "yield_trends": {}, "published_at": before}
    with ThreadPoolExecutor(max_workers=4) as pool:
        for (path, station), payload in pool.map(fetch, tasks):
            if station:
                page[path][station] = payload
            else:
                page[path] = payload

    if read("refresh-status", week=selected)["publishedAt"] != before:
        raise RuntimeError("A new hourly snapshot was published during capture. Retry the import.")
    for length, reports in (
        (8, page["yield_trends"].values()),
        (4, (page[key] for key in ("thermal", "nvlink-cross-site", "nvlink-lane-ber"))),
    ):
        for report in reports:
            if [entry["weekId"] for entry in report["weeks"]] != week_ids(selected, length):
                raise ValueError("The portal returned inconsistent comparison weeks.")

    counts = page["test-distributions"]
    if counts["weekId"] != selected:
        raise ValueError("Test distributions returned a different report week.")
    for block in (counts, counts.get("comparisonWeek") or {}):
        for key in ("cacheSlot", "cacheStatus"):
            block.pop(key, None)
    return selected, page


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--week", help="ISO report week. Defaults to the week shown by the portal.")
    args = parser.parse_args()
    if args.week:
        week_ids(args.week, 1)

    settings = load_settings(development=True)
    origin = f"http://127.0.0.1:{settings.port}"
    code = settings.development_code if settings.development_code_is_fixed else getpass("Development access code: ")
    with httpx.Client(base_url=origin, trust_env=False, timeout=60) as client:
        login = client.post("/auth/development", headers={"Origin": origin}, data={"code": code, "profile": "analyst"})
        if login.status_code != 303 or "auth=dev-invalid" in login.headers.get("location", ""):
            raise RuntimeError("The local portal did not accept the development login.")
        selected, page = capture(client, args.week)

    origin_metadata = {"kind": "weekly_page", "product": "G548", "route": "/workspace/products/G548/weekly"}
    insert_versions([version(PAGE_DATASET, selected, tuple(page), [page], origin_metadata)])
    psql(SQL_PATH.read_text(encoding="utf-8"))
    result = psql(f"""
        SELECT json_build_object(
            'report_week', '{selected}',
            'station_yield', (SELECT count(*) FROM g548_weekly.station_yield WHERE report_week = '{selected}'),
            'measurement_distribution', (SELECT count(*) FROM g548_weekly.measurement_distribution WHERE report_week = '{selected}'),
            'nvlink_link_ber', (SELECT count(*) FROM g548_weekly.nvlink_link_ber WHERE report_week = '{selected}'),
            'nvlink_archive_coverage', (SELECT count(*) FROM g548_weekly.nvlink_archive_coverage WHERE report_week = '{selected}'),
            'nvlink_failure_log', (SELECT count(*) FROM g548_weekly.nvlink_failure_log WHERE report_week = '{selected}')
        );
    """)
    print(json.dumps(json.loads(result), indent=2))


if __name__ == "__main__":
    main()

