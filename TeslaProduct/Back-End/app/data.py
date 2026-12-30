import asyncio
import json
import re
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

from .config import PortalError, Settings

PRODUCTS = {
    "G520": ("FXG", "FXHC", "FXMG", "WIA3"),
    "G548": ("FXG", "FXHC", "FXHT", "WIDT"),
}
PAGE_SIZE = 50
UID = re.compile(r"[a-f0-9]{64}")
FACILITY = re.compile(r"[A-Z][A-Z0-9]{1,15}")

PUBLISHED_BOARD = """
    (sourceContentUid, loadAttemptUid) IN (
        SELECT sourceContentUid, argMax(loadAttemptUid, tuple(recordedAt, recordSeq))
        FROM TeslaProduct.operationRecord
        WHERE recordType IN ('publication', 'attemptRecovery')
        GROUP BY sourceContentUid
        HAVING argMax(status, tuple(recordedAt, recordSeq)) = 'published'
    )
"""
BOARD_SCOPE = """
    productCodes = [{product:String}]
    AND RunStartAtUtc >= toDateTime64('2000-01-01 00:00:00', 6, 'UTC')
    AND
""" + PUBLISHED_BOARD
DAY_BOUNDS = """
    RunStartAtUtc >= toDateTime64(concat({date:String}, ' 00:00:00'), 6, {zone:String})
    AND RunStartAtUtc < toDateTime64(concat(toString(addDays(toDate({date:String}), 1)), ' 00:00:00'), 6, {zone:String})
"""


def validate_date(value: str) -> None:
    try:
        parsed = date.fromisoformat(value)
        if value != parsed.isoformat() or not 2000 <= parsed.year <= 2148:
            raise ValueError
    except ValueError:
        raise PortalError(400, "Enter a valid business date.") from None


class DataStore:
    def __init__(self, settings: Settings, client: httpx.AsyncClient):
        self.settings = settings
        self.client = client

    async def select(self, sql: str, **bindings):
        if self.settings.clickhouse_config_file:
            content = await asyncio.to_thread(Path(self.settings.clickhouse_config_file).read_text, encoding="utf-8")
            connection = json.loads(content)
            url, user, password = connection["url"], connection["user"], connection["password"]
        else:
            url, user, password = (
                self.settings.clickhouse_url, self.settings.clickhouse_user, self.settings.clickhouse_password,
            )
        if not url or not user:
            raise PortalError(503, "The ClickHouse read-only connection is not configured.")
        params = {"readonly": "1", "output_format_json_quote_64bit_integers": "0"}
        params.update({f"param_{key}": value for key, value in bindings.items()})
        response = await self.client.post(
            url,
            headers={"X-ClickHouse-User": user, "X-ClickHouse-Key": password},
            params=params,
            content=sql + " FORMAT JSONEachRow",
        )
        if response.is_error:
            code = re.match(r"Code: (\d+)", response.text)
            suffix = f", code {code[1]}" if code else ""
            raise RuntimeError(f"ClickHouse query failed (HTTP {response.status_code}{suffix})")
        return [json.loads(line) for line in response.text.splitlines() if line.strip()]

    def time_settings(self, product: str) -> dict:
        return {
            "enterpriseZone": self.settings.enterprise_zone,
            "factoryZones": {site: self.settings.factory_zones.get(site) for site in PRODUCTS[product]},
        }

    def _zone(self, product: str, basis: str, facility: str = "") -> str | None:
        if basis == "enterprise":
            return self.settings.enterprise_zone
        if basis != "factory":
            raise PortalError(400, "Choose a valid date basis.")
        sites = (facility,) if facility else PRODUCTS[product]
        if any(site not in self.settings.factory_zones for site in sites):
            raise PortalError(422, "Factory-local dates require a configured time zone for each selected facility.")
        return self.settings.factory_zones[facility] if facility else None

    async def _latest_date(self, product: str, zone: str, facility: str = "") -> str | None:
        scope = " AND Facility = {facility:String}" if facility else ""
        rows = await self.select(
            "SELECT maxOrNull(RunStartAtUtc) AS latest FROM TeslaProduct.boardChipInfo WHERE "
            + BOARD_SCOPE + scope, product=product, facility=facility,
        )
        latest = rows[0]["latest"]
        if latest is None:
            return None
        return datetime.fromisoformat(latest).replace(tzinfo=timezone.utc).astimezone(ZoneInfo(zone)).date().isoformat()

    async def _facility_daily(self, product: str, day: str, zone: str, facility: str = "") -> list[dict]:
        scope = " AND Facility = {facility:String}" if facility else ""
        return await self.select(
            """
            SELECT Facility AS facility,
                   uniqExactIf(SN, notEmpty(ifNull(SN, ''))) AS devices,
                   uniqExactIf(runUid, notEmpty(runUid) AND runIndex >= 0) AS modRuns,
                   countIf(empty(ifNull(SN, ''))) AS contextRowsWithoutSerial
            FROM TeslaProduct.boardChipInfo WHERE
            """ + BOARD_SCOPE + " AND " + DAY_BOUNDS + scope + " GROUP BY Facility ORDER BY Facility",
            product=product, date=day, zone=zone, facility=facility,
        )

    async def daily(self, product: str, *, day: str, basis: str) -> dict:
        zone = self._zone(product, basis)
        sites = PRODUCTS[product]
        if day:
            validate_date(day)
        elif zone:
            day = await self._latest_date(product, zone)
        else:
            dates = await asyncio.gather(*(self._latest_date(product, self.settings.factory_zones[site], site) for site in sites))
            day = max((value for value in dates if value), default=None)

        found = []
        if day and zone:
            found = await self._facility_daily(product, day, zone)
        elif day:
            batches = await asyncio.gather(
                *(self._facility_daily(product, day, self.settings.factory_zones[site], site) for site in sites)
            )
            found = [record for batch in batches for record in batch]
        observed = {row["facility"]: row for row in found if row["facility"]}
        rows = [
            {
                "facility": site, "timeZone": zone or self.settings.factory_zones[site],
                "devices": None, "modRuns": None, "contextRowsWithoutSerial": None,
                **observed.get(site, {}),
            }
            for site in dict.fromkeys((*sites, *observed))
        ]
        return {
            "product": product, "date": day, "basis": basis, "qualityStatus": "pending_integration",
            "rows": rows, "queriedAt": datetime.now(timezone.utc).isoformat(),
        }

    async def runs(
        self, product: str, *, day: str, basis: str, facility: str, offset: int = 0,
        sku: str = "", station: str = "", serial: str = "",
    ) -> list[dict]:
        validate_date(day)
        if not FACILITY.fullmatch(facility):
            raise PortalError(400, "Select a valid facility.")
        zone = self._zone(product, basis, facility)
        return await self.select(
            """
            SELECT runUid, Facility AS facility, BoardSku AS sku, SN AS serial, Station AS station,
                   StationResult AS stationResult, RcNumber AS rc, RcText AS rcText, RunStartAtUtc AS startedUtc
            FROM TeslaProduct.boardChipInfo WHERE
            """ + BOARD_SCOPE + " AND " + DAY_BOUNDS + """
            AND Facility = {facility:String} AND notEmpty(runUid) AND runIndex >= 0
            AND ({sku:String} = '' OR BoardSku = {sku:String})
            AND ({station:String} = '' OR Station = {station:String})
            AND ({serial:String} = '' OR SN = {serial:String})
            ORDER BY RunStartAtUtc DESC, runUid LIMIT 51 OFFSET {offset:UInt32}
            """, product=product, date=day, zone=zone, facility=facility, offset=offset,
            sku=sku, station=station, serial=serial,
        )

    async def _board(self, product: str, run_uid: str) -> dict:
        rows = await self.select(
            """
            WITH matchingContent AS (
                SELECT sourceContentUid FROM TeslaProduct.boardChipInfo
                WHERE productCodes = [{product:String}] AND runUid = {runUid:String}
            )
            SELECT runUid, boardChipInfoUid, sourceContentUid, toString(loadAttemptUid) AS boardAttempt,
                   Facility AS facility, BoardSku AS sku, SN AS serial, Station AS station, StationResult AS stationResult,
                   RcNumber AS rc, RcText AS rcText, RunStartAtUtc AS startedUtc, SourceZIP, MleMemberPath, MlePathSha256
            FROM TeslaProduct.boardChipInfo
            WHERE productCodes = [{product:String}] AND runUid = {runUid:String}
              AND (sourceContentUid, loadAttemptUid) IN (
                SELECT sourceContentUid, argMax(loadAttemptUid, tuple(recordedAt, recordSeq))
                FROM TeslaProduct.operationRecord
                WHERE recordType IN ('publication', 'attemptRecovery')
                  AND sourceContentUid IN (SELECT sourceContentUid FROM matchingContent)
                GROUP BY sourceContentUid
                HAVING argMax(status, tuple(recordedAt, recordSeq)) = 'published'
            )
            ORDER BY boardChipInfoUid LIMIT 2
            """, product=product, runUid=run_uid,
        )
        if not rows:
            raise PortalError(404, "No matching run was found for this product.")
        if len(rows) > 1:
            raise PortalError(409, "Multiple board contexts require a more specific source link.")
        return rows[0]

    async def run(self, product: str, run_uid: str, *, show_source: bool, offset: int = 0, test_uid: str = "") -> dict:
        if not UID.fullmatch(run_uid):
            raise PortalError(404, "Run not found.")
        if test_uid and not UID.fullmatch(test_uid):
            raise PortalError(404, "Test not found.")
        board = await self._board(product, run_uid)
        links = {key: board.pop(key) for key in ("sourceContentUid", "boardChipInfoUid", "boardAttempt")}
        original = {key: board.pop(key) for key in ("SourceZIP", "MleMemberPath", "MlePathSha256")}
        params = {"runUid": run_uid, **links}
        product = PRODUCT_TABLE_PREFIXES[product]
        run_rows = await self.select(
            """
            SELECT toString(loadAttemptUid) AS attempt, Script AS script FROM TeslaProduct.""" + product + """_ModsRuns
            WHERE runUid = {runUid:String} AND sourceContentUid = {sourceContentUid:String}
              AND boardChipInfoUid = {boardChipInfoUid:String} AND boardLoadAttemptUid = {boardAttempt:UUID}
              AND loadAttemptUid IN (
                  SELECT loadAttemptUid FROM TeslaProduct.operationRecord
                  WHERE sourceContentUid = {sourceContentUid:String}
                    AND recordType = 'testModsPublication' AND status = 'published'
                  GROUP BY loadAttemptUid ORDER BY max(tuple(recordedAt, recordSeq)) DESC LIMIT 1
              ) LIMIT 1
            """, **params,
        )
        run = run_rows[0] if run_rows else None
        tests = []
        if run:
            test_limit = " AND testUid = {testUid:String} LIMIT 1" if test_uid else " ORDER BY testIndex LIMIT 51 OFFSET {offset:UInt32}"
            tests = await self.select(
                """
                SELECT testUid, testIndex AS sourceIndex, Name AS name, Num AS testNumber,
                       Rc AS rc, RcText AS rcText, DurationUs AS durationUs
                FROM TeslaProduct.""" + product + """_testInfo
                WHERE runUid = {runUid:String} AND boardChipInfoUid = {boardChipInfoUid:String}
                  AND boardLoadAttemptUid = {boardAttempt:UUID} AND loadAttemptUid = {attempt:UUID}
                """ + test_limit, **params, attempt=run["attempt"], offset=offset, testUid=test_uid,
            )
            if tests:
                sensor = await self.select(
                    "SELECT DISTINCT testUid FROM TeslaProduct." + product + """_Sensor
                    WHERE loadAttemptUid = {attempt:UUID} AND has(splitByChar(',', {ids:String}), testUid)""",
                    attempt=run["attempt"], ids=",".join(row["testUid"] for row in tests[:PAGE_SIZE]),
                )
                sensor_ids = {row["testUid"] for row in sensor}
                for row in tests:
                    row["hasSensorEvidence"] = row["testUid"] in sensor_ids
        if test_uid and not tests:
            raise PortalError(404, "No published test was found for this run.")
        source = None
        if show_source:
            source = {
                "zip": Path(original["SourceZIP"]).name if original["SourceZIP"] else None,
                "member": original["MleMemberPath"] or None, "memberPathSha256": original["MlePathSha256"] or None,
            }
        return {
            "product": product, "context": board, "run": {"script": run["script"]} if run else None,
            "tests": tests[:PAGE_SIZE], "hasMore": len(tests) > PAGE_SIZE, "source": source,
        }

    async def find_verifiable_run(self, product: str, candidate_uids: list[str]) -> dict | None:
        prefix = PRODUCT_TABLE_PREFIXES[product]
        rows = await self.select(
            """
            SELECT m.runUid AS runUid FROM TeslaProduct.""" + prefix + """_ModsRuns AS m
            INNER JOIN (
                SELECT runUid, boardLoadAttemptUid, loadAttemptUid, boardChipInfoUid
                FROM TeslaProduct.""" + prefix + """_testInfo
                GROUP BY runUid, boardLoadAttemptUid, loadAttemptUid, boardChipInfoUid
            ) AS t USING (runUid, boardLoadAttemptUid, loadAttemptUid, boardChipInfoUid)
            WHERE has(splitByChar(',', {candidates:String}), m.runUid)
              AND (m.sourceContentUid, m.loadAttemptUid) IN (
                  SELECT sourceContentUid, loadAttemptUid FROM TeslaProduct.operationRecord
                  WHERE recordType = 'testModsPublication' AND status = 'published'
              ) LIMIT 25
            """, candidates=",".join(candidate_uids),
        )
        for row in rows:
            try:
                detail = await self.run(product, row["runUid"], show_source=True)
            except PortalError as error:
                if error.status not in (404, 409):
                    raise
                continue
            if detail["run"] and detail["tests"] and detail["source"]["zip"] and detail["source"]["member"]:
                return detail
        return None


# Identifiers are mapped independently from all request values.
PRODUCT_TABLE_PREFIXES = {product: product for product in PRODUCTS}
