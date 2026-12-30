import argparse
import asyncio
import json

import httpx

from .config import load_settings
from .data import PAGE_SIZE, PRODUCTS, DataStore


async def verify(business_day: str) -> None:
    settings = load_settings(live_data=True)
    async with httpx.AsyncClient(timeout=15, trust_env=False) as client:
        store = DataStore(settings, client)
        for product in PRODUCTS:
            daily = await store.daily(product, day=business_day, basis="enterprise")
            facilities = [row for row in daily["rows"] if row["modRuns"]]
            evidence = None
            for row in facilities:
                facility = row["facility"]
                for offset in range(0, 200, PAGE_SIZE):
                    scope = await store.runs(product, day=business_day, basis="enterprise", facility=facility, offset=offset)
                    if not scope:
                        break
                    sample = await store.find_verifiable_run(product, [run["runUid"] for run in scope[:PAGE_SIZE]])
                    if sample:
                        evidence = facility, scope, sample
                        break
                    if len(scope) <= PAGE_SIZE:
                        break
                if evidence:
                    break
            if not evidence:
                raise RuntimeError(f"No complete evidence chain in the sampled runs for {product}.")
            facility, scope, sample = evidence
            print(json.dumps({
                "product": product, "businessDate": business_day,
                "timeBasis": settings.enterprise_zone,
                "facilities": [row["facility"] for row in facilities],
                "sampleFacility": facility, "drillDownRows": min(len(scope), PAGE_SIZE),
                "testsInSamplePage": len(sample["tests"]),
                "testsWithSensorEvidence": sum(test["hasSensorEvidence"] for test in sample["tests"]),
                "sourceReference": bool(sample["source"]["zip"] and sample["source"]["member"]),
            }))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description="Verify the read-only production data and source trace.")
    cli.add_argument("business_day", nargs="?", default="2026-11-01")
    asyncio.run(verify(cli.parse_args().business_day))
