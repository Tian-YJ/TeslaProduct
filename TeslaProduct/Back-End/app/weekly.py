import csv
from collections import defaultdict
from datetime import date, timedelta
from io import BytesIO, StringIO
from pathlib import Path
from zipfile import BadZipFile, ZipFile


class WeeklySnapshot:
    def __init__(self, source: str | bytes):
        self.daily = []
        self.groups = []
        self.products = frozenset()
        self.labels = defaultdict(set)
        self.special = defaultdict(set)
        if not source:
            return
        try:
            snapshot = BytesIO(source) if isinstance(source, bytes) else Path(source)
            with ZipFile(snapshot) as archive:
                self._load(archive)
        except (OSError, BadZipFile, KeyError, ValueError):
            self.daily = []
            self.groups = []
            self.products = frozenset()
            self.labels.clear()
            self.special.clear()

    @staticmethod
    def _key(row):
        return row["zip_day"], row["facility"], row["product_family"]

    @staticmethod
    def _read(archive, filename):
        return list(csv.DictReader(StringIO(archive.read(filename).decode("utf-8-sig"))))

    def _load(self, archive):
        daily = self._read(archive, "01_daily_totals.csv")
        if not daily:
            return
        start = date.fromisoformat(min(row["zip_day"] for row in daily))
        end = start + timedelta(days=6)
        days = {(start + timedelta(days=offset)).strftime("%Y%m%d") for offset in range(7)}
        self.start, self.end = start.isoformat(), end.isoformat()
        self.daily = [
            {
                "date": date.fromisoformat(row["zip_day"]).isoformat(),
                "zipPaths": int(row["zip_packages"]), "mlePaths": int(row["mle_paths"]),
                "runs": int(row["run_records"]), "labeledRuns": int(row["labeled_runs"]),
            }
            for row in daily if row["zip_day"] in days
        ]
        self.groups = [
            {
                "date": date.fromisoformat(row["zip_day"]).isoformat(),
                "facility": row["facility"], "product": row["product_family"],
                "zipPaths": int(row["zip_packages"]), "mlePaths": int(row["mle_paths"]),
                "runs": int(row["run_records"]), "labeledRuns": int(row["labeled_runs"]),
            }
            for row in self._read(archive, "02_factory_product_counts.csv") if row["zip_day"] in days
        ]
        self.products = frozenset(row["product"] for row in self.groups if row["product"] != "UNMAPPED")
        for row in self._read(archive, "03_factory_product_run_labels.csv"):
            if row["zip_day"] in days:
                self.labels[self._key(row)].add(row["run_label"])
        for source, type_field, value in (
            ("05_specialized_test_names.csv", "test_category", "test_name"),
            ("07_sensor_test_names.csv", "source_table", "test_name"),
            ("08_sensor_names.csv", "source_table", "sensor_name"),
        ):
            for row in self._read(archive, source):
                if row["zip_day"] in days:
                    self.special[self._key(row)].add((row[type_field], value, row[value]))

    def range(self):
        return {"startDate": self.start, "endDate": self.end} if self.daily else {}

    def overview(self, permitted):
        groups = defaultdict(list)
        for row in self.groups:
            if row["product"] in permitted:
                groups[row["product"]].append(row)
        rows = [
            {"product": product, "runs": sum(row["runs"] for row in entries),
             "facilities": sorted({row["facility"] for row in entries if row["facility"] != "UNKNOWN"}),
             "latestZipDate": max(row["date"] for row in entries)}
            for product, entries in groups.items()
        ]
        visible = [row for entries in groups.values() for row in entries]
        return {
            **self.range(), "products": sorted(rows, key=lambda x: (-x["runs"], x["product"])),
            "facilities": len({row["facility"] for row in visible if row["facility"] != "UNKNOWN"}),
            "runs": sum(row["runs"] for row in visible),
            "daily": [
                {"date": day["date"], "runs": sum(row["runs"] for row in visible if row["date"] == day["date"])}
                for day in self.daily
            ],
        }

    def product(self, product, day, facility, month="", quarter=""):
        def matches(zip_day, row_facility):
            return ((not day or zip_day == day) and (not month or zip_day[:7] == month)
                    and (not quarter or f"{zip_day[:4]}-Q{(int(zip_day[5:7]) - 1) // 3 + 1}" == quarter)
                    and (not facility or row_facility == facility))

        rows = [
            row for row in self.groups
            if row["product"] == product and matches(row["date"], row["facility"])
        ]
        available = {
            (row["date"].replace("-", ""), row["facility"], product)
            for row in self.groups if row["product"] == product
        }
        available.update(key for key in self.special if key[2] == product)
        keys = {
            key for key in available
            if matches(date.fromisoformat(key[0]).isoformat(), key[1])
        }
        return {
            **self.range(), "product": product, "groups": rows,
            "dates": sorted({date.fromisoformat(key[0]).isoformat() for key in available}),
            "facilities": sorted({key[1] for key in available}),
            "coveredDates": sorted({date.fromisoformat(key[0]).isoformat() for key in keys}),
            "labels": sorted({value for key in keys for value in self.labels.get(key, ())}),
            "specialized": [
                {"category": category, "kind": kind, "name": name}
                for category, kind, name in sorted({value for key in keys for value in self.special.get(key, ())})
            ],
        }

    def operations(self):
        return {**self.range(), "daily": self.daily}
