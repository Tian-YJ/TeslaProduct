# HDZipPackage facility scan (minimal Git upload)

`HDZipPackage_facility_scan_YYYYMMDD.csv` lists top-level directories under `/mnt/HDZipPackage` (same names as `ls` on the NAS mount: `fxhc_1h_zip`, `FXHC_SFC`, `widt_1h_zip`, …).

| Column | Meaning |
|---|---|
| `source_root` | Fixed `/mnt/HDZipPackage` |
| `entry_name` | Directory name under the mount |
| `kind` | `1h_zip`, `sfc`, or `other` |
| `facility` | Short code inferred from the directory name |
| `scan_date` | Calendar day scanned (Asia/Shanghai) |
| `file_count` | `.zip` count for `1h_zip`, `.csv` under day tree for `sfc` |
| `relative_day_path` | e.g. `fxhc_1h_zip/2026/12/22` |
| `sample_file` | One example path when `file_count` > 0 |

Regenerate after each workday:

```bash
python3 /home/tesla_product/TeslaProduct/TeslaProduct/SFCParser/reference/build_hdzip_facility_scan.py
```

(Or rerun the scan script documented in commit messages.)

ParametricHealthy `FacilityMix.csv` / `FacilityYield.csv` are **not** used here.