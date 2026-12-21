# TeslaProduct database backups (PostgreSQL + ClickHouse)

Backups in this folder ship with the portal project for restore on another host.

## Files (latest as of 2026-12-21)

| File | Role |
|---|---|
| `TeslaProduct_PostgreSQL_20261221_231900.dump` | Full PostgreSQL `TeslaProduct` database (custom format, `pg_restore`) |
| `TeslaProduct_PostgreSQL_schema_20261221_231900.sql` | PostgreSQL schema-only |
| `TeslaProduct_ClickHouse_schema_20261221_231900.sql` | ClickHouse `SHOW CREATE` for user databases/tables |
| `TeslaProduct_ClickHouse_20261217_160709.zip` | ClickHouse data directory archive (~51 GiB, 2026-12-17) |
| `MANIFEST.txt` | Sizes and SHA-256 for the files above |

Older `*_20261217_*` / `TeslaProduct.dump` copies are kept for reference.

## Restore PostgreSQL

Uses the private cluster layout documented in `TeslaProduct/README.md` under `/data/Database/TeslaProductPostgreSQL/`.

```bash
export LD_LIBRARY_PATH="$HOME/.local/share/teslaProduct/postgresql-16/usr/lib/x86_64-linux-gnu"
PGRESTORE="$HOME/.local/share/teslaProduct/postgresql-16/usr/lib/postgresql/16/bin/pg_restore"
PSQL="$HOME/.local/share/teslaProduct/postgresql-16/usr/lib/postgresql/16/bin/psql"

# Empty target DB first if you need a clean restore (destructive).
pg_restore -h /data/Database/TeslaProductPostgreSQL/socket -p 5432 -U tesla_product -d TeslaProduct --clean --if-exists \
  TeslaProduct_PostgreSQL_20261221_231900.dump
```

## Restore ClickHouse

1. Stop the local ClickHouse service that uses `/data/Database` as `path` in its config.
2. Extract `TeslaProduct_ClickHouse_20261217_160709.zip` over the configured data root (default `/data/Database`), preserving ownership.
3. Apply or diff `TeslaProduct_ClickHouse_schema_20261221_231900.sql` if the archive predates schema changes.
4. Restart ClickHouse and verify with `SELECT count() FROM TeslaProduct.<table>` on pilot tables.

Runtime credentials are **not** stored in this folder. Configure `/data/Database/.mleEtl/clickhouse.json` locally after restore.

## Git upload note

- PostgreSQL `.dump` and `*_schema_*.sql` files are small enough for normal Git hosts.
- `TeslaProduct_ClickHouse_*.zip` is **~51 GiB**. GitHub/Gitee reject files over ~100 MB. Upload the zip via **scp**, object storage, or Gitee/Git LFS if enabled—not plain `git push`.

## Regenerate backups on `.122`

PostgreSQL:

```bash
pg_dump -h /data/Database/TeslaProductPostgreSQL/socket -p 5432 -U tesla_product -d TeslaProduct -Fc -f TeslaProduct_PostgreSQL_<stamp>.dump
```

ClickHouse data: zip `/data/Database` per your existing packaging script (expect tens of GB and long run time).