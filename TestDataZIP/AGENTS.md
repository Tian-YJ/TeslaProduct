# TestDataZIP project boundary

- This directory is an independent project. Its plans, schemas, scripts, business rules, state, and operational lifecycle must be designed and maintained independently.
- Do not import, invoke, copy implementation code from, or use design documents in the sibling MLEParser project as an implementation reference. Changes to that project require a separate explicit task.
- Own entry points: download.py, mleParser.py, mleValidation.py, mleMonitor.py, zipDownloadDashboard.html. Keep parsing, validation, and monitoring responsibilities within these files.
- Use the project's independent vendor MLA executable at /home/tesla_product/.local/share/teslaProduct/TestDataZIP/mlaTool/mla. Never point it at an executable inside another project.
- Own current structured data: /data/Database and its .mleEtl runtime; own ClickHouse database: TeslaProduct.
- /data/zip/logs/mle_etl_20261101 and /data/zip/mleStructured are this project's earlier ETL state and artifacts, not another project's parser state. They are still referenced and must not be deleted merely because the earlier worker is stopped.
- Download, copy, live-recovery, and October-relocation runtime directories under /data/zip/logs belong to this project.
- Existing original ZIPs are source data. Do not treat source data, published data, checkpoints, or active dependencies as disposable task files. Cleanup must establish ownership, references, and retention requirements.
- Own services: teslaMleParser, teslaMleMonitor, teslaClickHouse, teslaOctoberMigration. Treat the other project's services and database as outside this scope.
