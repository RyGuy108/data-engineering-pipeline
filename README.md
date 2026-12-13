# Weather Data Pipeline

This pipeline collects National Weather Service observations for Austin (KAUS), Chicago (KORD), and New York (KJFK). It builds a local analytical warehouse and a Tableau workbook to compare temperature, observation counts, and measurement completeness across stations.

## How it works

The pipeline saves each API batch as raw JSON Lines with a manifest, so it can replay the original input. PySpark normalizes units and types, deduplicates observations, and writes accepted and rejected records to separate Parquet datasets. DuckDB loads the curated records and commits the data, per-station checkpoints, and run audit in one transaction. The next run rereads a short overlap to pick up late arrivals.

The [Tableau workbook](dashboard/README.md) uses CSV snapshots exported from DuckDB. The scheduled Docker worker refreshes the workbook and checks that its data matches the warehouse. Reopen the generated workbook to see a refreshed snapshot.

## See it run

These come from the offline demo, which replays recorded NWS observations from September 13, 2026 through the full Spark, DuckDB and Tableau export path.

![Output of weather-pipeline demo with the status, quality counts and final warehouse summary marked](docs/images/dep_demo.png)

1. **Run status:** the demo passed and made no network calls.
2. **Quality checks:** of 16 input records in the first batch, 12 were accepted, 3 synthetic probes were rejected and 1 repeated delivery was deduplicated.
3. **Warehouse summary:** 18 observations from 3 stations across 2 committed batches, with per-station checkpoints for the next run.
4. **Dashboard audit:** the packaged Tableau workbook was reconciled against the warehouse.

![Every check in the demo report, plus the workbook audit result](docs/images/dep_checks.png)

1. **Validation:** duplicate deliveries are detected and invalid or incomplete records go to quarantine.
2. **Replay:** loading the same manifest again changes nothing in the warehouse.
3. **Rollback:** an error injected just before commit leaves every table as it was.
4. **Incremental load:** the recovery run adds only the newer observations and leaves the overlap window alone.
5. **Workbook audit:** the Tableau package matches the warehouse (41 of 41 structure and data checks).

![DuckDB queries against the demo warehouse showing per-station daily stats and per-batch load counts](docs/images/dep_warehouse.png)

1. **Station rollup:** New York and Chicago each have 6 observations with every measurement present.
2. **Missing data kept as null:** 5 of Austin's 6 recorded observations have no wind speed, so completeness is 72.2% and the gaps stay null instead of being filled in.
3. **First batch:** 16 records in, 12 inserted after the 3 rejections and 1 duplicate.
4. **Follow-up batch:** 9 records in; the 3 already loaded in the overlap window are unchanged and only 6 are inserted.

To reproduce, install as shown below and run `weather-pipeline demo --output-dir artifacts/demo`, then query `artifacts/demo/warehouse.duckdb`. The Tableau workbook itself is not pictured because it needs Tableau Desktop to render.

## Run locally

Use Python 3.11–3.13 and Java 17 or 21 on Linux or macOS. Set `JAVA_HOME` if PySpark cannot find Java. For a first run, try the recorded-data demo. It builds a separate warehouse and needs no live weather API.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
weather-pipeline demo --output-dir artifacts/demo
```

For recent live observations, run `weather-pipeline run --hours 24` followed by `weather-pipeline dashboard`. The warehouse is `data/warehouse.duckdb` and the packaged dashboard is `data/tableau/weather_observatory.twbx`. Configure stations and overlap in [`settings.toml`](settings.toml). The live API is for recent observations. Use `weather-pipeline replay` with a saved batch manifest to reprocess archived input.

For hourly container runs, use `sh scripts/compose.sh up --build -d`. Use Docker for Windows since the local writer relies on POSIX locking. See the [offline demo guide](docs/demo.md), [data model](docs/data-model.md), and [runbook](docs/runbook.md).
