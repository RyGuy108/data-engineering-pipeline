# Weather Data Pipeline

This pipeline collects National Weather Service observations for Austin (KAUS), Chicago (KORD), and New York (KJFK). It builds a local analytical warehouse and a Tableau workbook to compare temperature, observation counts, and measurement completeness across stations.

## How it works

The pipeline saves each API batch as raw JSON Lines with a manifest, so it can replay the original input. PySpark normalizes units and types, deduplicates observations, and writes accepted and rejected records to separate Parquet datasets. DuckDB loads the curated records and commits the data, per-station checkpoints, and run audit in one transaction. The next run rereads a short overlap to pick up late arrivals.

The [Tableau workbook](dashboard/README.md) uses CSV snapshots exported from DuckDB. The scheduled Docker worker refreshes the workbook and checks that its data matches the warehouse. Reopen the generated workbook to see a refreshed snapshot.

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
