# data-ingestion

![lint](https://github.com/transitmatters/data-ingestion/workflows/lint/badge.svg?branch=main)
![test](https://github.com/transitmatters/data-ingestion/workflows/test/badge.svg?branch=main)
![deploy](https://github.com/transitmatters/data-ingestion/workflows/deploy/badge.svg?branch=main)

This is an app that can host all our data crunching jobs, especially those that use s3.

It uses Chalice, which makes it easy to add new functions that can be triggered on an interval or via rest API endpoint.

So far we have:

- Store MBTA Alerts data daily.
- Store number of trips with new trains on Orange and Red line daily.
- Store Bluebikes station status data every 5 min.
- Store ridership data
- Store each bus route's average weekday boardings by stop, for every fall season the MBTA has published (monthly; run by hand with `uv run python -m chalicelib.ridership.bus_stops` from `ingestor/`)
- Process and store speed restrictions
- Store daily reliability for The RIDE, commuter rail and the subway (excess trip time on the Red, Orange and Blue Lines) from the MBTA open data portal (weekly; backfill with `uv run python -m chalicelib.reliability.the_ride` / `commuter_rail` / `excess_trip_time` from `ingestor/`)
- Store daily scheduled Commuter Rail service measured against Regional Rail standards (frequency, span, clock-face, reverse-peak), alongside the GTFS ingest
- Store hourly Boston weather data (temperature + condition) for chart overlays
- Store daily, weekly and monthly subway trip metrics (speed, service, fleet age). To rebuild past dates, run the scripts in `ingestor/chalicelib/trip_metrics/` from `ingestor/`: `backfill` (trip metrics, with `BACKFILL_START_DATE`/`BACKFILL_END_DATE`), `backfill_fleet` (fleet fields only) or `backfill_track_mileage` (mileage only). Each rebuilds the weekly and monthly tables after.

To add a new lambda function, put the methods you need in a new file in chalicelib/.
Then add your trigger in app.py.
Then, add a policy.json file for any permissions you might need in .chalice/, updating .chalice/config.json accordingly.
Then add a block for the function to .chalice/resources.json (named after the function in CamelCase, e.g.
`store_overview_data` -> `StoreOverviewData`) with the `DD_API_KEY`, `DD_VERSION`, `DD_TAGS` and
`DD_GIT_REPOSITORY_URL` variables the other functions set; without it the function sends nothing to Datadog.
If you need secret environment variables, add them to that block too and make sure they are passed
with --parameter-override in the cloudformation deploy step of deploy.sh.
(Non-secret envvars can be added to config.json directly.)

## Development

Install [uv](https://docs.astral.sh/uv/) and the Python version in `.python-version` (`mise install` works), then from the repo root:

```bash
uv sync --group dev                                                # Install dependencies
uv run ruff check ingestor && uv run ruff format ingestor --check  # Lint
uv run pytest ingestor                                             # Run tests
```

The Chalice app lives in `ingestor/`: `app.py` defines the schedules, `chalicelib/` holds the job code and tests, and `.chalice/` holds per-function config, IAM policies, and the extra CloudFormation resources (DynamoDB tables). Deployment is handled by `devops/deploy.sh`, which CI runs on pushes to `main`.

### Backfills and the GTFS cache

Backfills that read GTFS (scheduled service, headway reliability) must use the GTFS cache shared by every TransitMatters repo. They exit if `GTFS_DATA_DIR` isn't set:

```bash
export GTFS_DATA_DIR="$HOME/transitmatters-gtfs"  # feeds go in $GTFS_DATA_DIR/sqlite_feeds
```

Don't point `LOCAL_ARCHIVE_PATH` or `GTFS_ARCHIVE_PATH` anywhere else. Most of `s3://tm-gtfs` is in Glacier Instant Retrieval, billed per GB read, plus S3 egress to your machine, so a full backfill that misses the cache costs ~$17 and ~200 GB of disk.
