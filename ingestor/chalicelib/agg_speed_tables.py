import concurrent.futures
import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Literal

import boto3
import numpy as np
import pandas as pd
from boto3.dynamodb.conditions import Key
from chalice import BadRequestError
from dynamodb_json import json_util as ddb_json

from . import constants, dynamo
from .car_ages import FLEET_MIX_PREFIX

dynamodb = boto3.resource("dynamodb")

# Fleet age columns (see car_ages.py) are only present once new-train tracking is live for a
# line, so they're added to the aggregation dict conditionally rather than unconditionally.
FLEET_AGE_MEAN_COLS = ["avg_car_age", "pct_new_trips"]


def fleet_cols(columns) -> list[str]:
    """Fleet metric columns present, including any fleet_mix_<type>."""
    return [col for col in columns if col in FLEET_AGE_MEAN_COLS or str(col).startswith(FLEET_MIX_PREFIX)]


@dataclass
class Line:
    Literal["line-red", "line-orange", "line-blue", "line-green", "line-mattapan"]


@dataclass
class Range:
    Literal["weekly", "monthly", "daily"]


@dataclass
class TripsByLineParams:
    line: Line
    start_date: str
    end_date: str
    agg: Range


def period_start(start_date: str, range: Range) -> str:
    """The Monday (weekly) or 1st (monthly) on or before start_date, as YYYY-MM-DD."""
    d = datetime.fromisoformat(start_date).date()
    if range == "weekly":
        d -= timedelta(days=d.weekday())
    else:
        d = d.replace(day=1)
    return d.strftime(constants.DATE_FORMAT_BACKEND)


def populate_table(line: Line, range: Range, start_date: str = "2016-01-01"):
    """Populate weekly or monthly aggregate speed table for a given line. Ran manually as a lambda in AWS console"""
    print(f"Populating {range} table")
    table = constants.TABLE_MAP[range]
    today = datetime.now().strftime(constants.DATE_FORMAT_BACKEND)
    trips = actual_trips_by_line(
        {
            # group_*_data drops a partial first period, so start at the period's beginning
            # or the week/month holding start_date would never be rebuilt.
            "start_date": period_start(start_date, range),
            "end_date": today,
            "line": line,
            "agg": range,
        }
    )
    dynamo.dynamo_batch_write(json.loads(json.dumps(trips), parse_float=Decimal), table["table_name"])
    print("Done")


def update_tables(range: Range):
    """Update weekly and monthly speed tables"""
    table = constants.TABLE_MAP[range]
    yesterday = datetime.now() - timedelta(days=1)
    start = table["get_update_start"]()
    failures = []
    for line in constants.LINES:
        start_string = datetime.strftime(start, constants.DATE_FORMAT_BACKEND)
        end_string = datetime.strftime(yesterday, constants.DATE_FORMAT_BACKEND)
        print(f"Updating {line} for {range} for week of {start_string} to {end_string}")
        try:
            trips = actual_trips_by_line(
                {
                    "start_date": start_string,
                    "end_date": end_string,
                    "line": line,
                    "agg": range,
                }
            )
            dynamo.dynamo_batch_write(json.loads(json.dumps(trips), parse_float=Decimal), table["table_name"])
            print("Done")
        except Exception as e:
            # Keep going so one bad line doesn't leave the others stale, but fail the run so the error is seen
            print(f"Updating {line} for {range} failed: {e!r}")
            failures.append((line, e))
    if failures:
        lines = ", ".join(line for line, _ in failures)
        raise RuntimeError(f"Updating the {range} table failed for {lines}") from failures[0][1]


def query_daily_trips_on_route(table_name: str, route: str, start_date: str, end_date: str):
    table = dynamodb.Table(table_name)
    query = {"KeyConditionExpression": Key("route").eq(route) & Key("date").between(start_date, end_date)}
    items = []
    # A query returns at most 1 MB per page; a full rebuild of one route spans years of rows.
    while True:
        response = table.query(**query)
        items.extend(response["Items"])
        if "LastEvaluatedKey" not in response:
            break
        query["ExclusiveStartKey"] = response["LastEvaluatedKey"]
    return ddb_json.loads(items)


def query_daily_trips_on_line(table_name: str, line: Line, start_date: str, end_date: str):
    route_keys = constants.LINE_TO_ROUTE_MAP[line]
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        futures = [
            executor.submit(query_daily_trips_on_route, table_name, route_key, start_date, end_date)
            for route_key in route_keys
        ]
        results = []
        for future in concurrent.futures.as_completed(futures):
            result = future.result()
            results.append(result)
    return results


def actual_trips_by_line(params: TripsByLineParams):
    try:
        start_date = params["start_date"]
        end_date = params["end_date"]
        line = params["line"]
        if line not in ["line-red", "line-blue", "line-green", "line-orange", "line-mattapan"]:
            raise BadRequestError("Invalid Line key.")
    except KeyError:
        raise BadRequestError("Missing or invalid parameters.")
    actual_trips = query_daily_trips_on_line("DeliveredTripMetrics", line, start_date, end_date)
    return aggregate_actual_trips(actual_trips, params["agg"], params["start_date"])


def aggregate_actual_trips(actual_trips, agg: Range, start_date: str):
    """Aggregate trips into lines and optionally week/month"""
    flat_data = [entry for sublist in actual_trips for entry in sublist]
    if not flat_data:
        # No daily rows anywhere in the range, e.g. before a line has any data. Periods without
        # daily rows are dropped below anyway, and an empty frame has no columns to group on.
        return []
    df = pd.DataFrame(flat_data)
    # A day without trip data is stored with count None and no speed fields. If no day in the range
    # has them (e.g. a line suspended all week), add the columns so those days aggregate like any
    # other day without data instead of failing on the missing column.
    for col in ("count", "total_time", "miles_covered"):
        if col not in df.columns:
            df[col] = np.nan
    df_grouped = group_data_by_date_and_branch(df)
    if agg == "weekly":
        return group_weekly_data(df_grouped, start_date)
    if agg == "monthly":
        return group_monthly_data(df_grouped, start_date)
    return_data = df_grouped.reset_index()
    return return_data.to_dict(orient="records")


def fill_na_except_fleet_age(df: pd.DataFrame):
    """Zero-fill missing values, but leave fleet age columns as NaN.

    Zero is a real value for trip counts and mileage, but not for an average car age --
    filling it there invents a datapoint for periods the source data can't speak to
    (vehicle labels only start appearing in the source around Dec 2018).
    """
    skip = set(fleet_cols(df.columns))
    return df.fillna({col: 0 for col in df.columns if col not in skip})


def to_records_dropping_empty_fleet_age(df: pd.DataFrame):
    """Serialize rows, omitting fleet age fields that have no underlying data.

    DynamoDB can't store NaN, and omitting the attribute keeps "no fleet data for this
    period" distinct from a genuine measurement.
    """
    cols = fleet_cols(df.columns)
    records = df.to_dict(orient="records")
    for record in records:
        for col in cols:
            if pd.isna(record[col]):
                del record[col]
    return records


def group_monthly_data(df: pd.DataFrame, start_date: str):
    agg_dict = {"miles_covered": "sum", "count": "median", "total_time": "sum", "line": "min"}
    for col in fleet_cols(df.columns):
        agg_dict[col] = "mean"
    df_monthly = df.resample("ME").agg(agg_dict)
    # Periods with no daily rows have no line; zero-filling would write line: 0 to a string hash key.
    df_monthly = df_monthly[df_monthly["line"].notna()]
    df_monthly = fill_na_except_fleet_age(df_monthly)
    df_monthly.index = [datetime(x.year, x.month, 1) for x in df_monthly.index.tolist()]
    # Drop the first month if it is incomplete
    if datetime.fromisoformat(start_date).day != 1:
        df_monthly = df_monthly.tail(-1)
    df_monthly["date"] = df_monthly.index.strftime("%Y-%m-%d")
    return to_records_dropping_empty_fleet_age(df_monthly)


def group_weekly_data(df: pd.DataFrame, start_date: str):
    # Group from Monday - Sunday
    agg_dict = {"miles_covered": "sum", "count": "median", "total_time": "sum", "line": "min"}
    for col in fleet_cols(df.columns):
        agg_dict[col] = "mean"
    df_weekly = df.resample("W-SUN").agg(agg_dict)
    # Periods with no daily rows have no line; zero-filling would write line: 0 to a string hash key.
    df_weekly = df_weekly[df_weekly["line"].notna()]
    df_weekly = fill_na_except_fleet_age(df_weekly)
    # Pandas resample uses the end date of the range as the index. So we subtract 6 days to convert to first date of the range.
    df_weekly.index = df_weekly.index - pd.Timedelta(days=6)
    # Drop the first week if it is incomplete
    if datetime.fromisoformat(start_date).weekday() != 0:
        df_weekly = df_weekly.tail(-1)
    # Convert date back to string.
    df_weekly["date"] = df_weekly.index.strftime("%Y-%m-%d")
    return to_records_dropping_empty_fleet_age(df_weekly)


def group_data_by_date_and_branch(df: pd.DataFrame):
    """Convert data from objects with specific route/date/direction to data by date."""
    # Set values for date to NaN when any entry for a different branch/direction has miles_covered as nan.
    df.loc[
        df.groupby("date")["miles_covered"].transform(lambda x: (np.isnan(x)).any()),
        ["count", "total_time", "miles_covered"],
    ] = np.nan
    # Aggregate valuues.
    agg_dict = {
        "miles_covered": lambda x: np.nan if all(np.isnan(i) for i in x) else np.nansum(x),
        "total_time": lambda x: np.nan if all(np.isnan(i) for i in x) else np.nansum(x),
        "count": lambda x: np.nan if all(np.isnan(i) for i in x) else np.nansum(x),
        "line": "first",
    }
    for col in fleet_cols(df.columns):
        agg_dict[col] = "first"
    df_grouped = df.groupby("date").agg(agg_dict).reset_index()
    # use datetime for index rather than string.
    df_grouped.set_index(pd.to_datetime(df_grouped["date"]), inplace=True)
    # Remove date column (it is the index.)
    df_grouped.drop("date", axis=1, inplace=True)
    return df_grouped
