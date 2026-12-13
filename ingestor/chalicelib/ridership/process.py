import logging
from collections import defaultdict
from datetime import date
from tempfile import NamedTemporaryFile
from typing import Dict, Union

import numpy as np
import pandas as pd
from pandas.tseries.holiday import USFederalHolidayCalendar

from .config import SUBWAY_RIDERSHIP_MAX_DATE
from .stations import STATION_STOPS

logger = logging.getLogger(__name__)

unofficial_labels_map = {
    "SL1": "741",
    "SL2": "742",
    "SL3": "743",
    "SL4": "751",
    "SL5": "749",
    "SLW": "746",
    "Red Line": "Red",
    "Orange Line": "Orange",
    "Green Line": "Green",
    "Blue Line": "Blue",
}

unofficial_cr_labels_map = {
    # Commuter Rail
    "Fitchburg": "CR-Fitchburg",
    "Needham": "CR-Needham",
    "Greenbush": "CR-Greenbush",
    "Fairmount": "CR-Fairmount",
    "Providence/Stoughton": "CR-Providence",
    "Newburyport/Rockport": "CR-Newburyport",
    "Framingham/Worcester": "CR-Worcester",
    "Franklin/Foxboro": "CR-Franklin",
    "Middleborough/Lakeville": "CR-Middleborough",
    "Fall.River/New.Bedford": "CR-NewBedford",
    "Fall River/New Bedford": "CR-NewBedford",
    "Lowell": "CR-Lowell",
    "Haverhill": "CR-Haverhill",
    "Kingston": "CR-Kingston",
}

unofficial_ferry_labels_map = {
    # Ferry
    "F1": "Boat-F1",
    "F2H": "Boat-F1",
    "F3": "Boat-EastBoston",
    "F4": "Boat-F4",
    "F5": "Boat-Lynn",
    "F6": "Boat-F6",
    "F7": "Boat-F7",
    "F8": "Boat-F8",
    "F9": "Boat-F9",
    "Charlestown Ferry": "Boat-F4",
    "Hingham/Hull Ferry": "Boat-F1",
    "East Boston Ferry": "Boat-EastBoston",
    "Lynn Ferry": "Boat-Lynn",
    "Winthrop Ferry": "Boat-F6",
    "Quincy Ferry": "Boat-F7",
    "Winthrop/Quincy Ferry": "Boat-F8",
}


def pre_process_csv(
    path_to_csv_file: str,
    date_key: str,
    route_key: str | None,
    count_key: str,
    route_name: str | None = None,
):
    """Pre-process a per-trip or per-day CSV file into daily totals per route.

    Reads the CSV, sums the count values by service date and route, and writes the
    result to a temporary CSV file. format_ridership_csv then averages the peak days
    of each week, as for the other modes.

    Args:
        path_to_csv_file: Path to the input CSV file.
        date_key: Column name containing date values.
        route_key: Column name containing route identifiers. If None and
            route_name is provided, a 'Route' column is added with route_name.
        count_key: Column name containing ridership counts.
        route_name: Constant route name to assign when route_key is None.

    Returns:
        Path to a temporary CSV file containing the daily totals.
    """
    if route_key is None and route_name is not None:
        route_key = "Route"
        df = pd.read_csv(path_to_csv_file, usecols=[date_key, count_key])
        df[route_key] = route_name
    else:
        df = pd.read_csv(path_to_csv_file, usecols=[date_key, route_key, count_key])

    df[date_key] = pd.to_datetime(df[date_key], format="mixed", errors="coerce")
    df = df.dropna(subset=[date_key])
    # Sum per day, not per week: a weekly total dated on its Monday was dropped when that Monday was a
    # holiday, and otherwise stored a 7-day total where the other modes store an average weekday (#255).
    # Ferry times are local and RIDE dates are Eastern midnight in UTC, so the date part is the service date.
    df[date_key] = df[date_key].dt.strftime("%Y-%m-%d")

    grouped_df = df.groupby([date_key, route_key])[count_key].agg("sum").reset_index()
    tmp_path = NamedTemporaryFile().name
    grouped_df.to_csv(tmp_path, index=False)
    return tmp_path


def format_ridership_csv(
    path_to_csv_file: str,
    date_key: str,
    route_key: str,
    count_key: str,
    route_ids_map: Union[None, Dict[str, str]] = None,
):
    """Format a ridership CSV into a dict of weekly average peak-day counts by route.

    Reads ridership data, filters to weekday non-holiday (peak) days, computes
    weekly averages per route, and returns the results grouped by route ID.

    Args:
        path_to_csv_file: Path to the input CSV file.
        date_key: Column name containing date values.
        route_key: Column name containing route identifiers.
        count_key: Column name containing ridership counts.
        route_ids_map: Optional mapping from raw route names to canonical route IDs.

    Returns:
        Dict mapping route IDs to lists of dicts with 'date' and 'count' keys.
    """
    # read data, convert to datetime
    df = pd.read_csv(path_to_csv_file)
    df[date_key] = pd.to_datetime(df[date_key])

    # add holidays
    cal = USFederalHolidayCalendar()
    holidays = cal.holidays(start=df[date_key].min(), end=df[date_key].max())

    # mark as holiday and weekday
    df["holiday"] = df[date_key].dt.normalize().isin(holidays)
    df["weekday"] = df[date_key].dt.dayofweek

    # define peak, mark weekdays, convert service date back
    conditions = [(df["holiday"] == False) & (df["weekday"] < 5)]
    choices = ["peak"]
    df["peak"] = np.select(conditions, choices, default="offpeak")
    df["week"] = df[date_key].dt.isocalendar().week
    df["year"] = df[date_key].dt.isocalendar().year
    df[date_key] = df[date_key].dt.date.astype(str)

    # limit data to just peak
    final = df[df["peak"] == "peak"]

    final = final.groupby(["year", "week", route_key])[count_key].mean().round().reset_index()

    # Several raw routes can map to the same route ID (e.g. F1 and F2H -> Boat-F1), so sum them
    if route_ids_map:
        # A new label (e.g. a new CR station or ferry route) is skipped rather than
        # failing the whole ridership update for every mode.
        unknown = set(final[route_key]) - set(route_ids_map)
        if unknown:
            logger.warning(f"Skipping {route_key} values missing from the label map: {sorted(unknown)}")
            final = final[final[route_key].isin(route_ids_map.keys())].copy()
        final[route_key] = final[route_key].map(route_ids_map.__getitem__)
        final = final.groupby(["year", "week", route_key])[count_key].sum().reset_index()

    # Label each week with its ISO Monday, even when no row falls on it (e.g. a holiday Monday no route ran)
    final[date_key] = [
        date.fromisocalendar(int(y), int(w), 1).isoformat() for y, w in zip(final["year"], final["week"])
    ]

    # get list of routes
    routelist = list(set(final[route_key].tolist()))

    # create dict
    output = {}

    # write out each set of routes to dict
    for route in routelist:
        for_route = final[final[route_key] == route]
        only_date_and_count = for_route[[date_key, count_key]].dropna()
        dictdata = only_date_and_count.rename(columns={date_key: "date", count_key: "count"}).to_dict(orient="records")
        output[route] = dictdata
    return output


def get_weekly_peak_averages(df: pd.DataFrame, date_key: str, group_key: str, count_key: str) -> pd.DataFrame:
    """Average each group's counts over the peak days of each ISO week.

    Peak days are weekdays that aren't federal holidays. Each week is labelled with its Monday.

    Args:
        df: Daily data with date, group and count columns.
        date_key: Column name containing dates.
        group_key: Column name to average within (e.g. route or station).
        count_key: Column name containing counts.

    Returns:
        DataFrame with year, week, group_key, count_key and date_key (the week's Monday) columns.
    """
    df[date_key] = pd.to_datetime(df[date_key])

    # add holidays
    cal = USFederalHolidayCalendar()
    holidays = cal.holidays(start=df[date_key].min(), end=df[date_key].max())

    # mark as holiday and weekday
    df["holiday"] = df[date_key].dt.normalize().isin(holidays)
    df["weekday"] = df[date_key].dt.dayofweek

    # define peak, mark weekdays, convert service date back
    conditions = [(df["holiday"] == False) & (df["weekday"] < 5)]  # noqa: E712
    choices = ["peak"]
    df["peak"] = np.select(conditions, choices, default="offpeak")
    df["week"] = df[date_key].dt.isocalendar().week
    df["year"] = df[date_key].dt.isocalendar().year
    df[date_key] = df[date_key].dt.date.astype(str)

    # select date of the week
    dates = df[df["weekday"] == 0]
    dates = dates[[date_key, "week", "year"]].drop_duplicates()

    # limit data to just peak, merge back dates
    final = df[df["peak"] == "peak"]
    final = final.groupby(["year", "week", group_key])[count_key].mean().round().reset_index()

    return final.merge(dates, on=["week", "year"], how="left")


def _drop_subway_days_after_cutoff(df: pd.DataFrame) -> pd.DataFrame:
    """Drop gated validation rows after SUBWAY_RIDERSHIP_MAX_DATE (see config.py)."""
    # TODO: Temporary workaround for the MBTA's undercounted Nov 2026 files; remove with SUBWAY_RIDERSHIP_MAX_DATE.
    if SUBWAY_RIDERSHIP_MAX_DATE is None:
        return df
    return df[pd.to_datetime(df["servicedate"]) <= pd.Timestamp(SUBWAY_RIDERSHIP_MAX_DATE)]


def format_subway_data(path_to_csv_file: str):
    """Format subway gated station validation data into weekly peak-day averages.

    Reads the subway CSV, filters to peak weekdays, computes weekly average
    validations per route/line, and maps route names to canonical IDs.

    Args:
        path_to_csv_file: Path to the subway ridership CSV file.

    Returns:
        Dict mapping route IDs to lists of dicts with 'date' and 'count' keys.
    """
    df = _drop_subway_days_after_cutoff(pd.read_csv(path_to_csv_file))
    # Weeks with no Monday row (e.g. a file starting mid-week) have no date; drop them
    # before fillna(0) below would turn the date into 0 and break sorting later.
    final = get_weekly_peak_averages(df, "servicedate", "route_or_line", "validations").dropna(subset=["servicedate"])

    # get list of bus routes
    routelist = list(set(final["route_or_line"].tolist()))

    # create dict
    output = {}

    # write out each set of routes to dict
    for route in routelist:
        dftemp = final[final["route_or_line"] == route].fillna(0).astype({"validations": int})
        dictdata = (
            dftemp[["servicedate", "validations"]]
            .rename(columns={"servicedate": "date", "validations": "count"})
            .to_dict(orient="records")
        )
        rewritten_route_id = unofficial_labels_map.get(route) or route
        output[rewritten_route_id] = dictdata

    return output


def format_subway_station_data(path_to_csv_file: str):
    """Format subway gated station validations into weekly peak-day averages per station, by line.

    Args:
        path_to_csv_file: Path to the "Gated Station Validations by station" CSV file.

    Returns:
        Dict mapping line IDs to date-sorted lists of dicts with 'date' and 'stations' keys, where
        'stations' maps each parent stop ID on the line to its average peak-day validations that week.
        Transfer stations appear under every line that serves them.
    """
    df = _drop_subway_days_after_cutoff(pd.read_csv(path_to_csv_file))

    unknown_names = set(df["stationname"]) - STATION_STOPS.keys()
    if unknown_names:
        logger.warning(f"Skipping stations missing from STATION_STOPS: {sorted(unknown_names)}")
    df = df[df["stationname"].isin(STATION_STOPS.keys())].copy()

    # Some stations were renamed over the years (e.g. "Charles MGH" -> "Charles/MGH")
    df["stop_id"] = df["stationname"].map(lambda name: STATION_STOPS[name][0])
    df = df.groupby(["servicedate", "stop_id"], as_index=False)["validations"].sum()

    weekly = get_weekly_peak_averages(df, "servicedate", "stop_id", "validations").dropna(subset=["servicedate"])

    lines_by_stop_id = {stop_id: line_ids for stop_id, line_ids in STATION_STOPS.values()}
    stations_by_line_and_date: Dict[str, Dict[str, Dict[str, int]]] = defaultdict(lambda: defaultdict(dict))
    for row in weekly.itertuples(index=False):
        for line_id in lines_by_stop_id[row.stop_id]:
            stations_by_line_and_date[line_id][row.servicedate][row.stop_id] = int(row.validations)

    return {
        line_id: [{"date": date, "stations": stations} for date, stations in sorted(by_date.items())]
        for line_id, by_date in stations_by_line_and_date.items()
    }


def format_bus_data(path_to_excel_file: str):
    """Format bus ridership data from an Excel file into weekly counts by route.

    Reads the 'Weekly by Route' sheet, normalizes column names, and groups
    ridership data by route with mapped canonical route IDs.

    Args:
        path_to_excel_file: Path to the bus ridership Excel file.

    Returns:
        Dict mapping route IDs to lists of dicts with 'date' and 'count' keys.
    """
    # read data - new format doesn't need skiprows
    df = pd.read_excel(
        path_to_excel_file,
        sheet_name="Weekly by Route",
        keep_default_na=False,
        na_values=["N/A", "999999", "NULL"],
    )

    # Check if this is the new format (has WeekStartDay, Route, TotalRiders columns)
    if "WeekStartDay" in df.columns and "Route" in df.columns and "TotalRiders" in df.columns:
        # New format - data is already in the right structure
        df = df.rename(columns={"Route": "route", "WeekStartDay": "date", "TotalRiders": "count"})
        # cast empty/NULL values to 0
        df = df.replace(to_replace=["", "NULL"], value=0)
        # Convert route numbers to strings to match GTFS format
        df["route"] = df["route"].astype(str)
        # change datetime to date
        df["date"] = pd.to_datetime(
            df["date"],
            format="mixed",
        ).dt.date.astype(str)

    # get list of bus routes
    routelist = list(set(df["route"].tolist()))

    # create dict
    output = {}

    # write out each set of routes to dict
    for route in routelist:
        dftemp = df[df["route"] == route].fillna(0).astype({"count": int})
        dictdata = dftemp[["date", "count"]].to_dict(orient="records")
        rewritten_route_id = unofficial_labels_map.get(route) or route
        output[rewritten_route_id] = dictdata

    return output


def format_cr_data(path_to_ridershp_file: str):
    """Format commuter rail ridership data into weekly peak-day averages by line.

    Args:
        path_to_ridershp_file: Path to the commuter rail ridership CSV file.

    Returns:
        Dict mapping CR route IDs to lists of dicts with 'date' and 'count' keys.
    """
    ridership_by_route = format_ridership_csv(
        path_to_csv_file=path_to_ridershp_file,
        date_key="servicedate",
        route_key="line",
        count_key="estimated_boardings",
        route_ids_map=unofficial_cr_labels_map,
    )
    return ridership_by_route


def format_ferry_data(path_to_ridership_file: str):
    """Format ferry ridership data into weekly peak-day averages by route.

    Pre-processes daily departure data into weekly aggregates, then formats
    into peak-day averages with canonical ferry route IDs.

    Args:
        path_to_ridership_file: Path to the ferry ridership CSV file.

    Returns:
        Dict mapping ferry route IDs to lists of dicts with 'date' and 'count' keys.
    """
    preprocess = pre_process_csv(
        path_to_csv_file=path_to_ridership_file,
        date_key="actual_departure",
        route_key="route_id",
        count_key="pax_on",
    )
    ridership_by_route = format_ridership_csv(
        path_to_csv_file=preprocess,
        date_key="actual_departure",
        route_key="route_id",
        count_key="pax_on",
        route_ids_map=unofficial_ferry_labels_map,
    )
    return ridership_by_route


def format_the_ride_data(path_to_ridership_file: str):
    """Format The RIDE paratransit ridership data into weekly peak-day averages.

    Pre-processes daily completed trip data into weekly aggregates, then
    formats into peak-day averages under a single 'RIDE' route.

    Args:
        path_to_ridership_file: Path to The RIDE ridership CSV file.

    Returns:
        Dict mapping 'RIDE' to a list of dicts with 'date' and 'count' keys.
    """
    preprocess = pre_process_csv(
        path_to_csv_file=path_to_ridership_file,
        date_key="TripDate",
        route_key=None,
        route_name="RIDE",
        count_key="CompletedTrips",
    )
    ridership_by_route = format_ridership_csv(
        path_to_csv_file=preprocess,
        date_key="TripDate",
        route_key="Route",
        count_key="CompletedTrips",
    )
    return ridership_by_route


def get_ridership_by_route_id(
    path_to_subway_file: str | None,
    path_to_bus_file: str | None,
    path_to_cr_file: str | None,
    path_to_ferry_file: str | None,
    path_to_ride_file: str | None,
    failures: list[tuple[str, Exception]] | None = None,
):
    """Process all ridership files and merge into a single dict keyed by route ID.

    Formats each transit mode's data file (if provided) and combines the results
    into a unified mapping of route IDs to ridership entries.

    Args:
        path_to_subway_file: Path to the subway ridership CSV, or None to skip.
        path_to_bus_file: Path to the bus ridership Excel file, or None to skip.
        path_to_cr_file: Path to the commuter rail ridership CSV, or None to skip.
        path_to_ferry_file: Path to the ferry ridership CSV, or None to skip.
        path_to_ride_file: Path to The RIDE ridership CSV, or None to skip.
        failures: If given, a mode whose file can't be formatted is logged, skipped and appended
            here as (mode, exception), so the other modes still update. If None, it raises.

    Returns:
        Dict mapping route IDs to lists of dicts with 'date' and 'count' keys,
        spanning all provided transit modes.
    """
    modes = [
        ("subway", format_subway_data, path_to_subway_file),
        ("bus", format_bus_data, path_to_bus_file),
        ("commuter rail", format_cr_data, path_to_cr_file),
        ("ferry", format_ferry_data, path_to_ferry_file),
        ("The RIDE", format_the_ride_data, path_to_ride_file),
    ]
    ridership_by_route_id = {}
    for mode, format_mode, path in modes:
        if not path:
            continue
        try:
            ridership_by_route_id.update(format_mode(path))
        except Exception as e:
            if failures is None:
                raise
            logger.exception(f"Couldn't format {mode} ridership; skipping it")
            failures.append((mode, e))
    return ridership_by_route_id
