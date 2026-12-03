"""Share of scheduled trips delivered, shown next to the Service cell's trips per day.

Subway counts trains run at a typical stop against the trips scheduled there (HeadwayReliability's
delivered_trips and scheduled_trips), over the same weeks as its Trips dropped cell. The two add up
to 100% unless the T ran extra trains, which can carry delivered past 100% but never cancel a
dropped trip elsewhere. The dashboard's Service page compares service
hours instead, which run high when trains are slow and low when they beat a padded schedule or a
Green Line train changes trip ids partway through. Bus counts scheduled trips that LAMP never saw a
vehicle for (mbta-performance's DeliveredTripMetricsBus rows).
"""

from datetime import datetime

from .dropped import weekly_totals
from .series import js_round, week_start

# Weeks pooled, like the other cells' scores.
RECENT_WEEKS = 4

BUS_TRIP_FIELDS = ["scheduled_trips", "unobserved_trips", "unobserved_waived_trips"]


def _recent_days(days: set[str], now: datetime) -> set[str]:
    """`days` within the last RECENT_WEEKS complete Monday-to-Sunday weeks that have any."""
    this_week = week_start(now.date().isoformat())
    weeks = sorted({week_start(day) for day in days if week_start(day) < this_week})[-RECENT_WEEKS:]
    return {day for day in days if week_start(day) in weeks}


def subway_delivered_share(rows: list[dict] | None, now: datetime) -> float | None:
    """Trips delivered over trips scheduled, in complete weeks with delivered counts on every day."""
    counted = [row for row in rows or [] if row.get("delivered_trips") is not None]
    recent = weekly_totals(counted, "scheduled_trips", "delivered_trips", now)[-RECENT_WEEKS:]
    scheduled = sum(week[1] for week in recent)
    return sum(week[2] for week in recent) / scheduled if scheduled else None


def bus_delivered_share(rows: list[dict] | None, now: datetime) -> float | None:
    """Scheduled trips LAMP saw a bus on, over all scheduled trips, on recent days."""
    with_trips = [row for row in rows or [] if row.get("scheduled_trips")]
    days = _recent_days({row["date"] for row in with_trips}, now)
    recent = [row for row in with_trips if row["date"] in days]
    scheduled = sum(row["scheduled_trips"] for row in recent)
    if not scheduled:
        return None
    return 1 - sum(row.get("unobserved_trips") or 0 for row in recent) / scheduled


def with_delivered(cell: dict, share: float | None, what: str) -> dict:
    """The Service cell with the delivered share after its trips per day."""
    if share is None:
        return cell
    text = f"{js_round(share * 100)}% of scheduled {what} delivered"
    return {**cell, "secondary": f"{cell['secondary']} · {text}" if cell.get("secondary") else text}
