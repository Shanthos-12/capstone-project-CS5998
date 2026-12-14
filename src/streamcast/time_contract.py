"""Explicit local-time ambiguity and source-hour coverage contracts."""

from collections import Counter


def validate_timestamp_policy(data: dict) -> None:
    if (data.get("timezone") != "America/New_York"
        or data.get("timestamp_policy") != "naive_local_new_york"
        or data.get("nonexistent_time_policy") != "reject"
        or data.get("ambiguous_time_policy") not in {"fail_month", "quarantine_hours"}):
        raise ValueError("Require New York naive-local timestamps, reject nonexistent times, and fail_month or quarantine_hours ambiguity policy")


def quarantined_hours(hours: list[tuple]) -> list[dict]:
    """Both UTC folds are unknown when a local hour occurs more than once."""
    counts = Counter(row[1] for row in hours)
    return [{"pickup_hour_utc": row[0].isoformat() + "Z",
             "pickup_hour_local": row[1].isoformat(), "utc_offset_minutes": row[2],
             "reason": "ambiguous_local_time"}
            for row in hours if counts[row[1]] > 1]
