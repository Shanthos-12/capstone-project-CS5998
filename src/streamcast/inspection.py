"""Inspect source files without filtering, deduplicating or fabricating coverage."""

from collections import Counter
from datetime import datetime
from pathlib import Path

import duckdb

from streamcast.ingestion import read_lookup, sha256, utc_now, validate_file


def inspect_month(trips_path: Path, lookup_path: Path, month: str) -> dict:
    records = read_lookup(lookup_path)
    validation = validate_file(trips_path, "trips")
    start = datetime.strptime(month, "%Y-%m")
    end = start.replace(year=start.year + 1, month=1) if start.month == 12 else start.replace(month=start.month + 1)
    with duckdb.connect() as con:
        con.execute("SET threads = 2")
        con.execute("SET memory_limit = '1GB'")
        con.read_parquet(str(trips_path)).create_view("trips")
        con.execute("CREATE TABLE lookup (id INTEGER, borough VARCHAR, zone VARCHAR)")
        con.executemany("INSERT INTO lookup VALUES (?, ?, ?)", [(int(r["LocationID"]), r["Borough"], r["Zone"]) for r in records])
        columns = con.sql("DESCRIBE trips").fetchall()
        null_sql = ", ".join('COUNT(*) - COUNT("' + row[0].replace('"', '""') + '")' for row in columns)
        nulls = con.sql(f"SELECT {null_sql} FROM trips").fetchall()[0]
        report = {
            "inspected_at_utc": utc_now(), "month": month,
            "trip_file": trips_path.name, "trip_size_bytes": trips_path.stat().st_size,
            "trip_sha256": sha256(trips_path), "lookup_sha256": sha256(lookup_path),
            "row_count": validation["rows"],
            "columns": [{"name": row[0], "duckdb_type": row[1], "null_count": null} for row, null in zip(columns, nulls)],
            "lookup": {
                "rows": len(records), "columns": list(records[0]),
                "borough_counts": dict(sorted(Counter(r["Borough"] for r in records).items())),
                "special_entries": [r for r in records if int(r["LocationID"]) in {264, 265}],
            },
        }
        for column in ["tpep_pickup_datetime", "tpep_dropoff_datetime"]:
            low, high = con.sql(f'SELECT MIN("{column}"), MAX("{column}") FROM trips').fetchall()[0]
            report[column + "_range"] = {"min": str(low), "max": str(high)}
        values = con.execute("""
            SELECT COUNT(*) FILTER (WHERE tpep_pickup_datetime < ?),
                   COUNT(*) FILTER (WHERE tpep_pickup_datetime >= ?),
                   COUNT(*) FILTER (WHERE tpep_pickup_datetime >= ? AND tpep_pickup_datetime < ?),
                   COUNT(DISTINCT date_trunc('hour', tpep_pickup_datetime)) FILTER
                       (WHERE tpep_pickup_datetime >= ? AND tpep_pickup_datetime < ?),
                   COUNT(*) FILTER (WHERE tpep_dropoff_datetime < tpep_pickup_datetime),
                   COUNT(*) FILTER (WHERE tpep_dropoff_datetime = tpep_pickup_datetime)
            FROM trips
        """, [start, end, start, end, start, end]).fetchall()[0]
        report["timestamp_checks"] = dict(zip([
            "pickups_before_month", "pickups_after_or_at_month_end", "pickups_in_month",
            "distinct_observed_pickup_hours_in_month", "dropoff_before_pickup", "dropoff_equals_pickup",
        ], values))
        report["pickup_month_distribution"] = [dict(zip(["month", "rows"], row)) for row in con.sql("SELECT strftime(tpep_pickup_datetime, '%Y-%m'), COUNT(*) FROM trips GROUP BY 1 ORDER BY 1").fetchall()]
        report["zones"] = {}
        for column in ["PULocationID", "DOLocationID"]:
            invalid = con.sql(f'SELECT "{column}", COUNT(*) FROM trips WHERE "{column}" IS NOT NULL AND "{column}" NOT IN (SELECT id FROM lookup) GROUP BY 1 ORDER BY 1').fetchall()
            special = con.sql(f'SELECT "{column}", COUNT(*) FROM trips WHERE "{column}" IN (264, 265) GROUP BY 1 ORDER BY 1').fetchall()
            report["zones"][column] = {
                "absent_from_lookup_rows": sum(row[1] for row in invalid),
                "absent_from_lookup_ids": [{"id": row[0], "rows": row[1]} for row in invalid],
                "null_rows": nulls[[r[0] for r in columns].index(column)],
                "special_lookup_entries": [{"id": row[0], "rows": row[1]} for row in special],
            }
        report["pickup_borough_counts_in_month"] = [dict(zip(["borough", "rows"], row)) for row in con.execute("""
            SELECT COALESCE(l.borough, '[not in lookup]'), COUNT(*)
            FROM trips t LEFT JOIN lookup l ON t.PULocationID = l.id
            WHERE tpep_pickup_datetime >= ? AND tpep_pickup_datetime < ?
            GROUP BY 1 ORDER BY 2 DESC
        """, [start, end]).fetchall()]
    report["notes"] = [
        "Inspection only: no records filtered or deduplicated; anomaly counts may overlap.",
        "Naive source timestamps are reported as stored. No timezone conversion or DST policy has been applied.",
        "Observed hours and successful file receipt do not prove completeness of real-world pickup reporting.",
        "IDs 264/265 are valid lookup entries but are not usable geographic Manhattan zones.",
        "SHA-256 is a locally recorded integrity fingerprint, not an independently published TLC checksum.",
    ]
    return report
