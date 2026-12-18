"""Train-fitted historical averages and target-free holiday/trend features."""

from collections import defaultdict
from datetime import datetime
import math
from zoneinfo import ZoneInfo


HOLIDAY_SOURCE = 'https://www.opm.gov/policy-data-oversight/pay-leave/federal-holidays/#url=2025'
# Standard nationwide federal observed dates, checked against OPM on 2026-12-18.
# These scheduled dates were knowable before 2025. DC-only Inauguration Day is excluded.
# This is a documented calendar proxy, not an exhaustive NYC closure/event calendar.
HOLIDAYS_2025 = ('2025-01-01', '2025-01-20', '2025-02-17', '2025-05-26',
                 '2025-06-19', '2025-07-04', '2025-09-01', '2025-10-13',
                 '2025-11-11', '2025-11-27', '2025-12-25')
HOLIDAY_FEATURES = ['is_federal_holiday']
TREND_FEATURES = ['trend_previous_hour', 'trend_short_vs_daily']


def add_candidate_features(rows, timezone_name='America/New_York'):
    """Pure kernel: calendar from H; trends from existing strictly past-only features."""
    zone = ZoneInfo(timezone_name)
    from datetime import timezone
    result = []
    for row in rows:
        hour = row['hour_start']
        if hour.tzinfo is None:
            hour = hour.replace(tzinfo=timezone.utc)
        local_date = hour.astimezone(zone).date()
        if local_date.year != 2025:
            raise ValueError('Holiday calendar covers 2025 only; provide a versioned calendar for other years')
        needed = ['lag_1h','lag_2h','rolling_mean_3h','rolling_mean_24h']
        if any(row.get(n) is None or not math.isfinite(float(row[n])) for n in needed):
            raise ValueError('Trend features require known finite past history')
        result.append({**row, 'is_federal_holiday': local_date.isoformat() in HOLIDAYS_2025,
                       'trend_previous_hour':row['lag_1h']-row['lag_2h'],
                       'trend_short_vs_daily':row['rolling_mean_3h']-row['rolling_mean_24h']})
    return result


def fit_historical_average(rows):
    """Fit zone/local-hour means on all covered training counts (including warm-up)."""
    groups, zones = defaultdict(list), defaultdict(list)
    for row in rows:
        count = row['pickup_count']
        if row.get('split') != 'train':
            raise ValueError('Historical averages can only fit training rows')
        if count is None:
            continue  # Unknown coverage is excluded, never a zero.
        if count < 0 or not math.isfinite(float(count)):
            raise ValueError('Historical averages require nonnegative finite counts')
        zone, hour = row['zone_id'], row['pickup_hour_local'].hour
        groups[f'{zone}:{hour}'].append(count)
        zones[str(zone)].append(count)
    if not groups:
        raise ValueError('No observed training counts')
    all_values = [v for values in zones.values() for v in values]
    return {'group_means':{k:sum(v)/len(v) for k,v in groups.items()},
            'group_samples':{k:len(v) for k,v in groups.items()},
            'zone_means':{k:sum(v)/len(v) for k,v in zones.items()},
            'global_mean':sum(all_values)/len(all_values),
            'fitted_rows':len(all_values), 'fit_split':'train',
            'fallback':'training zone mean, then training global mean; parameters never updated on validation'}


def historical_average_predictions(rows, fitted):
    return [fitted['group_means'].get(f"{r['zone_id']}:{r['hour_of_day']}",
            fitted['zone_means'].get(str(r['zone_id']), fitted['global_mean'])) for r in rows]
