"""Strict keyed forecast evaluation; no model-specific row dropping."""

from collections import defaultdict
import math


BASELINES = {"previous_hour": "lag_1h", "previous_day": "lag_24h", "previous_week": "lag_168h"}


def metrics(actual, predicted):
    if not actual or len(actual) != len(predicted):
        raise ValueError("Metrics require nonempty aligned actual/predicted counts")
    if any(not math.isfinite(float(v)) or v < 0 for v in [*actual, *predicted]):
        raise ValueError("Counts and forecasts must be finite and nonnegative")
    errors = [abs(a-p) for a, p in zip(actual, predicted)]
    numerator, denominator = sum(errors), sum(actual)
    return {"rows": len(actual), "mae": numerator/len(actual),
            "rmse": math.sqrt(sum(e*e for e in errors)/len(errors)),
            "wape": numerator/denominator if denominator else None,
            "absolute_error_sum": numerator, "actual_sum": denominator}


def keyed_predictions(rows, values):
    """Join by (UTC hour, zone); reject missing, duplicate and extra forecasts."""
    keys = [(r["hour_start"], r["zone_id"]) for r in rows]
    if len(set(keys)) != len(keys):
        raise ValueError("Duplicate target keys")
    predictions = {}
    for hour, zone, prediction in values:
        key = (hour, zone)
        if key in predictions:
            raise ValueError("Duplicate prediction keys")
        if prediction is None or not math.isfinite(float(prediction)) or prediction < 0:
            raise ValueError("Missing, negative or nonfinite prediction")
        predictions[key] = float(prediction)
    if set(predictions) != set(keys):
        raise ValueError("Prediction/target keys differ; no silent exclusions allowed")
    return [predictions[k] for k in keys]


def baseline_predictions(rows):
    return {name: keyed_predictions(rows, [(r["hour_start"], r["zone_id"], r[column]) for r in rows])
            for name, column in BASELINES.items()}


def hotspot_metrics(rows, predictions, zones, k=5, expected_hours=None):
    if k <= 0 or k > len(zones) or len(zones) != len(set(zones)):
        raise ValueError("Ranking requires distinct zones and 0 < k <= zone count")
    if len(rows) != len(predictions):
        raise ValueError("Ranking predictions must align with targets")
    hours = defaultdict(list)
    keys = set()
    for row, prediction in zip(rows, predictions):
        key = row["hour_start"], row["zone_id"]
        if key in keys or row["zone_id"] not in zones:
            raise ValueError("Duplicate or unexpected ranking zone")
        if not math.isfinite(prediction) or prediction < 0:
            raise ValueError("Invalid ranking forecast")
        keys.add(key)
        hours[row["hour_start"]].append((row["zone_id"], row["pickup_count"], prediction))
    scores = []
    for group in hours.values():
        if {r[0] for r in group} != set(zones):
            continue
        actual = {r[0] for r in sorted(group, key=lambda r: (-r[1], r[0]))[:k]}
        predicted = {r[0] for r in sorted(group, key=lambda r: (-r[2], r[0]))[:k]}
        scores.append(len(actual & predicted)/k)
    total = expected_hours if expected_hours is not None else len(hours)
    if total < len(hours):
        raise ValueError("Observed ranking hours exceed expected coverage")
    score = sum(scores)/len(scores) if scores else None
    return {f"precision_at_{k}": score, f"recall_at_{k}": score,
            "eligible_hours": len(scores), "excluded_hours": total-len(scores),
            "tie_break": "zone_id_ascending"}


def improvement(baseline, model):
    return None if baseline in (None, 0) or model is None else 100*(baseline-model)/baseline


def evaluate(rows, methods, zones, peak_hours, k=5, expected_hours=None):
    results = {}
    for name, predictions in methods.items():
        predictions = keyed_predictions(rows, [(r["hour_start"], r["zone_id"], p)
                                               for r, p in zip(rows, predictions)]) if len(predictions) == len(rows) else []
        overall = metrics([r["pickup_count"] for r in rows], predictions)
        groups = defaultdict(list)
        for i, row in enumerate(rows):
            groups[("zone", str(row["zone_id"]))].append(i)
            groups[("hour", str(row["hour_of_day"]))].append(i)
            groups[("day_type", "weekend" if row["is_weekend"] else "weekday")].append(i)
            groups[("period", "peak" if row["hour_of_day"] in peak_hours else "off_peak")].append(i)
        slices = defaultdict(dict)
        for (kind, label), indices in sorted(groups.items()):
            slices[kind][label] = metrics([rows[i]["pickup_count"] for i in indices], [predictions[i] for i in indices])
        equal = {}
        for metric in ("mae", "rmse", "wape"):
            values = [s[metric] for s in slices["zone"].values() if s[metric] is not None]
            equal[metric] = sum(values)/len(values) if values else None
            equal[f"{metric}_defined_zones"] = len(values)
        results[name] = {"overall": overall, "equal_weight_zone": equal, "slices": dict(slices),
                         "ranking": hotspot_metrics(rows, predictions, zones, k, expected_hours)}
    for name, result in results.items():
        result["improvement_percent_vs_baseline"] = {
            baseline: {m: improvement(results[baseline]["overall"][m], result["overall"][m]) for m in ("mae", "rmse", "wape")}
            for baseline in BASELINES if baseline in results}
    return results
