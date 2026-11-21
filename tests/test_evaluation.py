"""Synthetic forecast/target alignment and metric/ranking edge cases."""

from datetime import datetime, timedelta
import math

import pytest

from streamcast.evaluation import baseline_predictions, evaluate, hotspot_metrics, improvement, keyed_predictions, metrics


def targets(zones=6, hours=2):
    return [{"hour_start": datetime(2025, 1, 1)+timedelta(hours=h), "zone_id": z,
             "pickup_count": z+h, "lag_1h": z+10, "lag_24h": z+20, "lag_168h": z+30,
             "hour_of_day": h, "is_weekend": bool(h)} for h in range(hours) for z in range(1,zones+1)]


def test_metric_formulas_fractional_predictions_and_zero_denominator():
    m = metrics([0, 2, 4], [.5, 1, 5])
    assert m["mae"] == pytest.approx(2.5/3)
    assert m["rmse"] == pytest.approx(math.sqrt(2.25/3))
    assert m["wape"] == pytest.approx(2.5/6)
    z = metrics([0,0], [1,2])
    assert z["wape"] is None and z["actual_sum"] == 0 and z["absolute_error_sum"] == 3
    assert improvement(0, 2) is None and improvement(2, 3) == -50


@pytest.mark.parametrize("actual,predicted", [([],[]), ([1],[]), ([1],[float('nan')]), ([1],[-1]), ([-1],[2])])
def test_invalid_metrics_fail(actual, predicted):
    with pytest.raises(ValueError):
        metrics(actual,predicted)


def test_keyed_prediction_join_reorders_but_refuses_missing_duplicate_extra():
    rows = targets()
    values = [(r["hour_start"],r["zone_id"],r["pickup_count"]+.25) for r in rows]
    assert keyed_predictions(rows, list(reversed(values))) == [r["pickup_count"]+.25 for r in rows]
    for broken in [values[:-1], values+[values[0]], values+[(datetime(2030,1,1),1,2)]]:
        with pytest.raises(ValueError):
            keyed_predictions(rows,broken)


def test_baselines_are_aligned_and_missing_forecast_cannot_disappear():
    rows = list(reversed(targets()))
    forecasts = baseline_predictions(rows)
    assert forecasts["previous_day"] == [r["lag_24h"] for r in rows]
    rows[0]["lag_1h"] = None
    with pytest.raises(ValueError, match="Missing"):
        baseline_predictions(rows)


def test_ranking_ties_equal_precision_recall_and_incomplete_hours():
    rows = targets()
    result = hotspot_metrics(rows, [1.]*len(rows), list(range(1,7)), expected_hours=3)
    assert result["precision_at_5"] == result["recall_at_5"] == .8
    assert result["eligible_hours"] == 2 and result["excluded_hours"] == 1
    result = hotspot_metrics(rows[:-1], [1.]*(len(rows)-1), list(range(1,7)), expected_hours=2)
    assert result["eligible_hours"] == 1 and result["excluded_hours"] == 1


def test_ranking_ties_on_actual_counts_use_ascending_zone_id():
    rows = targets(hours=1)
    for row in rows:
        row["pickup_count"] = 0
    assert hotspot_metrics(rows, [0.]*6, list(range(1,7)))["precision_at_5"] == 1
    with pytest.raises(ValueError):
        hotspot_metrics(rows+[rows[0]], [0.]*7, list(range(1,7)))


def test_grouped_equal_zone_metrics_do_not_weight_high_volume_zone_more():
    rows = targets(zones=2, hours=1)
    rows[0]["pickup_count"], rows[1]["pickup_count"] = 1, 100
    result = evaluate(rows, {"example":[0.,100.]}, [1,2], [0], k=1, expected_hours=1)["example"]
    assert result["overall"]["wape"] == pytest.approx(1/101)
    assert result["equal_weight_zone"]["wape"] == .5
    assert result["slices"]["period"]["peak"]["rows"] == 2
    assert result["ranking"]["precision_at_1"] == 1
