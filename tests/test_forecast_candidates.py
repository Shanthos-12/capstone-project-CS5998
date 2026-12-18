"""Synthetic baseline isolation, holiday timezone and target-free trend tests."""

from datetime import datetime
import pytest

from streamcast.forecast_candidates import (fit_historical_average, historical_average_predictions,
                                            add_candidate_features, HOLIDAYS_2025)


def test_average_is_train_only_and_fallbacks_are_weighted_observed_counts():
    rows=[{'zone_id':z,'pickup_hour_local':datetime(2025,1,1,h),'pickup_count':c,'split':'train'}
          for z,h,c in [(1,0,0),(1,0,6),(1,1,12),(2,0,20),(2,1,None)]]
    fit=fit_historical_average(rows)
    assert fit['fitted_rows']==4
    assert historical_average_predictions([{'zone_id':1,'hour_of_day':0},{'zone_id':1,'hour_of_day':9},
                                           {'zone_id':99,'hour_of_day':0}],fit)==[3,6,9.5]
    assert fit['group_samples']['1:0']==2
    with pytest.raises(ValueError,match='only fit training'):
        fit_historical_average(rows+[dict(rows[0],split='validation',pickup_count=999999)])
    assert historical_average_predictions([{'zone_id':1,'hour_of_day':0,'pickup_count':999999}],fit)==[3]


def target(hour):
    return {'hour_start':datetime.fromisoformat(hour),'zone_id':1,'lag_1h':4,'lag_2h':10,
            'rolling_mean_3h':8.,'rolling_mean_24h':12.}


def test_holiday_uses_new_york_date_trends_use_past_only_and_keep_negative_values():
    rows=[target('2025-07-05T03:00:00'),target('2025-07-05T04:00:00')]
    actual=add_candidate_features(rows)
    assert [r['is_federal_holiday'] for r in actual]==[True,False]
    assert actual[0]['trend_previous_hour']==-6
    assert actual[0]['trend_short_vs_daily']==-4
    assert add_candidate_features([dict(rows[0],pickup_count=999999)])[0]['trend_previous_hour']==-6
    assert len(HOLIDAYS_2025)==11
    assert '2025-09-01' in HOLIDAYS_2025 and '2025-10-13' in HOLIDAYS_2025
    assert add_candidate_features([target('2025-03-09T07:00:00')])[0]['trend_previous_hour']==-6


@pytest.mark.parametrize('change', [{'lag_1h':None},{'lag_2h':float('nan')},{'hour_start':datetime(2026,1,1,12)}])
def test_unknown_history_and_uncovered_calendar_refused(change):
    with pytest.raises(ValueError):
        add_candidate_features([dict(target('2025-09-01T04:00:00'),**change)])
