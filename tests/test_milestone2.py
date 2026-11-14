"""Local-only end-to-end Milestone 2 rebuild from explicit synthetic sources."""

from pathlib import Path

import pytest

from streamcast.milestone2 import rebuild_milestone2
from test_preprocessing import make_project


def test_full_rebuild_without_downloads_or_model_training(tmp_path, monkeypatch):
    pytest.importorskip('matplotlib')
    config=make_project(tmp_path)
    text=config.read_text().replace('count = 20','count = 2')
    text=text.replace('reports = "../docs/reports"','reports = "../docs/reports"\nartifacts = "../artifacts/q1-fixture"')
    text=text.replace('selection = "training_pickup_volume"','selection = "training_pickup_volume"\nselection_tie_break = "location_id_ascending"')
    text+='''
[splits]
method="chronological_whole_hours"
rounding="cumulative_floor"
train_fraction=0.70
validation_fraction=0.15
test_fraction=0.15
[features]
lags_hours=[1,2,24,168]
rolling_windows_hours=[3,6,24]
rolling_shift_hours=1
'''
    config.write_text(text)
    from streamcast import ingestion
    monkeypatch.setattr(ingestion,'_curl',lambda *args:pytest.fail('Milestone 2 attempted a download'))
    result=rebuild_milestone2(config)
    assert result['hours']==744 and result['hourly_rows']==1488
    assert result['raw_rows']==result['excluded_rows']==744
    assert result['retained_pickups']==0  # Every synthetic source pickup is in Queens.
    assert result['selected_accepted_pickups']==0
    assert result['checks']['selected_accepted_equals_hourly_sum']
    assert [row['eligible_rows'] for row in result['feature_rows']]==[704,224,224]
    assert (tmp_path/'data/processed/features-all.parquet').is_file()
    assert (tmp_path/'docs/reports/milestone2-report.json').is_file()
    assert len(list((Path(result['eda_directory'])/'charts').glob('*.png')))==7
    assert not list(tmp_path.rglob('*.joblib'))
