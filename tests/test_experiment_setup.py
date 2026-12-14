"""Synthetic setup/protection tests; no external sources are fetched."""

import json
from pathlib import Path

import pytest

from streamcast.config import load_config
from streamcast.experiment_setup import initialize_experiment, verify_checkpoint
from streamcast.ingestion import sha256
from test_preprocessing import make_project


def new_project(tmp_path):
    old = make_project(tmp_path)
    old.write_text(old.read_text().replace('../data/processed', '../data/processed/q1-2025')
                   .replace('../docs/reports', '../docs/reports/q1-2025')
                   .replace('[zones]', 'artifacts = "../artifacts/q1-2025"\n[zones]'))
    new = old.with_name('year2025-v1.toml')
    new.write_text('''[experiment]
id = "year2025-v1"
protected_configs = ["pilot.toml"]
''' + old.read_text().replace('q1-2025', 'year2025-v1') + '''
[splits]
method = "chronological_boundaries"
train_start_utc = "2025-01-01T05:00:00Z"
validation_start_utc = "2025-01-15T05:00:00Z"
test_start_utc = "2025-01-25T05:00:00Z"
test_end_utc = "2025-02-01T05:00:00Z"
[features]
lags_hours = [1,24,168]
rolling_windows_hours = [3,24]
rolling_shift_hours = 1
coverage_history_policy = "require_contiguous_lookback"
''')
    return new


def test_definition_is_write_once_and_does_not_process_targets(tmp_path):
    config = new_project(tmp_path)
    result = initialize_experiment(config)
    assert result['status'] == 'defined_not_run'
    assert result['maximum_lookback_hours'] == 168
    assert not result['missing_sources']
    assert len(result['source_inventory_at_definition']) == 2
    assert not (tmp_path/'data/processed').exists()
    assert not (tmp_path/'docs/reports').exists()
    assert initialize_experiment(config) == result
    config.write_text(config.read_text().replace('lags_hours = [1,24,168]', 'lags_hours = [1,24]'))
    with pytest.raises(ValueError, match='different configuration'):
        initialize_experiment(config)


def test_missing_sources_are_inventory_blockers_not_fabricated_data(tmp_path):
    config = new_project(tmp_path)
    source = tmp_path/'data/raw/yellow_tripdata_2025-01.parquet'
    source.unlink()
    result = initialize_experiment(config)
    assert result['missing_sources'] == [str(source)]
    assert result['calendar'][0]['potentially_covered_hours'] == 744
    assert not (tmp_path/'data/processed').exists()


@pytest.mark.parametrize('replacement', ['../data/processed/q1-2025', '../data/processed', '../data/raw/new', '../artifacts/year2025-v1'])
def test_overlapping_outputs_are_rejected_before_any_write(tmp_path, replacement):
    config = new_project(tmp_path)
    config.write_text(config.read_text().replace('../data/processed/year2025-v1', replacement))
    with pytest.raises(ValueError, match='overlaps'):
        load_config(config)
    assert not (tmp_path/'artifacts').exists()


def test_symlink_alias_cannot_overwrite_protected_checkpoint(tmp_path):
    config = new_project(tmp_path)
    protected = tmp_path/'data/processed/q1-2025'
    protected.mkdir(parents=True)
    (tmp_path/'data/processed/year2025-v1').symlink_to(protected, target_is_directory=True)
    with pytest.raises(ValueError, match='overlaps'):
        load_config(config)


def test_checkpoint_verifies_both_copy_and_original_and_detects_corruption(tmp_path):
    root = tmp_path/'original'
    path = root/'configs/q1-2025.toml'
    path.parent.mkdir(parents=True)
    path.write_text('synthetic checkpoint')
    snapshot = tmp_path/'snapshot'
    copied = snapshot/'files/configs/q1-2025.toml'
    copied.parent.mkdir(parents=True)
    copied.write_bytes(path.read_bytes())
    manifest = snapshot/'manifest.json'
    manifest.write_text(json.dumps({'original_root':str(root), 'files':[{'path':'configs/q1-2025.toml',
                        'size_bytes':path.stat().st_size, 'sha256':sha256(path)}], 'raw_inputs_in_place':[]}))
    (snapshot/'manifest.sha256').write_text(sha256(manifest)+'  manifest.json\n')
    assert verify_checkpoint(snapshot)['files_checked'] == 2
    path.write_text('changed checkpoint!')
    with pytest.raises(ValueError, match='differs'):
        verify_checkpoint(snapshot)
    path.write_bytes(copied.read_bytes())
    copied.write_text('damaged copy')
    with pytest.raises(ValueError, match='differs'):
        verify_checkpoint(snapshot)
    manifest.write_text('{}')
    with pytest.raises(ValueError, match='manifest checksum'):
        verify_checkpoint(snapshot)
