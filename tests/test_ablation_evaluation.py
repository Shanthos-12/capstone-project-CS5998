"""Synthetic assessment freezes and first-access contracts; no real final-test access."""

from pathlib import Path
import json

import pytest

from streamcast.ablation_evaluation import evaluate_ablation
from streamcast.ingestion import sha256, write_json
from streamcast.validation_ablation import run_validation_ablation
from test_validation_ablation import project


@pytest.fixture
def frozen_project(tmp_path,monkeypatch):
    config=project(tmp_path)
    monkeypatch.setattr('streamcast.validation_ablation.build_adjacency',lambda *args:{'neighbours':{'1':[2],'2':[1]}})
    result=run_validation_ablation(config)
    return config,Path(result['directory'])


def test_parity_denies_test_access_then_once_only_assessment_and_idempotency(frozen_project,tmp_path,monkeypatch):
    config,directory=frozen_project
    artifacts=directory.parent
    frozen_hash=sha256(directory/'freeze.json')
    denied=['test.parquet','features-test.parquet']
    originals={}
    for name in denied:
        path=tmp_path/'data/processed'/name
        originals[name]=path.read_bytes()
        path.write_bytes(b'held-out data cannot be opened for verify-only')
    for name in ['modeling-hourly.parquet','features-all.parquet']:
        (tmp_path/'data/processed'/name).write_bytes(b'shared data forbidden throughout')
    result=evaluate_ablation(config,verify_only=True)
    assert result['validation_parity']['all_validation_predictions_match']
    assert not (artifacts/'final-test-access.json').exists()
    for name,data in originals.items(): (tmp_path/'data/processed'/name).write_bytes(data)
    from streamcast import ablation_evaluation as module
    checked=module._checked_path
    def guarded(processed,name,manifests):
        if name in denied:
            assert (artifacts/'final-test-access.json').is_file()
        assert name not in ['modeling-hourly.parquet','features-all.parquet']
        return checked(processed,name,manifests)
    monkeypatch.setattr(module,'_checked_path',guarded)
    monkeypatch.setattr('streamcast.modelling.fit_model',lambda *a,**k:pytest.fail('No fitting during assessment'))
    result=evaluate_ablation(config)
    assert not result['selection_changed_after_test'] and not result['refit']
    assert not result['reused_saved_results']
    assert {r['overall']['rows'] for r in result['metrics'].values()}=={224}
    assert result['coverage']==[{'month':'2025-01','all_rows':224,'unavailable_target_rows':0,'missing_history_rows':0,'eligible_rows':224}]
    assert sha256(directory/'freeze.json')==frozen_hash
    assert result['selected_method']==json.loads((directory/'freeze.json').read_text())['selected_method']
    monkeypatch.setattr(module,'assessment_rows',lambda *a,**k:pytest.fail('Saved assessment must not recompute features'))
    monkeypatch.setattr(module,'frozen_predictions',lambda *a,**k:pytest.fail('Saved assessment must not recompute forecasts'))
    saved=evaluate_ablation(config)
    assert saved['reused_saved_results']
    assert saved['metrics']==result['metrics']
    (artifacts/'final-test/comparison.csv').write_text('corrupted assessment')
    with pytest.raises(ValueError,match='Frozen input/artifact changed'):
        evaluate_ablation(config)


def test_partial_attempt_is_exposed_and_cannot_silently_retry(frozen_project,monkeypatch):
    config,directory=frozen_project
    from streamcast import ablation_evaluation as module
    actual=module.assessment_rows
    def fail_test(*args):
        if args[-1]=='test':raise ValueError('Synthetic interrupted evaluation')
        return actual(*args)
    monkeypatch.setattr(module,'assessment_rows',fail_test)
    with pytest.raises(ValueError,match='interrupted evaluation'):
        evaluate_ablation(config)
    assert (directory.parent/'final-test-access.json').exists()
    assert not (directory.parent/'final-test').exists()
    with pytest.raises(ValueError,match='Prior final-test attempt'):
        evaluate_ablation(config)


@pytest.mark.parametrize('change',['model','runtime','version'])
def test_incompatible_artifacts_or_runtime_stop_before_test_access(frozen_project,monkeypatch,change):
    config,directory=frozen_project
    from streamcast import ablation_evaluation as module
    if change=='model':
        (directory/'calendar.txt').write_text('corrupt model')
    elif change=='runtime':
        real=module.evaluator_identity
        monkeypatch.setattr(module,'evaluator_identity',lambda:{**real(),'features.py':'changed'})
    else:
        monkeypatch.setattr(module,'version',lambda name:'synthetic incompatible version')
    with pytest.raises(ValueError,match='changed|implementation differs|version differs'):
        evaluate_ablation(config)
    assert not (directory.parent/'final-test-access.json').exists()


def test_corrupt_test_is_recorded_before_integrity_failure(frozen_project,tmp_path):
    config,directory=frozen_project
    (tmp_path/'data/processed/test.parquet').write_bytes(b'broken synthetic source')
    with pytest.raises(ValueError,match='Assessment input integrity failed'):
        evaluate_ablation(config)
    assert (directory.parent/'final-test-access.json').exists()
    assert not (directory.parent/'final-test').exists()


def test_assessment_reconstruction_preserves_autumn_quarantine_and_recovery(tmp_path):
    from streamcast.ablation_evaluation import assessment_rows
    from streamcast.config import load_config
    from streamcast.preprocessing import preprocess
    from streamcast.splitting import prepare_splits
    from streamcast.features import generate_features
    from test_time_coverage_contract import autumn_project
    config=autumn_project(tmp_path)
    text=config.read_text().replace('2025-11-10T05:00:00Z','2025-11-01T12:00:00Z').replace('2025-11-20T05:00:00Z','2025-11-02T00:00:00Z')
    config.write_text(text)
    preprocess(config)
    split=prepare_splits(config)
    features=generate_features(config)
    rows,coverage,interval=assessment_rows(tmp_path/'data/processed',split,features,load_config(config),{'neighbours':{'1':[2],'2':[1]}},'test')
    assert coverage[0]['unavailable_target_rows']==4
    assert rows[0]['hour_start'].isoformat()=='2025-11-09T07:00:00'
    assert coverage[0]['eligible_rows']==len(rows)
    assert all(r['coverage_status']=='covered' and r['feature_ready'] for r in rows)
    assert all(r['neighbour_sum_1h'] is not None for r in rows)
    assert interval['start_utc_inclusive']=='2025-11-02T00:00:00+00:00'
