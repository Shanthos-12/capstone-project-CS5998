"""Synthetic model persistence and frozen experiment controls."""

from copy import deepcopy
from datetime import datetime, timedelta
import json

import pytest

from streamcast.config import load_config
from streamcast.ingestion import sha256, write_json
from streamcast.modelling import TEMPORAL, fit_model, matrix, train_experiment, evaluate_experiment, verify_preparation
from test_features import feature_project


def model_config():
    return {"project":{"random_seed":42}, "evaluation":{"top_k":1,"ranking_tie_break":"location_id_ascending","wape_zero_denominator":"undefined"},
            "modelling":{"run_name":"synthetic", "num_boost_round":20, "early_stopping_rounds":4,"learning_rate":.1,
                         "num_leaves":5,"min_data_in_leaf":5,"num_threads":1,"peak_hours":[17,18],"spatial":False}}


def synthetic_rows():
    return [{"zone_id":z,"hour_start":datetime(2025,1,1)+timedelta(hours=h),"pickup_count":z*5+h%24,
             "hour_of_day":h%24,"day_of_week":h//24%7,"is_weekend":h//24%7>=5,
             "lag_1h": z*5+(h-1)%24,"lag_2h":z*5+(h-2)%24,"lag_24h":z*5+h%24,"lag_168h":z*5+h%24,
             "rolling_mean_3h":10.,"rolling_mean_6h":10.,"rolling_mean_24h":10.}
            for h in range(200) for z in (1,2)]


def test_training_save_load_predictions_and_mapping(tmp_path):
    lgb = pytest.importorskip("lightgbm")
    import numpy as np
    rows = synthetic_rows()
    train, valid = rows[:300], rows[300:]
    mapping = {'1':0,'2':1}
    model, predictions, metadata = fit_model(train,valid,TEMPORAL,mapping,model_config())
    path = tmp_path/'synthetic-model.txt'
    model.save_model(str(path),num_iteration=model.best_iteration)
    loaded = lgb.Booster(model_file=str(path))
    np.testing.assert_allclose(loaded.predict(matrix(valid,TEMPORAL,mapping),num_threads=1),predictions,rtol=0,atol=1e-12)
    assert all(p>=0 for p in predictions) and metadata['selected_iteration'] > 0
    with pytest.raises(ValueError,match="Unknown"):
        matrix([dict(valid[0],zone_id=99)],TEMPORAL,mapping)


def test_preparation_integrity_detects_corruption(tmp_path):
    config_path = feature_project(tmp_path)
    from streamcast.features import generate_features
    generate_features(config_path)
    reports = tmp_path/'docs/reports'
    write_json(reports/'coverage-report.json', {'complete':True,'fixture':'synthetic'})
    config = load_config(config_path)
    verify_preparation(config_path,config)
    p = tmp_path/'data/processed/features-validation.parquet'
    content = bytearray(p.read_bytes()); content[20] ^= 1; p.write_bytes(content)
    with pytest.raises(ValueError,match="integrity"):
        verify_preparation(config_path,config)


def test_end_to_end_freeze_test_gate_and_saved_results(tmp_path,monkeypatch):
    pytest.importorskip('lightgbm')
    config_path = feature_project(tmp_path)
    from streamcast.features import generate_features
    generate_features(config_path)
    config = model_config()
    with config_path.open('a') as handle:
        handle.write('\n[project]\nrandom_seed=42\n[storage_extra]\nunused=true\n')
        handle.write('\n[evaluation]\ntop_k=1\nranking_tie_break="location_id_ascending"\nwape_zero_denominator="undefined"\n')
        handle.write('\n[modelling]\n'+'\n'.join(f'{k}={json.dumps(v)}' for k,v in config['modelling'].items())+'\n')
    config_path.write_text(config_path.read_text().replace('reports = "../docs/reports"','reports = "../docs/reports"\nartifacts = "../artifacts"'))
    write_json(tmp_path/'docs/reports/coverage-report.json', {'complete':True,'fixture':'synthetic'})
    import streamcast.model_plots as plots
    monkeypatch.setattr(plots,'diagnostics',lambda *args:None)  # Rendering independently exercised on the real run.
    import streamcast.modelling as modelling
    real_load = modelling.load_rows
    accessed = []
    def load(*args,**kwargs):
        accessed.append(args[1])
        return real_load(*args,**kwargs)
    monkeypatch.setattr(modelling,'load_rows',load)
    trained = train_experiment(config_path)
    assert accessed == ['train','validation']
    directory = tmp_path/'artifacts/experiments/synthetic'
    frozen = sha256(directory/'freeze.json')
    with pytest.raises(ValueError,match='already frozen'):
        train_experiment(config_path)
    original = config_path.read_text()
    config_path.write_text(original.replace('num_leaves=5','num_leaves=6'))
    with pytest.raises(ValueError,match='differs'):
        evaluate_experiment(config_path)
    config_path.write_text(original)
    result = evaluate_experiment(config_path)
    assert accessed == ['train','validation','test']
    assert sha256(directory/'freeze.json') == frozen
    assert result['selected_model'] == trained['selected_model']
    assert evaluate_experiment(config_path) == result
    assert accessed == ['train','validation','test']  # Idempotent evaluation reuses verified results.
    (directory/'lightgbm_temporal.txt').write_text('corrupted synthetic model')
    with pytest.raises(ValueError,match='changed'):
        evaluate_experiment(config_path)
