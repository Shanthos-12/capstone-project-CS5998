"""Synthetic end-to-end validation run with inaccessible test/shared artifacts."""

from pathlib import Path
import json

import pytest

from streamcast.features import generate_features
from streamcast.ingestion import write_json, sha256
from streamcast.modelling import fit_model
from streamcast.validation_ablation import run_validation_ablation
from test_features import feature_project
from test_modelling import model_config


def project(tmp_path):
    source=feature_project(tmp_path)
    cfg=model_config()
    s=source.read_text().replace('[storage]','[storage]\nraw="../data/raw"\nartifacts="../artifacts/prepared"')
    s+='\n[project]\nrandom_seed=42\n[evaluation]\ntop_k=1\nranking_tie_break="location_id_ascending"\nwape_zero_denominator="undefined"\n'
    cfg['modelling'].update(boundary_file='../data/raw/zones.geojson',boundary_url='https://example.invalid/boundaries')
    s+='\n[modelling]\n'+'\n'.join(f'{k}={json.dumps(v)}' for k,v in cfg['modelling'].items())+'\n'
    source.write_text(s)
    generate_features(source)
    write_json(tmp_path/'docs/reports/coverage-report.json',{'complete':True,'fixture':'synthetic'})
    config=source.with_name('ablation.toml')
    config.write_text('[experiment]\nid="synthetic-ablation"\nmax_candidate_fits=2\nprotected_configs=["pilot.toml"]\n'+s.replace('../data/processed','../data/ablation').replace('../docs/reports','../docs/ablation').replace('../artifacts/prepared','../artifacts/ablation')+'''
[ablation]
source_config="pilot.toml"
candidates=["calendar","temporal_holiday_trend"]
holiday_calendar="us_federal_observed_2025"
trend_definition="lag_1h_minus_lag_2h_and_rolling_3h_minus_24h"
selection_rule="minimum_validation_mae_all_methods_then_name_ascending"
''')
    write_json(tmp_path/'artifacts/ablation/experiment-definition.json',{'fixture':'synthetic','configuration_sha256':sha256(config)})
    boundary=tmp_path/'data/raw/zones.geojson';boundary.parent.mkdir(parents=True)
    boundary.write_text('synthetic mocked boundary')
    boundary.with_suffix('.geojson.acquired-at.txt').write_text('2026-12-18T00:00:00Z')
    return config


def test_validation_only_common_keys_budget_and_saved_model_parity(tmp_path,monkeypatch):
    config=project(tmp_path)
    monkeypatch.setattr('streamcast.validation_ablation.build_adjacency',lambda *args:{'neighbours':{'1':[2],'2':[1]}})
    denied=['test.parquet','features-test.parquet','modeling-hourly.parquet','features-all.parquet']
    for name in denied:(tmp_path/'data/processed'/name).write_bytes(b'forbidden held-out/shared data')
    real_open=Path.open
    def guarded(path,*args,**kwargs):
        if path.name in denied:raise AssertionError('Held-out data opened')
        return real_open(path,*args,**kwargs)
    monkeypatch.setattr(Path,'open',guarded)
    result=run_validation_ablation(config)
    assert len(result['metrics'])==6  # four baselines, two candidates
    assert {r['overall']['rows'] for r in result['metrics'].values()}=={224}
    assert {r['ranking']['eligible_hours'] for r in result['metrics'].values()}=={112}
    directory=Path(result['directory'])
    freeze=json.loads((directory/'freeze.json').read_text())
    assert freeze['candidate_fits']==2 and not freeze['test_accessed']
    assert freeze['selected_method'] in result['metrics']
    assert all(sha256(directory/p)==info['sha256'] for p,info in freeze['artifacts'].items())
    assert json.loads((directory/'historical-average.json').read_text())['fitted_rows']==1040
    with pytest.raises(ValueError,match='Prior validation attempt'):
        run_validation_ablation(config)


def test_budget_rejected_before_any_fit(tmp_path):
    config=project(tmp_path)
    definition=tmp_path/'artifacts/ablation/experiment-definition.json'
    # Synthetic setup correction before a run, not modification of a real definition.
    config.write_text(config.read_text().replace('max_candidate_fits=2','max_candidate_fits=1'))
    write_json(definition,{'fixture':'synthetic','configuration_sha256':sha256(config)})
    with pytest.raises(ValueError,match='exceeds fit budget'):
        run_validation_ablation(config)
    assert not (definition.parent/'validation-attempt.json').exists()
