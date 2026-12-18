"""Supplementary monthly and spatial EDA from verified training data only."""

from datetime import datetime, timezone
import fcntl
from html import escape
from importlib.metadata import version
import math
import os
from pathlib import Path
import tempfile
from zoneinfo import ZoneInfo

import duckdb

from streamcast.config import load_config, storage_path
from streamcast.eda import records, training_input, write_tables
from streamcast.ingestion import sha256, utc_now, write_json
from streamcast.spatial import build_adjacency


def expanded_tables(con, adjacency: dict, timezone_name: str) -> dict:
    """Input training view must already satisfy training_input's complete-grid contract."""
    monthly = records(con, """WITH hours AS (
        SELECT pickup_hour_utc, MIN(pickup_hour_local) AS local, SUM(pickup_count) AS pickups
        FROM training GROUP BY 1)
        SELECT strftime(local,'%Y-%m') AS month, COUNT(*) AS observed_hours,
               SUM(pickups)::BIGINT AS pickups, AVG(pickups) AS mean_pickups_per_hour
        FROM hours GROUP BY 1 ORDER BY 1""")
    zone = ZoneInfo(timezone_name)
    for row in monthly:
        start = datetime.strptime(row['month'], '%Y-%m').replace(tzinfo=zone)
        end = start.replace(year=start.year+1, month=1) if start.month == 12 else start.replace(month=start.month+1)
        row['expected_calendar_hours'] = int((end.astimezone(timezone.utc)-start.astimezone(timezone.utc)).total_seconds()/3600)
        row['partial_month'] = row['observed_hours'] != row['expected_calendar_hours']
    # Calendar residuals reduce shared hour/weekday structure for descriptive analysis.
    # These are fitted on training only and are not production model features.
    con.sql("""SELECT *,pickup_count-AVG(pickup_count) OVER (
        PARTITION BY zone_id,EXTRACT(isodow FROM pickup_hour_local),EXTRACT(hour FROM pickup_hour_local)) AS residual
        FROM training""").create_view('profiles', replace=True)
    pairs = records(con, """SELECT a.zone_id,b.zone_id AS other_zone_id,
        COUNT(*) AS aligned_hours, CORR(a.pickup_count,b.pickup_count) AS same_hour_correlation
        FROM profiles a JOIN profiles b ON a.pickup_hour_utc=b.pickup_hour_utc AND a.zone_id<b.zone_id
        GROUP BY 1,2 ORDER BY 1,2""")
    for row in pairs:
        row['adjacent'] = row['other_zone_id'] in adjacency['neighbours'][str(row['zone_id'])]
        value = row['same_hour_correlation']
        row['same_hour_correlation'] = value if value is not None and math.isfinite(value) else None
    con.execute('CREATE TABLE neighbours(zone_id INTEGER,other_zone_id INTEGER)')
    edges = [(int(z), n) for z, ns in adjacency['neighbours'].items() for n in ns]
    if edges:
        con.executemany('INSERT INTO neighbours VALUES (?,?)', edges)
    lagged = records(con, """WITH history AS (
        SELECT a.zone_id,a.pickup_hour_utc,a.pickup_count,a.residual,
               COUNT(b.pickup_count) AS observed_neighbours,COUNT(n.other_zone_id) AS expected_neighbours,
               AVG(b.pickup_count) AS prior_neighbour_mean,AVG(b.residual) AS prior_neighbour_residual
        FROM profiles a JOIN neighbours n ON a.zone_id=n.zone_id
        LEFT JOIN profiles b ON b.zone_id=n.other_zone_id
             AND b.pickup_hour_utc=a.pickup_hour_utc-INTERVAL '1 hour'
        GROUP BY 1,2,3,4)
        SELECT zone_id,MIN(expected_neighbours) AS neighbour_count,COUNT(*) AS aligned_hours,
               CORR(pickup_count,prior_neighbour_mean) AS lagged_neighbour_correlation,
               CORR(residual,prior_neighbour_residual) AS lagged_residual_correlation
        FROM history WHERE observed_neighbours=expected_neighbours GROUP BY 1 ORDER BY 1""")
    for row in lagged:
        for key in ['lagged_neighbour_correlation', 'lagged_residual_correlation']:
            v = row[key]
            row[key] = v if v is not None and math.isfinite(v) else None
    isolates = [{'zone_id':int(z), 'reason':'No exact-touch neighbour in selected cohort; correlation undefined'}
                for z, ns in adjacency['neighbours'].items() if not ns]
    return {'monthly':monthly, 'pair_correlations':pairs, 'lagged_neighbour_correlations':lagged, 'isolates':isolates}


def run_expanded_eda(config_path: Path) -> dict:
    config = load_config(config_path)
    if 'experiment' not in config:
        raise ValueError('Expanded EDA requires an isolated experiment configuration')
    artifacts = storage_path(config_path, config, 'artifacts')
    processed = storage_path(config_path, config, 'processed')
    artifacts.mkdir(parents=True, exist_ok=True)
    with (processed/'.split.lock').open('a') as source_lock, (artifacts/'.expanded-eda.lock').open('a') as lock:
        fcntl.flock(source_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        target = artifacts/'eda-expanded'
        if target.exists():
            raise ValueError('Expanded EDA already exists; preserve it and use a new output/run before recomputing')
        with tempfile.TemporaryDirectory(prefix='.expanded-eda-', dir=artifacts) as temporary:
            stage = Path(temporary)/'result'
            stage.mkdir()
            with duckdb.connect() as con:
                con.execute('SET threads=2')
                provenance = training_input(config_path, config, con)
                boundary = (config_path.resolve().parent/config['modelling']['boundary_file']).resolve()
                acquisition = boundary.with_suffix(boundary.suffix+'.acquired-at.txt')
                acquisition_hash = sha256(acquisition)
                adjacency = build_adjacency(boundary, provenance['selected_zone_ids'], config['modelling']['boundary_url'])
                tables = expanded_tables(con, adjacency, config['data']['timezone'])
            write_tables(stage/'tables', {k:v for k,v in tables.items() if v})
            write_json(stage/'adjacency.json', adjacency)
            charts = render_expanded(stage, tables)
            notes = [
                'Only verified train.parquet is opened; validation/test/shared data is not opened or hashed.',
                'Monthly means account for unequal elapsed-hour exposure. Partial months are labelled.',
                'Training covers January–August; a single year and eight development months cannot establish recurring annual seasonality.',
                'Exact-touch queen adjacency is fixed by official geometry within selected zones. Isolates have undefined correlations.',
                'Same-hour correlations describe co-movement, not forecast inputs. Lagged correlations use neighbours strictly at H−1 in training.',
                'Residual correlations remove each zone’s training weekday/hour mean. This is descriptive, not an independently evaluated learned transformation.',
                'Correlation does not establish causation, independent observations, statistical significance or improved forecast accuracy.',
                'Zone selection favours busy training zones; results do not describe citywide demand or unmet requests.'
            ]
            summary = {'generated_at_utc':utc_now(), 'provenance':provenance, 'notes':notes,
                       'monthly':tables['monthly'], 'pair_count':len(tables['pair_correlations']),
                       'adjacent_pair_count':sum(r['adjacent'] for r in tables['pair_correlations']),
                       'lagged_neighbour_correlations':tables['lagged_neighbour_correlations'], 'isolates':tables['isolates']}
            write_json(stage/'summary.json', summary)
            items = ''.join(f'<li>{escape(n)}</li>' for n in notes)
            images = ''.join(f'<h2>{escape(title)}</h2><img src="{name}" alt="{escape(title)}">' for name,title in charts)
            (stage/'report.html').write_text(f'<!doctype html><html lang="en"><meta charset="utf-8"><title>StreamCast expanded training EDA</title><style>body{{font:16px/1.6 system-ui;max-width:1100px;margin:30px auto;padding:20px}}img{{width:100%}}</style><h1>StreamCast expanded training EDA</h1><ul>{items}</ul>{images}<p>Exact values and sample counts: tables/. Provenance: manifest.json.</p></html>')
            sources = provenance['sources']
            reports = storage_path(config_path, config, 'reports')
            if (sha256(processed/'train.parquet') != sources['train']['sha256']
                or sha256(reports/'split-report.json') != sources['split_report_sha256']
                or sha256(reports/'selected-zones.json') != sources['selected_zones_sha256']
                or sha256(boundary) != adjacency['source_sha256'] or sha256(acquisition) != acquisition_hash):
                raise ValueError('EDA inputs changed before publication')
            write_json(stage/'manifest.json', {'pipeline_version':'expanded-training-eda-v1', 'sources':sources,
                       'source_code_sha256':{p.name:sha256(p) for p in [Path(__file__),Path(__file__).with_name('eda.py'),Path(__file__).with_name('spatial.py')]},
                       'dependencies':{n:version(n) for n in ['duckdb','matplotlib','shapely']},
                       'boundary_acquisition_sha256':acquisition_hash,
                       'files':[{'file':str(p.relative_to(stage)), 'sha256':sha256(p)} for p in sorted(stage.rglob('*')) if p.is_file()]})
            stage.rename(target)
    return {'directory':str(target), 'summary':summary}


def render_expanded(stage: Path, tables: dict) -> list[tuple]:
    os.environ['MPLCONFIGDIR'] = str(stage.parent/'.matplotlib')
    from matplotlib.figure import Figure
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    charts = []
    monthly = tables['monthly']
    fig = Figure(figsize=(11,6), layout='constrained')
    FigureCanvasAgg(fig)
    upper, lower = fig.subplots(2,1,sharex=True)
    labels = [r['month']+('*' if r['partial_month'] else '') for r in monthly]
    upper.bar(labels,[r['mean_pickups_per_hour'] for r in monthly],color='#156D85')
    upper.set(title='Training months: selected-zone pickup activity',ylabel='Mean pickups per elapsed hour')
    lower.bar(labels,[r['observed_hours'] for r in monthly],color='#E5A441')
    lower.set(ylabel='Observed hours',xlabel='New York month; * partial month. Training data only.')
    fig.savefig(stage/'monthly.png',dpi=140)
    charts.append(('monthly.png','Monthly demand and exposure'))
    rows = tables['lagged_neighbour_correlations']
    fig = Figure(figsize=(12,7),layout='constrained')
    FigureCanvasAgg(fig)
    ax=fig.subplots()
    if rows:
        positions=list(range(len(rows)))
        ax.bar([p-.2 for p in positions],[r['lagged_neighbour_correlation'] if r['lagged_neighbour_correlation'] is not None else math.nan for r in rows],width=.4,label='Raw counts')
        ax.bar([p+.2 for p in positions],[r['lagged_residual_correlation'] if r['lagged_residual_correlation'] is not None else math.nan for r in rows],width=.4,label='Weekday/hour residuals')
        ax.set_xticks(positions,[str(r['zone_id']) for r in rows],rotation=45)
        ax.legend()
    else:
        ax.text(.5,.5,'No neighbour correlations available',ha='center',transform=ax.transAxes)
    ax.set(ylim=(-1,1),ylabel='Pearson correlation',xlabel='Zone ID; undefined correlations omitted',title='Training target H versus mean neighbouring-zone activity H−1')
    fig.savefig(stage/'neighbours.png',dpi=140)
    charts.append(('neighbours.png','Lagged neighbour correlations'))
    return charts
