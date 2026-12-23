"""Render the final architecture assets using the existing Matplotlib dependency.

From the repository root:
MPLCONFIGDIR=/tmp/streamcast-diagrams .venv/bin/python docs/final-handoff/architecture/render_diagrams.py
"""

from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

DEST = Path(__file__).resolve().parent
# Each node: ID, x, y, heading, detail. Arrows encode implemented data/control flow.
DIAGRAMS = [
    ('01_Annual_Offline_Pipeline', '1. Annual data and model pipeline',
     '2025 Yellow Taxi | 20 training-selected Manhattan zones | one-hour forecasts', [
         ('raw', 2.6, 8.0, 'Official local inputs', '12 monthly Parquets\nLookup + zone polygons\nURLs, times, sizes, SHA-256'),
         ('audit', 7.5, 8.0, 'Validate and audit', 'Schemas, timestamps, zones\nConfirmed coverage only\nReport exclusions; retain raw'),
         ('hourly', 12.4, 8.0, 'Hourly observations', 'UTC keys; New York labels\nQuarantine ambiguous hours\nMissing coverage stays unknown'),
         ('split', 12.4, 5.25, 'Chronological design', 'Jan–Aug train / Sep–Oct val\nNov–Dec final assessment\nTrain-only cohort and EDA'),
         ('features', 7.5, 5.25, 'Features before H', 'Zone lags + shifted means\nLagged neighbour signals\nCalendar, holiday and trend'),
         ('compare', 2.6, 5.25, 'Validation comparison', '4 baselines + 7 LightGBMs\nIdentical eligible timestamps\nSelect minimum validation MAE'),
         ('freeze', 2.6, 2.5, 'Freeze selected model', 'spatial_holiday_trend\nWeights, inputs, code, versions\nSeed 42; 500 selected rounds'),
         ('test', 7.5, 2.5, 'Saved final assessment', 'November–December 2025\nMAE 19.4335 pickups/zone-hour\nTest now exposed; no reselection'),
         ('bundle', 12.4, 2.5, 'Serving and evidence', 'Frozen model + checked history\nSaved metrics and figures\nOffline handoff asset bundle'),
     ], [('raw','audit'),('audit','hourly'),('hourly','split'),('split','features'),
         ('features','compare'),('compare','freeze'),('freeze','test'),('test','bundle')],
     'Observed pickups are a demand proxy. Zero-fill requires confirmed ingested coverage; current/future counts never enter features for H.'),
    ('02_Replay_API_Dashboard', '2. Shared replay clock and dashboard',
     'Historical event simulation | one SQLite run | forecast before target-hour observations', [
         ('inputs', 2.6, 8.0, 'Verified replay inputs', 'Immutable raw events\nFrozen model + bootstrap history\nBootstrap observations before H'),
         ('forecast', 7.5, 8.0, 'Save forecast for H', 'Use completed history < H\nNo target-hour count supplied\nStable zone-ID ranking ties'),
         ('state', 12.4, 8.0, 'SQLite run authority', 'Saved forecast + simulation clock\nCursor, pending counts, revision\nSingle writer + transaction'),
         ('events', 2.6, 5.25, 'Direct or Kafka transport', 'Producer → broker → consumer\nDurable ordered SQLite inbox\nBatch IDs make resends safe'),
         ('reconcile', 7.5, 5.25, 'Complete and reconcile H', 'Pending target counts hidden\nCompare every selected zone\nMismatch blocks publication'),
         ('publish', 12.4, 5.25, 'Atomic publication', 'Completed H observations\nNext forecast and next clock\nOne commit; restart restores it'),
         ('browser', 2.6, 2.5, 'Dashboard', 'Clock and hour locked to run\nForecast map + top-five ranking\nOutcomes after publication'),
         ('api', 7.5, 2.5, 'FastAPI', '/replay/snapshot and /advance\nReads saved run forecasts\nSame run identity and clock'),
         ('explore', 12.4, 2.5, 'Annual views alongside replay', 'Independent annual history cutoff\nSaved final evaluation results\nBrowsing preserves replay clock'),
     ], [('inputs','forecast'),('forecast','state'),('inputs','events'),('events','reconcile'),
         ('reconcile','publish'),('publish','state'),('publish','api'),('api','browser'),('api','explore')],
     'Verified sample: 5,409 events; 12 batches; 40/40 zone-hour counts matched. Kafka recovery: 14 logical envelopes, 17 deliveries; all 40 forecasts matched. One local broker/partition.'),
    ('03_Restartable_Workflow', '3. Restartable preparation and forecast workflow',
     'Step 7C | private attempt directories | checked publications govern reuse', [
         ('contract', 2.6, 8.0, 'Run contract and lock', 'Sources, configuration, code\nDependencies and stage inputs\nExclusive writer; own processes'),
         ('sources', 7.5, 8.0, '1. Sources', 'Validate local input identities\nNo automatic acquisition\nPublish verified manifest'),
         ('prep', 12.4, 8.0, '2. Preprocess', 'Private output attempt\nCoverage and hourly data\nPreserve original prepared data'),
         ('forecast', 2.6, 5.25, '5. Frozen forecasts', 'Rebuilt history matches freeze\n40 selected-zone predictions\nNo fitting or new accuracy test'),
         ('features', 7.5, 5.25, '4. Features', 'Strictly past temporal history\nValidate and fsync payloads\nInterrupted attempt retained'),
         ('split', 12.4, 5.25, '3. Split', 'Annual chronological boundaries\nTraining-only selected zones\nAll zones share time split'),
         ('sqlite', 2.6, 2.5, 'Publication authority', 'SQLite FULL transaction\nManifest + completed stage\nDirectory existence is insufficient'),
         ('reuse', 7.5, 2.5, 'Restart decision', 'Recheck identities + payloads\nReuse valid published stages\nRetry unfinished stage separately'),
         ('proof', 12.4, 2.5, 'Recorded recovery proof', 'Actual owned-process SIGKILL\n45 Parquets byte-identical\n40 forecasts equal after resume'),
     ], [('contract','sources'),('sources','prep'),('prep','split'),('split','features'),
         ('features','forecast'),('forecast','sqlite'),('sqlite','reuse'),('reuse','proof')],
     'Scope: sources → preprocessing → splits → features → sample forecasts. Training, EDA, evaluation and deployment recovery are outside this workflow.'),
    ('04_Reproduction_and_Handoff', '4. Reproduction and submission handoff',
     'Step 7D measured verification | Step 7E review and distribution', [
         ('preflight', 2.6, 8.0, 'Reproduction preflight', '26 pins + input/model checks\nRecorded Git/code overlay\nResources and reference manifests'),
         ('checkout', 7.5, 8.0, 'Separate local checkout', 'Git clone without hardlinks\nSeparate venv; copied packages\nSame host, OS and base Python'),
         ('restore', 12.4, 8.0, 'Checked asset relocation', 'Original freeze retained exactly\nOnly absolute input keys mapped\nWeights and metrics unchanged'),
         ('preserve', 2.6, 5.25, 'Original evidence preserved', '1,844 protected files unchanged\n311 Q1 checkpoint checks\nNo fit or held-out rescoring'),
         ('compare', 7.5, 5.25, 'Compare and serve', '45 Parquets byte-identical\n40 forecasts matched\n12 real HTTP checks passed'),
         ('fresh', 12.4, 5.25, 'Run fresh workflow', 'All five stages, first attempt\nRebuilt private history\nNo old-stage reuse'),
         ('handoff', 2.6, 2.5, 'Final handoff documents', 'Run guide and diagrams\nNumbered evidence index\nCourse reproducibility appendix'),
         ('assets', 7.5, 2.5, 'Separate asset archive', 'Manifest + archive checksum\nVerify, restore, serve commands\nData and model stay outside Git'),
         ('access', 12.4, 2.5, 'Publication checks', 'Public main branch checked\nFinal changes still need push\nArtifact sharing remains pending'),
     ], [('preflight','checkout'),('checkout','restore'),('restore','fresh'),('fresh','compare'),
         ('compare','preserve'),('preserve','handoff'),('handoff','assets'),('assets','access')],
     'Independent dependency installation, another host/OS and a public running deployment have not been certified. Access findings are dated 22 December 2026.'),
]


def render(stem, title, subtitle, nodes, edges, footer):
    nodes = [(key,x,y-.45,heading,detail) for key,x,y,heading,detail in nodes]
    fig, ax = plt.subplots(figsize=(16, 10))
    fig.patch.set_facecolor('#f5f7fb')
    ax.set(xlim=(0, 15), ylim=(0, 10))
    ax.axis('off')
    ax.text(.4, 9.65, 'STREAMCAST', color='#3466af', fontsize=12, weight='bold')
    ax.text(.4, 9.17, title, color='#152944', fontsize=22, weight='bold')
    ax.text(.4, 8.73, subtitle, color='#43516a', fontsize=12)
    positions = {n[0]: (n[1], n[2]) for n in nodes}
    width, height = 4.15, 1.58
    for left, right in edges:
        x1,y1 = positions[left]; x2,y2 = positions[right]
        if abs(y2-y1) < .1:
            direction = 1 if x2 > x1 else -1
            start,end = (x1+direction*width/2,y1),(x2-direction*width/2,y2)
        else:
            direction = 1 if y2 > y1 else -1
            start,end = (x1,y1+direction*height/2),(x2,y2-direction*height/2)
        ax.add_patch(FancyArrowPatch(start,end,arrowstyle='-|>',mutation_scale=15,
                                    linewidth=1.6,color='#6a7d99',zorder=1))
    for key,x,y,heading,detail in nodes:
        ax.add_patch(FancyBboxPatch((x-width/2,y-height/2),width,height,
                     boxstyle='round,pad=0.06,rounding_size=0.12',
                     facecolor='white',edgecolor='#afc4df',linewidth=1.3,zorder=2))
        ax.text(x,y+.45,heading,ha='center',va='center',fontsize=12.2,weight='bold',color='#17395d')
        ax.text(x,y-.17,detail,ha='center',va='center',fontsize=11,linespacing=1.5,color='#2b3d53')
    import textwrap
    ax.text(.4,.85,textwrap.fill(footer,150),color='#43516a',fontsize=11,linespacing=1.5,va='center')
    fig.tight_layout(pad=1)
    fig.savefig(DEST / f'{stem}.png',dpi=160,facecolor=fig.get_facecolor())
    fig.savefig(DEST / f'{stem}.svg',facecolor=fig.get_facecolor())
    plt.close(fig)
    lines = ['flowchart LR']
    for key,x,y,heading,detail in nodes:
        label = heading + '<br/>' + detail.replace('&','&amp;').replace('<','&lt;').replace('\n','<br/>')
        lines.append(f'    {key}["{label}"]')
    lines.extend(f'    {a} --> {b}' for a,b in edges)
    (DEST / f'{stem}.mmd').write_text('\n'.join(lines)+'\n')


if __name__ == '__main__':
    for diagram in DIAGRAMS:
        render(*diagram)
