import {validateHistory,validatePoints,renderSeries} from './charts.mjs';
const $=id=>document.getElementById(id),number=new Intl.NumberFormat('en-US',{maximumFractionDigits:2});
let model,zones,request,generation=0,contextSequence=0,historySequence=0,evaluationSequence=0,evaluation,previous=null;
const methodLabel=n=>({previous_hour:'Previous hour',previous_day:'Previous day',previous_week:'Previous week',historical_average:'Historical zone/hour average',calendar:'Calendar LightGBM',temporal:'Temporal LightGBM',temporal_holiday:'Temporal + holidays',temporal_trend:'Temporal + trends',temporal_holiday_trend:'Temporal + holidays and trends',spatial:'Spatial LightGBM',spatial_holiday_trend:'Spatial + holidays and trends'}[n]||n);
const text=(id,value)=>{$(id).textContent=value;};
const iso=(date,hour)=>{const value=`${date}T${String(hour).padStart(2,'0')}:00:00Z`;if(!Number.isFinite(Date.parse(value))||new Date(value).toISOString().slice(0,10)!==date)throw new Error('Choose a valid UTC date/hour.');return value;};
function choices(id,items){$(id).replaceChildren(...items.map(([value,label])=>{const o=document.createElement('option');o.value=value;o.textContent=label;return o;}));}
function setTime(prefix,value){const d=new Date(value);$(prefix+'-date').value=d.toISOString().slice(0,10);$(prefix+'-hour').value=d.getUTCHours();}
export function clearContext(){++contextSequence;$('forecast-history-chart').replaceChildren();text('forecast-history-status','');text('previous-outcome','');}
export function rememberForecast(value){previous=value;}
export function showReplayContext(state){
  ++contextSequence;
  const points=validateHistory(state.history,state.history.zone_id,state.forecast.forecast_start);
  renderSeries($('forecast-history-chart'),points,['observed_pickups']);
  text('forecast-history-status',`${zones.find(z=>z.zone_id===state.history.zone_id).zone_name} · history strictly before ${state.forecast.forecast_start} · published replay observations follow the shared clock.`);
  const last=state.last_completed;
  text('previous-outcome',last?`Completed hour ${last.hour}: ${number.format(last.predicted_pickups)} forecast / ${number.format(last.observed_pickups)} observed pickups for this zone. All zone counts match the offline reference.`:'No replay hour has completed. Target-hour actual counts remain hidden.');
}
export async function showContext(value,isCurrent=()=>true){
  if(!model||model.feature_schema_version!=='annual-forecast-v1')return;
  const token=++contextSequence,zone=Number($('zone').value);$('forecast-history-chart').replaceChildren();text('forecast-history-status','Loading only completed observations before the forecast…');text('previous-outcome','');
  try{const data=await request('/history',{forecast_hour:value.forecast_start,zone_id:zone,hours:72});if(token!==contextSequence||!isCurrent())return;
    const points=validateHistory(data,zone,value.forecast_start);renderSeries($('forecast-history-chart'),points,['observed_pickups']);
    text('forecast-history-status',`${zones.find(z=>z.zone_id===zone).zone_name} · latest observation ${points.at(-1)?.hour||'unavailable'} · target-hour actual remains hidden.`);
    if(previous&&Date.parse(previous.forecast_end)===Date.parse(value.forecast_start)){
      const actual=points.find(p=>Date.parse(p.hour)===Date.parse(previous.forecast_start));const forecast=previous.predictions.find(p=>p.zone_id===zone);
      if(actual&&forecast&&actual.observed_pickups!==null)text('previous-outcome',`Completed replay hour ${previous.forecast_start}: ${number.format(forecast.predicted_pickups)} forecast / ${number.format(actual.observed_pickups)} observed pickups for this zone. The simulation clock has advanced.`);
    }
  }catch(error){if(token===contextSequence&&isCurrent())text('forecast-history-status',error.message);}
}
export async function setupAnnual(meta,zoneList,fetchJSON){
  model=meta;zones=zoneList;request=fetchJSON;evaluation=null;previous=null;const token=++generation;
  const annual=model.feature_schema_version==='annual-forecast-v1';$('forecast-history-panel').hidden=!annual;
  for(const button of document.querySelectorAll('[data-view]'))if(button.dataset.view!=='forecast-view')button.disabled=!annual;
  if(!annual){text('evaluation-status','Saved annual evaluation requires the annual configuration.');return;}
  if(model.replay){
    for(const button of document.querySelectorAll('[data-view]'))if(button.dataset.view!=='forecast-view')button.disabled=true;
    text('replay-note','This map follows the attached trip replay run. Date selection is locked to its committed simulation clock.');
    return;
  }
  for(const prefix of ['history','evaluation']){
    choices(prefix+'-zone',zones.map(z=>[z.zone_id,z.zone_name]));choices(prefix+'-hour',Array.from({length:24},(_,h)=>[h,String(h).padStart(2,'0')+':00']));
  }
  for(const id of ['history-date','history-hour','history-zone','load-history'])$(id).disabled=false;
  $('history-date').min=model.source_start.slice(0,10);$('history-date').max=(model.history_end_exclusive||model.available_forecast_end_exclusive).slice(0,10);setTime('history',model.available_forecast_start);
  text('history-status','Choose a cutoff; only earlier completed observations are shown.');
  $('evaluation-content').hidden=true;text('evaluation-status','Reading saved final-test evidence…');
  try{
    const data=await request('/evaluation');if(token!==generation)return;evaluation=data;
    text('evaluation-status','Saved November–December assessment · no scoring or retraining occurs in this view.');
    const selected=data.methods.find(m=>m.method===data.selected_method);
    text('evaluation-summary',`Validation-selected: ${methodLabel(data.selected_method)} · Test MAE ${number.format(selected.mae)} · RMSE ${number.format(selected.rmse)} · WAPE ${(selected.wape*100).toFixed(2)}%.`);
    $('evaluation-table').replaceChildren();for(const row of data.methods){const tr=document.createElement('tr');if(row.method===data.selected_method)tr.className='selected-method';for(const value of [methodLabel(row.method),number.format(row.mae),number.format(row.rmse),row.wape===null?'undefined':(100*row.wape).toFixed(2)+'%',(100*row.precision_at_5).toFixed(2)+'%']){const td=document.createElement('td');td.textContent=value;tr.append(td);}$('evaluation-table').append(tr);}
    text('evaluation-coverage',data.coverage.map(c=>`${c.month}: ${c.eligible_rows.toLocaleString()} eligible / ${c.all_rows.toLocaleString()} rows; ${c.unavailable_target_rows} unknown targets and ${c.missing_history_rows} missing-history rows excluded.`).join(' '));
    text('evaluation-months',data.monthly.map(m=>`${m.month} selected-model MAE ${number.format(m.mae)}`).join(' · '));
    $('evaluation-date').min=data.test_start.slice(0,10);$('evaluation-date').max=new Date(Date.parse(data.test_end_exclusive)-3600000).toISOString().slice(0,10);
    setTime('evaluation',new Date(Math.max(Date.parse(data.test_start),Date.parse(data.test_end_exclusive)-7*86400000)).toISOString());
    $('evaluation-content').hidden=false;await loadEvaluation();
  }catch(error){if(token===generation)text('evaluation-status',error.message);}
}
async function loadHistory(){
  const token=++historySequence;const epoch=generation;$('history-chart').replaceChildren();text('history-status','Loading historical observations…');
  try{const cutoff=iso($('history-date').value,$('history-hour').value),zone=Number($('history-zone').value);const data=await request('/history',{forecast_hour:cutoff,zone_id:zone,hours:Number($('history-hours').value)});if(token!==historySequence||epoch!==generation)return;const points=validateHistory(data,zone,cutoff);renderSeries($('history-chart'),points,['observed_pickups']);text('history-status',`${zones.find(z=>z.zone_id===zone).zone_name} · ${points.length} clock hours strictly before ${cutoff}.`);}
  catch(error){if(token===historySequence&&epoch===generation)text('history-status',error.message);}
}
async function loadEvaluation(){
  if(!evaluation)return;const token=++evaluationSequence,epoch=generation;$('evaluation-chart').replaceChildren();text('evaluation-series-status','Loading recorded final-test outcomes…');
  try{const hour=iso($('evaluation-date').value,$('evaluation-hour').value),zone=Number($('evaluation-zone').value),hours=Number($('evaluation-hours').value);const data=await request('/evaluation/series',{forecast_hour:hour,zone_id:zone,hours});if(token!==evaluationSequence||epoch!==generation)return;
    if(data.zone_id!==zone||data.selected_method!==evaluation.selected_method||data.points.length!==hours||Date.parse(data.points[0]?.hour)!==Date.parse(hour))throw new Error('Evaluation response does not match the selected window.');
    validatePoints(data.points,['observed_pickups','predicted_pickups']);renderSeries($('evaluation-chart'),data.points,['observed_pickups','predicted_pickups']);text('evaluation-series-status',`${zones.find(z=>z.zone_id===zone).zone_name} · recorded outcomes / frozen forecasts · ${data.points.filter(p=>p.eligible).length} eligible hours of ${hours}.`);
  }catch(error){if(token===evaluationSequence&&epoch===generation)text('evaluation-series-status',error.message);}
}
for(const button of document.querySelectorAll('[data-view]'))button.onclick=()=>{for(const view of document.querySelectorAll('.dashboard-view'))view.hidden=view.id!==button.dataset.view;for(const other of document.querySelectorAll('[data-view]'))other.setAttribute('aria-pressed',String(other===button));};
$('history-controls').onsubmit=e=>{e.preventDefault();loadHistory();};$('evaluation-controls').onsubmit=e=>{e.preventDefault();loadEvaluation();};
$('history-controls').onchange=()=>{++historySequence;$('history-chart').replaceChildren();text('history-status','Selection changed. Show history to load this window.');};
$('evaluation-controls').onchange=()=>{++evaluationSequence;$('evaluation-chart').replaceChildren();text('evaluation-series-status','Selection changed. Compare outcomes to load this window.');};
