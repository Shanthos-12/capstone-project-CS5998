import {setupAnnual,clearContext,showContext,showReplayContext,rememberForecast} from './annual-ui.mjs';
import {validateReplay} from './replay-ui.mjs';
import {forecastISO,rank,validateForecast,nyTime,mapPaths} from './logic.mjs';
const $=id=>document.getElementById(id), fmt=new Intl.NumberFormat('en-US',{maximumFractionDigits:1});
let model, zones=[], result=null, sequence=0, paths=[], replayState=null;
const text=(id,value)=>{$(id).textContent=value;};
function status(message,error=false){text('status',message);$('status').classList.toggle('error',error);}
async function request(url,body){
  const controller=new AbortController(), timer=setTimeout(()=>controller.abort(),30000);
  try {
    const response=await fetch(url,{signal:controller.signal,cache:'no-store',...(body?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}:{})});
    const data=await response.json();
    if(!response.ok)throw new Error(data.error?.message || `Service unavailable (${response.status}).`);
    return data;
  }catch(error){if(error.name==='AbortError')throw new Error('The service took too long to respond. Try again.');throw error;}
  finally{clearTimeout(timer);}
}
function clear(){clearContext();result=null;for(const id of ['total','window','observed','selected-value'])text(id,'—');text('utc','No forecast loaded');text('selected-note','Load a forecast to inspect a zone.');$('hotspots').replaceChildren();$('all-zones').replaceChildren();text('scale-max','— pickups');for(const p of paths){p.setAttribute('fill','#d9e2df');p.classList.remove('selected');p.setAttribute('aria-label',`${zones.find(z=>z.zone_id===Number(p.dataset.id)).zone_name}: forecast unavailable`);p.firstChild.textContent=p.getAttribute('aria-label');}}
function busy(value){for(const id of ['date','hour','k','forecast','advance'])$(id).disabled=value; if(model?.replay){for(const id of ['date','hour','advance'])$(id).disabled=true;$('trip-replay-advance').disabled=value||!replayState||replayState.status==='complete';$('trip-replay-refresh').disabled=value;}}
function selectZone(id,context=true){$('zone').value=String(id);for(const p of paths)p.classList.toggle('selected',Number(p.dataset.id)===id);const row=result?.predictions.find(p=>p.zone_id===id);text('selected-value',row?fmt.format(row.predicted_pickups):'—');text('selected-note',row?`${row.zone_name} · Zone ${id} · predicted pickups during the displayed hour`:'Load a forecast to inspect this zone.');if(context&&model?.replay){loadReplay();return;}if(context&&result){const current=result;showContext(current,()=>result===current);}}
function render(){
  const rows=result.predictions, max=Math.max(...rows.map(p=>p.predicted_pickups));
  text('window',`${nyTime(result.forecast_start)} – ${nyTime(result.forecast_end)}`);
  text('utc',`${result.forecast_start} – ${result.forecast_end}`);
  text('observed',result.latest_observation_hour_used);text('total',fmt.format(rows.reduce((s,p)=>s+p.predicted_pickups,0)));text('scale-max',`${fmt.format(max)} pickups`);
  for(const p of paths){const r=rows.find(r=>r.zone_id===Number(p.dataset.id)),t=max?r.predicted_pickups/max:0;const a=[220,239,229],b=[17,115,94];p.setAttribute('fill',`rgb(${a.map((v,i)=>Math.round(v+(b[i]-v)*t)).join(',')})`);p.setAttribute('aria-label',`${r.zone_name}: ${fmt.format(r.predicted_pickups)} predicted pickups`);p.firstChild.textContent=p.getAttribute('aria-label');}
  $('hotspots').replaceChildren();rank(rows,Number($('k').value)).forEach((r,i)=>{const li=document.createElement('li'),button=document.createElement('button');button.type='button';const position=document.createElement('span');position.className='rank';position.textContent=String(i+1).padStart(2,'0');const name=document.createElement('span');name.className='zone-name';name.textContent=r.zone_name;const id=document.createElement('small');id.textContent=`Zone ${r.zone_id}`;name.append(id);const count=document.createElement('span');count.className='count';count.textContent=fmt.format(r.predicted_pickups);button.append(position,name,count);button.onclick=()=>selectZone(r.zone_id);li.append(button);$('hotspots').append(li);});
  $('all-zones').replaceChildren();rank(rows,rows.length).forEach(r=>{const tr=document.createElement('tr');for(const val of [`${r.zone_name} (${r.zone_id})`,fmt.format(r.predicted_pickups)]){const td=document.createElement('td');td.textContent=val;tr.append(td);}$('all-zones').append(tr);});selectZone(Number($('zone').value),false);
}
async function forecast(){
  if(model?.replay)return loadReplay();
  const token=++sequence;clear();$('jump-gap').hidden=true;busy(true);status('Computing the forecast from prior observations…');
  try{const hour=forecastISO($('date').value,$('hour').value,model);const data=await request('/predict',{forecast_hour:hour});if(token!==sequence)return;result=validateForecast(data,zones,hour);render();localStorageSafe('set',result.forecast_start);showContext(result,()=>token===sequence);status('Forecast loaded. Counts are fractional expectations; rankings use unrounded predictions.');}
  catch(error){if(token===sequence){clear();status(error.message,true);const time=Date.parse(`${$('date').value}T${String($('hour').value).padStart(2,'0')}:00:00Z`);const gap=model.unavailable_forecast_intervals?.find(g=>time>=Date.parse(g.start)&&time<Date.parse(g.end));$('jump-gap').hidden=!gap;if(gap)$('jump-gap').dataset.next=gap.end;}}
  finally{if(token===sequence)busy(false);}
}
async function loadReplay(advance=false){
  const token=++sequence,revision=replayState?.revision;clear();busy(true);status(advance?'Processing the next trip batch…':'Reading the committed replay clock…');
  try{
    if(advance){if(revision===undefined)throw new Error('Refresh the run before processing.');await request('/replay/advance',{expected_revision:revision,max_batches:1});}
    const data=await request('/replay/snapshot',{zone_id:Number($('zone').value),hours:72,k:Number($('k').value)});
    if(token!==sequence)return;
    replayState=validateReplay(data,zones,model.replay.run_id);result=replayState.forecast;setForecastTime(result.forecast_start);render();showReplayContext(replayState);
    text('trip-replay-run',`Run: ${replayState.run_id} · ${replayState.status} · revision ${replayState.revision}`);
    text('trip-replay-clock',`Committed clock: ${replayState.clock} · observation cutoff: ${result.latest_observation_hour_used}`);
    text('trip-replay-progress',`${replayState.events_committed.toLocaleString()} events · ${replayState.batches_committed} batches · ${replayState.hours_completed} reconciled hours · ${replayState.pending_events.toLocaleString()} pending events`);
    status(replayState.status==='complete'?'Replay complete. The map retains the final saved forecast; its completed outcome is shown below.':'Map and rankings show this run’s saved forecast. Process a batch to advance trip ingestion.');
  }catch(error){if(token===sequence){replayState=null;clear();text('trip-replay-progress','Progress unavailable. Refresh the run to read its committed state.');text('trip-replay-clock','Clock unavailable');status(error.message,true);}}
  finally{if(token===sequence)busy(false);}
}
function options(id,values){$(id).replaceChildren(...values.map(([value,label])=>{const o=document.createElement('option');o.value=value;o.textContent=label;return o;}));}
async function connect(){
  const token=++sequence;clear();busy(true);$('retry').disabled=true;$('zone').disabled=true;status('Checking model and historical coverage…');
  text('trip-replay-clock','Clock unavailable until reconnected');text('trip-replay-progress','Reading the attached run…');
  try{
    await request('/ready');const [meta,zoneData]=await Promise.all([request('/model'),request('/zones')]);if(token!==sequence)return;model=meta;zones=zoneData.zones;replayState=null;
    $('trip-replay-panel').hidden=!model.replay;$('advance').hidden=!!model.replay;$('forecast').textContent=model.replay?'Refresh forecast':'Load forecast';
    options('hour',Array.from({length:24},(_,i)=>[i,`${String(i).padStart(2,'0')}:00`]));options('k',zones.map((_,i)=>[i+1,`Top ${i+1}`]));$('k').value=String(Math.min(5,zones.length));options('zone',zones.map(z=>[z.zone_id,z.zone_name]));$('zone').disabled=false;
    const first=new Date(model.available_forecast_start),last=new Date(Date.parse(model.available_forecast_end_exclusive)-3600000);
    $('date').min=first.toISOString().slice(0,10);$('date').max=last.toISOString().slice(0,10);$('date').value=$('date').min;$('hour').value=first.getUTCHours();const restored=model.replay?null:localStorageSafe('get');if(restored){try{const d=new Date(restored);forecastISO(d.toISOString().slice(0,10),d.getUTCHours(),model);$('date').value=d.toISOString().slice(0,10);$('hour').value=d.getUTCHours();}catch{}}
    text('coverage',`Available UTC hours: ${first.toISOString()} through ${last.toISOString()}. Each forecast covers one elapsed hour. ${model.unavailable_forecast_intervals?.length?'DST/history gaps are unavailable; unknown counts remain unknown.':''}`);text('model',`Model: ${model.model_id} · Historical replay · New York calendar features`);text('zone-count',`${zones.length} zones`);
    $('map').replaceChildren();paths=[];text('map-status','Loading local boundaries…');
    try{const geometry=await request('/zone-boundaries');if(token!==sequence)return;const shapes=mapPaths(geometry,zones);for(const shape of shapes){const p=document.createElementNS('http://www.w3.org/2000/svg','path');p.setAttribute('d',shape.d);p.setAttribute('fill-rule','evenodd');p.setAttribute('fill','#d9e2df');p.setAttribute('tabindex','0');p.setAttribute('role','button');p.dataset.id=shape.id;const title=document.createElementNS(p.namespaceURI,'title');p.append(title);p.onclick=()=>selectZone(shape.id);p.onkeydown=e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();selectZone(shape.id);}};paths.push(p);$('map').append(p);}text('map-status','');}
    catch(error){if(token!==sequence)return;text('map-status',`Map unavailable: ${error.message} Rankings and zone selection still work.`);}
    if(token===sequence){setupAnnual(model,zones,request);await forecast();}
  }catch(error){if(token===sequence)status(`Service unavailable: ${error.message}`,true);}
  finally{$('retry').disabled=false;}
}
$('controls').addEventListener('submit',e=>{e.preventDefault();forecast();});$('retry').onclick=connect;$('zone').onchange=()=>selectZone(Number($('zone').value));$('k').onchange=()=>{if(result)render();};for(const id of ['date','hour'])$(id).onchange=()=>{++sequence;clear();status('Selection changed. Load the forecast for this UTC hour.');};
function localStorageSafe(action,value){try{const key='streamcast-clock:'+model.model_id;if(action==='get')return localStorage.getItem(key);localStorage.setItem(key,value);}catch{}return null;}
function setForecastTime(value){const d=new Date(value);$('date').value=d.toISOString().slice(0,10);$('hour').value=d.getUTCHours();}
$('advance').onclick=()=>{if(!model)return;try{const hour=forecastISO($('date').value,$('hour').value,model);rememberForecast(result);setForecastTime(new Date(Date.parse(hour)+3600000).toISOString());forecast();}catch(error){status(error.message,true);}};
$('jump-gap').onclick=()=>{setForecastTime($('jump-gap').dataset.next);rememberForecast(null);forecast();};
$('trip-replay-advance').onclick=()=>loadReplay(true);
$('trip-replay-refresh').onclick=()=>loadReplay();
connect();
