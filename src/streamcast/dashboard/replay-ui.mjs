// Validate the single transaction snapshot before displaying any replay result.
import {validateForecast} from './logic.mjs';
import {validateHistory} from './charts.mjs';
export function validateReplay(state,zones,runId){
  const fail=()=>{throw new Error('Replay response does not match the attached run and committed clock. Refresh the run.');};
  const clock=Date.parse(state.clock),start=Date.parse(state.start),end=Date.parse(state.end);
  if(state.run_id!==runId||!Number.isInteger(state.revision)||state.revision<0||!Number.isFinite(clock)||clock<start||clock>end||!['running','paused','complete'].includes(state.status))fail();
  for(const key of ['events_committed','batches_committed','pending_events','hours_completed'])if(!Number.isInteger(state[key])||state[key]<0)fail();
  const target=Date.parse(state.forecast?.forecast_start),complete=clock===end;
  if(target!==(complete?end-3600000:clock)||state.forecast.replay_run_id!==runId||Date.parse(state.forecast.simulation_clock)!==clock||state.forecast.replay_revision!==state.revision||(state.status==='complete')!==complete)fail();
  validateForecast(state.forecast,zones,state.forecast.forecast_start);
  if(state.history?.replay_run_id!==runId||Date.parse(state.history.simulation_clock)!==clock)fail();
  const points=validateHistory(state.history,state.history.zone_id,state.forecast.forecast_start);
  if(points.some(p=>Date.parse(p.hour)>=start&&p.source!=='trip_replay'))fail();
  if(!Array.isArray(state.completed_hours)||state.completed_hours.length!==state.hours_completed||state.completed_hours.some(h=>Date.parse(h.hour)>=clock||h.counts_match!==true))fail();
  if(state.last_completed&&(Date.parse(state.last_completed.hour)>=clock||state.last_completed.counts_match!==true||state.last_completed.zone_id!==state.history.zone_id))fail();
  return state;
}
