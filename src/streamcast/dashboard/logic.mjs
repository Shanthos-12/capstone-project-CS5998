// Pure dashboard transformations; predictions always come from the service.
export function forecastISO(date, hour, model) {
  const value = `${date}T${String(hour).padStart(2, '0')}:00:00Z`;
  const time = Date.parse(value);
  if (!Number.isInteger(Number(hour)) || Number(hour) < 0 || Number(hour) > 23 ||
      !Number.isFinite(time) || new Date(time).toISOString().slice(0, 10) !== date ||
      time < Date.parse(model.available_forecast_start) || time >= Date.parse(model.available_forecast_end_exclusive)) {
    throw new Error('Choose a whole UTC hour inside the available forecast range.');
  }
  const gap=model.unavailable_forecast_intervals?.find(g=>time>=Date.parse(g.start)&&time<Date.parse(g.end));
  if(gap)throw new Error(`Forecast unavailable during the DST/history gap. Available again at ${gap.end}.`);
  return value;
}
export function rank(rows, k) {
  return [...rows].sort((a,b) => b.predicted_pickups-a.predicted_pickups || a.zone_id-b.zone_id).slice(0,k);
}
export function validateForecast(data, zones, hour) {
  const ids = new Set(zones.map(z => z.zone_id));
  if (Date.parse(data.forecast_start) !== Date.parse(hour) ||
      Date.parse(data.forecast_end)-Date.parse(hour) !== 3600000 ||
      Date.parse(data.latest_observation_hour_used) !== Date.parse(hour)-3600000 ||
      data.mode !== 'historical_replay' || !Array.isArray(data.predictions) ||
      data.predictions.length !== ids.size || new Set(data.predictions.map(p=>p.zone_id)).size !== ids.size ||
      data.predictions.some(p => !ids.has(p.zone_id) || !Number.isFinite(p.predicted_pickups) || p.predicted_pickups < 0)) {
    throw new Error('The service returned an inconsistent forecast. Reconnect and try again.');
  }
  return data;
}
export function nyTime(iso) {
  return new Intl.DateTimeFormat('en-US',{timeZone:'America/New_York',month:'short',day:'numeric',year:'numeric',hour:'numeric',minute:'2-digit',timeZoneName:'short'}).format(new Date(iso));
}
export function mapPaths(collection, zones) {
  const expected = new Set(zones.map(z=>z.zone_id));
  if (collection.type !== 'FeatureCollection' || collection.features.length !== expected.size ||
      new Set(collection.features.map(f=>f.properties.zone_id)).size !== expected.size ||
      collection.features.some(f=>!expected.has(f.properties.zone_id))) throw new Error('Map zones do not match the model.');
  const project = ([lon,lat]) => [lon*Math.PI/180, -Math.log(Math.tan(Math.PI/4+lat*Math.PI/360))];
  const rows = collection.features.map(f => {
    if (!['Polygon','MultiPolygon'].includes(f.geometry.type)) throw new Error('Unsupported map geometry.');
    return {id:f.properties.zone_id, polygons:(f.geometry.type==='Polygon'?[f.geometry.coordinates]:f.geometry.coordinates).map(p=>p.map(r=>r.map(project)))};
  });
  const points = rows.flatMap(r=>r.polygons.flat(2));
  const xs=points.map(p=>p[0]), ys=points.map(p=>p[1]);
  const minX=Math.min(...xs), minY=Math.min(...ys), dx=Math.max(...xs)-minX, dy=Math.max(...ys)-minY;
  if (!(dx>0 && dy>0)) throw new Error('Empty map bounds.');
  const scale=Math.min(640/dx,590/dy), ox=(700-dx*scale)/2, oy=(650-dy*scale)/2;
  return rows.map(r=>({id:r.id,d:r.polygons.map(p=>p.map(ring=>ring.map(([x,y],i)=>`${i?'L':'M'}${((x-minX)*scale+ox).toFixed(2)},${((y-minY)*scale+oy).toFixed(2)}`).join(' ')+' Z').join(' ')).join(' ')}));
}
