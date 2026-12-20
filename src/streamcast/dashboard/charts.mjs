// Series validation preserves unknown observations as gaps and rejects stale cutoffs.
export function validateHistory(data, zone, cutoff) {
  if(data.zone_id!==zone || Date.parse(data.as_of)!==Date.parse(cutoff))throw new Error('Historical response does not match this selection.');
  validatePoints(data.points,['observed_pickups']);
  if(data.points.some(p=>Date.parse(p.hour)>=Date.parse(cutoff)))throw new Error('History includes an unavailable forecast-period observation.');
  return data.points;
}
export function validatePoints(points, keys) {
  let previous=-Infinity;
  if(!Array.isArray(points))throw new Error('Series data is unavailable.');
  for(const p of points){const time=Date.parse(p.hour);if(!Number.isFinite(time)||time<=previous)throw new Error('Series timestamps must be ordered and distinct.');previous=time;for(const key of keys)if(p[key]!==null && (typeof p[key]!=='number'||!Number.isFinite(p[key])||p[key]<0))throw new Error('Series contains an invalid count.');}
}
export function segments(points,key) {
  const result=[];let current=[],previous;
  for(const p of points){if(p[key]===null){if(current.length)result.push(current);current=[];previous=undefined;continue;}const time=Date.parse(p.hour);if(previous!==undefined&&time-previous!==3600000){if(current.length)result.push(current);current=[];}current.push(p);previous=time;}
  if(current.length)result.push(current);return result;
}
export function renderSeries(svg,points,keys) {
  svg.replaceChildren();validatePoints(points,keys);
  const ns='http://www.w3.org/2000/svg',add=(tag,attrs,text)=>{const n=document.createElementNS(ns,tag);for(const [k,v] of Object.entries(attrs))n.setAttribute(k,String(v));if(text!==undefined)n.textContent=text;svg.append(n);return n;};
  const values=points.flatMap(p=>keys.map(k=>p[k])).filter(v=>v!==null);
  if(!points.length||!values.length){add('text',{x:50,y:130},'No eligible observations in this window.');return;}
  const lo=Date.parse(points[0].hour),hi=Math.max(lo+3600000,Date.parse(points.at(-1).hour)),max=Math.max(1,...values)*1.08;
  const x=p=>60+790*(Date.parse(p.hour)-lo)/(hi-lo),y=v=>230-200*v/max;
  add('line',{x1:60,y1:230,x2:850,y2:230,class:'axis'});add('line',{x1:60,y1:30,x2:60,y2:230,class:'axis'});
  add('text',{x:60,y:18},'Pickups per zone/hour');
  for(const v of [0,max/2,max])add('text',{x:52,y:y(v)+5,'text-anchor':'end'},Math.round(v));
  for(const f of [0,.5,1]){const time=new Date(lo+(hi-lo)*f).toISOString();add('text',{x:60+790*f,y:260,'text-anchor':f===0?'start':f===1?'end':'middle'},time.slice(5,10)+' '+time.slice(11,16)+' UTC');}
  for(const key of keys)for(const group of segments(points,key)){
    const klass=key==='predicted_pickups'?'predicted':'observed';
    add('path',{d:group.map((p,i)=>`${i?'L':'M'}${x(p).toFixed(2)},${y(p[key]).toFixed(2)}`).join(' '),class:klass});
    if(group.length===1)add('circle',{cx:x(group[0]),cy:y(group[0][key]),r:3,fill:klass==='observed'?'#156D85':'#c0780b'});
  }
}
