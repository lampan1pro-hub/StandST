const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const page=fs.readFileSync(path.join(__dirname,'index.html'));
const server=http.createServer((q,r)=>{r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});r.end(page)});
const waiting=new Map(),send=(c,m)=>{if(c&&c.readyState===1)c.send(JSON.stringify(m))};
new WebSocketServer({server,maxPayload:2048}).on('connection',c=>{
 c.on('error',()=>{});
 c.on('message',raw=>{
  let m;try{m=JSON.parse(raw)}catch{return}if(!m)return;
  if(m.t==='join'){
   if(c.key!==undefined)return;c.key=String(m.room||'').slice(0,12);c.nick=String(m.nick||'Игрок').replace(/[<>&"']/g,'').slice(0,16);c.map=String(m.map||'classic').slice(0,20);
   const o=waiting.get(c.key);
   if(!o||o.readyState!==1){waiting.set(c.key,c);return}
   waiting.delete(c.key);const room={p:[o,c],ready:new Set(),done:false};
   room.p.forEach((x,n)=>{x.room=room;x.n=n;send(x,{t:'match',n,map:o.map,nick:room.p[1-n].nick})});return;
  }
  const R=c.room;if(!R)return;const other=R.p[1-c.n];
  if(m.t==='ready'){R.ready.add(c.n);if(R.ready.size===2){R.ready.clear();R.done=false;R.p.forEach(x=>send(x,{t:'go'}))}}
  else if(m.t==='dead'){if(!R.done){R.done=true;R.p.forEach(x=>send(x,{t:'round',loser:c.n}))}}
  else if(['s','hit','shot'].includes(m.t))send(other,m);
 });
 c.on('close',()=>{if(waiting.get(c.key)===c)waiting.delete(c.key);if(c.room)send(c.room.p[1-c.n],{t:'left'})});
});
server.listen(process.env.PORT||3000,'0.0.0.0');
