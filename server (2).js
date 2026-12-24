const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const page=fs.readFileSync(path.join(__dirname,'index.html'));
const crypto=require('crypto');
const DIR=process.env.RAILWAY_VOLUME_MOUNT_PATH||path.join(__dirname,'data'),DB=path.join(DIR,'users.json');
fs.mkdirSync(DIR,{recursive:true});
const users=new Map(fs.existsSync(DB)?Object.entries(JSON.parse(fs.readFileSync(DB,'utf8'))):[]),tries=new Map();
const store=()=>{fs.writeFileSync(DB+'.tmp',JSON.stringify(Object.fromEntries(users)));fs.renameSync(DB+'.tmp',DB)};
const hash=(p,salt)=>crypto.scryptSync(p,salt,32).toString('hex');
setInterval(()=>tries.clear(),600000).unref();
// защита монет: сервер сам ограничивает, насколько они могут вырасти
const RATE=500,CAP=10000; // в минуту и максимум запаса
const PROMO={f57826ae8a68c76659045697a86a6c05ee3d9630b272db5b055bfd0524baa242:10000,c04d2d4b8aa25058d541b25dd23020c16b0e205c4f226e808f284a2a708a9183:18000};
const num=(v,d)=>Number.isFinite(v)&&v>=0?Math.floor(v):d;
function guard(u,d){
 const now=Date.now();u.bank=Math.min(CAP,(u.bank??5000)+(now-(u.at||now))/60000*RATE);u.at=now;u.used=u.used||[];
 let bonus=0;for(const code of Object.keys(d.pr||{})){const x=crypto.createHash('sha256').update('promo:'+code).digest('hex');if(PROMO[x]&&!u.used.includes(x)){u.used.push(x);bonus+=PROMO[x]}}
 const old=num(u.data.coins,300),want=num(d.coins,old),gain=want-old-bonus;
 // новые скины тоже не бесплатны: не больше, чем можно было открыть на эти монеты
 const have=new Set((u.data.inv||[]).map(i=>i.u)),fresh=(Array.isArray(d.inv)?d.inv:[]).filter(i=>!have.has(i.u)).length;
 if(fresh>5+Math.max(0,old+bonus+u.bank-want)/50)d.inv=u.data.inv||[];
 if(gain>u.bank){d.coins=old+bonus+Math.floor(u.bank);u.bank=0}else{d.coins=want;u.bank-=Math.max(0,gain)}
 return d.coins!==want?d.coins:undefined;
}
function api(url,b,ip){
 if(url==='/api/register'||url==='/api/login'){
  const n=(tries.get(ip)||0)+1;tries.set(ip,n);if(n>30)return[429,{error:'Слишком много попыток, подожди 10 минут'}];
  const name=String(b.name||''),pass=String(b.pass||''),key=name.toLowerCase();
  if(!/^[a-zа-яё0-9_]{3,16}$/i.test(name))return[400,{error:'Логин: 3–16 букв, цифр или _'}];
  if(pass.length<6||pass.length>64)return[400,{error:'Пароль: от 6 символов'}];
  let u=users.get(key);
  if(url==='/api/register'){if(u)return[400,{error:'Такой логин уже занят'}];const salt=crypto.randomBytes(16).toString('hex');u={name,salt,hash:hash(pass,salt),tokens:[],rev:1,data:b.data&&typeof b.data==='object'?b.data:{}};u.data.coins=Math.min(3000,num(u.data.coins,300));if(Array.isArray(u.data.inv)&&u.data.inv.length>100)u.data.inv=u.data.inv.slice(0,100);users.set(key,u)}
  else if(!u||!crypto.timingSafeEqual(Buffer.from(u.hash),Buffer.from(hash(pass,u.salt))))return[400,{error:'Неверный логин или пароль'}];
  const token=crypto.randomBytes(24).toString('hex');u.tokens=[...u.tokens,token].slice(-5);store();
  return[200,{token,name:u.name,rev:u.rev,data:u.data}];
 }
 const u=[...users.values()].find(x=>x.tokens.includes(b.token));
 if(!u)return[401,{error:'Войди заново'}];
 if(url==='/api/load')return[200,{rev:u.rev,data:u.data}];
 if(url==='/api/save'){if(!b.data||typeof b.data!=='object')return[400,{error:'Нет данных'}];if(b.rev!==u.rev)return[409,{rev:u.rev,data:u.data}];const coins=guard(u,b.data);u.data=b.data;u.rev++;store();return[200,{rev:u.rev,coins}]}
 return[404,{error:'Нет такого адреса'}];
}
function handle(q,r){
 if(q.method!=='POST'||!q.url.startsWith('/api/')){r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});return r.end(page)}
 const chunks=[];let size=0;q.on('data',c=>{size+=c.length;if(size>1e6)q.destroy();else chunks.push(c)});
 q.on('end',()=>{let code=400,out={error:'Плохой запрос'};try{const b=JSON.parse(Buffer.concat(chunks).toString());[code,out]=api(q.url,b,String(q.headers['x-forwarded-for']||q.socket.remoteAddress).split(',').pop().trim())}catch(e){console.error(e)}
  r.writeHead(code,{'Content-Type':'application/json'});r.end(JSON.stringify(out))});
}
const server=http.createServer(handle);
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
