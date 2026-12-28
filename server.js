// HTTP + WebSocket authoritative lobby service
'use strict';
const http=require('http'),fs=require('fs'),path=require('path'),WebSocket=require('ws');
const PORT=process.env.PORT||3000,html=path.join(__dirname,'index.html');
const server=http.createServer((req,res)=>{
 const p=req.url.split('?')[0];
 if(p==='/health'){res.writeHead(200,{'Content-Type':'application/json','Access-Control-Allow-Origin':'*'});res.end(JSON.stringify({ok:true,service:'shostka-multiplayer',rooms:rooms.size}));return;}
 if(p==='/'||p==='/index.html'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-cache'});fs.createReadStream(html).pipe(res);return;}
 res.writeHead(404);res.end('Not found');
});
const wss=new WebSocket.Server({server,maxPayload:4096, perMessageDeflate:false});
const rooms=new Map();
const send=(ws,o)=>{if(ws.readyState===WebSocket.OPEN&&ws.bufferedAmount<65536)ws.send(JSON.stringify(o));};
const code=()=>{const chars='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';let s='';for(let i=0;i<6;i++)s+=chars[Math.floor(Math.random()*chars.length)];return s;};
const safeName=s=>String(s||'Игрок').replace(/[<>]/g,'').slice(0,18)||'Игрок';
const pub=p=>({id:p.id,name:p.name,lon:p.lon,lat:p.lat,yaw:p.yaw});
function broadcast(room,from,msg){for(const c of room.clients)if(c!==from)send(c,msg);}
function remove(ws){const p=ws.p;if(!p)return;const room=rooms.get(p.room);if(room){room.clients.delete(ws);broadcast(room,ws,{type:'leave',id:p.id});if(!room.clients.size)rooms.delete(p.room);}ws.p=null;}
wss.on('connection',ws=>{
 ws.alive=true;ws.on('pong',()=>ws.alive=true);ws.on('error',()=>{});
 ws.on('message',raw=>{
  let m;try{m=JSON.parse(raw)}catch{return;}if(!m||typeof m.type!=='string')return;
  if(m.type==='create'&&!ws.p){
   let id;do{id=code()}while(rooms.has(id));
   const settings={time:['day','morning','sunset','night'].includes(m.settings?.time)?m.settings.time:'day',weather:['clear','cloudy','rain','snow'].includes(m.settings?.weather)?m.settings.weather:'clear',speed:['normal','fast','slow'].includes(m.settings?.speed)?m.settings.speed:'normal'};
   const room={id,settings,clients:new Set(),host:null};rooms.set(id,room);
   ws.p={id:Math.random().toString(36).slice(2),name:safeName(m.name),room:id};room.host=ws;room.clients.add(ws);send(ws,{type:'created',id:ws.p.id,room:id,settings});
  }else if(m.type==='join'&&!ws.p){
   const id=String(m.room||'').toUpperCase(),room=rooms.get(id);
   if(!room){send(ws,{type:'error',message:'Лобби не найдено'});return;}
   if(room.clients.size>=32){send(ws,{type:'error',message:'Лобби заполнено'});return;}
   ws.p={id:Math.random().toString(36).slice(2),name:safeName(m.name),room:id};room.clients.add(ws);
   send(ws,{type:'joined',id:ws.p.id,room:id,settings:room.settings,players:[...room.clients].filter(c=>c!==ws&&c.p?.lon!==undefined).map(c=>pub(c.p))});
   broadcast(room,ws,{type:'player',player:pub(ws.p)});
  }else if(m.type==='move'&&ws.p){
   const room=rooms.get(ws.p.room);if(!room)return;
   if(!Number.isFinite(m.lon)||!Number.isFinite(m.lat)||Math.abs(m.lat)>85||Math.abs(m.lon)>180)return;
   Object.assign(ws.p,{lon:m.lon,lat:m.lat,yaw:Number.isFinite(m.yaw)?m.yaw:0});
   broadcast(room,ws,{type:'player',player:pub(ws.p)});
  }
 });
 ws.on('close',()=>remove(ws));
});
setInterval(()=>{for(const ws of wss.clients){if(!ws.alive){remove(ws);ws.terminate();continue;}ws.alive=false;ws.ping();}},15000).unref();
server.on('error',e=>{console.error('HTTP/WebSocket server error:',e);process.exitCode=1;});
server.listen(PORT,'0.0.0.0',()=>console.log(`Shostka 3D HTTP + WebSocket listening on 0.0.0.0:${PORT}`));
