'use strict';
// Сервер комнат «Выживший». Только стандартный Node.js — npm install не нужен.
const http=require('http'),crypto=require('crypto'),fs=require('fs'),path=require('path');
const PORT=process.env.PORT||3000,HOLD=180000,MAX=65536,rooms=new Map();
const ABC='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const server=http.createServer((req,res)=>{
  // если рядом лежит index.html, сервер отдаёт и саму игру
  if(req.url.split('?')[0]==='/'){
    return fs.readFile(path.join(__dirname,'index.html'),(e,d)=>{
      res.writeHead(200,{'Content-Type':(e?'text/plain':'text/html')+'; charset=utf-8'});res.end(e?'OK':d)});
  }
  res.writeHead(404);res.end();
});

function frame(op,data){
  const n=data.length,h=n<126?Buffer.from([128|op,n]):Buffer.from([128|op,126,n>>8,n&255]);
  return Buffer.concat([h,data]);
}
const send=(s,o)=>{if(s&&!s.destroyed)s.write(frame(1,Buffer.from(JSON.stringify(o))))};
const newCode=()=>{let c;do c=Array.from({length:5},()=>ABC[crypto.randomInt(ABC.length)]).join('');while(rooms.has(c));return c};

function closeRoom(code,why){
  const r=rooms.get(code);if(!r)return;rooms.delete(code);
  for(const p of r.p)if(p){clearTimeout(p.timer);if(p.s){p.s.room=null;send(p.s,{c:'closed',why})}}
}
function drop(s,explicit){
  const r=s.room&&rooms.get(s.room),code=s.room,i=s.slot;s.room=null;
  if(!r||!r.p[i]||r.p[i].s!==s)return;
  const other=r.p[1-i];
  if(explicit){
    if(i===0)return closeRoom(code,'Создатель закрыл комнату');
    r.p[i]=null;send(other&&other.s,{c:'peer',on:false,left:true});return;
  }
  r.p[i].s=null;send(other&&other.s,{c:'peer',on:false});
  r.p[i].timer=setTimeout(()=>{
    if(i===0||!r.p[0])return closeRoom(code,'Время переподключения истекло');
    r.p[1]=null;send(r.p[0].s,{c:'peer',on:false,left:true});
  },HOLD);
}
function enter(s,code,i,token){
  const r=rooms.get(code);s.room=code;s.slot=i;r.p[i]={s,token};
  const other=r.p[1-i];
  send(s,{c:'room',code,token,host:i===0,peer:!!(other&&other.s)});
  send(other&&other.s,{c:'peer',on:true});
}
function onMessage(s,text){
  let m;try{m=JSON.parse(text)}catch(e){return}
  if(!m||typeof m!=='object')return;
  if(m.c==='ping')return send(s,{c:'pong'});
  if(m.c==='leave')return drop(s,true);
  if(m.c==='create'){
    drop(s,true);
    if(rooms.size>=200)return send(s,{c:'err',msg:'Сервер переполнен'});
    const code=newCode();rooms.set(code,{p:[null,null]});
    return enter(s,code,0,crypto.randomBytes(9).toString('hex'));
  }
  if(m.c==='join'){
    drop(s,true);
    const code=String(m.code||'').toUpperCase(),r=rooms.get(code);
    if(!r)return send(s,{c:'err',msg:'Комната не найдена'});
    if(r.p[1])return send(s,{c:'err',msg:'Комната уже заполнена'});
    return enter(s,code,1,crypto.randomBytes(9).toString('hex'));
  }
  if(m.c==='rejoin'){
    const code=String(m.code),r=rooms.get(code),i=r?r.p.findIndex(p=>p&&p.token===m.token):-1;
    if(i<0)return send(s,{c:'closed',why:'Комната больше не существует'});
    const old=r.p[i];clearTimeout(old.timer);
    if(old.s&&old.s!==s){old.s.room=null;old.s.destroy()}
    return enter(s,code,i,old.token);
  }
  const r=s.room&&rooms.get(s.room),o=r&&r.p[1-s.slot];   // всё остальное — пересылка напарнику
  if(o&&o.s&&o.s.writableLength<1<<20)o.s.write(frame(1,Buffer.from(text)));
}

server.on('upgrade',(req,s)=>{
  const key=req.headers['sec-websocket-key'];
  if(!key)return s.destroy();
  const accept=crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  s.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+accept+'\r\n\r\n');
  s.setNoDelay(true);s.setTimeout(45000,()=>s.destroy());   // клиент шлёт ping каждые 15 с
  let buf=Buffer.alloc(0),count=0,since=Date.now();
  s.on('data',d=>{
    buf=Buffer.concat([buf,d]);
    while(buf.length>=2){
      const fin=buf[0]&128,op=buf[0]&15;let n=buf[1]&127,o=2;
      if(n===126){if(buf.length<4)return;n=buf.readUInt16BE(2);o=4}
      else if(n===127)return s.destroy();
      if(!fin||!(buf[1]&128)||n>MAX)return s.destroy();
      if(buf.length<o+4+n)return;
      const mask=buf.subarray(o,o+4),data=Buffer.from(buf.subarray(o+4,o+4+n));
      for(let i=0;i<n;i++)data[i]^=mask[i&3];
      buf=buf.subarray(o+4+n);
      if(op===8)return s.end(frame(8,Buffer.alloc(0)));
      if(op===9){s.write(frame(10,data));continue}
      if(Date.now()-since>1000){since=Date.now();count=0}
      if(++count>120)return s.destroy();
      if(op===1)onMessage(s,data.toString());
    }
  });
  s.on('error',()=>{});
  s.on('close',()=>drop(s,false));
});
server.listen(PORT,()=>console.log('Сервер запущен: http://localhost:'+PORT));
