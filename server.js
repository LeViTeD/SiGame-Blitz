const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const HOST_PIN = process.env.HOST_PIN || "2468"; // CHANGE THIS before public deployment
const DURATION = Math.max(5, Math.min(600, Number(process.env.QUESTION_SECONDS || 30)));
const QUESTIONS = [
  { q: "Как называется столица Австралии?", a: "Канберра" },
  { q: "Сколько сторон у шестиугольника?", a: "Шесть" },
  { q: "Какой газ растения поглощают при фотосинтезе?", a: "Углекислый газ" }
];
const rooms = new Map();

function freshState() {
  return { status:"waiting", index:0, duration:DURATION, remaining:DURATION,
    endsAt:null, questions:QUESTIONS };
}
function getRoom(id) {
  if (!rooms.has(id)) rooms.set(id, { state:freshState(), clients:new Set(), host:null });
  return rooms.get(id);
}
function snapshot(room) {
  const s = room.state;
  if (s.status === "running") {
    const left = Math.max(0, (s.endsAt - Date.now()) / 1000);
    if (left <= 0) { s.status = "paused"; s.remaining = 0; s.endsAt = null; }
    else s.remaining = left;
  }
  return {...s};
}
function broadcast(room) {
  const payload = JSON.stringify({type:"state", state:snapshot(room)});
  for (const c of room.clients) if (c.readyState === 1) c.send(payload);
}
function hostAction(room, action) {
  const s = room.state;
  switch (action) {
    case "begin":
      s.status="running"; s.index=0; s.remaining=s.duration; s.endsAt=Date.now()+s.duration*1000; break;
    case "pause":
      if (s.status==="running") { s.remaining=Math.max(0,(s.endsAt-Date.now())/1000); s.endsAt=null; s.status="paused"; } break;
    case "resume":
      if (s.status==="paused") { s.endsAt=Date.now()+s.remaining*1000; s.status="running"; } break;
    case "next":
      if (s.index<2) { s.index++; s.remaining=s.duration; s.endsAt=s.status==="running"?Date.now()+s.duration*1000:null; if(s.status==="paused")s.status="paused"; else s.status="running"; }
      else { s.status="results"; s.endsAt=null; } break;
    case "reveal": s.status="results"; s.endsAt=null; break;
    case "reset": room.state=freshState(); break;
  }
}
const server = http.createServer((req,res)=>{
  const pathname = new URL(req.url,"http://localhost").pathname;
  if (pathname === "/healthz") { res.writeHead(200,{"Content-Type":"text/plain"}); return res.end("ok"); }
  const file = pathname === "/" ? "index.html" : pathname.replace(/^\/+/,"");
  const full = path.join(__dirname,"public",file);
  if (!full.startsWith(path.join(__dirname,"public")) || !fs.existsSync(full) || fs.statSync(full).isDirectory()) {
    res.writeHead(404); return res.end("Not found");
  }
  const ext=path.extname(full);
  res.writeHead(200,{"Content-Type":ext===".html"?"text/html; charset=utf-8":"application/octet-stream","Cache-Control":"no-store"});
  fs.createReadStream(full).pipe(res);
});
const wss = new WebSocketServer({server,path:"/ws"});
wss.on("connection",(ws,req)=>{
  const u=new URL(req.url,"http://localhost");
  const roomId=(u.searchParams.get("room")||"default").slice(0,80);
  const room=getRoom(roomId); room.clients.add(ws);
  ws.isHost=false; ws.room=room;
  ws.on("message",raw=>{
    let msg; try{msg=JSON.parse(raw.toString())}catch{return}
    if(msg.type==="join"){
      if(msg.pin && msg.pin===HOST_PIN){ room.host=ws; ws.isHost=true; }
      ws.send(JSON.stringify({type:"state",state:snapshot(room)}));
      broadcast(room);
      return;
    }
    if(msg.type==="host"){
      if(!ws.isHost || room.host!==ws){ws.send(JSON.stringify({type:"error",message:"Команда доступна только ведущему. Переподключись с PIN."}));return;}
      hostAction(room,msg.action); broadcast(room);
    }
  });
  ws.on("close",()=>{room.clients.delete(ws);if(room.host===ws)room.host=null;});
});
setInterval(()=>{for(const room of rooms.values()){if(room.state.status==="running"){const s=room.state;if(Date.now()>=s.endsAt){s.status="paused";s.remaining=0;s.endsAt=null;}broadcast(room);}}},500);
server.listen(PORT,"0.0.0.0",()=>console.log(`Three Questions server listening on ${PORT}`));

setInterval(()=>{for(const ws of wss.clients){if(ws.isAlive===false){ws.terminate();continue;}ws.isAlive=false;ws.ping();}},25000);
wss.on("connection",ws=>{ws.isAlive=true;ws.on("pong",()=>{ws.isAlive=true;});});
