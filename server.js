const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const fs = require("fs");
const path = require("path");

const app = express();
const server = http.createServer(app);
const io = new Server(server);
const PORT = process.env.PORT || 3000;
const QUESTIONS = JSON.parse(fs.readFileSync(path.join(__dirname, "questions.json"), "utf8"));
const rooms = new Map();
const ROUND_COUNTS = { easy: 15, medium: 15, hard: 10, elite: 10 };
const POINTS = { easy: 5, medium: 10, hard: 15, elite: 20 };
const TIME_LIMIT_MS = 20000;

app.use(express.static(path.join(__dirname, "public")));
app.get("/health", (_, res) => res.json({ ok: true }));

function clean(s) {
  return String(s || "").toLowerCase().normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .replace(/đ/g, "d")
    .replace(/[^a-z0-9]+/g, " ")
    .trim().replace(/\s+/g, " ");
}
function phonetic(s) {
  return clean(s)
    .replace(/tch/g, "c")
    .replace(/ch/g, "c")
    .replace(/sh/g, "s")
    .replace(/ph/g, "f")
    .replace(/th/g, "t")
    .replace(/w/g, "v")
    .replace(/y/g, "i")
    .replace(/x/g, "ks")
    .replace(/c(?=[eiy])/g, "s")
    .replace(/g(?=[eiy])/g, "dz")
    .replace(/z/g, "s")
    .replace(/(.)\1+/g, "$1")
    .replace(/[aeiou]/g, "");
}
function isCorrect(answer, q) {
  const a = clean(answer);
  if (!a) return false;
  const options = [...(q.accepted || []), ...(q.aliases || [])];
  return options.some(opt => {
    const o = clean(opt);
    if (a === o) return true;
    // Phonetic matching is only used for longer names to avoid accidental short-name matches.
    return Math.min(a.replace(/\s/g, "").length, o.replace(/\s/g, "").length) >= 6
      && phonetic(a) === phonetic(o);
  });
}
function sample(arr, n) {
  const copy = [...arr];
  for (let i=copy.length-1;i>0;i--) {
    const j=Math.floor(Math.random()*(i+1)); [copy[i],copy[j]]=[copy[j],copy[i]];
  }
  return copy.slice(0,n);
}
function makeQuestions() {
  const selected=[];
  for (const [level,count] of Object.entries(ROUND_COUNTS)) {
    const pool=QUESTIONS.filter(q=>q.level===level);
    if(pool.length<count) throw new Error(`Nema dovoljno ${level} pitanja.`);
    selected.push(...sample(pool,count).map(q=>({...q, level})));
  }
  return selected;
}
function publicRoom(room) {
  const now=Date.now();
  return {
    code:room.code, hostId:room.hostId, status:room.status,
    players:room.players.map(p=>({id:p.id,name:p.name,score:p.score,answers:p.answers})),
    questionIndex:room.questionIndex,
    current:room.status==="playing" ? {
      question:room.questions[room.questionIndex].question,
      level:room.questions[room.questionIndex].level,
      kind:room.questions[room.questionIndex].kind || "standard"
    } : null,
    submitted:room.submitted,
    deadline:room.deadline,
    remainingMs:room.deadline ? Math.max(0,room.deadline-now) : 0,
    totalQuestions:50
  };
}
function broadcast(room) { io.to(room.code).emit("room:update", publicRoom(room)); }
function stopTimer(room) { if(room.timer) clearTimeout(room.timer); room.timer=null; }
function finishQuestionByTimeout(room) {
  if(room.status!=="playing") return;
  const q=room.questions[room.questionIndex];
  for(const p of room.players) {
    if(!room.submitted.includes(p.id)) {
      room.submitted.push(p.id);
      p.answers.push({level:q.level,question:q.question,given:"",correct:false,points:0,expected:q.accepted.join(" / "),timedOut:true});
    }
  }
  room.deadline=null;
  stopTimer(room);
  broadcast(room);
  io.to(room.code).emit("question:timeup");
  io.to(room.code).emit("question:allSubmitted");
}
function startQuestionTimer(room) {
  stopTimer(room);
  room.deadline=Date.now()+TIME_LIMIT_MS;
  room.timer=setTimeout(()=>finishQuestionByTimeout(room),TIME_LIMIT_MS);
}
function startGame(room) {
  room.questions=makeQuestions();
  room.questionIndex=0;
  room.submitted=[];
  room.status="playing";
  room.players.forEach(p=>{p.score=0;p.answers=[];});
  startQuestionTimer(room);
  broadcast(room);
}
function nextQuestion(room) {
  stopTimer(room);
  if(room.questionIndex>=room.questions.length-1) {
    room.status="finished"; room.deadline=null; broadcast(room); return;
  }
  room.questionIndex++;
  room.submitted=[];
  startQuestionTimer(room);
  broadcast(room);
}
io.on("connection", socket=>{
  socket.on("party:create",(data,cb)=>{
    const code=Math.random().toString(36).slice(2,6).toUpperCase();
    const room={code,hostId:socket.id,status:"lobby",players:[{id:socket.id,name:String(data.name||"Igrač").slice(0,18),score:0,answers:[]}],questions:[],questionIndex:0,submitted:[],deadline:null,timer:null};
    rooms.set(code,room); socket.join(code); cb({ok:true,room:publicRoom(room)});
  });
  socket.on("party:join",(data,cb)=>{
    const code=String(data.code||"").toUpperCase();
    const room=rooms.get(code);
    if(!room) return cb({ok:false,error:"Partija nije pronađena."});
    if(room.status!=="lobby") return cb({ok:false,error:"Partija je već počela."});
    if(room.players.length>=10) return cb({ok:false,error:"Partija je puna (maksimalno 10 igrača)."});
    room.players.push({id:socket.id,name:String(data.name||"Igrač").slice(0,18),score:0,answers:[]});
    socket.join(code); cb({ok:true,room:publicRoom(room)}); broadcast(room);
  });
  socket.on("party:start",()=>{
    const room=[...rooms.values()].find(r=>r.hostId===socket.id);
    if(!room||room.status!=="lobby"||room.players.length<1)return;
    try{startGame(room);}catch(e){socket.emit("game:error",e.message);}
  });
  socket.on("answer:submit",data=>{
    const room=[...rooms.values()].find(r=>r.players.some(p=>p.id===socket.id));
    if(!room||room.status!=="playing"||room.submitted.includes(socket.id)||Date.now()>room.deadline)return;
    const player=room.players.find(p=>p.id===socket.id);
    const q=room.questions[room.questionIndex];
    const given=String(data.answer||"").slice(0,100);
    const correct=isCorrect(given,q);
    const pts=correct?POINTS[q.level]:0;
    player.score+=pts;
    player.answers.push({level:q.level,question:q.question,given,correct,points:pts,expected:q.accepted.join(" / ")});
    room.submitted.push(socket.id);
    if(room.submitted.length===room.players.length){room.deadline=null;stopTimer(room);io.to(room.code).emit("question:allSubmitted");}
    broadcast(room);
  });
  socket.on("question:next",()=>{
    const room=[...rooms.values()].find(r=>r.hostId===socket.id);
    if(!room||room.status!=="playing"||room.submitted.length!==room.players.length)return;
    nextQuestion(room);
  });
  socket.on("disconnect",()=>{
    for(const [code,room] of rooms){
      const idx=room.players.findIndex(p=>p.id===socket.id);
      if(idx<0)continue;
      if(room.status==="lobby"){
        room.players.splice(idx,1);
        if(!room.players.length)rooms.delete(code);
        else {if(room.hostId===socket.id)room.hostId=room.players[0].id;broadcast(room);}
      } else if(room.status==="playing"&&!room.submitted.includes(socket.id)){
        room.submitted.push(socket.id);
        room.players[idx].answers.push({level:room.questions[room.questionIndex].level,question:room.questions[room.questionIndex].question,given:"",correct:false,points:0,expected:room.questions[room.questionIndex].accepted.join(" / "),timedOut:true});
        if(room.submitted.length===room.players.length){room.deadline=null;stopTimer(room);io.to(code).emit("question:allSubmitted");}
        broadcast(room);
      }
      break;
    }
  });
});
server.listen(PORT,()=>console.log(`Football Quiz running on ${PORT}`));
