'use strict';
/* CHIẾU SẮC CHIẾU – máy chủ thế giới mở (một làng chung, không phòng, không mã mời).
   Không phụ thuộc thư viện ngoài: HTTP + WebSocket (RFC 6455) tự cài đặt trên module có sẵn của Node >= 18.
   - Mỗi kết nối = một phiên người chơi tạm thời, id do máy chủ cấp.
   - Máy chủ kiểm tra: biệt danh, giới hạn tốc độ di chuyển, biên thế giới, tần suất gói tin, dung lượng gói.
   - Quản lý vùng quan tâm: người ở gần nhận 10 Hz, người ở xa nhận ~1 Hz.
   - Thời gian thế giới = đồng hồ máy chủ (gửi `now` trong hello/welcome).
   - Lưu chữ ký / lời chúc / nhật ký chat thành từng bản ghi (JSON Lines, chỉ ghi nối thêm) trong thư mục của DATA_FILE: không giới hạn số lượng, có phân trang.
   - /health, /stats để theo dõi. Nếu có thư mục ../build thì phục vụ luôn trò chơi tại / và /dy-config.json. */
const http=require('http'),crypto=require('crypto'),fs=require('fs'),path=require('path');
const CFG={
  port:+process.env.PORT||8080,
  maxPlayers:+process.env.MAX_PLAYERS||120,
  staticDir:process.env.STATIC_DIR||path.join(__dirname,'..','build'),
  dataFile:process.env.DATA_FILE||path.join(__dirname,'data','content.json'),
  allowedOrigins:(process.env.ALLOWED_ORIGINS||'').split(',').map(s=>s.trim()).filter(Boolean),
  timeoutMs:+process.env.TIMEOUT_MS||20000,
  tickHz:10,farEvery:10,nearR:150,
  world:{x0:-400,x1:400,z0:-100,z1:500},
  maxSpeed:16,            /* đơn vị/giây; chạy tối đa ~11.5 */
  spawn:{x:0,z:214}
};
const log=(...a)=>console.log(new Date().toISOString(),...a);

/* ---------------- WebSocket tối giản ---------------- */
const GUID='258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
function frame(op,buf){const n=buf.length;let h;if(n<126){h=Buffer.from([0x80|op,n])}else if(n<65536){h=Buffer.alloc(4);h[0]=0x80|op;h[1]=126;h.writeUInt16BE(n,2)}else{h=Buffer.alloc(10);h[0]=0x80|op;h[1]=127;h.writeBigUInt64BE(BigInt(n),2)}return Buffer.concat([h,buf])}
class Conn{
  constructor(sock){this.s=sock;this.buf=Buffer.alloc(0);this.closed=false;this.onmsg=null;this.onclose=null;this.frag=null;
    sock.on('data',d=>this.data(d));sock.on('close',()=>this.end());sock.on('error',()=>this.end());sock.setNoDelay(true)}
  send(str){if(this.closed)return;try{if(this.s.writableLength>1<<20){this.close();return}this.s.write(frame(1,Buffer.from(str)))}catch(e){this.end()}}
  close(){if(this.closed)return;try{this.s.write(frame(8,Buffer.alloc(0)));this.s.end()}catch(e){}this.end()}
  end(){if(this.closed)return;this.closed=true;try{this.s.destroy()}catch(e){}this.onclose&&this.onclose()}
  data(d){
    this.buf=Buffer.concat([this.buf,d]);if(this.buf.length>(1<<18)){return this.close()}
    for(;;){
      const b=this.buf;if(b.length<2)return;
      const fin=!!(b[0]&0x80),op=b[0]&15,masked=!!(b[1]&0x80);let len=b[1]&127,off=2;
      if(!masked)return this.close();
      if(len===126){if(b.length<4)return;len=b.readUInt16BE(2);off=4}else if(len===127){if(b.length<10)return;len=Number(b.readBigUInt64BE(2));off=10}
      if(len>8192)return this.close();
      if(b.length<off+4+len)return;
      const mask=b.subarray(off,off+4),pl=Buffer.from(b.subarray(off+4,off+4+len));for(let i=0;i<len;i++)pl[i]^=mask[i&3];
      this.buf=b.subarray(off+4+len);
      if(op===8)return this.close();
      if(op===9){try{this.s.write(frame(10,pl))}catch(e){}continue}
      if(op===10)continue;
      if(op===1||op===0){
        this.frag=op===1?[pl]:(this.frag?(this.frag.push(pl),this.frag):null);
        if(fin&&this.frag){const m=Buffer.concat(this.frag).toString('utf8');this.frag=null;this.onmsg&&this.onmsg(m)}
      }
    }
  }
}

/* ---------------- kiểm tra nội dung ---------------- */
const BAD=['địt','đụ','đéo','cặc','lồn','buồi','đmm','đcm','vcl','clgt','fuck','shit','bitch','porn','admin'];
function cleanText(s,max){return String(s==null?'':s).normalize('NFC').replace(/[\u0000-\u001f\u007f-\u009f​-‏‪-‮⁠-⁯﻿<>`\\]/g,'').replace(/\s+/g,' ').trim().slice(0,max)}
function textErr(s,min,max){
  if(s.length<min||s.length>max)return 'Độ dài phải từ '+min+' đến '+max+' ký tự.';
  if(/https?:|www\.|@|\.[a-z]{2,}\b|\d{6,}/i.test(s))return 'Không được chứa đường dẫn, email hoặc số điện thoại.';
  if(/(.)\1{4,}/.test(s))return 'Có ký tự lặp quá nhiều.';
  const l=s.toLowerCase();if(BAD.some(w=>l.includes(w)))return 'Có từ không phù hợp.';return ''}
function cleanOutfit(o){
  const hex=v=>(Number.isInteger(v)&&v>=0&&v<=0xffffff)?v:null,pick=(v,a)=>a.includes(v)?v:null;
  if(!o||typeof o!=='object')return null;
  return{primary:hex(o.primary)??0xf4a6b8,secondary:hex(o.secondary)??0xf7f4ec,hat:pick(o.hat,['non','len','bangdo']),face:pick(o.face,['ram','tron']),neck:pick(o.neck,['khan','no','vong']),back:pick(o.back,['balo','chieu']),skirt:pick(o.skirt,['vay'])};
}

/* ---------------- lưu trữ: mỗi chữ ký / lời chúc là MỘT bản ghi (JSON Lines, chỉ ghi nối thêm) ----------------
   Không còn một tài liệu duy nhất chứa tất cả, không có trần số lượng, không ghi đè bản ghi cũ.
   Bộ nhớ giữ chỉ mục (mỗi bản ghi ~150 byte); khách chỉ nhận trang gần nhất, các trang cũ tải khi cần (content.page). */
const DATA_DIR=path.dirname(CFG.dataFile);try{fs.mkdirSync(DATA_DIR,{recursive:true})}catch(e){}
const FILES={sig:path.join(DATA_DIR,'signatures.jsonl'),wish:path.join(DATA_DIR,'wishes.jsonl'),chat:path.join(DATA_DIR,'chat.jsonl'),report:path.join(DATA_DIR,'reports.jsonl')};
const content={sig:[],wish:[]},keys={sig:new Set(),wish:new Set()};
const outs={};for(const k in FILES){outs[k]=fs.createWriteStream(FILES[k],{flags:'a'});outs[k].on('error',e=>log('ghi tep loi',k,e.message))}
function readJsonl(f){try{return fs.readFileSync(f,'utf8').split('\n').filter(Boolean).map(l=>{try{return JSON.parse(l)}catch(e){return null}}).filter(Boolean)}catch(e){return[]}}
const dk=(kind,it)=>it.sid+'|'+it.name.toLowerCase()+'|'+(kind==='wish'?it.text:'');
for(const kind of['sig','wish']){const a=readJsonl(FILES[kind]);a.forEach((it,i)=>{it.i=i;content[kind].push(it);keys[kind].add(dk(kind,it))})}
/* di trú một lần từ bản cũ (content.json: hai mảng sig/wish) sang JSON Lines */
try{const old=JSON.parse(fs.readFileSync(CFG.dataFile,'utf8'));
  if(old&&(old.sig||old.wish)&&!content.sig.length&&!content.wish.length){
    for(const kind of['sig','wish'])for(const it of(old[kind]||[])){it.i=content[kind].length;it.sid=it.sid||'legacy';content[kind].push(it);keys[kind].add(dk(kind,it));outs[kind].write(JSON.stringify(it)+'\n')}
    log('da di tru content.json ->',content.sig.length,'chu ky,',content.wish.length,'loi chuc')}}catch(e){}
function appendRec(kind,it){outs[kind].write(JSON.stringify(it)+'\n')}
const chatRing=[];let chatSeq=Date.now();const reports=new Map();   /* id tin nhắn -> Set người báo cáo */
const NEAR_TIER=40;

/* ---------------- thế giới ---------------- */
const players=new Map();let nextId=1;
const stats={joined:0,left:0,msgs:0,rejected:0,start:Date.now(),peak:0};
function spawnFor(){
  for(let i=0;i<60;i++){
    const a=Math.random()*Math.PI*2,r=1.6+Math.sqrt(Math.random())*5;
    const x=CFG.spawn.x+Math.cos(a)*r,z=CFG.spawn.z-Math.abs(Math.sin(a))*r*.6+1;
    let ok=true;for(const p of players.values())if(Math.hypot(p.x-x,p.z-z)<1.5){ok=false;break}
    if(ok)return{x:Math.round(x*100)/100,z:Math.round(z*100)/100}
  }return{x:CFG.spawn.x+Math.random()*6-3,z:CFG.spawn.z-3-Math.random()*4}}
const pub=p=>({n:p.n,x:p.x,y:p.y,z:p.z,f:p.f,m:p.m,g:p.g,c:p.cr|0,o:p.o,e:p.e});
function broadcast(obj,except){const s=JSON.stringify(obj);for(const p of players.values())if(p!==except)p.c.send(s)}
function countMsg(){broadcast({t:'c',n:players.size})}
function leave(p,why){
  if(!players.has(p.id))return;players.delete(p.id);stats.left++;
  broadcast({t:'l',id:p.id});countMsg();log('leave',p.id,p.n,why||'');
}
const pubItem=i=>{const o=Object.assign({},i,{uid:i.sid});delete o.sid;return o};
const PAGE={sig:100,wish:60};
function contentMsg(st){return JSON.stringify({t:'content',sig:content.sig.slice(-PAGE.sig).map(pubItem),wish:content.wish.slice(-PAGE.wish).map(pubItem),nsig:content.sig.length,nwish:content.wish.length,me:st.sid})}

/* ---------------- chat công khai (không có tin nhắn riêng, không có voice) ---------------- */
const BAD_SHORT=['dit','du','cac','lon','buoi','dmm','dcm','vcl','clgt','cc','dm','vl','dkm','cmm','cut','cho chet','me may','con di','do ngu','thang ngu','ngu vl'];
const BAD_LONG=['fuck','shit','bitch','porn','dumamay','dumemay','dumemay','ditme','ditcon','concac','lonton','vaicalon','vailon','dcmm','cailon','cailol','nigger','xxx','sex'];
const noDia=s=>s.normalize('NFD').replace(/[̀-ͯ]/g,'').replace(/đ/g,'d').replace(/Đ/g,'d').toLowerCase();
function badWord(text){
  const t=noDia(text).replace(/[0@]/g,m=>m==='0'?'o':'a').replace(/[1!|]/g,'i');
  const words=t.split(/[^a-z]+/).filter(Boolean);
  /* gộp các chữ cái rời "d i t" thành một từ */
  const merged=[];let run='';for(const w of words){if(w.length===1)run+=w;else{if(run){merged.push(run);run=''}merged.push(w)}}if(run)merged.push(run);
  if(BAD_SHORT.some(b=>b.indexOf(' ')<0?merged.includes(b):(' '+words.join(' ')+' ').includes(' '+b+' ')))return true;
  const flat=t.replace(/[^a-z]/g,'');return BAD_LONG.some(b=>flat.includes(b));
}
function chatErr(text){
  if(!text)return 'Tin nhắn trống.';
  if(text.length>160)return 'Tin nhắn tối đa 160 ký tự.';
  if(/https?:|www\.|\b[a-z0-9-]+\.(com|net|vn|org|io|me|gg|ly|xyz|info|co|app)\b/i.test(text)||/t\.me|bit\.ly|discord\.gg/i.test(text))return 'Không gửi đường dẫn trong chat.';
  if(/@|\b(gmail|yahoo|hotmail|outlook)\b/i.test(text))return 'Không chia sẻ email hoặc thông tin liên hệ.';
  const digits=text.replace(/[\s.\-_()]/g,'');
  if(/\d{8,}/.test(digits)||/(?:\d\D{0,3}){9,}/.test(text))return 'Không chia sẻ số điện thoại hoặc dãy số dài.';
  if(/\b(zalo|telegram|whatsapp|viber|sdt|sđt|inbox)\b/i.test(noDia(text)+' '+text))return 'Không chia sẻ thông tin liên hệ.';
  if(/(.)\1{5,}/.test(text))return 'Có ký tự lặp quá nhiều.';
  if(badWord(text))return 'Tin nhắn có từ không phù hợp.';
  return '';
}
const chatPub=x=>({id:x.id,pid:x.pid,n:x.n,text:x.text,ts:x.ts});
function chatSend(c,st,m,now){
  const p=st.p;const ack=(ok,msg,mm)=>c.send(JSON.stringify({t:'chat.ack',ok:ok?1:0,msg:msg||'',m:mm,rid:m.rid}));
  if(!p)return ack(0,'Hãy vào làng trước khi trò chuyện.');
  if(p.mutedUntil&&now<p.mutedUntil)return ack(0,'Bạn tạm thời bị hạn chế chat ('+Math.ceil((p.mutedUntil-now)/1000)+' giây) vì gửi tin không phù hợp.');
  const text=cleanText(m.text,400);
  const strike=msg=>{p.strikes=(p.strikes||[]).filter(t=>now-t<60000);p.strikes.push(now);if(p.strikes.length>=5){p.mutedUntil=now+120000;p.strikes=[];msg+=' Bạn bị tạm khóa chat 2 phút.'}stats.rejected++;ack(0,msg)};
  p.chatT=(p.chatT||[]).filter(t=>now-t<20000);
  if(p.lastChat&&now-p.lastChat<1200)return strike('Bạn gửi quá nhanh, hãy chờ một chút.');
  if(p.chatT.length>=6)return strike('Bạn gửi quá nhiều tin trong thời gian ngắn.');
  const er=chatErr(text);if(er)return strike(er);
  const nk=noDia(text).replace(/[^a-z0-9]/g,'');
  if(p.lastText===nk&&now-p.lastChat<30000)return strike('Tin nhắn này vừa được gửi.');
  p.lastChat=now;p.lastText=nk;p.chatT.push(now);
  const msg={id:++chatSeq,pid:p.id,sid:st.sid,n:p.n,text,ts:now};
  chatRing.push(msg);if(chatRing.length>600)chatRing.shift();
  outs.chat.write(JSON.stringify(msg)+'\n');
  ack(1,'',chatPub(msg));broadcast({t:'chat',m:chatPub(msg)},p);
}
function reportMsg(c,st,m,now){
  const p=st.p;if(!p)return;
  p.repT=(p.repT||[]).filter(t=>now-t<60000);if(p.repT.length>=5)return;p.repT.push(now);
  const msg=chatRing.find(x=>x.id===+m.mid);if(!msg||msg.pid===p.id)return;
  let set=reports.get(msg.id);if(!set){set=new Set();reports.set(msg.id,set)}
  if(set.has(st.sid))return;set.add(st.sid);
  outs.report.write(JSON.stringify({ts:now,mid:msg.id,from:msg.n,text:msg.text,by:p.n,reason:cleanText(m.reason,60),n:set.size})+'\n');
  log('bao cao tin',msg.id,'tu',msg.n,'so nguoi bao cao',set.size);
  if(set.size>=3&&!msg.hidden){msg.hidden=true;broadcast({t:'chat.del',id:msg.id});}
  c.send(JSON.stringify({t:'report.ok',mid:msg.id}));
}
function handle(c,st,raw){
  stats.msgs++;
  const now=Date.now();
  st.tokens=Math.min(40,st.tokens+(now-st.tl)/1000*25);st.tl=now;
  if(--st.tokens<0){stats.rejected++;if(st.tokens<-60)c.close();return}
  let m;try{m=JSON.parse(raw)}catch(e){return}
  if(!m||typeof m.t!=='string')return;
  switch(m.t){
    case'join':{
      if(st.p)return;
      const n=cleanText(m.n,16),er=textErr(n,2,16);
      if(er){c.send(JSON.stringify({t:'err',msg:'Biệt danh không hợp lệ: '+er}));return}
      if(players.size>=CFG.maxPlayers){c.send(JSON.stringify({t:'full'}));return}
      let sp=spawnFor(),y=0;
      if(m.pos&&typeof m.pos==='object'){const x=+m.pos.x,z=+m.pos.z;if(isFinite(x)&&isFinite(z)&&x>=CFG.world.x0&&x<=CFG.world.x1&&z>=CFG.world.z0&&z<=CFG.world.z1){sp={x,z};y=Math.max(0,Math.min(30,+m.pos.y||0))}}
      const p={id:'p'+(nextId++),ix:nextId,c,n,x:sp.x,y,z:sp.z,f:0,m:0,g:1,o:cleanOutfit(m.o),e:null,seen:now,lastT:now,dirty:2,ek:0,rl:{sig:[],wish:[]}};
      players.set(p.id,p);st.p=p;stats.joined++;stats.peak=Math.max(stats.peak,players.size);
      const near=[...players.values()].filter(q=>q!==p).map(q=>[q.id,pub(q)]);
      c.send(JSON.stringify({t:'w',id:p.id,now,spawn:sp,players:near}));
      broadcast({t:'u',id:p.id,s:pub(p)},p);countMsg();log('join',p.id,n,'total',players.size);
      {const ring=chatRing.filter(x=>!x.hidden);c.send(JSON.stringify({t:'chat.hist',mode:'init',list:ring.slice(-40).map(chatPub),more:ring.length>40}))}
      return}
    case'st':{
      const p=st.p;if(!p)return;
      const dt=Math.max(.02,(now-p.lastT)/1000);p.lastT=now;p.seen=now;
      let x=+m.x,z=+m.z,y=+m.y;
      if(!isFinite(x)||!isFinite(z)||!isFinite(y))return;
      x=Math.max(CFG.world.x0,Math.min(CFG.world.x1,x));z=Math.max(CFG.world.z0,Math.min(CFG.world.z1,z));y=Math.max(-2,Math.min(30,y));
      /* chống dịch chuyển tức thời: tối đa maxSpeed*dt (+ dung sai); vượt quá thì kéo về vị trí hợp lệ */
      const lim=CFG.maxSpeed*Math.min(dt,2)+1.5,d=Math.hypot(x-p.x,z-p.z);
      if(d>lim){stats.rejected++;p.c.send(JSON.stringify({t:'corr',x:p.x,y:p.y,z:p.z}));return}
      p.x=x;p.z=z;p.y=y;
      p.f=isFinite(+m.f)?Math.max(-10,Math.min(10,+m.f)):p.f;p.m=m.m===2?2:m.m===1?1:0;p.g=m.g===0?0:1;p.cr=m.c===1?1:0;
      if(m.o){const o=cleanOutfit(m.o);if(o)p.o=o}
      if(Array.isArray(m.e)&&typeof m.e[0]==='string'&&/^[A-Z_]{3,24}$/.test(m.e[0])&&m.e[1]!==p.ek){p.e=[m.e[0],m.e[1]|0];p.ek=m.e[1];p.eAt=now}
      p.dirty=2;return}
    case'ping':{c.send('{"t":"pong","ts":'+(+m.ts||0)+'}');return}
    case'content.get':{c.send(contentMsg(st));return}
    case'content.page':{   /* trang cũ hơn: {kind,before:chỉ số} -> tối đa 100 bản ghi */
      const kind=m.kind==='wish'?'wish':'sig',L=content[kind],before=Math.max(0,Math.min(L.length,+m.before|0)),from=Math.max(0,before-100);
      c.send(JSON.stringify({t:'page',kind,items:L.slice(from,before).map(pubItem),more:from>0,next:from,rid:m.rid}));return}
    case'chat':return chatSend(c,st,m,now);
    case'chat.get':{
      const ring=chatRing.filter(x=>!x.hidden);let list;
      if(m.before){list=ring.filter(x=>x.id<+m.before).slice(-50);c.send(JSON.stringify({t:'chat.hist',mode:'older',list:list.map(chatPub),more:ring.length>0&&list.length>0&&ring[0].id<list[0].id}))}
      else if(m.after){list=ring.filter(x=>x.id>+m.after).slice(-100);c.send(JSON.stringify({t:'chat.hist',mode:'sync',list:list.map(chatPub),more:false}))}
      else{list=ring.slice(-40);c.send(JSON.stringify({t:'chat.hist',mode:'init',list:list.map(chatPub),more:ring.length>list.length}))}
      return}
    case'report':return reportMsg(c,st,m,now);
    case'sig.add':case'wish.add':{
      const p=st.p;if(!p)return;
      const kind=m.t==='sig.add'?'sig':'wish';
      const name=cleanText(m.name,24),text=kind==='wish'?cleanText(m.text,280):'';
      let er=textErr(name,2,24);if(!er&&kind==='wish')er=textErr(text,10,280);
      if(er){c.send(JSON.stringify({t:kind,ok:0,msg:er,rid:m.rid}));return}
      const win=kind==='sig'?[3,600000]:[5,600000],a=p.rl[kind].filter(t=>now-t<win[1]);p.rl[kind]=a;
      if(a.length>=win[0]){c.send(JSON.stringify({t:kind,ok:0,msg:'Bạn gửi hơi nhanh, vui lòng thử lại sau.',rid:m.rid}));return}
      const list=content[kind];
      const key=st.sid+'|'+name.toLowerCase()+'|'+(kind==='wish'?text:'');
      if(keys[kind].has(key)){c.send(JSON.stringify({t:kind,ok:0,msg:'Nội dung này bạn đã gửi rồi.',rid:m.rid}));return}
      a.push(now);
      const it={id:now.toString(36)+Math.random().toString(36).slice(2,7),name,ts:now,sid:st.sid};if(kind==='wish')it.text=text;
      it.i=list.length;keys[kind].add(key);list.push(it);appendRec(kind,it);   /* mỗi bản ghi ghi nối vào tệp, không giới hạn */
      const outIt=Object.assign({},it);delete outIt.sid;outIt.uid=st.sid;
      c.send(JSON.stringify({t:kind,ok:1,item:outIt,rid:m.rid}));
      broadcast({t:kind,ok:1,item:outIt,push:1},p);return}
  }
}

/* ---------------- tick: quản lý vùng quan tâm ----------------
   Mỗi người nhận MỘT gói gộp mỗi tick (10 Hz), gồm:
   - người trong 40 đơn vị: mỗi tick (10 Hz) nếu có thay đổi
   - người 40-150 đơn vị: 5 Hz (xen kẽ tick chẵn/lẻ)
   - người xa hơn: chỉ ở nhịp 1 Hz, kèm trang phục/biệt danh đầy đủ
   Mỗi trạng thái được JSON hoá đúng MỘT lần mỗi tick rồi ghép chuỗi cho từng người nhận (không stringify lặp lại).
   Dạng gọn cho nhịp gần: [id,x,y,z,f,m,g,(emote)]. */
let tick=0,bytesOut=0;
const r2=v=>Math.round(v*100)/100;
setInterval(()=>{
  tick++;const now=Date.now();
  for(const p of[...players.values()])if(now-p.seen>CFG.timeoutMs){p.c.close();leave(p,'timeout')}
  const live=[...players.values()],far=tick%CFG.farEvery===0;
  for(const p of live){
    if(far)p.fullJ='["'+p.id+'",'+JSON.stringify(pub(p))+']';
    else if(p.dirty>0){p.nearJ='["'+p.id+'",'+r2(p.x)+','+r2(p.y)+','+r2(p.z)+','+r2(p.f)+','+p.m+','+p.g+','+(p.cr|0)+((p.e&&now-(p.eAt||0)<4000)?','+JSON.stringify(p.e):'')+']'}
  }
  for(const q of live){
    const u=[];
    for(const p of live){
      if(p===q)continue;
      if(far){u.push(p.fullJ);continue}
      if(!(p.dirty>0))continue;
      const d=Math.hypot(p.x-q.x,p.z-q.z);
      if(d<NEAR_TIER||(d<CFG.nearR&&((tick+q.ix)&1)===0))u.push(p.nearJ);
    }
    if(u.length){const pk='{"t":"b","u":['+u.join(',')+']}';bytesOut+=pk.length;q.c.send(pk)}
  }
  for(const p of live)if(p.dirty>0)p.dirty--;
},1000/CFG.tickHz);
/* ---------------- HTTP ---------------- */
const MIME={'.html':'text/html; charset=utf-8','.js':'text/javascript','.css':'text/css','.png':'image/png','.jpg':'image/jpeg','.json':'application/json','.txt':'text/plain; charset=utf-8','.mp4':'video/mp4','.mp3':'audio/mpeg','.svg':'image/svg+xml'};
const srv=http.createServer((req,res)=>{
  const u=new URL(req.url,'http://x');
  if(u.pathname==='/health'){res.writeHead(200,{'content-type':'application/json'});return res.end(JSON.stringify({ok:true,players:players.size,uptime:Math.round((Date.now()-stats.start)/1000)}))}
  if(u.pathname==='/stats'){const mu=process.memoryUsage();res.writeHead(200,{'content-type':'application/json'});return res.end(JSON.stringify(Object.assign({},stats,{players:players.size,rssMB:Math.round(mu.rss/1048576),heapMB:Math.round(mu.heapUsed/1048576),cpuUserMs:Math.round(process.cpuUsage().user/1000),sig:content.sig.length,wish:content.wish.length,chat:chatRing.length,cpuSysMs:Math.round(process.cpuUsage().system/1000),bytesOut})))}
  if(u.pathname==='/dy-config.json'){res.writeHead(200,{'content-type':'application/json','cache-control':'no-store'});return res.end(JSON.stringify({ws:'auto'}))}
  let f=u.pathname==='/'?'/index.html':decodeURIComponent(u.pathname);
  const fp=path.normalize(path.join(CFG.staticDir,f));
  if(!fp.startsWith(path.normalize(CFG.staticDir))){res.writeHead(403);return res.end()}
  fs.stat(fp,(e,s)=>{if(e||!s.isFile()){res.writeHead(404);return res.end('Not found')}
    res.writeHead(200,{'content-type':MIME[path.extname(fp).toLowerCase()]||'application/octet-stream','cache-control':'no-cache'});fs.createReadStream(fp).pipe(res)});
});
srv.on('upgrade',(req,sock)=>{
  const u=new URL(req.url,'http://x');
  const key=req.headers['sec-websocket-key'];
  const org=req.headers.origin;
  if(u.pathname!=='/ws'||!key||(CFG.allowedOrigins.length&&org&&!CFG.allowedOrigins.includes(org))){sock.end('HTTP/1.1 400 Bad Request\r\n\r\n');return}
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+crypto.createHash('sha1').update(key+GUID).digest('base64')+'\r\n\r\n');
  const c=new Conn(sock),st={p:null,tokens:40,tl:Date.now(),sid:crypto.randomBytes(6).toString('hex')};
  c.onmsg=m=>handle(c,st,m);
  c.onclose=()=>{if(st.p)leave(st.p,'close')};
  c.send(JSON.stringify({t:'hello',now:Date.now(),cfg:{max:CFG.maxPlayers}}));
  /* gửi danh sách nội dung ngay để bảng lưu bút/cây hẹn ước hiện được trước khi vào làng */
  c.send(contentMsg(st));
  c.send(JSON.stringify({t:'c',n:players.size}));
});
srv.listen(CFG.port,()=>log('Chiếu Sắc Chiếu server nghe cổng',CFG.port,'| tối đa',CFG.maxPlayers,'người'));
process.on('SIGTERM',()=>{for(const k in outs)try{outs[k].end()}catch(e){}setTimeout(()=>process.exit(0),200)});
