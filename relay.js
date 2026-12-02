#!/usr/bin/env node
/**
 * IPServer Remote — in-memory MJPEG relay.
 * Device  : GET /device/ws?id=XXXXXXXX   (WebSocket, binary JPEG frames)
 * Viewer  : GET /watch/XXXXXXXX          (HTML)
 *           GET /watch/XXXXXXXX/ws       (WebSocket)
 * Health  : GET /health
 * Browse  : POST /watch/XXXXXXXX/token     (view password -> 1h cookie)
 *           GET  /watch/XXXXXXXX/file?path=..&max=..  (streamed from the device, RAM cache)
 *
 * Frames and file bytes live in RAM only. Nothing is logged or written to disk, and nothing
 * is ever sent back to the phone.
 */
'use strict';

const http = require('http');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');
const { URL } = require('url');

const PORT = parseInt(process.env.PORT || '8080', 10);
const MAX_DEVICES = parseInt(process.env.MAX_DEVICES || '500', 10);
const MAX_VIEWERS = parseInt(process.env.MAX_VIEWERS || '8', 10);
const MAX_FRAME = parseInt(process.env.MAX_FRAME_BYTES || String(1024 * 1024), 10);
const DEVICE_IDLE_MS = parseInt(process.env.DEVICE_IDLE_MS || '90000', 10);
const VIEW_PASSWORD = process.env.VIEW_PASSWORD || '25262728';
const ID_RE = /^[0-9A-Za-z]{8}$/;

/* ---- file browse over HTTP (thumbnails + preview). RAM only, never written to disk. ---- */
const THUMB_BYTES = parseInt(process.env.THUMB_BYTES || '196608', 10);          // head per image tile
const VIDHEAD_BYTES = parseInt(process.env.VIDHEAD_BYTES || '2490368', 10);     // head per clip tile
const FILE_CACHE_MB = parseInt(process.env.FILE_CACHE_MB || '24', 10);          // RAM cap
const FILE_CACHE_SEC = parseInt(process.env.FILE_CACHE_SEC || '150', 10);       // reuse window
const FILE_MAX_BYTES = parseInt(process.env.FILE_MAX_BYTES || String(24 * 1024 * 1024), 10);
const FILE_WAIT_MS = parseInt(process.env.FILE_WAIT_MS || '25000', 10);         // device reply timeout
const FILE_REQ_MIN = parseInt(process.env.FILE_REQ_PER_MIN || '240', 10);       // per-ip file route limit
const TOKEN_TTL_MS = 60 * 60 * 1000;

/** @typedef {{ ws: import('ws').WebSocket, pinHash: string|null, name: string, viewers: Set<import('ws').WebSocket>, lastFrame: Buffer|null, lastSeen: number, authed: Set<import('ws').WebSocket> }} Device */

/** @type {Map<string, Device>} */
const devices = new Map();

/** @type {Set<import('ws').WebSocket>} */
const monitors = new Set();

/** ip -> { t, n } */
const hits = new Map();

function log(...a) {
  const ts = new Date().toISOString();
  console.log(ts, ...a);
}

function clientIp(req) {
  const xf = req.headers['x-forwarded-for'];
  if (typeof xf === 'string' && xf.length) return xf.split(',')[0].trim();
  return (req.socket && req.socket.remoteAddress) || '0.0.0.0';
}

function rateLimit(ip, maxPerMin) {
  const now = Date.now();
  let h = hits.get(ip);
  if (!h || now - h.t > 60000) {
    h = { t: now, n: 0 };
    hits.set(ip, h);
  }
  h.n++;
  return h.n <= maxPerMin;
}

function sha256(s) {
  return crypto.createHash('sha256').update(String(s), 'utf8').digest('hex');
}

function sendJson(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) {
    try { ws.send(JSON.stringify(obj)); } catch (_) {}
  }
}

function htmlPage(id) {
  const safe = String(id).replace(/[^0-9A-Za-z]/g, '');
  return `<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"/>
<meta name="theme-color" content="#0a0a0a"/>
<title>IPServer Remote</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
html,body{background:#0a0a0a;color:#eee;font-family:system-ui,-apple-system,Segoe UI,sans-serif;min-height:100%}
body{padding:16px}
header{display:flex;align-items:center;justify-content:space-between;margin-bottom:12px}
h1{font-size:20px}
.sub{color:#9e9e9e;font-size:13px}
.dot{width:10px;height:10px;border-radius:50%;background:#ff1744;display:inline-block;margin-inline-end:8px}
.dot.on{background:#00c853;box-shadow:0 0 8px #00c853;animation:pulse 1.4s infinite}
@keyframes pulse{0%{opacity:1}50%{opacity:.45}100%{opacity:1}}
.stage{background:#1a1a2e;border-radius:16px;overflow:hidden;position:relative}
img#v{display:block;width:100%;max-height:70vh;object-fit:contain;background:#000;min-height:180px}
.bar{display:flex;gap:8px;align-items:center;padding:10px 12px;font-size:13px;color:#9e9e9e}
.bar b{color:#eee}
.sp{flex:1}
button{background:#1e88e5;color:#fff;border:0;border-radius:22px;padding:8px 14px;font-size:13px;cursor:pointer}
button.ghost{background:#263238}
.note{margin-top:12px;color:#ffd54f;font-size:12px}
.btns{display:flex;gap:10px;margin-bottom:14px}
.btns button{flex:1;border:0;border-radius:28px;padding:14px 12px;font-size:16px;font-weight:700;cursor:pointer;color:#fff}
#btn_on{background:#00c853}
#btn_off{background:#ff1744}
.btns button:disabled{opacity:.35;cursor:default}
.qbox{margin:0 0 16px;padding:12px;background:#10232a;border:2px solid #00bcd4;border-radius:16px}
.qbox .qlabel{text-align:center;color:#80deea;font-weight:800;font-size:15px;margin-bottom:10px}
.qs{display:flex;gap:8px}
.qs button{flex:1;border:0;border-radius:14px;padding:12px 6px;font-size:14px;font-weight:800;background:#263238;color:#eee;cursor:pointer;line-height:1.25}
.qs button small{display:block;font-weight:600;font-size:11px;opacity:.85;margin-top:2px}
.qs button.on{background:#00bcd4;color:#00363a}
.acts{display:flex;gap:8px;margin:0 0 14px;flex-wrap:wrap}
.acts button{flex:1;min-width:30%;border:0;border-radius:16px;padding:12px 8px;font-size:14px;font-weight:800;background:#1e88e5;color:#fff;cursor:pointer}
#btn_shot{background:#00838f}
#btn_rec{background:#d84315}
#btn_screen{background:#5d4037}
#btn_files{background:#6a1b9a}
.acts button#btn_browse{background:#3949ab}
.bwrap{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}
.bcard{background:#0d0d20;border:1px solid #23233a;border-radius:12px;overflow:hidden;cursor:pointer}
.bthumb{position:relative;width:100%;padding-top:100%;background:#141428;overflow:hidden}
.bthumb img,.bthumb video{position:absolute;inset:0;width:100%;height:100%;object-fit:cover;display:block;background:#000}
.bthumb .ph{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;font-size:20px;color:#6b6b8a;background:#141428}
.bthumb .ph small{display:block;font-size:9px;margin-top:4px}
.bbadge{position:absolute;inset-inline-start:5px;bottom:5px;background:rgba(0,0,0,.62);border-radius:8px;padding:2px 5px;font-size:9px;color:#fff}
.bcap{font-size:10px;color:#c5c5e0;padding:5px 6px 6px;line-height:1.35;word-break:break-all}
.bcap s{display:block;color:#7c7c9a;text-decoration:none;font-size:9px}
.bbar{display:flex;align-items:center;gap:8px;font-size:12px;color:#9e9e9e;background:#0d0d20;border:1px solid #23233a;border-radius:12px;padding:7px 9px;margin-bottom:9px}
.bbar .sp{flex:1}
.bbar button{background:#263238;color:#eee;border:0;border-radius:10px;padding:5px 9px;font-size:11px;font-weight:700;cursor:pointer}
.blrow{display:flex;align-items:center;gap:8px;padding:9px 6px;border-bottom:1px solid #2a2a4a;font-size:12px;cursor:pointer}
.blrow .nm{flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.blrow .sz{color:#9e9e9e;font-size:11px}
.bview{display:none;position:fixed;inset:0;background:rgba(0,0,0,.94);z-index:30;padding:10px;overflow:auto}
.bview .vh{display:flex;align-items:center;gap:7px;font-size:12px;margin-bottom:8px}
.bview .vh b{flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.bview .vh a,.bview .vh button{background:#263238;color:#eee;border:0;border-radius:10px;padding:6px 10px;font-size:11px;font-weight:700;cursor:pointer;text-decoration:none}
.bview .vh a{background:#00838f}
.bview .vm{border-radius:12px;overflow:hidden;background:#000;text-align:center}
.bview .vm img,.bview .vm video{max-width:100%;max-height:76vh;display:block;margin:0 auto;background:#000}
.bview .vn{display:flex;align-items:center;justify-content:space-between;margin-top:8px;font-size:11px;color:#9e9e9e}
.bview .vn button{background:#1e88e5;color:#fff;border:0;border-radius:99px;padding:7px 14px;font-size:12px;font-weight:700;cursor:pointer}
.fmodal{display:none;position:fixed;inset:0;background:rgba(0,0,0,.72);z-index:20;padding:16px;overflow:auto}
.fbox{max-width:560px;margin:8px auto;background:#12122a;border-radius:16px;padding:14px;border:1px solid #2a2a4a}
.fbar{display:flex;align-items:center;gap:8px;margin-bottom:10px}
.fbar b{flex:1}
.fbar button{background:#ff1744;color:#fff;border:0;border-radius:16px;padding:8px 12px;font-weight:700}
.fbar #fadd{background:#00c853}
.fpath{color:#80deea;font-size:12px;margin-bottom:10px;word-break:break-all}
.frow{display:flex;align-items:center;gap:8px;padding:10px 8px;border-bottom:1px solid #2a2a4a;cursor:pointer}
.frow .nm{flex:1}
.frow .sz{color:#9e9e9e;font-size:12px}
.frow button{background:#00838f;color:#fff;border:0;border-radius:12px;padding:6px 10px;font-size:12px;width:auto}
.frow button.del{background:#ff1744}
.pin{margin:24px auto;max-width:280px;background:#1a1a2e;padding:20px;border-radius:16px;text-align:center}
.pin input{width:100%;margin:12px 0;padding:10px;font-size:22px;text-align:center;border-radius:10px;border:1px solid #2a2a4a;background:#12122a;color:#eee;letter-spacing:4px}
.pin button{width:100%;border:0;border-radius:28px;padding:14px;font-size:16px;font-weight:700;background:#00c853;color:#fff;cursor:pointer}
.pin .sub{margin-bottom:8px}
.pin .err{color:#ff5252;font-size:13px;min-height:18px;margin-bottom:8px}
.wait{padding:40px 16px;text-align:center;color:#9e9e9e}
</style>
</head>
<body>
<div id="gate" class="pin">
  <div class="sub">أدخل كلمة السر للمتابعة</div>
  <div class="err" id="gerr"></div>
  <input id="gpw" type="password" inputmode="numeric" maxlength="16" autocomplete="off" autofocus/>
  <button type="button" id="gbtn">دخول</button>
</div>
<div id="main" style="display:none">
<header>
  <div>
    <h1>IPServer Remote</h1>
    <div class="sub">سرفريو اي بي · ${safe}</div>
  </div>
  <div><span id="dot" class="dot"></span><span id="st">الكاميرا مطفأة</span></div>
</header>
<div class="btns">
  <button id="btn_on" type="button">تشغيل الكاميرا</button>
  <button id="btn_off" type="button" disabled>إيقاف الكاميرا</button>
</div>
<div class="qbox">
  <div class="qlabel">الجودة</div>
  <div class="qs">
    <button type="button" data-q="low">منخفضة<small>360p</small></button>
    <button type="button" data-q="medium" class="on">متوسطة<small>720p</small></button>
    <button type="button" data-q="high">عالية<small>1080p</small></button>
  </div>
</div>
<div class="acts">
  <button id="btn_flip" type="button">تبديل الكاميرا</button>
  <button id="btn_shot" type="button">التقاط صورة</button>
  <button id="btn_rec" type="button">تسجيل فيديو</button>
  <button id="btn_screen" type="button">لقطة الشاشة</button>
  <button id="btn_files" type="button">ملفات الهاتف</button>
  <button id="btn_browse" type="button">استعراض ملفات الهاتف</button>
</div>
<div class="stage" id="stage">
  <div class="wait" id="wait">اضغط تشغيل الكاميرا</div>
  <img id="v" alt="stream" style="display:none"/>
  <div class="bar">
    <span>FPS <b id="fps">0</b></span>
    <span class="sp"></span>
    <button id="fs">ملء الشاشة</button>
  </div>
</div>
<div class="fmodal" id="fmodal">
  <div class="fbox">
    <div class="fbar"><b>ملفات الهاتف</b><button type="button" id="fadd">إضافة</button><button type="button" id="fclose">إغلاق</button></div>
    <input id="finput" type="file" multiple="multiple" style="display:none"/>
    <div class="fpath" id="fpath"></div>
    <div id="flist"></div>
  </div>
</div>
<div class="fmodal" id="bmodal">
  <div class="fbox">
    <div class="fbar"><b>استعراض ملفات الهاتف</b><button type="button" id="bup">أعلى</button><button type="button" id="bclose">إغلاق</button></div>
    <div class="fpath" id="bpath"></div>
    <div class="bbar"><span id="bstat">…</span><span class="sp"></span><button type="button" id="btog">قائمة</button><button type="button" id="bstop">إيقاف المعاينات</button></div>
    <div id="blist"></div>
  </div>
</div>
<div class="bview" id="bview">
  <div class="vh"><b id="bvname"></b><a id="bvdl" rel="noopener">تنزيل</a><button type="button" id="bvclose">إغلاق ✕</button></div>
  <div class="vm" id="bvbody"></div>
  <div class="vn"><button type="button" id="bvprev">→ السابق</button><span id="bvpos"></span><button type="button" id="bvnext">التالي ←</button></div>
</div>
</div>
<script>
(function(){
  var ID=${JSON.stringify(safe)};
  var THUMB=${THUMB_BYTES},VTHUMB=${VIDHEAD_BYTES};
  var PASS=${JSON.stringify(VIEW_PASSWORD)};
  var img, fpsEl, dot, st, wait, btnOn, btnOff;
  var frames=0, last=Date.now(), ws, live=false, unlocked=false, pw='', qlevel='medium';
  var fileParts=[], fileName='file.bin';
  var recOn=false, rec=null, recChunks=[], recCanvas=null, recCtx=null, recStream=null;
  function setButtons(){ if(!btnOn) return; btnOn.disabled=live; btnOff.disabled=!live; }
  function setOn(on, msg){
    if(!dot) return;
    dot.className=on?'dot on':'dot';
    st.textContent=msg || (on?'مباشر':'الكاميرا مطفأة');
  }
  function wsUrl(){
    var proto=location.protocol==='https:'?'wss:':'ws:';
    return proto+'//'+location.host+'/watch/'+ID+'/ws';
  }
  function showFrame(buf){
    wait.style.display='none';
    img.style.display='block';
    var blob=new Blob([buf],{type:'image/jpeg'});
    var url=URL.createObjectURL(blob);
    var prev=img.src;
    img.src=url;
    if(prev && prev.indexOf('blob:')===0) URL.revokeObjectURL(prev);
    frames++;
    setOn(true);
    paintRec();
  }
  function connect(wantWatch){
    try{ if(ws) ws.close(); }catch(e){}
    ws=new WebSocket(wsUrl());
    ws.binaryType='arraybuffer';
    ws.onopen=function(){
      setOn(false, live?'متصل بالسرفر…':'الكاميرا مطفأة');
      ws.send(JSON.stringify({type:'auth',password:pw}));
      ws.send(JSON.stringify({type:'quality',q:qlevel}));
      if(wantWatch || live) ws.send(JSON.stringify({type:'watch'}));
    };
    ws.onmessage=function(e){
      if(typeof e.data==='string'){
        try{
          var j=JSON.parse(e.data);
          if(j.type==='need_password'){
            setOn(false,'أدخل كلمة السر');
          } else if(j.type==='auth_ok'){
            setOn(false,'بانتظار الصورة…');
          } else if(j.type==='auth_fail'){
            setOn(false,'كلمة السر غير صحيحة');
            stopCam();
            document.getElementById('gate').style.display='block';
            document.getElementById('main').style.display='none';
            document.getElementById('gerr').textContent='كلمة السر غير صحيحة';
          } else if(j.type==='waiting'){
            wait.style.display='block'; img.style.display='none';
            setOn(false,'بانتظار الجهاز…');
          } else if(j.type==='error'){
            setOn(false, j.message||'خطأ');
          } else if(j.type==='files'){
            if(typeof showFiles==='function') showFiles(j);
          } else if(j.type==='filebegin'){
            fileName=j.name||'file.bin'; fileParts=[];
          } else if(j.type==='filechunk' && j.data){
            fileParts.push(j.data);
          } else if(j.type==='fileend'){
            if(typeof saveB64==='function') saveB64(fileParts, fileName); fileParts=[];
          } else if(j.type==='fileput_ok'){
            if(typeof onPutOk==='function') onPutOk();
          } else if(j.type==='screenshot_err'){
            alert(j.err||'تعذر لقطة الشاشة');
          }
        }catch(_){}
        return;
      }
      showFrame(e.data);
    };
    ws.onclose=function(){
      setOn(false, live?'إعادة الاتصال…':'الكاميرا مطفأة');
      ws=null;
      if(unlocked) setTimeout(function(){ if(unlocked && !ws) connect(live); }, 1500);
    };
    ws.onerror=function(){ try{ws.close();}catch(_){} };
  }
  function startCam(){
    if(live) return;
    live=true;
    setButtons();
    wait.textContent='جاري التشغيل…';
    wait.style.display='block';
    img.style.display='none';
    setOn(false,'جاري التشغيل…');
    if(ws && ws.readyState===1){
      try{ ws.send(JSON.stringify({type:'watch'})); }catch(e){}
    } else connect(true);
  }
  function paintRec(){
    if(!recOn || !recCtx || !img) return;
    try{
      var w=img.naturalWidth||0, h=img.naturalHeight||0;
      if(w<2 || h<2) return;
      if(recCanvas.width!==w || recCanvas.height!==h){ recCanvas.width=w; recCanvas.height=h; }
      recCtx.drawImage(img,0,0,w,h);
    }catch(e){}
  }
  function recMime(){
    var types=['video/webm;codecs=vp9','video/webm;codecs=vp8','video/webm'];
    for(var i=0;i<types.length;i++){
      try{ if(window.MediaRecorder && MediaRecorder.isTypeSupported(types[i])) return types[i]; }catch(e){}
    }
    return 'video/webm';
  }
  function recBitrate(){
    if(qlevel==='high') return 4000000;
    if(qlevel==='low') return 800000;
    return 2000000;
  }
  function markRecBtn(){
    var b=document.getElementById('btn_rec');
    if(!b) return;
    b.textContent=recOn?'إيقاف التسجيل':'تسجيل فيديو';
    b.style.background=recOn?'#c62828':'#d84315';
  }
  function startRec(){
    if(recOn) return;
    if(!live){ alert('شغّل الكاميرا أولاً'); return; }
    if(typeof MediaRecorder==='undefined'){ alert('المتصفح لا يدعم تسجيل الفيديو'); return; }
    recCanvas=document.createElement('canvas');
    recCtx=recCanvas.getContext('2d');
    var w=(img && img.naturalWidth)||0, h=(img && img.naturalHeight)||0;
    if(w<2) w=qlevel==='high'?1920:qlevel==='low'?640:1280;
    if(h<2) h=qlevel==='high'?1080:qlevel==='low'?360:720;
    recCanvas.width=w; recCanvas.height=h;
    try{ if(img) recCtx.drawImage(img,0,0,w,h); }catch(e){}
    recStream=recCanvas.captureStream(12);
    recChunks=[];
    var mime=recMime();
    try{ rec=new MediaRecorder(recStream,{mimeType:mime,videoBitsPerSecond:recBitrate()}); }
    catch(e){
      try{ rec=new MediaRecorder(recStream); }
      catch(e2){ alert('تعذر بدء التسجيل'); return; }
    }
    rec.ondataavailable=function(ev){ if(ev.data && ev.data.size) recChunks.push(ev.data); };
    rec.onstop=function(){
      try{
        if(recChunks.length){
          var blob=new Blob(recChunks,{type:(rec && rec.mimeType)||'video/webm'});
          var a=document.createElement('a');
          a.href=URL.createObjectURL(blob);
          a.download='video-'+Date.now()+'.webm';
          document.body.appendChild(a); a.click(); a.remove();
        }
      }catch(e){}
      recChunks=[]; rec=null; recStream=null; recOn=false; markRecBtn();
    };
    try{ rec.start(1000); }catch(e){ alert('تعذر بدء التسجيل'); return; }
    recOn=true;
    markRecBtn();
  }
  function stopRec(){
    if(!recOn && !rec) return;
    recOn=false;
    try{ if(rec && rec.state!=='inactive') rec.stop(); else markRecBtn(); }catch(e){ markRecBtn(); }
  }
  function stopCam(){
    stopRec();
    live=false;
    setButtons();
    try{ if(ws && ws.readyState===1) ws.send(JSON.stringify({type:'stop'})); }catch(e){}
    if(wait) wait.textContent='اضغط تشغيل الكاميرا';
    if(wait) wait.style.display='block';
    if(img){ img.style.display='none';
      var prev=img.src;
      try{ img.removeAttribute('src'); }catch(e){}
      if(prev && prev.indexOf('blob:')===0){ try{ URL.revokeObjectURL(prev); }catch(e){} }
    }
    setOn(false);
  }
  function unlock(){
    pw=(document.getElementById('gpw').value||'').trim();
    if(pw!==PASS){
      document.getElementById('gerr').textContent='كلمة السر غير صحيحة';
      return;
    }
    unlocked=true;
    document.getElementById('gate').style.display='none';
    document.getElementById('main').style.display='block';
    img=document.getElementById('v');
    try{ img.onload=function(){ paintRec(); }; }catch(e){}
    fpsEl=document.getElementById('fps');
    dot=document.getElementById('dot');
    st=document.getElementById('st');
    wait=document.getElementById('wait');
    btnOn=document.getElementById('btn_on');
    btnOff=document.getElementById('btn_off');
    btnOn.onclick=startCam;
    btnOff.onclick=stopCam;
    var qb=document.querySelectorAll('[data-q]');
    function markQ(lv){
      qlevel=lv;
      for(var i=0;i<qb.length;i++) qb[i].className=qb[i].getAttribute('data-q')===lv?'on':'';
      if(ws && ws.readyState===1) try{ ws.send(JSON.stringify({type:'quality',q:lv})); }catch(e){}
    }
    for(var i=0;i<qb.length;i++) (function(btn){
      btn.onclick=function(){ markQ(btn.getAttribute('data-q')); };
    })(qb[i]);
    document.getElementById('btn_flip').onclick=function(){
      if(ws && ws.readyState===1) try{ ws.send(JSON.stringify({type:'facing',f:'toggle'})); }catch(e){}
    };
    document.getElementById('btn_shot').onclick=function(){
      try{
        if(img && img.src){
          var a=document.createElement('a');
          a.href=img.src; a.download='shot-'+Date.now()+'.jpg';
          document.body.appendChild(a); a.click(); a.remove();
        }
      }catch(e){}
    };
    document.getElementById('btn_rec').onclick=function(){
      if(recOn) stopRec(); else startRec();
    };
    document.getElementById('btn_screen').onclick=function(){
      if(ws && ws.readyState===1){
        try{ ws.send(JSON.stringify({type:'screenshot'})); }catch(e){}
      } else {
        alert('الجهاز غير متصل');
      }
    };
    var fmodal=document.getElementById('fmodal');
    var flist=document.getElementById('flist');
    var fpathEl=document.getElementById('fpath');
    var curPath='';
    var putQueue=[];
    var putting=false;
    window.showFiles=function(j){
      if(browseWait){browseWait=false;renderGrid(j);return;}
      try{ if(window._ft) clearTimeout(window._ft); }catch(e){}
      fmodal.style.display='block';
      if(putting || putQueue.length){
        if(j && j.ok===false){
          putting=false; putQueue=[];
          flist.textContent=(j && j.err) || 'تعذر العرض';
        }
        return;
      }
      if(!j || j.ok===false){ flist.textContent=(j && j.err) || 'تعذر العرض'; return; }
      curPath=j.path||'';
      fpathEl.textContent=curPath;
      flist.innerHTML='';
      if(j.parent){
        var up=document.createElement('div');
        up.className='frow';
        up.innerHTML='<span class="nm">.. المجلد السابق</span>';
        up.onclick=function(){ if(ws&&ws.readyState===1) ws.send(JSON.stringify({type:'files',path:j.parent})); };
        flist.appendChild(up);
      }
      var items=j.items||[];
      for(var i=0;i<items.length;i++) (function(it){
        var row=document.createElement('div');
        row.className='frow';
        var sz=it.dir?'مجلد':(it.size>1048576?Math.round(it.size/1048576)+' ميجا':Math.round((it.size||0)/1024)+' كيلو');
        row.innerHTML='<span class="nm"></span><span class="sz"></span>';
        row.querySelector('.nm').textContent=(it.dir?'📁 ':'📄 ')+it.name;
        row.querySelector('.sz').textContent=sz;
        if(it.dir) row.onclick=function(){ if(ws&&ws.readyState===1) ws.send(JSON.stringify({type:'files',path:it.path})); };
        else {
          var b=document.createElement('button');
          b.type='button'; b.textContent='تنزيل';
          b.onclick=function(e){ e.stopPropagation(); if(ws&&ws.readyState===1) ws.send(JSON.stringify({type:'fileget',path:it.path})); };
          row.appendChild(b);
        }
        var d=document.createElement('button');
        d.type='button'; d.className='del'; d.textContent='حذف';
        d.onclick=function(e){
          e.stopPropagation();
          var msg=it.dir?'حذف المجلد وكل محتواه؟':'حذف الملف؟';
          if(!confirm(msg+'\\n'+it.name)) return;
          flist.textContent='جاري الحذف…';
          if(ws&&ws.readyState===1) ws.send(JSON.stringify({type:'filedel',path:it.path}));
        };
        row.appendChild(d);
        flist.appendChild(row);
      })(items[i]);
      if(!items.length){
        var empty=document.createElement('div');
        empty.className='sz'; empty.textContent='المجلد فارغ';
        flist.appendChild(empty);
      }
    };
    function u8b64(u8){
      var s='', i=0;
      for(;i<u8.length;i++) s+=String.fromCharCode(u8[i]);
      return btoa(s);
    }
    function runPut(){
      if(putting) return;
      if(!putQueue.length){ putting=false; if(curPath) askFiles(curPath); return; }
      if(!ws||ws.readyState!==1){ putting=false; flist.textContent='تعذر الاتصال'; return; }
      putting=true;
      var file=putQueue.shift();
      if(file.size>20*1024*1024){
        putting=false;
        alert('الملف أكبر من 20 ميجا');
        runPut();
        return;
      }
      flist.textContent='جاري الرفع… '+(file.name||'');
      try{ ws.send(JSON.stringify({type:'fileput',path:curPath,name:file.name,size:file.size})); }catch(e){}
      var reader=new FileReader();
      reader.onload=function(){
        try{
          var buf=new Uint8Array(reader.result);
          var CHUNK=12*1024, off=0;
          while(off<buf.length){
            var n=Math.min(CHUNK, buf.length-off);
            ws.send(JSON.stringify({type:'fileputchunk',data:u8b64(buf.subarray(off, off+n))}));
            off+=n;
          }
          ws.send(JSON.stringify({type:'fileputend',name:file.name}));
        }catch(e){
          putting=false;
          flist.textContent='تعذر الرفع';
        }
      };
      reader.onerror=function(){ putting=false; flist.textContent='تعذر قراءة الملف'; };
      reader.readAsArrayBuffer(file);
    }
    window.onPutOk=function(){ putting=false; runPut(); };
    window.saveB64=function(parts, name){
      try{
        var b64=parts.join('');
        var bin=atob(b64);
        var u=new Uint8Array(bin.length);
        for(var i=0;i<bin.length;i++) u[i]=bin.charCodeAt(i);
        var a=document.createElement('a');
        a.href=URL.createObjectURL(new Blob([u]));
        a.download=name||'file.bin';
        document.body.appendChild(a); a.click(); a.remove();
      }catch(e){}
    };
    function askFiles(p){
      fmodal.style.display='block'; flist.textContent='جاري التحميل…';
      try{ if(window._ft) clearTimeout(window._ft); }catch(e){}
      window._ft=setTimeout(function(){
        if(flist && flist.textContent.indexOf('جاري')>=0){
          flist.textContent='لا رد من الهاتف. تأكد أن التطبيق يعمل وأن صلاحية التخزين ممنوحة.';
        }
      }, 8000);
      if(ws && ws.readyState===1){
        try{ ws.send(JSON.stringify({type:'files',path:p||''})); }catch(e){}
      } else {
        flist.textContent='جاري الاتصال…';
        connect(false);
        setTimeout(function(){
          if(ws && ws.readyState===1) try{ ws.send(JSON.stringify({type:'files',path:p||''})); }catch(e){}
          else flist.textContent='تعذر الاتصال بالسرفر';
        }, 1500);
      }
    }
    var IMG_RE=/\.(jpe?g|png|gif|webp|bmp|heic|heif|avif)$/i;
    var VID_RE=/\.(mp4|m4v|mov|webm|mkv|avi|3gp|3gpp)$/i;
    var bmodal=document.getElementById('bmodal');
    var blist=document.getElementById('blist');
    var bpathEl=document.getElementById('bpath');
    var bstat=document.getElementById('bstat');
    var bgrid=true,browseWait=false,bitems=[],bcur='',bparent='',bvi=0,bdone=0,blast=null,btok=false;
    function fmtSize(n){ n=n||0; return n>1048576?Math.round(n/1048576)+' ميجا':Math.round(n/1024)+' كيلو'; }
    function fileUrl(p,kind,max){
      var s='/watch/'+ID+'/file?path='+encodeURIComponent(p)+'&k='+kind;
      if(max) s+='&max='+max;
      return s;
    }
    function ensureTok(){
      if(btok) return Promise.resolve(true);
      return fetch('/watch/'+ID+'/token',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({password:pw})}).then(function(r){ btok=(r.status===200); return btok;
      }).catch(function(){ return false; });
    }
    function bmsg(t){ if(bstat) bstat.textContent=t; }
    function askBrowse(p){
      bmodal.style.display='block'; blist.innerHTML=''; bitems=[]; bdone=0;
      bmsg('جاري القراءة من الهاتف…');
      ensureTok().then(function(ok){
        if(!ok){ bmsg('أدخل كلمة السر أولاً من نافذة الدخول'); return; }
        if(!ws||ws.readyState!==1){ bmsg('غير متصل — جارٍ الاتصال…'); connect(false); setTimeout(function(){ askBrowse(p); },1600); return; }
        browseWait=true;
        try{ ws.send(JSON.stringify({type:'files',path:p||''})); }
        catch(e){ browseWait=false; bmsg('تعذر الإرسال'); }
        setTimeout(function(){ if(browseWait){ browseWait=false; bmsg('لا رد من الهاتف خلال ١٠ ثوانٍ'); } },10000);
      });
    }
    function card(it,idx,isVid){
      var c=document.createElement('div'); c.className='bcard';
      var th=document.createElement('div'); th.className='bthumb';
      var ph=document.createElement('span'); ph.className='ph'; ph.textContent=isVid?'🎬':'…'; th.appendChild(ph);
      var bd=document.createElement('span'); bd.className='bbadge'; bd.textContent=fmtSize(it.size); th.appendChild(bd);
      if(bgrid){
        if(!isVid){
          var im=document.createElement('img'); im.loading='lazy'; im.decoding='async'; im.alt='';
          im.src=fileUrl(it.path,'h',THUMB);
          im.onload=function(){ try{ph.remove();}catch(e){} bdone++; btick(); };
          im.onerror=function(){ ph.textContent='⚠'; };
          th.appendChild(im);
        } else {
          var vd=document.createElement('video'); vd.preload='metadata'; vd.muted=true; vd.playsInline=true;
          vd.src=fileUrl(it.path,'v',VTHUMB);
          vd.onloadeddata=function(){ try{ph.remove();}catch(e){} bdone++; btick(); };
          vd.onerror=function(){ ph.textContent='🎬'; };
          th.appendChild(vd);
        }
      }
      var cap=document.createElement('div'); cap.className='bcap';
      var s1=document.createElement('span'); s1.textContent=it.name;
      var s2=document.createElement('s'); s2.textContent=(isVid?'فيديو ':'صورة ')+'· اضغط للمعاينة';
      cap.appendChild(s1); cap.appendChild(s2);
      c.appendChild(th); c.appendChild(cap);
      c.onclick=function(){ openView(idx); };
      return c;
    }
    function btick(){ bmsg('المعاينات الجاهزة '+bdone+' من '+bitems.length+(bgrid?'':' (عرض قائمة)')); }
    function renderGrid(j){
      blast=j;
      if(!j||j.ok===false){ bmsg((j&&j.err)||'تعذر العرض'); blist.innerHTML=''; return; }
      bcur=j.path||''; bparent=j.parent||''; bitems=[]; bdone=0;
      bpathEl.textContent=bcur||'/';
      var wrap=document.createElement('div'); wrap.className=bgrid?'bwrap':'';
      var items=j.items||[]; var bi=0;
      for(var i=0;i<items.length;i++) (function(it){
        if(it.dir){
          var d=bgrid?document.createElement('div'):document.createElement('div');
          d.className='blrow';
          var n=document.createElement('span'); n.className='nm'; n.textContent='📁 '+it.name;
          d.appendChild(n);
          d.onclick=function(){ askBrowse(it.path); };
          wrap.appendChild(d); return;
        }
        var isImg=IMG_RE.test(it.name||''), isVid=VID_RE.test(it.name||'');
        if(!isImg&&!isVid){
          var r=document.createElement('div'); r.className='blrow';
          var nm=document.createElement('span'); nm.className='nm'; nm.textContent='📄 '+it.name;
          var sz=document.createElement('span'); sz.className='sz'; sz.textContent=fmtSize(it.size);
          r.appendChild(nm); r.appendChild(sz); wrap.appendChild(r); return;
        }
        var idx=bi++; bitems.push(it);
        wrap.appendChild(card(it,idx,isVid));
      })(items[i]);
      blist.innerHTML=''; blist.appendChild(wrap);
      if(!items.length) bmsg('المجلد فارغ');
      else if(!bitems.length) bmsg('لا صور ولا فيديو هنا — '+items.length+' عنصر');
      else btick();
    }
    function openView(i){
      var it=bitems[i]; if(!it) return; bvi=i;
      var isVid=VID_RE.test(it.name||'');
      document.getElementById('bview').style.display='block';
      document.getElementById('bvname').textContent=it.name;
      var a=document.getElementById('bvdl'); a.href=fileUrl(it.path,'d',0); a.setAttribute('download',it.name||'file.bin');
      var body=document.getElementById('bvbody'); body.innerHTML='';
      if(isVid){
        var v=document.createElement('video'); v.controls=true; v.autoplay=true; v.playsInline=true;
        v.src=fileUrl(it.path,'v',0); body.appendChild(v);
      } else {
        var im2=document.createElement('img'); im2.alt=it.name; im2.src=fileUrl(it.path,'f',0); body.appendChild(im2);
      }
      document.getElementById('bvpos').textContent=(i+1)+' من '+bitems.length;
    }
    function closeView(){
      try{ document.getElementById('bview').style.display='none';
        document.getElementById('bvbody').innerHTML=''; }catch(e){}
    }
    document.getElementById('btn_browse').onclick=function(){ askBrowse(bcur||''); };
    document.getElementById('bclose').onclick=function(){ browseWait=false; bmodal.style.display='none'; };
    document.getElementById('bup').onclick=function(){ if(bparent) askBrowse(bparent); else bmsg('أنت في الأعلى'); };
    document.getElementById('bvclose').onclick=closeView;
    document.getElementById('bvprev').onclick=function(){ if(bitems.length) openView((bvi-1+bitems.length)%bitems.length); };
    document.getElementById('bvnext').onclick=function(){ if(bitems.length) openView((bvi+1)%bitems.length); };
    document.getElementById('btog').onclick=function(){ bgrid=!bgrid; this.textContent=bgrid?'قائمة':'شبكة'; if(blast) renderGrid(blast); };
    document.getElementById('bstop').onclick=function(){
      var a=blist.querySelectorAll('img,video');
      for(var i=0;i<a.length;i++){ try{ if(a[i].pause) a[i].pause(); }catch(e){} try{ a[i].remove(); }catch(e){} }
      bmsg('أُوقفت المعاينات — اضغط «شبكة/قائمة» أو أعد فتح المجلد لإرجاعها');
    };
    document.getElementById('btn_files').onclick=function(){ askFiles(''); };
    document.getElementById('fadd').onclick=function(){ document.getElementById('finput').click(); };
    document.getElementById('finput').onchange=function(){
      var files=this.files;
      if(!files||!files.length) return;
      for(var i=0;i<files.length;i++) putQueue.push(files[i]);
      this.value='';
      runPut();
    };
    document.getElementById('fclose').onclick=function(){ fmodal.style.display='none'; };
    document.getElementById('fs').onclick=function(){
      var el=img;
      if(el.requestFullscreen) el.requestFullscreen();
      else if(el.webkitRequestFullscreen) el.webkitRequestFullscreen();
    };
    setButtons();
    connect(false);
  }
  document.getElementById('gbtn').onclick=unlock;
  document.getElementById('gpw').addEventListener('keydown', function(e){
    if(e.key==='Enter') unlock();
  });
  window.addEventListener('pagehide', stopCam);
  setInterval(function(){
    var n=Date.now(), dt=(n-last)/1000;
    if(dt>=1){ if(fpsEl) fpsEl.textContent=Math.round(frames/dt); frames=0; last=n; }
  },1000);
})();
</script>
</body>
</html>`;
}

function openAppPage() {
  return `<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"/>
<meta name="theme-color" content="#0a0a0a"/>
<title>دخول</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
html,body{background:#0a0a0a;color:#eee;font-family:system-ui,-apple-system,Segoe UI,sans-serif;min-height:100%}
body{display:flex;align-items:center;justify-content:center;padding:24px;min-height:100vh}
.card{width:100%;max-width:340px;background:#1a1a2e;border-radius:18px;padding:28px 22px;text-align:center}
.sub{color:#9e9e9e;font-size:14px;margin-bottom:22px;line-height:1.7}
a.btn{display:block;width:100%;border-radius:28px;padding:16px;font-size:18px;font-weight:800;background:#00c853;color:#fff;text-decoration:none}
.hint{margin-top:16px;color:#80deea;font-size:12px;line-height:1.5}
</style>
</head>
<body>
<div class="card">
  <div class="sub">كروم لا يفتح التطبيق من شريط البحث. اضغط الزر الأخضر في هذه الصفحة.</div>
  <a class="btn" id="go" href="intent://open#Intent;scheme=mofer;package=com.ipserver.remote;action=android.intent.action.VIEW;category=android.intent.category.BROWSABLE;end">دخول التطبيق</a>
  <div class="hint">بعدها أدخل كلمة السر داخل التطبيق</div>
</div>
<script>
(function(){
  var u='intent://open#Intent;scheme=mofer;package=com.ipserver.remote;action=android.intent.action.VIEW;category=android.intent.category.BROWSABLE;end';
  try { window.location.replace(u); } catch(e) {}
  setTimeout(function(){ try { window.location.href=u; } catch(e) {} }, 400);
})();
</script>
</body>
</html>`;
}

function assetLinks() {
  return JSON.stringify([{
    relation: ['delegate_permission/common.handle_all_urls'],
    target: {
      namespace: 'android_app',
      package_name: 'com.ipserver.remote',
      sha256_cert_fingerprints: [
        'EA:E0:62:43:9E:97:99:6B:FF:E0:3A:0D:30:F7:C8:2D:46:85:34:59:6C:36:D6:E7:0A:05:3A:EB:70:6E:DB:DB'
      ]
    }
  }]);
}

function landingPage() {
  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>IPServer Remote Relay</title>
<style>
body{font-family:system-ui,sans-serif;background:#0a0a0a;color:#eee;max-width:720px;margin:40px auto;padding:0 16px;line-height:1.5}
code{background:#1a1a2e;padding:2px 6px;border-radius:4px}
a{color:#4fc3f7}
h1{color:#00c853}
</style>
</head>
<body>
<h1>IPServer Remote Relay</h1>
<p>This is a private MJPEG relay. Point the Android app at this URL in Settings.</p>
<ul>
<li>Device WebSocket: <code>/device/ws?id=XXXXXXXX</code></li>
<li>Viewer page: <code>/watch/XXXXXXXX</code></li>
<li>Health: <a href="/health">/health</a></li>
</ul>
<p>Frames pass through memory only. They are not stored. Use an unguessable 8-character device ID and an optional PIN.</p>
</body>
</html>`;
}

function write(res, code, type, body, extra) {
  const buf = Buffer.isBuffer(body) ? body : Buffer.from(String(body), 'utf8');
  const headers = Object.assign({
    'Content-Type': type,
    'Content-Length': buf.length,
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
  }, extra || {});
  res.writeHead(code, headers);
  res.end(buf);
}

const server = http.createServer((req, res) => {
  const ip = clientIp(req);
  if (!rateLimit(ip, 180)) {
    write(res, 429, 'text/plain; charset=utf-8', 'rate limit');
    return;
  }
  let u;
  try { u = new URL(req.url, 'http://localhost'); } catch (_) {
    write(res, 400, 'text/plain', 'bad url');
    return;
  }
  const path = u.pathname;

  if (path === '/health' || path === '/healthz') {
    write(res, 200, 'text/plain; charset=utf-8', 'OK');
    return;
  }
  if (path === '/' || path === '/index.html') {
    write(res, 200, 'text/html; charset=utf-8', landingPage());
    return;
  }
  if (path === '/app' || path === '/open') {
    write(res, 200, 'text/html; charset=utf-8', openAppPage());
    return;
  }
  if (path === '/.well-known/assetlinks.json') {
    write(res, 200, 'application/json; charset=utf-8', assetLinks());
    return;
  }
  const m = path.match(/^\/watch\/([0-9A-Za-z]{8})\/?$/);
  if (m) {
    write(res, 200, 'text/html; charset=utf-8', htmlPage(m[1]));
    return;
  }
  const mf = path.match(/^\/watch\/([0-9A-Za-z]{8})\/(token|file)$/);
  if (mf) {
    if (mf[2] === 'token') {
      if (req.method !== 'POST') {
        write(res, 405, 'text/plain; charset=utf-8', 'POST only');
        return;
      }
      readBody(req, 4096).then((body) => {
        let pass = '';
        try { pass = String((JSON.parse(body.toString('utf8')) || {}).password || ''); } catch (_) {}
        if (!VIEW_PASSWORD || pass !== VIEW_PASSWORD) {
          write(res, 403, 'application/json; charset=utf-8', '{"ok":false,"err":"wrong password"}');
          return;
        }
        write(res, 200, 'application/json; charset=utf-8', '{"ok":true,"ttl":' + TOKEN_TTL_MS + '}', {
          'Set-Cookie': 'ipf=' + makeToken(mf[1]) + '; Path=/watch/' + mf[1] + '; Max-Age='
            + Math.floor(TOKEN_TTL_MS / 1000) + '; HttpOnly; SameSite=Lax',
        });
      }).catch(() => write(res, 400, 'text/plain; charset=utf-8', 'bad body'));
      return;
    }
    if (!rateLimit(ip + ':file', FILE_REQ_MIN)) {
      write(res, 429, 'text/plain; charset=utf-8', 'rate limit');
      return;
    }
    if (VIEW_PASSWORD && !checkToken(mf[1], req.headers.cookie)) {
      write(res, 401, 'application/json; charset=utf-8', '{"ok":false,"err":"login first"}');
      return;
    }
    serveFile(req, res, mf[1], u).catch(() => {
      if (!res.writableEnded) write(res, 500, 'text/plain; charset=utf-8', 'file error');
    });
    return;
  }

  if (req.method === 'GET' && (path === '/device/viewers' || path === '/device/wait-viewers')) {
    const id = u.searchParams.get('id') || '';
    if (!ID_RE.test(id)) {
      write(res, 400, 'text/plain; charset=utf-8', 'bad id');
      return;
    }
    const dev = devices.get(id);
    if (!dev) {
      write(res, 200, 'application/json; charset=utf-8', '{"ok":true,"viewers":0}');
      return;
    }
    dev.lastSeen = Date.now();
    const n = viewerCount(dev);
    if (path === '/device/viewers' || n > 0) {
      write(res, 200, 'application/json; charset=utf-8', jsonViewers(dev));
      return;
    }
    let done = false;
    const finish = (count) => {
      if (done || res.writableEnded) return;
      done = true;
      write(res, 200, 'application/json; charset=utf-8', jsonViewers(dev));
    };
    const t = setTimeout(() => finish(viewerCount(dev)), 25000);
    if (!dev.viewerWaiters) dev.viewerWaiters = [];
    const waiter = (count) => {
      clearTimeout(t);
      finish(count);
    };
    dev.viewerWaiters.push(waiter);
    req.on('close', () => {
      clearTimeout(t);
      if (dev.viewerWaiters) {
        const i = dev.viewerWaiters.indexOf(waiter);
        if (i >= 0) dev.viewerWaiters.splice(i, 1);
      }
    });
    return;
  }

  // HTTP fallback for Android devices that cannot complete a WebSocket upgrade.
  if (req.method === 'POST' && (path === '/device/hello' || path === '/device/frame' || path === '/device/push')) {
    const id = u.searchParams.get('id') || '';
    if (!ID_RE.test(id)) {
      write(res, 400, 'text/plain; charset=utf-8', 'bad id');
      return;
    }
    const max = path === '/device/hello' ? 4096 : MAX_FRAME;
    readBody(req, max).then((buf) => {
      const dev = ensureDevice(id);
      if (!dev) {
        write(res, 503, 'text/plain; charset=utf-8', 'busy');
        return;
      }
      if (path === '/device/hello') {
        try { applyHello(dev, JSON.parse(buf.toString('utf8'))); } catch (_) {}
        dev.lastSeen = Date.now();
        log('device hello http', id, dev.name || '', ip);
        write(res, 200, 'application/json; charset=utf-8', jsonViewers(dev));
        return;
      }
      if (buf.length >= 20) broadcastJpeg(dev, buf);
      write(res, 200, 'application/json; charset=utf-8', jsonViewers(dev));
    }).catch((err) => {
      log('http device error', id, err && err.message);
      try { write(res, 400, 'text/plain; charset=utf-8', 'bad body'); } catch (_) {}
    });
    return;
  }

  if (req.method === 'POST' && path === '/device/event') {
    const id = u.searchParams.get('id') || '';
    if (!ID_RE.test(id)) {
      write(res, 400, 'text/plain; charset=utf-8', 'bad id');
      return;
    }
    readBody(req, 512 * 1024).then((buf) => {
      const dev = devices.get(id) || ensureDevice(id);
      if (!dev) {
        write(res, 503, 'text/plain; charset=utf-8', 'busy');
        return;
      }
      dev.lastSeen = Date.now();
      let j = null;
      try { j = JSON.parse(buf.toString('utf8')); } catch (_) {}
      if (j && typeof j === 'object') {
        const seen = new Set();
        const sendAll = (set) => {
          if (!set) return;
          for (const v of set) {
            if (seen.has(v) || v.readyState !== WebSocket.OPEN) continue;
            seen.add(v);
            sendJson(v, j);
          }
        };
        sendAll(dev.viewers);
        sendAll(dev.controllers);
      }
      write(res, 200, 'application/json; charset=utf-8', jsonViewers(dev));
    }).catch((err) => {
      log('http event error', id, err && err.message);
      try { write(res, 400, 'text/plain; charset=utf-8', 'bad body'); } catch (_) {}
    });
    return;
  }

  write(res, 404, 'text/plain; charset=utf-8', 'not found');
});

const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_FRAME + 1024 });

server.on('upgrade', (req, socket, head) => {
  const ip = clientIp(req);
  if (!rateLimit(ip, 240)) {
    socket.write('HTTP/1.1 429 Too Many Requests\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }
  let u;
  try { u = new URL(req.url, 'http://localhost'); } catch (_) {
    socket.destroy();
    return;
  }
  const path = u.pathname;

  if (path === '/monitor/ws') {
    wss.handleUpgrade(req, socket, head, (ws) => onMonitor(ws, ip));
    return;
  }

  if (path === '/device/ws') {
    const id = u.searchParams.get('id') || '';
    if (!ID_RE.test(id)) {
      socket.write('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
      socket.destroy();
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => onDevice(ws, id, ip));
    return;
  }

  const vm = path.match(/^\/watch\/([0-9A-Za-z]{8})\/ws$/);
  if (vm) {
    wss.handleUpgrade(req, socket, head, (ws) => onViewer(ws, vm[1], ip));
    return;
  }

  socket.write('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
  socket.destroy();
});

function readBody(req, max) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let n = 0;
    req.on('data', (c) => {
      n += c.length;
      if (n > max) {
        req.destroy();
        reject(new Error('too big'));
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

/** ---------- file browse over HTTP: session token, RAM cache, streamed fetch ---------- */
const MIME_BY_EXT = {
  jpg: 'image/jpeg', jpeg: 'image/jpeg', png: 'image/png', gif: 'image/gif', webp: 'image/webp',
  bmp: 'image/bmp', heic: 'image/heic', heif: 'image/heif', avif: 'image/avif',
  mp4: 'video/mp4', m4v: 'video/mp4', mov: 'video/quicktime', webm: 'video/webm', mkv: 'video/x-matroska',
  avi: 'video/x-msvideo', '3gp': 'video/3gpp', '3gpp': 'video/3gpp',
  txt: 'text/plain; charset=utf-8', log: 'text/plain; charset=utf-8', json: 'application/json',
  pdf: 'application/pdf', mp3: 'audio/mpeg', m4a: 'audio/mp4', aac: 'audio/aac', ogg: 'audio/ogg',
};

function mimeOf(p) {
  const m = /\.([A-Za-z0-9]{1,6})$/.exec(String(p || ''));
  return (m && MIME_BY_EXT[m[1].toLowerCase()]) || 'application/octet-stream';
}

function tokSign(id, exp) {
  return crypto.createHmac('sha256', String(VIEW_PASSWORD)).update(id + '.' + exp).digest('hex').slice(0, 32);
}
function makeToken(id) {
  const exp = Date.now() + TOKEN_TTL_MS;
  return exp + '.' + tokSign(id, exp);
}
function checkToken(id, cookie) {
  const m = /(?:^|;)\s*ipf=([0-9]+)\.([0-9a-f]{32})(?:;|$)/.exec(String(cookie || ''));
  if (!m) return false;
  const exp = parseInt(m[1], 10);
  if (!(exp > Date.now())) return false;
  try { return tokSign(id, exp) === m[2]; } catch (_) { return false; }
}

const fcache = new Map();
let fcacheBytes = 0;

function fkey(id, p, kind) { return id + '|' + kind + '|' + p; }

function fget(id, p, kind) {
  const k = fkey(id, p, kind);
  const e = fcache.get(k);
  if (!e) return null;
  if (Date.now() - e.at > FILE_CACHE_SEC * 1000) {
    fcacheBytes -= e.buf.length;
    fcache.delete(k);
    return null;
  }
  e.at = Date.now();
  return e.buf;
}

function fput(id, p, kind, buf) {
  if (!buf || !buf.length || FILE_CACHE_MB <= 0 || buf.length > FILE_MAX_BYTES) return;
  const k = fkey(id, p, kind);
  if (fcache.has(k)) { fcacheBytes -= fcache.get(k).buf.length; fcache.delete(k); }
  fcache.set(k, { buf, at: Date.now() });
  fcacheBytes += buf.length;
  while (fcacheBytes > FILE_CACHE_MB * 1048576 && fcache.size > 1) {
    const old = fcache.keys().next().value;
    const oe = fcache.get(old);
    if (oe) fcacheBytes -= oe.buf.length;
    fcache.delete(old);
  }
}

function fdropDevice(id) {
  const pre = id + '|';
  for (const k of Array.from(fcache.keys())) {
    if (k.indexOf(pre) !== 0) continue;
    const e = fcache.get(k);
    if (e) fcacheBytes -= e.buf.length;
    fcache.delete(k);
  }
}

function fileTask(dev, path, max) {
  return new Promise((resolve) => {
    if (!dev) { resolve(null); return; }
    if (!dev.fq) dev.fq = [];
    dev.fq.push({ path: String(path), max: max | 0, got: Buffer.alloc(0), done: false, resolve });
    pumpFiles(dev);
  });
}

function pumpFiles(dev) {
  if (dev.fqBusy || !dev.fq || !dev.fq.length) return;
  if (!dev.ws || dev.ws.readyState !== WebSocket.OPEN) {
    while (dev.fq.length) { const t = dev.fq.shift(); if (!t.done) { t.done = true; t.resolve(null); } }
    return;
  }
  const t = dev.fq.shift();
  dev.fqBusy = t;
  if (t.passthrough) {
    t.timer = setTimeout(() => fileRelease(dev, t), FILE_WAIT_MS * 3);
    if (!sendToDevice(dev, t.j)) fileRelease(dev, t);
    return;
  }
  t.timer = setTimeout(() => fileDeliver(dev, t), FILE_WAIT_MS);
  if (!sendToDevice(dev, { type: 'fileget', path: t.path })) fileDeliver(dev, t);
}

function fileDeliver(dev, t) {
  if (!t || t.done) return;
  t.done = true;
  if (t.timer) clearTimeout(t.timer);
  const buf = t.got;
  t.got = Buffer.alloc(0);
  t.resolve(buf && buf.length ? buf : null);
  // keep swallowing the rest of this file until fileend (the device stream cannot be cancelled), then free the slot
  t.drain = setTimeout(() => {
    if (dev.fqBusy === t) { dev.fqBusy = null; pumpFiles(dev); }
  }, FILE_WAIT_MS);
}

/** Frees the single per-device stream slot taken by a viewer-initiated download. */
function fileRelease(dev, t) {
  if (!t) return;
  if (t.timer) clearTimeout(t.timer);
  if (t.drain) clearTimeout(t.drain);
  t.done = true;
  if (dev.fqBusy === t) { dev.fqBusy = null; dev.fileOwner = null; }
  try { t.resolve(null); } catch (_) {}
  pumpFiles(dev);
}

/** A viewer's own fileget goes through the same one-at-a-time slot so two downloads cannot interleave. */
function filePass(dev, j) {
  return new Promise((resolve) => {
    if (!dev) { resolve(false); return; }
    if (!dev.fq) dev.fq = [];
    dev.fq.push({ passthrough: true, j, max: 0, got: Buffer.alloc(0), done: false, resolve });
    pumpFiles(dev);
    resolve(true);
  });
}

/** Consumes the device's file stream while an HTTP fetch owns it. Returns true if handled. */
function fileSinkFeed(dev, j) {
  const t = dev.fqBusy;
  if (!t) return false;
  if (t.passthrough) {
    const ow = dev.fileOwner;
    if (ow && ow.readyState === WebSocket.OPEN) { try { sendJson(ow, j); } catch (_) {} }
    if (j.type === 'fileend' || j.type === 'fileget_err' || (j.ok === false && j.type === 'fileget')) fileRelease(dev, t);
    return true;
  }
  if (j.type === 'filebegin') {
    t.size = Number(j.size) || 0;
    t.name = String(j.name || '');
    return true;
  }
  if (j.type === 'filechunk') {
    const need = t.max > 0 ? t.max : FILE_MAX_BYTES;
    if (!t.done && j.data && t.got.length < need) {
      let slice = Buffer.alloc(0);
      try { slice = Buffer.from(String(j.data), 'base64'); } catch (_) {}
      const room = need - t.got.length;
      t.got = Buffer.concat([t.got, room < slice.length ? slice.subarray(0, room) : slice]);
      if (t.got.length >= need) fileDeliver(dev, t);
    }
    return true;
  }
  if (j.type === 'fileend') {
    if (dev.fqBusy === t) {
      if (t.drain) clearTimeout(t.drain);
      dev.fqBusy = null;
    }
    fileDeliver(dev, t);
    pumpFiles(dev);
    return true;
  }
  if (j.type === 'fileget_err' || (j.ok === false && j.type === 'fileget')) {
    if (dev.fqBusy === t) {
      if (t.drain) clearTimeout(t.drain);
      dev.fqBusy = null;
    }
    fileDeliver(dev, t);
    pumpFiles(dev);
    return true;
  }
  return false;
}

async function serveFile(req, res, id, u) {
  const p = u.searchParams.get('path') || '';
  if (!p || p.indexOf('\0') >= 0 || p.length > 1024) {
    write(res, 400, 'application/json; charset=utf-8', '{"ok":false,"err":"bad path"}');
    return;
  }
  let max = parseInt(u.searchParams.get('max') || '0', 10);
  if (!Number.isFinite(max) || max < 0) max = 0;
  const headCap = Math.max(THUMB_BYTES, VIDHEAD_BYTES) * 4;
  if (max > headCap) max = headCap;
  const wantHead = max > 0;
  const capBytes = wantHead ? max : FILE_MAX_BYTES;   // never buffer more than the cap
  const kind = wantHead ? 'h' + max : 'f';
  const dev = devices.get(id);

  let buf = fget(id, p, kind);
  let cached = !!buf;
  if (!buf) {
    if (!dev) {
      write(res, 503, 'application/json; charset=utf-8', '{"ok":false,"err":"الجهاز غير متصل"}');
      return;
    }
    buf = await fileTask(dev, p, capBytes);
    if (buf && buf.length < FILE_MAX_BYTES) { fput(id, p, kind, buf); cached = true; }
  }
  if (!buf || !buf.length) {
    write(res, 502, 'application/json; charset=utf-8', '{"ok":false,"err":"تعذر قراءة الملف من الهاتف"}');
    return;
  }

  let from = 0;
  let to = buf.length - 1;
  let partial = false;
  const rng = /^bytes=(\d*)-(\d*)$/.exec(String(req.headers.range || ''));
  if (rng && !wantHead && (rng[1] || rng[2])) {
    if (rng[1]) {
      from = parseInt(rng[1], 10) || 0;
      to = rng[2] ? Math.min(buf.length - 1, parseInt(rng[2], 10) || 0) : buf.length - 1;
    } else {
      const n = Math.min(buf.length, parseInt(rng[2], 10) || 0);
      from = Math.max(0, buf.length - n);
      to = buf.length - 1;
    }
    if (from < 0 || from >= buf.length || to < from) {
      res.writeHead(416, { 'Content-Range': 'bytes */' + buf.length });
      res.end();
      return;
    }
    partial = from !== 0 || to !== buf.length - 1;
  }
  const slice = partial ? buf.subarray(from, to + 1) : buf;
  const heads = {
    'Content-Type': mimeOf(p),
    'Content-Length': slice.length,
    'Accept-Ranges': wantHead ? 'none' : 'bytes',
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
  };
  if (partial) {
    heads['Content-Range'] = 'bytes ' + from + '-' + to + '/' + buf.length;
    res.writeHead(206, heads);
  } else {
    res.writeHead(200, heads);
  }
  res.end(slice);
}

function ensureDevice(id) {
  let dev = devices.get(id);
  if (dev) return dev;
  if (devices.size >= MAX_DEVICES) return null;
  dev = {
    ws: null,
    pinHash: null,
    name: '',
    viewers: new Set(),
    lastFrame: null,
    lastSeen: Date.now(),
    authed: new Set(),
    controllers: new Set(),
    viewerWaiters: [],
    pending: [],
    quality: 'medium',
  };
  devices.set(id, dev);
  return dev;
}

function applyHello(dev, j) {
  if (!j || typeof j !== 'object') return;
  if (typeof j.name === 'string') dev.name = j.name.slice(0, 80);
  if (typeof j.pinHash === 'string' && /^[0-9a-f]{64}$/i.test(j.pinHash)) {
    dev.pinHash = j.pinHash.toLowerCase();
  } else if (j.type === 'hello') {
    dev.pinHash = null;
  }
}

function viewerCount(dev) {
  return dev && dev.viewers ? dev.viewers.size : 0;
}

function jsonViewers(dev) {
  const o = {
    ok: true,
    viewers: viewerCount(dev),
    quality: (dev && dev.quality) ? dev.quality : 'medium',
  };
  if (dev && dev.pending && dev.pending.length) {
    o.cmd = dev.pending.shift();
  }
  return JSON.stringify(o);
}

function snapshotDevices() {
  const list = [];
  for (const [id, dev] of devices) {
    list.push({
      id,
      name: dev.name || '',
      connected: !!(dev.ws && dev.ws.readyState === WebSocket.OPEN),
    });
  }
  return list;
}

function notifyMonitors(obj) {
  if (!obj) return;
  for (const ws of monitors) {
    if (ws.readyState === WebSocket.OPEN) sendJson(ws, obj);
    else monitors.delete(ws);
  }
}

function onMonitor(ws, ip) {
  let authed = false;
  sendJson(ws, { type: 'need_password' });
  ws.on('message', (data, isBinary) => {
    if (isBinary) return;
    let j;
    try { j = JSON.parse(data.toString()); } catch (_) { return; }
    if (!j) return;
    if (j.type === 'ping') {
      if (authed) sendJson(ws, { type: 'pong' });
      return;
    }
    if (j.type !== 'auth' && j.type !== 'password') return;
    const pass = String(j.password || j.pin || '');
    if (pass === VIEW_PASSWORD) {
      authed = true;
      monitors.add(ws);
      sendJson(ws, { type: 'auth_ok', devices: snapshotDevices() });
      log('monitor join', ip);
    } else {
      sendJson(ws, { type: 'auth_fail' });
    }
  });
  const gone = () => { monitors.delete(ws); };
  ws.on('close', gone);
  ws.on('error', gone);
}

function sendToDevice(dev, j) {
  if (!dev || !j) return false;
  if (dev.ws && dev.ws.readyState === WebSocket.OPEN) {
    sendJson(dev.ws, j);
    return true;
  }
  if (j.type === 'fileput' || j.type === 'fileputchunk' || j.type === 'fileputend' || j.type === 'filedel') {
    return false;
  }
  if (!dev.pending) dev.pending = [];
  if (dev.pending.length >= 16) dev.pending.shift();
  dev.pending.push(j);
  return false;
}

function applyQuality(dev, q) {
  if (!dev) return;
  if (q !== 'low' && q !== 'medium' && q !== 'high') return;
  dev.quality = q;
  sendToDevice(dev, { type: 'quality', q: q });
}

function wakeViewers(dev) {
  if (!dev) return;
  const n = viewerCount(dev);
  if (dev.ws && dev.ws.readyState === WebSocket.OPEN) {
    sendJson(dev.ws, { type: 'viewers', count: n });
  }
  const waiters = dev.viewerWaiters || [];
  dev.viewerWaiters = [];
  for (const fn of waiters) {
    try { fn(n); } catch (_) {}
  }
}

function broadcastJpeg(dev, buf) {
  if (!dev || !buf || buf.length < 20 || buf.length > MAX_FRAME) return;
  dev.lastFrame = buf;
  dev.lastSeen = Date.now();
  for (const v of dev.viewers) {
    if (v.readyState !== WebSocket.OPEN) continue;
    if (dev.pinHash && !dev.authed.has(v)) continue;
    if (v.bufferedAmount > 2 * buf.length) continue;
    try { v.send(buf, { binary: true }); } catch (_) {}
  }
}

function onDevice(ws, id, ip) {
  if (devices.size >= MAX_DEVICES && !devices.has(id)) {
    sendJson(ws, { type: 'error', message: 'too_many_devices' });
    ws.close(1013, 'busy');
    return;
  }
  const prev = devices.get(id);
  if (prev && prev.ws && prev.ws !== ws && prev.ws.readyState === WebSocket.OPEN) {
    const age = Date.now() - (prev.lastSeen || 0);
    if (age < 15000) {
      log('device extra dropped', id, age);
      try { ws.close(4001, 'already'); } catch (_) {}
      return;
    }
    try { prev.ws.close(4000, 'replaced'); } catch (_) {}
  }
  const dev = ensureDevice(id);
  if (!dev) {
    sendJson(ws, { type: 'error', message: 'too_many_devices' });
    ws.close(1013, 'busy');
    return;
  }
  dev.ws = ws;
  dev.lastSeen = Date.now();
  log('device connect', id, ip);
  notifyMonitors({ type: 'event', event: 'connect', id, name: dev.name || '', ip });

  ws.on('message', (data, isBinary) => {
    dev.lastSeen = Date.now();
    if (!isBinary) {
      try {
        const j = JSON.parse(data.toString());
        if (j && dev.fqBusy && fileSinkFeed(dev, j)) return;
        if (j && j.type === 'hello') {
          applyHello(dev, j);
          log('device hello', id, dev.name, dev.pinHash ? 'pin' : 'open');
        } else if (j && (j.type === 'ping' || j.type === 'pong' || j.type === 'ok' || j.type === 'viewers')) {
          // keepalive only — camera stays off until a viewer presses تشغيل
        } else if (j && typeof j.type === 'string') {
          if (dev.fileOwner && (j.type === 'filebegin' || j.type === 'filechunk' || j.type === 'fileend')) {
            const ow = dev.fileOwner;
            if (j.type === 'fileend') dev.fileOwner = null;
            if (ow && ow.readyState === WebSocket.OPEN) { try { sendJson(ow, j); } catch (_) {} }
            return;
          }
          const seen = new Set();
          const sendAll = (set) => {
            if (!set) return;
            for (const v of set) {
              if (seen.has(v) || v.readyState !== WebSocket.OPEN) continue;
              seen.add(v);
              sendJson(v, j);
            }
          };
          sendAll(dev.viewers);
          sendAll(dev.controllers);
        }
      } catch (_) {}
      return;
    }
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    broadcastJpeg(dev, buf);
  });

  ws.on('close', (code, reason) => {
    if (dev.ws === ws) dev.ws = null;
    if (dev.fqBusy) {
      const t = dev.fqBusy;
      dev.fqBusy = null;
      if (!t.done) { t.done = true; if (t.timer) clearTimeout(t.timer); t.resolve(null); }
    }
    dev.fileOwner = null;
    fdropDevice(id);
    log('device disconnect', id, code, String(reason || ''));
    notifyMonitors({ type: 'event', event: 'disconnect', id, name: dev.name || '', code: code });
  });
  ws.on('error', (err) => {
    log('device error', id, err && err.message);
  });
  ws.on('ping', () => { dev.lastSeen = Date.now(); });
  ws.on('pong', () => { dev.lastSeen = Date.now(); });
  sendJson(ws, { type: 'ok' });
  sendJson(ws, { type: 'viewers', count: viewerCount(dev) });
  if (dev.quality) sendJson(ws, { type: 'quality', q: dev.quality });
}

function onViewer(ws, id, ip) {
  log('viewer', id, ip);
  const attach = () => devices.get(id);
  let unlocked = false;
  let watching = false;

  sendJson(ws, { type: 'need_password' });

  const bindController = () => {
    const dev = attach();
    if (!dev) return;
    if (!dev.controllers) dev.controllers = new Set();
    dev.controllers.add(ws);
    dev.authed.add(ws);
  };

  ws.on('message', (data, isBinary) => {
    if (isBinary) return;
    let j;
    try { j = JSON.parse(data.toString()); } catch (_) { return; }
    if (!j) return;
    if (j.type === 'quality') {
      if (!unlocked) return;
      applyQuality(attach(), String(j.q || j.quality || ''));
      return;
    }
    if (j.type === 'watch' || j.type === 'start') {
      if (!unlocked) return;
      watching = true;
      tryJoin();
      return;
    }
    if (j.type === 'stop') {
      if (!unlocked) return;
      watching = false;
      const dev = attach();
      if (dev) {
        const had = dev.viewers.delete(ws);
        if (had) wakeViewers(dev);
      }
      return;
    }
    if (j.type === 'facing' || j.type === 'flip' || j.type === 'capture'
        || j.type === 'screenshot'
        || j.type === 'files' || j.type === 'fileget'
        || j.type === 'filedel' || j.type === 'fileput'
        || j.type === 'fileputchunk' || j.type === 'fileputend') {
      if (!unlocked) return;
      bindController();
      const dev = attach();
      if (!dev) {
        if (j.type === 'screenshot') {
          sendJson(ws, { ok: false, type: 'screenshot_err', err: 'الجهاز غير متصل' });
        }
        if (j.type === 'files' || j.type === 'filedel' || j.type === 'fileput' || j.type === 'fileputend') {
          sendJson(ws, { ok: false, type: 'files', err: 'الجهاز غير متصل' });
        }
        return;
      }
      if (j.type === 'fileget') {
        if (!unlocked) return;
        bindController();
        dev.fileOwner = ws;
        filePass(dev, j);
        return;
      }
      if (!sendToDevice(dev, j)) {
        if (j.type === 'screenshot') {
          sendJson(ws, { ok: false, type: 'screenshot_err', err: 'الجهاز غير متصل' });
        }
        if (j.type === 'files' || j.type === 'filedel' || j.type === 'fileput' || j.type === 'fileputend') {
          sendJson(ws, { ok: false, type: 'files', err: 'الجهاز غير متصل' });
        }
      }
      return;
    }
    if (j.type !== 'auth' && j.type !== 'password') return;
    const pass = String(j.password || j.pin || '');
    if (pass === VIEW_PASSWORD) {
      unlocked = true;
      sendJson(ws, { type: 'auth_ok' });
      bindController();
    } else {
      sendJson(ws, { type: 'auth_fail' });
    }
  });

  const tryJoin = () => {
    if (!unlocked || !watching) return;
    const dev = attach();
    if (!dev) {
      sendJson(ws, { type: 'waiting' });
      return;
    }
    if (dev.viewers.size >= MAX_VIEWERS && !dev.viewers.has(ws)) {
      sendJson(ws, { type: 'error', message: 'too_many_viewers' });
      return;
    }
    bindController();
    const wasNew = !dev.viewers.has(ws);
    dev.viewers.add(ws);
    if (wasNew) wakeViewers(dev);
    if (dev.lastFrame && ws.readyState === WebSocket.OPEN) {
      try { ws.send(dev.lastFrame, { binary: true }); } catch (_) {}
    }
  };

  const iv = setInterval(() => {
    if (ws.readyState !== WebSocket.OPEN) {
      clearInterval(iv);
      return;
    }
    if (unlocked) bindController();
    if (watching) tryJoin();
  }, 800);

  const cleanup = () => {
    clearInterval(iv);
    const dev = attach();
    if (dev) {
      const had = dev.viewers.delete(ws);
      if (dev.controllers) dev.controllers.delete(ws);
      dev.authed.delete(ws);
      if (dev.fileOwner === ws) dev.fileOwner = null;
      if (had) wakeViewers(dev);
    }
  };
  ws.on('close', cleanup);
  ws.on('error', cleanup);
}

setInterval(() => {
  for (const [, dev] of devices) {
    if (dev.ws && dev.ws.readyState === WebSocket.OPEN) {
      try { dev.ws.ping(); } catch (_) {}
    }
  }
}, 20000);

setInterval(() => {
  const now = Date.now();
  for (const [id, dev] of devices) {
    const wsOpen = dev.ws && dev.ws.readyState === WebSocket.OPEN;
    // Keep registration while the camera phone socket is alive.
    // Do NOT require JPEG frames — camera starts only when Chrome presses تشغيل.
    if (wsOpen) continue;
    if (now - dev.lastSeen > DEVICE_IDLE_MS) {
      log('device idle drop (no socket)', id);
      devices.delete(id);
      for (const v of dev.viewers) {
        try { sendJson(v, { type: 'waiting' }); } catch (_) {}
      }
    }
  }
  if (hits.size > 5000) hits.clear();
}, 15000);

server.listen(PORT, '0.0.0.0', () => {
  log('IPServer Remote relay listening on', PORT);
});
