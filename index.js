import fs from 'fs';
import path from 'path';
import http from 'http';
import express from 'express';
import cors from 'cors';
import { WebSocketServer } from 'ws';

const PORT = process.env.PORT || 3001;
const DATA_FILE = process.env.DATA_FILE || path.join(process.cwd(), 'data.json');
const TWITCH_CLIENT_ID = process.env.TWITCH_CLIENT_ID || 'ivg2820tzs0uhh1gqwqwhd8mhxv5le';

const app = express();
app.use(cors());
app.use(express.json({ limit: '8mb' }));

function loadDb() {
  try { return JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')); } catch { return { users: {}, chats: {}, messages: {}, support: { threads: {} } }; }
}
let db = loadDb();
db.support = db.support && typeof db.support === 'object' ? db.support : { threads: {} };
db.support.threads = db.support.threads && typeof db.support.threads === 'object' ? db.support.threads : {};
db.gameSubmissions = Array.isArray(db.gameSubmissions) ? db.gameSubmissions : [];
db.gameReviews = db.gameReviews && typeof db.gameReviews === 'object' ? db.gameReviews : {}; // { [gameId]: [review,...] }
db.gameNotices = db.gameNotices && typeof db.gameNotices === 'object' ? db.gameNotices : {}; // { [login]: [notice,...] }
db.gameAutoModeration = db.gameAutoModeration && typeof db.gameAutoModeration === 'object' ? db.gameAutoModeration : { enabled: false };
if (typeof db.gameAutoModeration.enabled !== 'boolean') db.gameAutoModeration.enabled = false;
// migrate old groups that were default restricted (should be writable by members)
Object.values(db.chats || {}).forEach(function(c){
  if (c && c.type === 'group' && c.restricted === true && !c.restrictedByOwner) {
    c.restricted = false;
  }
});
function saveDb() { fs.writeFileSync(DATA_FILE, JSON.stringify(db)); }
function now() { return Date.now(); }
function cleanLogin(v){ return String(v||'').trim().toLowerCase().replace(/^@/,'').replace(/[^a-z0-9_]/g,''); }
function uid(prefix='id'){ return prefix + '_' + Math.random().toString(36).slice(2,10) + '_' + Date.now().toString(36); }

async function twitchUserFromToken(token){
  const r = await fetch('https://api.twitch.tv/helix/users', { headers: { 'Client-ID': TWITCH_CLIENT_ID, 'Authorization': 'Bearer ' + token } });
  if(!r.ok) throw new Error('bad_token');
  const j = await r.json();
  const u = j.data && j.data[0];
  if(!u) throw new Error('no_user');
  return { login: cleanLogin(u.login), display_name: u.display_name || u.login, profile_image_url: u.profile_image_url || '' };
}

async function getAuthUser(req){
  const h = req.headers.authorization || '';
  const token = h.startsWith('Bearer ') ? h.slice(7) : '';
  if(!token) return null;
  const user = await twitchUserFromToken(token);
  db.users[user.login] = { ...(db.users[user.login]||{}), ...user, lastSeen: now() };
  saveDb();
  return user;
}
async function requireAuth(req,res){
  try{
    const user = await getAuthUser(req);
    if(!user){ res.status(401).json({error:'no_token'}); return null; }
    req.user = user;
    return user;
  }catch(e){ res.status(401).json({error:'unauthorized'}); return null; }
}
async function auth(req,res,next){
  const user = await requireAuth(req,res);
  if(!user) return;
  next();
}

function publicChat(chat, login){
  const members = Array.isArray(chat.members) ? chat.members : [];
  const subs = Array.isArray(chat.subscribers) ? chat.subscribers : (chat.type === 'channel' ? members : []);
  const admins = Array.isArray(chat.admins) ? chat.admins : [];
  const out = {
    id:chat.id, type:chat.type, name:chat.name, username:chat.username||'', avatar:chat.avatar||'',
    description:chat.description||'', owner:chat.owner||'', admins:admins, chatAdmins:admins,
    members: members.length, subscribers: subs.length,
    joined: !!(login && members.includes(login)),
    subscribed: !!(login && subs.includes(login)),
    restricted: chat.restricted,
    createdAt:chat.createdAt||0, updatedAt:chat.updatedAt||0
  };
  if (chat.type === 'dm') {
    out.members = members;
    const me = cleanLogin(login || '');
    const peer = members.find(function(m){ return cleanLogin(m) !== me; }) || members[0] || '';
    const peerUser = db.users[cleanLogin(peer)] || {};
    out.peerLogin = cleanLogin(peer);
    out.username = out.username || cleanLogin(peer);
    out.name = (out.name && String(out.name).toLowerCase() !== 'dm') ? out.name : (peerUser.display_name || cleanLogin(peer) || out.name);
    out.avatar = (out.avatar && out.avatar !== 'twitch.svg') ? out.avatar : (peerUser.profile_image_url || out.avatar || '');
    out.peer = { login: cleanLogin(peer), display_name: peerUser.display_name || cleanLogin(peer), profile_image_url: peerUser.profile_image_url || '' };
  }
  return out;
}
function canSeeChat(chat, login){
  if(!chat) return false;
  if(chat.type==='channel' || chat.type==='group') return true; // discoverable; posting rules separate
  if(chat.type==='dm') return (chat.members||[]).includes(login);
  return false;
}
function canPost(chat, login){
  if(!chat) return false;
  if(chat.type==='dm') return (chat.members||[]).includes(login);
  const isStaff = chat.owner===login || (chat.admins||[]).includes(login);
  if(chat.type==='channel') return isStaff; // only admins/owner in channels
  if(chat.type==='group') {
    // Groups: members can write by default; owner/admin can restrict.
    if (chat.restricted === true) return isStaff;
    return (chat.members||[]).includes(login) || isStaff;
  }
  return false;
}

const onlineUsers = new Map(); // login -> connection count
function markOnline(login, delta){
  const l = cleanLogin(login); if(!l) return;
  const n = Math.max(0, (onlineUsers.get(l)||0) + delta);
  if (n===0) onlineUsers.delete(l); else onlineUsers.set(l,n);
}
function isOnline(login){ return (onlineUsers.get(cleanLogin(login))||0) > 0; }

app.get('/health', (req,res)=> res.json({ok:true, service:'twchat-api', version:'1.9.33-server'}));
app.get('/version', (req,res)=> res.json({ok:true, service:'twchat-api', version:'1.9.33-server'}));

app.post('/presence/ping', async (req,res)=>{
  const user = await requireAuth(req,res); if(!user) return;
  const login = cleanLogin(user.login);
  const hide = req.body && typeof req.body.hideLastSeen === 'boolean' ? !!req.body.hideLastSeen : undefined;
  const prev = db.users[login] || {};
  db.users[login] = { ...prev, ...user, login, lastSeen: now(), hideLastSeen: hide === undefined ? !!prev.hideLastSeen : hide };
  saveDb();
  res.json({ ok:true, login, lastSeen: db.users[login].lastSeen, online:true, hideLastSeen: !!db.users[login].hideLastSeen });
});

app.get('/presence', async (req,res)=>{
  const user = await requireAuth(req,res); if(!user) return;
  const login = cleanLogin(req.query.login || '');
  if(!login) return res.status(400).json({error:'login_required'});
  const exists = !!db.users[login];
  const u = db.users[login] || { login };
  res.json({
    login,
    display_name: u.display_name || login,
    profile_image_url: u.profile_image_url || '',
    online: isOnline(login),
    lastSeen: Number(u.lastSeen || 0) || 0,
    hideLastSeen: !!u.hideLastSeen,
    registered: exists
  });
});

app.get('/', (req,res)=> {
  res.type('html').send('<!doctype html><html><head><meta charset="utf-8"><title>TwChat API</title></head><body style="font-family:Arial;background:#0f0f12;color:#fff;padding:24px"><h2>TwChat API работает</h2><p>Это сервер (backend), а не сам сайт чата.</p><p>Сайт: <a href="https://twchat.surge.sh/" style="color:#b48cff">https://twchat.surge.sh/</a></p><p>Подключить сайт к этому серверу: <code>https://twchat.surge.sh/?api=' + req.protocol + '://' + req.get('host') + '</code></p><p>Проверка: <a href="/health" style="color:#b48cff">/health</a></p></body></html>');
});

app.get('/me', auth, (req,res)=> res.json({user:req.user}));

app.get('/bootstrap', auth, (req,res)=>{
  const login = req.user.login;
  const chats = Object.values(db.chats).filter(c => canSeeChat(c, login)).map(c => publicChat(c, login));
  // include dm chats where member
  const dmChats = Object.values(db.chats).filter(c => c.type==='dm' && (c.members||[]).includes(login)).map(c => publicChat(c, login));
  const all = {};
  [...chats, ...dmChats].forEach(c=>{ all[c.id]=c; });
  // last messages for member chats
  const messages = {};
  Object.values(all).forEach(c=>{
    if(c.type==='dm' || c.type==='group' || c.type==='channel'){
      // only include messages for chats the user is in / channels are public
      if(c.type==='channel' || c.type==='group' || (c.type==='dm' && (db.chats[c.id].members||[]).includes(login))){
        messages[c.id] = (db.messages[c.id]||[]).slice(-100);
      }
    }
  });
  res.json({
    user:req.user,
    chats:Object.values(all),
    messages,
    profilePhotos: Array.isArray((db.users[login]||{}).profilePhotos) ? db.users[login].profilePhotos : [],
    profilePosts: Array.isArray((db.users[login]||{}).profilePosts) ? db.users[login].profilePosts : [],
    games: {
      approved: approvedUserGames(),
      notices: (Array.isArray(db.gameNotices[cleanLogin(login)]) ? db.gameNotices[cleanLogin(login)] : []).slice(-100),
      submissions: isGameStaffLogin(login) ? (db.gameSubmissions||[]).slice().sort((a,b)=>(b.ts||0)-(a.ts||0)).slice(0,200).map(s=>publicGameSubmission(s, login)) : undefined
    }
  });
});

// ===== Games: submissions / moderation / reviews / notices =====
function isGameStaffLogin(login){
  const l = cleanLogin(login);
  if (!l) return false;
  if (isStaffLogin(l)) return true;
  return l === 'gerka43';
}
function safeText(v, max){ return String(v == null ? '' : v).trim().slice(0, max); }
function validGameAge(v){ return ['0+','6+','12+','16+','18+'].includes(String(v||'')); }
function cleanGameSubmission(raw, me, user){
  const name = safeText(raw && raw.name, 50);
  const desc = safeText(raw && raw.desc, 400); // ~100 words but store by chars safely
  const code = String(raw && raw.code || '').slice(0, 200000);
  const photo = (typeof (raw&&raw.photo) === 'string' && /^data:image\/(jpeg|jpg|png|webp|gif);base64,/.test(raw.photo) && raw.photo.length <= 900000) ? raw.photo : '';
  const sound = !!(raw && raw.sound);
  const sensitive = !!(raw && raw.sensitive);
  const paid = !!(raw && raw.paid);
  const age = sensitive ? '18+' : (validGameAge(raw && raw.age) ? String(raw.age) : '0+');
  return {
    id: uid('gsub'),
    ts: now(),
    name,
    desc,
    code,
    photo,
    sound,
    sensitive,
    paid,
    age,
    status: 'pending',
    reason: '',
    author: cleanLogin(me),
    authorName: safeText((user && user.display_name) || me, 60),
    authorAvatar: safeText((user && user.profile_image_url) || '', 500000)
  };
}
function publicGameSubmission(s, viewerLogin){
  const staff = isGameStaffLogin(viewerLogin);
  const mine = cleanLogin(viewerLogin) && cleanLogin(viewerLogin) === cleanLogin(s.author);
  const base = {
    id: s.id, ts: s.ts, name: s.name, desc: s.desc, photo: s.photo || '',
    sound: !!s.sound, sensitive: !!s.sensitive, paid: !!s.paid, age: s.age || '0+',
    status: s.status || 'pending', reason: s.reason || '',
    author: s.author, authorName: s.authorName || s.author, authorAvatar: s.authorAvatar || ''
  };
  if (staff || mine) base.code = s.code || '';
  return base;
}
function pushGameNotice(login, text){
  const l = cleanLogin(login); if(!l) return;
  db.gameNotices[l] = Array.isArray(db.gameNotices[l]) ? db.gameNotices[l] : [];
  const notice = { id: uid('gn'), ts: now(), text: safeText(text, 300), read:false };
  db.gameNotices[l].push(notice);
  if (db.gameNotices[l].length > 100) db.gameNotices[l] = db.gameNotices[l].slice(-100);
  try {
    for (const [ws, meta] of (typeof sockets !== 'undefined' ? sockets.entries() : [])) {
      if (ws.readyState !== 1) continue;
      if (cleanLogin(meta.login || '') === l) wsSend(ws, { type:'game_notice', notice });
    }
  } catch(e){}
}
function autoModerateGameSubmission(sub){
  const name = String((sub && sub.name) || '').toLowerCase();
  const desc = String((sub && sub.desc) || '').toLowerCase();
  const code = String((sub && sub.code) || '');
  const codeLow = code.toLowerCase();
  const text = (name + '\n' + desc + '\n' + codeLow).slice(0, 200000);

  const has = (arr) => arr.some(w => text.includes(w));
  const codeHas = (arr) => arr.some(w => codeLow.includes(w));

  const reasons = [];
  let age = sub && sub.sensitive ? '18+' : '3+';
  let block = false;

  // Hard blocks: malware/obfuscation/network abuse
  const hardBlock = [
    'document.cookie', 'localstorage.clear', 'indexeddb.delete', 'navigator.sendbeacon',
    'xmlhttprequest', 'new websocket', 'fetch(', 'while(true)', 'crypto.subtle',
    '<iframe', 'top.location', 'window.location=', 'location.href=', 'eval(', 'atob(', 'fromcharcode('
  ];
  const hardHits = hardBlock.filter(p => codeLow.includes(p));
  if (hardHits.length) {
    // fetch/xhr/websocket/iframe/redirect/eval can be risky for user-submitted games
    block = true;
    reasons.push('опасный или небезопасный код (' + hardHits.slice(0,3).join(', ') + ')');
  }

  // Adult / explicit
  const adult = ['порно','porn','sex','секс','эротик','nude','nudity','голая','голые','хентай','hentai','onlyfans','интим','18+'];
  if (has(adult) || !!(sub && sub.sensitive)) {
    age = '18+';
    reasons.push('контент 18+');
  }

  // Gambling / scams
  const gambling = ['казино','casino','ставк','betting','roulette','рулетк','слот','jackpot','джекпот'];
  if (has(gambling)) {
    age = (age === '18+') ? '18+' : '18+';
    block = true;
    reasons.push('азартные игры/ставки');
  }

  // Violence / horror / weapons
  const severeViolence = ['убийств','kill','gore','кровь','blood','расчлен','суицид','suicide','terror','террор','bomb','бомб'];
  const violence = ['война','war','weapon','оруж','стрелял','shoot','fight','драк','зомби','zombie','horror','ужас'];
  if (has(severeViolence)) {
    age = '18+';
    reasons.push('жестокий/опасный контент');
  } else if (has(violence)) {
    if (age === '3+') age = '12+';
    if (age === '6+') age = '12+';
    reasons.push('умеренное насилие/страшные темы');
  }

  // Hate / insults
  const hate = ['nazi','наци','расизм','rasist','негр оскорб','hate speech','экстремизм'];
  if (has(hate)) { block = true; reasons.push('оскорбительный/запрещённый контент'); }

  // Drugs/alcohol
  const drugs = ['наркот','drug','кокаин','героин','alcohol','алкогол','vodka','пиво'];
  if (has(drugs)) { if (age === '3+' || age === '6+') age = '16+'; reasons.push('упоминания запрещённых веществ/алкоголя'); }

  // Very short/empty low effort
  if (!String(sub.name||'').trim() || !String(sub.code||'').trim()) {
    block = true; reasons.push('неполная заявка');
  }

  // Code too huge / suspicious
  if (code.length > 300000) { block = true; reasons.push('слишком большой код'); }

  // If author marked sensitive, keep 18+.
  if (sub && sub.sensitive) age = '18+';

  // Age floor
  const allowedAges = ['3+','6+','12+','16+','18+'];
  if (!allowedAges.includes(age)) age = '3+';

  // Decision
  if (block) {
    return { status: 'rejected', reason: 'Автопроверка: ' + Array.from(new Set(reasons)).join('; ').slice(0,280), age };
  }
  // Allow clean/safe enough games
  const okReason = reasons.length ? ('Автопроверка: допущено (' + Array.from(new Set(reasons)).join('; ') + ')') : 'Автопроверка: нарушений не найдено';
  return { status: 'approved', reason: okReason.slice(0,280), age };
}

function applyAutoModerationForSubmission(sub){
  if (!db.gameAutoModeration || !db.gameAutoModeration.enabled) return null;
  const result = autoModerateGameSubmission(sub);
  sub.status = result.status;
  sub.reason = result.reason;
  sub.age = result.age || sub.age || '3+';
  sub.autoModerated = true;
  sub.updatedAt = now();
  if (sub.status === 'approved') {
    pushGameNotice(sub.author, 'Ваша игра опубликована автоматически (' + (sub.name||'Игра') + '). Возраст: ' + (sub.age||'3+'));
  } else if (sub.status === 'rejected') {
    pushGameNotice(sub.author, 'Ваша игра отклонена автопроверкой. Причина: ' + (sub.reason || 'Нарушение правил'));
  }
  return result;
}

function approvedUserGames(){
  return (db.gameSubmissions||[]).filter(s=>s && s.status==='approved').map(s=>({
    id: 'user_' + s.id,
    submissionId: s.id,
    name: s.name,
    thumb: s.photo || 'games/block_blast.png',
    description: s.desc || '',
    age: s.age || '0+',
    paid: !!s.paid,
    ads: !!s.paid,
    hasSoundtrack: !!s.sound,
    authorName: s.authorName || s.author || 'user',
    authorAvatar: s.authorAvatar || 'twitch.svg',
    authorLogin: s.author || '',
    code: s.code || '',
    userGame: true
  }));
}
function validReviewText(text){
  const t = safeText(text, 1200);
  const words = t ? t.split(/\s+/).filter(Boolean).length : 0;
  return { text: t, words };
}
function isBadReviewTextServer(text){
  const t = String(text||'').toLowerCase();
  const bad=['сука','бляд','хуй','пизд','еба','ёб','нахуй','мудак','гандон','пидор','идиот','тупой','урод','мраз','убью','сдохни','тварь','nigger','fuck','bitch','shit'];
  return bad.some(w=>t.includes(w));
}

app.get('/games/state', auth, (req,res)=>{
  const me = cleanLogin(req.user.login);
  const out = {
    ok:true,
    approved: approvedUserGames(),
    notices: (Array.isArray(db.gameNotices[me]) ? db.gameNotices[me] : []).slice(-100),
  };
  if (isGameStaffLogin(me)) {
    out.submissions = (db.gameSubmissions||[]).slice().sort((a,b)=>(b.ts||0)-(a.ts||0)).slice(0,200).map(s=>publicGameSubmission(s, me));
    out.autoModeration = !!(db.gameAutoModeration && db.gameAutoModeration.enabled);
  } else {
    out.mySubmissions = (db.gameSubmissions||[]).filter(s=>cleanLogin(s.author)===me).map(s=>publicGameSubmission(s, me));
  }
  res.json(out);
});

app.post('/games/submit', auth, (req,res)=>{
  const me = cleanLogin(req.user.login);
  const sub = cleanGameSubmission(req.body||{}, me, req.user);
  if (!sub.name) return res.status(400).json({error:'name required'});
  if (sub.name.split(/\s+/).filter(Boolean).length > 50) return res.status(400).json({error:'name too long'});
  if (sub.desc.split(/\s+/).filter(Boolean).length > 100) return res.status(400).json({error:'desc too long'});
  if (!sub.code) return res.status(400).json({error:'code required'});
  // basic dangerous check (flag but allow submit for moderation)
  const dangerous = /<script\s+src=|fetch\(|XMLHttpRequest|WebSocket|while\s*\(true\)|document\.cookie|localStorage\.clear|indexedDB|navigator\.sendBeacon/i.test(sub.code);
  sub.dangerous = !!dangerous;
  db.gameSubmissions.unshift(sub);
  if (db.gameSubmissions.length > 500) db.gameSubmissions = db.gameSubmissions.slice(0,500);

  const auto = applyAutoModerationForSubmission(sub);
  saveDb();
  if (auto) {
    try { broadcast({ type:'games_updated' }); } catch(e){}
  }
  res.json({ ok:true, submission: publicGameSubmission(sub, me), dangerous: !!dangerous, autoModerated: !!auto, autoResult: auto });
});

app.get('/games/submissions', auth, (req,res)=>{
  const me = cleanLogin(req.user.login);
  if (!isGameStaffLogin(me)) return res.status(403).json({error:'forbidden'});
  const list = (db.gameSubmissions||[]).slice().sort((a,b)=>(b.ts||0)-(a.ts||0)).slice(0,300).map(s=>publicGameSubmission(s, me));
  res.json({ ok:true, submissions: list, autoModeration: !!(db.gameAutoModeration && db.gameAutoModeration.enabled) });
});

app.get('/games/auto-moderation', auth, (req,res)=>{
  const me = cleanLogin(req.user.login);
  if (!isGameStaffLogin(me)) return res.status(403).json({error:'forbidden'});
  res.json({ ok:true, enabled: !!(db.gameAutoModeration && db.gameAutoModeration.enabled) });
});

app.post('/games/auto-moderation', auth, (req,res)=>{
  const me = cleanLogin(req.user.login);
  if (!isGameStaffLogin(me)) return res.status(403).json({error:'forbidden'});
  db.gameAutoModeration = db.gameAutoModeration && typeof db.gameAutoModeration === 'object' ? db.gameAutoModeration : { enabled:false };
  db.gameAutoModeration.enabled = !!(req.body && req.body.enabled);
  saveDb();
  res.json({ ok:true, enabled: !!db.gameAutoModeration.enabled });
});

app.post('/games/submissions/:id/approve', auth, (req,res)=>{
  const me = cleanLogin(req.user.login);
  if (!isGameStaffLogin(me)) return res.status(403).json({error:'forbidden'});
  const id = String(req.params.id||'');
  const sub = (db.gameSubmissions||[]).find(s=>s.id===id);
  if (!sub) return res.status(404).json({error:'not found'});
  sub.status = 'approved';
  sub.reason = '';
  sub.updatedAt = now();
  pushGameNotice(sub.author, 'Ваша игра одобрена! (' + (sub.name||'Игра') + ')');
  saveDb();
  try { broadcast({ type:'games_updated' }); } catch(e){}
  res.json({ ok:true, submission: publicGameSubmission(sub, me), game: approvedUserGames().find(g=>g.submissionId===id) || null });
});

app.post('/games/submissions/:id/reject', auth, (req,res)=>{
  const me = cleanLogin(req.user.login);
  if (!isGameStaffLogin(me)) return res.status(403).json({error:'forbidden'});
  const id = String(req.params.id||'');
  const sub = (db.gameSubmissions||[]).find(s=>s.id===id);
  if (!sub) return res.status(404).json({error:'not found'});
  sub.status = 'rejected';
  sub.reason = safeText(req.body && req.body.reason, 300) || 'Нарушение правил';
  sub.updatedAt = now();
  pushGameNotice(sub.author, 'Ваша игра не одобрена. Причина: ' + sub.reason);
  saveDb();
  res.json({ ok:true, submission: publicGameSubmission(sub, me) });
});

app.post('/games/submissions/:id/edit', auth, (req,res)=>{
  const me = cleanLogin(req.user.login);
  if (!isGameStaffLogin(me)) return res.status(403).json({error:'forbidden'});
  const id = String(req.params.id||'');
  const sub = (db.gameSubmissions||[]).find(s=>s.id===id);
  if (!sub) return res.status(404).json({error:'not found'});
  if (typeof req.body?.name === 'string') sub.name = safeText(req.body.name, 50) || sub.name;
  if (typeof req.body?.desc === 'string') sub.desc = safeText(req.body.desc, 400);
  if (typeof req.body?.age === 'string' && validGameAge(req.body.age)) sub.age = req.body.age;
  if (typeof req.body?.paid === 'boolean') sub.paid = req.body.paid;
  if (typeof req.body?.ads === 'boolean') sub.ads = req.body.ads;
  if (typeof req.body?.sound === 'boolean') sub.sound = req.body.sound;
  sub.updatedAt = now();
  saveDb();
  res.json({ ok:true, submission: publicGameSubmission(sub, me) });
});

app.get('/games/reviews', auth, (req,res)=>{
  const gameId = safeText(req.query.gameId, 120);
  if (!gameId) return res.status(400).json({error:'gameId required'});
  const list = Array.isArray(db.gameReviews[gameId]) ? db.gameReviews[gameId] : [];
  res.json({ ok:true, gameId, reviews: list.slice(-200) });
});

app.post('/games/reviews', auth, (req,res)=>{
  const me = cleanLogin(req.user.login);
  const gameId = safeText(req.body && req.body.gameId, 120);
  const stars = Math.max(1, Math.min(5, Math.round(Number(req.body && req.body.stars || 0))));
  const vr = validReviewText(req.body && req.body.text);
  if (!gameId) return res.status(400).json({error:'gameId required'});
  if (!stars) return res.status(400).json({error:'stars required'});
  if (!vr.text) return res.status(400).json({error:'text required'});
  if (vr.words > 200) return res.status(400).json({error:'too many words'});
  if (isBadReviewTextServer(vr.text)) {
    pushGameNotice(me, 'Ваш отзыв удалён за нарушение!');
    saveDb();
    return res.status(400).json({error:'moderation', message:'Ваш отзыв удалён за нарушение!'});
  }
  db.gameReviews[gameId] = Array.isArray(db.gameReviews[gameId]) ? db.gameReviews[gameId] : [];
  const review = {
    id: uid('gr'),
    ts: now(),
    stars,
    text: vr.text,
    name: safeText(req.user.display_name || me, 60),
    login: me,
    avatar: safeText(req.user.profile_image_url || '', 500000)
  };
  db.gameReviews[gameId].push(review);
  if (db.gameReviews[gameId].length > 500) db.gameReviews[gameId] = db.gameReviews[gameId].slice(-500);
  saveDb();
  try { broadcast({ type:'game_reviews_updated', gameId }); } catch(e){}
  res.json({ ok:true, review });
});

app.post('/games/notices/read', auth, (req,res)=>{
  const me = cleanLogin(req.user.login);
  const arr = Array.isArray(db.gameNotices[me]) ? db.gameNotices[me] : [];
  arr.forEach(n=>{ n.read = true; });
  db.gameNotices[me] = arr;
  saveDb();
  res.json({ ok:true });
});

// Profile photo publishing: visible to everyone who opens the user's profile
function validProfilePhoto(p){
  if(!p || typeof p !== 'object' || typeof p.url !== 'string') return false;
  return /^data:image\/(jpeg|jpg|png|webp|gif);base64,/.test(p.url) && p.url.length <= 600000;
}
app.get('/profile/photos', auth, (req,res)=>{
  const login = cleanLogin(req.query.login || req.user.login);
  const list = Array.isArray((db.users[login]||{}).profilePhotos) ? db.users[login].profilePhotos : [];
  res.json({ login, photos: list });
});
app.post('/profile/photos', auth, (req,res)=>{
  const me = req.user.login;
  const incoming = Array.isArray(req.body.photos) ? req.body.photos : (req.body.photo ? [req.body.photo] : []);
  const list = Array.isArray((db.users[me]||{}).profilePhotos) ? db.users[me].profilePhotos : [];
  const seen = new Set(list.map(p=>p && p.id));
  for(const p of incoming){
    if(!validProfilePhoto(p)) continue;
    const id = String(p.id||uid('p')).slice(0,48);
    if(seen.has(id)) continue;
    seen.add(id);
    list.unshift({ id, url:p.url, ts:Number(p.ts)||now() });
    if(list.length > 12) list.length = 12;
  }
  db.users[me] = Object.assign({}, db.users[me], { profilePhotos: list });
  saveDb();
  broadcast({ type:'profile_photos', login:me, photos:list });
  res.json({ login:me, photos:list });
});
app.delete('/profile/photos/:id', auth, (req,res)=>{
  const me = req.user.login;
  const id = String(req.params.id||'');
  const list = Array.isArray((db.users[me]||{}).profilePhotos) ? db.users[me].profilePhotos : [];
  const next = list.filter(p=>p && p.id !== id);
  db.users[me] = Object.assign({}, db.users[me], { profilePhotos: next });
  saveDb();
  broadcast({ type:'profile_photos', login:me, photos:next });
  res.json({ login:me, photos:next });
});

// Profile posts: title + photo + hashtags + visibility + likes/dislikes + comments
const POST_TAG_RE = /^#[a-zA-Zа-яА-ЯёЁ0-9_]{1,40}$/;
function validImageData(v){ return typeof v === 'string' && /^data:image\/(jpeg|jpg|png|webp|gif);base64,/.test(v) && v.length <= 900000; }
function normalizePostComment(c, me){
  if(!c || typeof c !== 'object') return null;
  const text = String(c.text||'').trim().slice(0,1000);
  const photo = validImageData(c.photo) ? c.photo : '';
  if(!text && !photo) return null;
  const reply = c.replyTo && typeof c.replyTo === 'object' ? {
    id: String(c.replyTo.id||'').slice(0,80),
    authorLogin: cleanLogin(c.replyTo.authorLogin||''),
    authorName: String(c.replyTo.authorName||'').slice(0,60)
  } : null;
  return {
    id: String(c.id||uid('c')).slice(0,80),
    authorLogin: cleanLogin(c.authorLogin||me||''),
    authorName: String(c.authorName||c.authorLogin||me||'user').slice(0,60),
    authorAvatar: typeof c.authorAvatar === 'string' ? c.authorAvatar.slice(0,500000) : '',
    text, photo, ts: Number(c.ts)||now(),
    likes: Array.isArray(c.likes) ? c.likes.map(cleanLogin).filter(Boolean).slice(0,500) : [],
    dislikes: Array.isArray(c.dislikes) ? c.dislikes.map(cleanLogin).filter(Boolean).slice(0,500) : [],
    replyTo: reply && reply.id ? reply : null
  };
}
function normalizeProfilePost(p, me){
  if(!p || typeof p !== 'object') return null;
  const title = String(p.title||'').trim().slice(0,120);
  const photo = validImageData(p.photo) ? p.photo : '';
  const hashtags = Array.isArray(p.hashtags) ? p.hashtags.filter(t=>typeof t==='string' && POST_TAG_RE.test(t)).slice(0,20) : [];
  const visibility = (p.visibility==='me' || p.visibility==='friends') ? p.visibility : 'all';
  const comments = Array.isArray(p.comments) ? p.comments.map(c=>normalizePostComment(c, me)).filter(Boolean).slice(-200) : [];
  if(!title && !photo && !hashtags.length && !comments.length) return null;
  return {
    id: String(p.id||uid('post')).slice(0,80),
    title, photo, hashtags, visibility,
    ts: Number(p.ts)||now(),
    likes: Array.isArray(p.likes) ? p.likes.map(cleanLogin).filter(Boolean).slice(0,1000) : [],
    dislikes: Array.isArray(p.dislikes) ? p.dislikes.map(cleanLogin).filter(Boolean).slice(0,1000) : [],
    comments
  };
}
function getUserPosts(login){
  const list = Array.isArray((db.users[login]||{}).profilePosts) ? db.users[login].profilePosts : [];
  return list.map(p=>normalizeProfilePost(p, login)).filter(Boolean).slice(0,30);
}
function setUserPosts(login, list){
  db.users[login] = Object.assign({}, db.users[login]||{}, { profilePosts: list.slice(0,30) });
}
function canSeePost(viewer, owner, post){
  const v = post.visibility || 'all';
  if (v === 'all') return true;
  if (viewer === owner) return true;
  if (v === 'friends') {
    const ownerFriends = Array.isArray((db.users[owner]||{}).friends) ? (db.users[owner].friends) : [];
    return ownerFriends.map(cleanLogin).includes(viewer);
  }
  return false;
}
function publicPost(post){ return post; }
app.get('/profile/posts', auth, (req,res)=>{
  const owner = cleanLogin(req.query.login || req.user.login);
  const me = req.user.login;
  const posts = getUserPosts(owner).filter(p=>canSeePost(me, owner, p));
  res.json({ login: owner, posts });
});
app.post('/profile/posts', auth, (req,res)=>{
  const me = req.user.login;
  const post = normalizeProfilePost(req.body.post || req.body, me);
  if(!post) return res.status(400).json({error:'bad_post'});
  const list = getUserPosts(me);
  const idx = list.findIndex(p=>p.id===post.id);
  if(idx >= 0){
    const prev = list[idx];
    post.ts = prev.ts || post.ts;
    post.likes = Array.from(new Set((prev.likes||[]).concat(post.likes||[])));
    post.dislikes = Array.from(new Set((prev.dislikes||[]).concat(post.dislikes||[])));
    const byId = {};
    (prev.comments||[]).concat(post.comments||[]).forEach(c=>{ if(c&&c.id) byId[c.id]=c; });
    post.comments = Object.keys(byId).map(k=>byId[k]).sort((a,b)=>(a.ts||0)-(b.ts||0)).slice(-200);
    list[idx] = post;
  } else {
    list.unshift(post);
  }
  setUserPosts(me, list);
  saveDb();
  broadcast({ type:'profile_posts', login:me, posts:list });
  res.json({ login:me, posts:list, post });
});
app.delete('/profile/posts/:id', auth, (req,res)=>{
  const me = req.user.login;
  const id = String(req.params.id||'');
  const list = getUserPosts(me).filter(p=>p.id !== id);
  setUserPosts(me, list);
  saveDb();
  broadcast({ type:'profile_posts', login:me, posts:list });
  res.json({ login:me, posts:list });
});
app.post('/profile/posts/:id/reaction', auth, (req,res)=>{
  const owner = cleanLogin(req.body.login || req.query.login || '');
  const me = req.user.login;
  const id = String(req.params.id||'');
  const kind = req.body.kind === 'dislike' ? 'dislike' : 'like';
  const list = getUserPosts(owner);
  const post = list.find(p=>p.id===id);
  if(!post) return res.status(404).json({error:'not_found'});
  if(!canSeePost(me, owner, post)) return res.status(403).json({error:'forbidden'});
  const likes = new Set(post.likes||[]);
  const dislikes = new Set(post.dislikes||[]);
  if(kind==='like'){ if(likes.has(me)) likes.delete(me); else { likes.add(me); dislikes.delete(me); } }
  else { if(dislikes.has(me)) dislikes.delete(me); else { dislikes.add(me); likes.delete(me); } }
  post.likes = Array.from(likes); post.dislikes = Array.from(dislikes);
  setUserPosts(owner, list); saveDb();
  broadcast({ type:'profile_posts', login:owner, posts:list });
  res.json({ ok:true, post, posts:list });
});
app.post('/profile/posts/:id/comments', auth, (req,res)=>{
  const owner = cleanLogin(req.body.login || req.query.login || '');
  const me = req.user.login;
  const id = String(req.params.id||'');
  const list = getUserPosts(owner);
  const post = list.find(p=>p.id===id);
  if(!post) return res.status(404).json({error:'not_found'});
  if(!canSeePost(me, owner, post)) return res.status(403).json({error:'forbidden'});
  const c = normalizePostComment(Object.assign({}, req.body.comment||req.body, {
    authorLogin: me,
    authorName: req.user.display_name || me,
    authorAvatar: req.user.profile_image_url || ''
  }), me);
  if(!c) return res.status(400).json({error:'bad_comment'});
  post.comments = (post.comments||[]).concat(c).slice(-200);
  setUserPosts(owner, list); saveDb();
  broadcast({ type:'profile_posts', login:owner, posts:list });
  res.json({ ok:true, post, comment:c, posts:list });
});
app.post('/profile/posts/:id/comments/:cid/reaction', auth, (req,res)=>{
  const owner = cleanLogin(req.body.login || req.query.login || '');
  const me = req.user.login;
  const id = String(req.params.id||'');
  const cid = String(req.params.cid||'');
  const kind = req.body.kind === 'dislike' ? 'dislike' : 'like';
  const list = getUserPosts(owner);
  const post = list.find(p=>p.id===id);
  if(!post) return res.status(404).json({error:'not_found'});
  if(!canSeePost(me, owner, post)) return res.status(403).json({error:'forbidden'});
  const c = (post.comments||[]).find(x=>x.id===cid);
  if(!c) return res.status(404).json({error:'comment_not_found'});
  const likes = new Set(c.likes||[]);
  const dislikes = new Set(c.dislikes||[]);
  if(kind==='like'){ if(likes.has(me)) likes.delete(me); else { likes.add(me); dislikes.delete(me); } }
  else { if(dislikes.has(me)) dislikes.delete(me); else { dislikes.add(me); likes.delete(me); } }
  c.likes = Array.from(likes); c.dislikes = Array.from(dislikes);
  setUserPosts(owner, list); saveDb();
  broadcast({ type:'profile_posts', login:owner, posts:list });
  res.json({ ok:true, post, posts:list });
});
app.post('/profile/reports', auth, (req,res)=>{
  const report = {
    id: uid('rep'),
    ts: now(),
    from: req.user.login,
    target: cleanLogin(req.body.target||''),
    reason: String(req.body.reason||'').slice(0,120),
    text: String(req.body.text||'').trim().slice(0,2000)
  };
  if(!report.target || !report.text) return res.status(400).json({error:'bad_report'});
  db.reports = Array.isArray(db.reports) ? db.reports : [];
  db.reports.unshift(report);
  if(db.reports.length > 500) db.reports.length = 500;
  saveDb();
  res.json({ ok:true, report });
});

app.get('/users/search', auth, async (req,res)=>{
  const q = cleanLogin(req.query.q||'');
  const out = [];
  // local known users
  for(const u of Object.values(db.users)){
    const l = cleanLogin(u.login);
    if(!q || l.includes(q) || String(u.display_name||'').toLowerCase().includes(String(req.query.q||'').toLowerCase())) {
      out.push({ login:l, display_name:u.display_name||l, profile_image_url:u.profile_image_url||'' });
    }
  }
  // twitch exact/lookup best-effort
  try{
    const token = (req.headers.authorization||'').slice(7);
    if(q){
      const r = await fetch('https://api.twitch.tv/helix/search/channels?query='+encodeURIComponent(q)+'&first=10', { headers:{'Client-ID':TWITCH_CLIENT_ID,'Authorization':'Bearer '+token}});
      if(r.ok){ const j=await r.json(); (j.data||[]).forEach(ch=> out.push({ login:cleanLogin(ch.broadcaster_login), display_name:ch.display_name, profile_image_url:ch.thumbnail_url||'' })); }
      if(/^[a-z0-9_]{2,25}$/.test(q)){
        const r2 = await fetch('https://api.twitch.tv/helix/users?login='+encodeURIComponent(q), { headers:{'Client-ID':TWITCH_CLIENT_ID,'Authorization':'Bearer '+token}});
        if(r2.ok){ const j2=await r2.json(); (j2.data||[]).forEach(u=> out.unshift({ login:cleanLogin(u.login), display_name:u.display_name||u.login, profile_image_url:u.profile_image_url||'' })); }
      }
    }
  }catch{}
  const seen=new Set();
  res.json({items: out.filter(u=>{ const k=cleanLogin(u.login); if(!k||seen.has(k)) return false; seen.add(k); return true; }).slice(0,20)});
});

app.get('/communities/search', auth, (req,res)=>{
  const q = String(req.query.q||'').trim().toLowerCase().replace(/^@/,'');
  const type = req.query.type === 'group' ? 'group' : 'channel';
  const items = Object.values(db.chats).filter(c=>c.type===type).filter(c=>{
    if(!q) return true;
    const hay = [c.name,c.username,c.owner,c.description].map(v=>String(v||'').toLowerCase()).join(' ');
    return hay.includes(q);
  }).map(c => publicChat(c, req.user.login)).slice(0,50);
  res.json({items});
});

app.post('/dm/open', auth, (req,res)=>{
  const me = req.user.login;
  const peer = cleanLogin(req.body.login||'');
  if(!peer) return res.status(400).json({error:'bad_login'});
  if(peer===me) return res.status(400).json({error:'self'});
  let chat = Object.values(db.chats).find(c=>c.type==='dm' && c.members.includes(me) && c.members.includes(peer));
  const peerUser = Object.assign({ login:peer, display_name:req.body.display_name||peer, profile_image_url:req.body.avatar||'' }, db.users[peer]||{});
  if(req.body.display_name) peerUser.display_name = String(req.body.display_name).slice(0,60);
  if(req.body.avatar) peerUser.profile_image_url = String(req.body.avatar).slice(0,500000);
  db.users[peer] = peerUser;
  if(!chat){
    chat = { id: uid('dm'), type:'dm', name: peerUser.display_name || peer, username: peer, avatar: peerUser.profile_image_url || '', description:'', owner:'', admins:[], members:[me,peer].sort(), createdAt:now(), updatedAt:now() };
    db.chats[chat.id]=chat;
    db.messages[chat.id]=db.messages[chat.id]||[];
    saveDb();
  } else {
    chat.name = chat.name && String(chat.name).toLowerCase() !== 'dm' ? chat.name : (peerUser.display_name || peer);
    chat.username = chat.username || peer;
    chat.avatar = chat.avatar && chat.avatar !== 'twitch.svg' ? chat.avatar : (peerUser.profile_image_url || '');
    saveDb();
  }
  res.json({chat: publicChat(chat, me), messages: (db.messages[chat.id]||[]).slice(-100), peer: peerUser });
});

app.post('/communities/create', auth, (req,res)=>{
  const me = req.user.login;
  const type = req.body.type === 'group' ? 'group' : 'channel';
  const name = String(req.body.name||'').trim().slice(0,60);
  const username = cleanLogin(req.body.username||name).slice(0,30);
  if(!name || !username) return res.status(400).json({error:'bad'});
  const exists = Object.values(db.chats).some(c=> (c.type==='group'||c.type==='channel') && cleanLogin(c.username)===username);
  if(exists) return res.status(409).json({error:'exists'});
  const chat = { id: uid(type), type, name, username, avatar:String(req.body.avatar||''), description:String(req.body.description||'').slice(0,500), owner:me, admins:[], members:[me], subscribers: type==='channel' ? [me] : [], restricted: type==='group' ? false : undefined, createdAt:now(), updatedAt:now() };
  db.chats[chat.id]=chat; db.messages[chat.id]=[];
  saveDb();
  broadcast({ type:'chat_created', chat: publicChat(chat, me) });
  res.json({chat: publicChat(chat, me)});
});

app.post('/communities/join', auth, (req,res)=>{
  const me=req.user.login; const chat=db.chats[req.body.chatId];
  if(!chat || (chat.type!=='group'&&chat.type!=='channel')) return res.status(404).json({error:'not_found'});
  chat.members = Array.from(new Set([...(chat.members||[]), me]));
  chat.updatedAt=now(); saveDb();
  res.json({chat: publicChat(chat, me), messages:(db.messages[chat.id]||[]).slice(-100)});
});

app.post('/communities/subscribe', auth, (req,res)=>{
  const me = req.user.login;
  const chat = db.chats[req.body.chatId];
  if(!chat || (chat.type!=='group' && chat.type!=='channel')) return res.status(404).json({error:'not_found'});
  const join = req.body.join !== false;
  const listName = chat.type === 'channel' ? 'subscribers' : 'members';
  chat[listName] = Array.isArray(chat[listName]) ? chat[listName] : [];
  if(join){
    chat[listName] = Array.from(new Set([...chat[listName], me]));
    if(chat.type==='channel') chat.members = Array.isArray(chat.members) ? Array.from(new Set([...chat.members, me])) : chat.members;
  } else {
    chat[listName] = chat[listName].filter(function(x){ return x !== me; });
    if(chat.type==='channel' && Array.isArray(chat.members)) chat.members = chat.members.filter(function(x){ return x !== me; });
  }
  chat.updatedAt = now();
  saveDb();
  const pub = publicChat(chat, me);
  broadcast({ type:'chat_updated', chat: pub });
  res.json({ chat: pub });
});

app.post('/messages/send', auth, (req,res)=>{
  const me=req.user.login; const chat=db.chats[req.body.chatId];
  if(!chat) return res.status(404).json({error:'not_found'});
  if(!canPost(chat, me)) return res.status(403).json({error:'forbidden'});
  const text = String(req.body.text||'').trim();
  const attachment = req.body.attachment && typeof req.body.attachment==='object' ? {
    name:String(req.body.attachment.name||'file').slice(0,120),
    url:String(req.body.attachment.url||'').slice(0,500000),
    kind:String(req.body.attachment.kind||'file').slice(0,20)
  } : null;
  const poll = req.body.poll && typeof req.body.poll==='object' ? {
    title: String(req.body.poll.title||'').slice(0,120),
    options: (Array.isArray(req.body.poll.options)?req.body.poll.options:[]).slice(0,8).map(function(o){ return String(o||'').slice(0,200); }),
    cover: String(req.body.poll.cover||'').slice(0,300000),
    revote: req.body.poll.revote !== false,
    multi: !!req.body.poll.multi,
    votes: (req.body.poll.votes && typeof req.body.poll.votes==='object') ? req.body.poll.votes : {},
    createdBy: me
  } : null;
  const giveaway = req.body.giveaway && typeof req.body.giveaway==='object' ? {
    title: String(req.body.giveaway.title||'').slice(0,120),
    prize: String(req.body.giveaway.prize||'').slice(0,120),
    cover: String(req.body.giveaway.cover||'').slice(0,300000),
    showParticipants: req.body.giveaway.showParticipants !== false,
    showWinner: req.body.giveaway.showWinner !== false,
    winnersCount: Math.max(1, Math.min(3, Number(req.body.giveaway.winnersCount||1)||1)),
    endsAt: String(req.body.giveaway.endsAt||'').slice(0,40),
    buttonText: String(req.body.giveaway.buttonText||'Участвовать').slice(0,40),
    buttonColor: String(req.body.giveaway.buttonColor||'#4a8dff').slice(0,20),
    participants: [],
    winners: [],
    closed: false,
    createdBy: me
  } : null;
  if(!text && !attachment && !poll && !giveaway) return res.status(400).json({error:'empty'});
  const msg = { id: uid('m'), chatId:chat.id, from:'user', authorLogin:me, authorName:req.user.display_name||me, authorAvatar:req.user.profile_image_url||'', text:text.slice(0,4000), ts:now(), attachment, replyTo:req.body.replyTo||null, reactions:{like:[],dislike:[]}, views:[cleanLogin(me)], poll: poll, giveaway: giveaway };

  if (poll && Array.isArray(poll.options) && poll.options.length < 2) return res.status(400).json({error:'poll_options'});
  if (poll && !poll.title) return res.status(400).json({error:'poll_title'});
  if (giveaway && (!giveaway.title || !giveaway.prize || !giveaway.cover || !giveaway.endsAt)) return res.status(400).json({error:'giveaway_invalid'});
  db.messages[chat.id]=db.messages[chat.id]||[];
  db.messages[chat.id].push(msg);
  if(db.messages[chat.id].length>500) db.messages[chat.id]=db.messages[chat.id].slice(-500);
  chat.updatedAt=now(); saveDb();
  broadcast({ type:'message', chatId:chat.id, message:msg });
  res.json({message:msg});
});

app.post('/messages/react', auth, (req,res)=>{
  const me=req.user.login; const chat=db.chats[req.body.chatId];
  if(!chat || !canSeeChat(chat, me)) return res.status(404).json({error:'not_found'});
  const list = db.messages[chat.id] || [];
  const msg = list.find(function(m){ return m && m.id === req.body.messageId; });
  if(!msg) return res.status(404).json({error:'message_not_found'});
  const kind = req.body.kind === 'dislike' ? 'dislike' : 'like';
  msg.reactions = msg.reactions && typeof msg.reactions === 'object' ? msg.reactions : { like: [], dislike: [] };
  msg.reactions.like = Array.isArray(msg.reactions.like) ? msg.reactions.like : [];
  msg.reactions.dislike = Array.isArray(msg.reactions.dislike) ? msg.reactions.dislike : [];
  const was = msg.reactions[kind].includes(me);
  msg.reactions.like = msg.reactions.like.filter(function(x){ return x !== me; });
  msg.reactions.dislike = msg.reactions.dislike.filter(function(x){ return x !== me; });
  if(!was) msg.reactions[kind].push(me);
  saveDb();
  broadcast({ type:'message_reaction', chatId: chat.id, messageId: msg.id, reactions: msg.reactions });
  res.json({ ok:true, reactions: msg.reactions });
});

app.post('/messages/view', auth, (req,res)=>{
  const me=cleanLogin(req.user.login); const chat=db.chats[req.body.chatId];
  if(!chat || !canSeeChat(chat, me)) return res.status(404).json({error:'not_found'});
  const ids = Array.isArray(req.body.messageIds) ? req.body.messageIds.slice(0,200) : (req.body.messageId ? [req.body.messageId] : []);
  const list = db.messages[chat.id] || [];
  const changed = [];
  ids.forEach(function(id){
    const msg = list.find(function(m){ return m && m.id === id; });
    if(!msg) return;
    msg.views = Array.isArray(msg.views) ? msg.views.map(cleanLogin).filter(Boolean) : [];
    if (!msg.views.includes(me)) {
      msg.views.push(me);
      changed.push({ id: msg.id, views: msg.views, viewsCount: msg.views.length });
    }
  });
  if (changed.length) {
    saveDb();
    broadcast({ type:'message_views', chatId: chat.id, items: changed });
  }
  res.json({ ok:true, changed });
});

app.post('/messages/giveaway/join', auth, (req,res)=>{
  const me=req.user.login; const chat=db.chats[req.body.chatId];
  if(!chat || !canSeeChat(chat, me)) return res.status(404).json({error:'not_found'});
  const list = db.messages[chat.id] || [];
  const msg = list.find(function(m){ return m && m.id === req.body.messageId; });
  if(!msg || !msg.giveaway) return res.status(404).json({error:'not_found'});
  msg.giveaway.participants = Array.isArray(msg.giveaway.participants) ? msg.giveaway.participants.map(cleanLogin).filter(Boolean) : [];
  msg.giveaway.winners = Array.isArray(msg.giveaway.winners) ? msg.giveaway.winners.map(cleanLogin).filter(Boolean) : [];
  const nowTs = Date.now();
  const endTs = Date.parse(msg.giveaway.endsAt || '') || 0;
  if(!msg.giveaway.closed && endTs && nowTs >= endTs){
    msg.giveaway.closed = true;
    const pool = msg.giveaway.participants.slice();
    const winners=[]; const need = Math.max(1, Math.min(3, Number(msg.giveaway.winnersCount||1)||1));
    while(pool.length && winners.length < need){
      const i = Math.floor(Math.random()*pool.length);
      winners.push(pool.splice(i,1)[0]);
    }
    msg.giveaway.winners = winners;
  }
  if(msg.giveaway.closed) {
    saveDb();
    broadcast({ type:'giveaway_update', chatId: chat.id, messageId: msg.id, giveaway: msg.giveaway });
    return res.json({ ok:true, giveaway: msg.giveaway, closed:true });
  }
  const login = cleanLogin(me);
  if(login && !msg.giveaway.participants.includes(login)) msg.giveaway.participants.push(login);
  saveDb();
  broadcast({ type:'giveaway_update', chatId: chat.id, messageId: msg.id, giveaway: msg.giveaway });
  res.json({ ok:true, giveaway: msg.giveaway });
});


app.post('/messages/giveaway/resolve', auth, (req,res)=>{
  const me=req.user.login; const chat=db.chats[req.body.chatId];
  if(!chat || !canSeeChat(chat, me)) return res.status(404).json({error:'not_found'});
  const list = db.messages[chat.id] || [];
  const msg = list.find(function(m){ return m && m.id === req.body.messageId; });
  if(!msg || !msg.giveaway) return res.status(404).json({error:'not_found'});
  msg.giveaway.participants = Array.isArray(msg.giveaway.participants) ? msg.giveaway.participants.map(cleanLogin).filter(Boolean) : [];
  msg.giveaway.winners = Array.isArray(msg.giveaway.winners) ? msg.giveaway.winners.map(cleanLogin).filter(Boolean) : [];
  const nowTs = Date.now();
  const endTs = Date.parse(msg.giveaway.endsAt || '') || 0;
  if(!msg.giveaway.closed && endTs && nowTs >= endTs){
    const pool = msg.giveaway.participants.slice();
    const winners=[]; const need = Math.max(1, Math.min(3, Number(msg.giveaway.winnersCount||1)||1));
    while(pool.length && winners.length < need){
      const i = Math.floor(Math.random()*pool.length);
      winners.push(pool.splice(i,1)[0]);
    }
    msg.giveaway.winners = winners;
    msg.giveaway.closed = true;
    saveDb();
    broadcast({ type:'giveaway_update', chatId: chat.id, messageId: msg.id, giveaway: msg.giveaway });
  }
  res.json({ ok:true, giveaway: msg.giveaway });
});
app.post('/messages/giveaway/close', auth, (req,res)=>{
  const me=req.user.login; const chat=db.chats[req.body.chatId];
  if(!chat || !canSeeChat(chat, me)) return res.status(404).json({error:'not_found'});
  const list = db.messages[chat.id] || [];
  const msg = list.find(function(m){ return m && m.id === req.body.messageId; });
  if(!msg || !msg.giveaway) return res.status(404).json({error:'not_found'});
  // allow owner/admin or creator to close early
  const login = cleanLogin(me);
  const staff = isAdmin(login) || chat.owner===login || (Array.isArray(chat.admins)&&chat.admins.includes(login)) || msg.authorLogin===login;
  if(!staff) return res.status(403).json({error:'forbidden'});
  msg.giveaway.participants = Array.isArray(msg.giveaway.participants) ? msg.giveaway.participants.map(cleanLogin).filter(Boolean) : [];
  if(!msg.giveaway.closed){
    const pool = msg.giveaway.participants.slice();
    const winners=[]; const need = Math.max(1, Math.min(3, Number(msg.giveaway.winnersCount||1)||1));
    while(pool.length && winners.length < need){
      const i = Math.floor(Math.random()*pool.length);
      winners.push(pool.splice(i,1)[0]);
    }
    msg.giveaway.winners = winners;
    msg.giveaway.closed = true;
  }
  saveDb();
  broadcast({ type:'giveaway_update', chatId: chat.id, messageId: msg.id, giveaway: msg.giveaway });
  res.json({ ok:true, giveaway: msg.giveaway });
});
app.post('/messages/poll/vote', auth, (req,res)=>{
  const me=req.user.login; const chat=db.chats[req.body.chatId];
  if(!chat || !canSeeChat(chat, me)) return res.status(404).json({error:'not_found'});
  const list = db.messages[chat.id] || [];
  const msg = list.find(function(m){ return m && m.id === req.body.messageId; });
  if(!msg || !msg.poll) return res.status(404).json({error:'poll_not_found'});
  const idx = Number(req.body.optionIndex);
  if(!Number.isInteger(idx) || idx < 0) return res.status(400).json({error:'bad_option'});
  const poll = msg.poll;
  poll.votes = poll.votes && typeof poll.votes === 'object' ? poll.votes : {};
  const cur = Array.isArray(poll.votes[me]) ? poll.votes[me].slice() : [];
  if (poll.revote === false && cur.length) return res.status(403).json({error:'revote_disabled'});
  if (poll.multi) {
    const i = cur.indexOf(idx);
    if (i === -1) cur.push(idx); else cur.splice(i,1);
  } else {
    if (cur.length === 1 && cur[0] === idx) { if (poll.revote !== false) cur.length = 0; }
    else cur.splice(0, cur.length, idx);
  }
  poll.votes[me] = cur;
  msg.poll = poll;
  saveDb();
  broadcast({ type:'poll_vote', chatId:chat.id, messageId:msg.id, poll: publicPollForClient(poll) });
  res.json({ ok:true, poll: publicPollForClient(poll) });
});

app.get('/messages', auth, (req,res)=>{
  const me=req.user.login; const chat=db.chats[req.query.chatId];
  if(!chat || !canSeeChat(chat, me)) return res.status(404).json({error:'not_found'});
  if(chat.type==='dm' && !(chat.members||[]).includes(me)) return res.status(403).json({error:'forbidden'});
  res.json({messages:(db.messages[chat.id]||[]).slice(-200)});
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });
const sockets = new Map(); // ws -> {login}

function wsSend(ws, data){ try{ ws.send(JSON.stringify(data)); }catch{} }
function broadcast(data){
  for(const [ws,meta] of sockets.entries()){
    if(ws.readyState!==1) continue;
    try{
      if(data.type==='message'){
        const chat=db.chats[data.chatId];
        if(!chat) continue;
        if(chat.type==='dm' && !(chat.members||[]).includes(meta.login)) continue;
        const payload = (chat.type==='dm')
          ? Object.assign({}, data, { chat: publicChat(chat, meta.login) })
          : data;
        ws.send(JSON.stringify(payload));
        continue;
      }
      if((data.type==='chat_created' || data.type==='chat_updated') && data.chat){
        const chat=db.chats[data.chat.id];
        if(chat && chat.type==='dm'){
          if(!(chat.members||[]).includes(meta.login)) continue;
          ws.send(JSON.stringify(Object.assign({}, data, { chat: publicChat(chat, meta.login) })));
          continue;
        }
      }
      ws.send(JSON.stringify(data));
    }catch{}
  }
}

wss.on('connection', (ws)=>{
  ws.on('message', async (raw)=>{
    let data; try{ data=JSON.parse(String(raw)); }catch{ return; }
    if(data.type==='auth'){
      try{
        const user = await twitchUserFromToken(String(data.token||''));
        db.users[user.login] = { ...(db.users[user.login]||{}), ...user, lastSeen: now() }; saveDb();
        const prev = sockets.get(ws);
        if (prev && prev.login) markOnline(prev.login, -1);
        markOnline(user.login, 1);
        sockets.set(ws,{login:user.login});
        ws.userLogin = user.login;
        wsSend(ws,{type:'auth_ok', user});
      }catch{ wsSend(ws,{type:'auth_error'}); }
    }
  });
  ws.on('close', ()=> { const meta=sockets.get(ws); if(meta && meta.login) markOnline(meta.login, -1); sockets.delete(ws); });
});

function publicPollForClient(poll){
  if(!poll) return poll;
  return { title:poll.title, options:poll.options, cover:poll.cover, revote:poll.revote, multi:poll.multi, votes:poll.votes || {}, createdBy:poll.createdBy || '', totalVotes: Object.keys(poll.votes||{}).reduce(function(n,k){ return n + (Array.isArray(poll.votes[k])?poll.votes[k].length:0); },0) };
}
function isStaffLogin(login){
  const l = cleanLogin(login);
  if (l === 'miseven15') return true;
  // also allow admins from official channel record if any
  const off = db.chats['community:official-twchats'];
  if (off && Array.isArray(off.admins) && off.admins.map(cleanLogin).includes(l)) return true;
  return false;
}
function publicSupportThread(t){
  return {
    id: t.id,
    userLogin: t.userLogin || '',
    userName: t.userName || t.userLogin || '',
    userAvatar: t.userAvatar || '',
    staffLogin: t.staffLogin || 'miseven15',
    status: t.status || 'new',
    messages: Array.isArray(t.messages) ? t.messages.slice(-200) : [],
    reply: t.reply || '',
    reason: t.reason || '',
    unreadForUser: Number(t.unreadForUser||0),
    unreadForStaff: Number(t.unreadForStaff||0),
    ts: t.ts || now(),
    updatedAt: t.updatedAt || t.ts || now()
  };
}
function getOrCreateSupportThread(login, user){
  const l = cleanLogin(login);
  let t = db.support.threads[l];
  if(!t){
    t = {
      id: uid('support'),
      userLogin: l,
      userName: (user && (user.display_name||user.name)) || l,
      userAvatar: (user && (user.profile_image_url||user.avatar)) || '',
      staffLogin: 'miseven15',
      status: 'new',
      messages: [],
      reply: '',
      reason: '',
      unreadForUser: 0,
      unreadForStaff: 0,
      ts: now(),
      updatedAt: now()
    };
    db.support.threads[l] = t;
    saveDb();
  } else {
    // refresh profile
    if (user) {
      if (user.display_name) t.userName = user.display_name;
      if (user.profile_image_url) t.userAvatar = user.profile_image_url;
    }
  }
  return t;
}

app.get('/support', async (req,res) => {
  const user = await requireAuth(req,res); if(!user) return;
  const me = cleanLogin(user.login);
  const staff = isStaffLogin(me);
  if (staff) {
    const threads = Object.values(db.support.threads).sort((a,b)=>(b.updatedAt||b.ts||0)-(a.updatedAt||a.ts||0)).map(publicSupportThread);
    // mark nothing automatically; client manages
    return res.json({ threads, staff:true });
  }
  const t = getOrCreateSupportThread(me, user);
  // when user opens, unreadForUser cleared by client action via /support/read
  res.json({ threads:[publicSupportThread(t)], staff:false });
});

app.post('/support/message', async (req,res) => {
  const user = await requireAuth(req,res); if(!user) return;
  const me = cleanLogin(user.login);
  const staff = isStaffLogin(me);
  const text = String(req.body.text||'').trim().slice(0,500);
  const attachment = req.body.attachment && typeof req.body.attachment === 'object' ? req.body.attachment : null;
  if(!text && !attachment) return res.status(400).json({error:'empty'});

  let thread;
  let from = 'user';
  if (staff) {
    const threadId = String(req.body.threadId||'');
    thread = Object.values(db.support.threads).find(t=>t.id===threadId) || null;
    if(!thread) return res.status(404).json({error:'thread not found'});
    from = 'staff';
  } else {
    thread = getOrCreateSupportThread(me, user);
    from = 'user';
  }

  const msg = { id: uid('sm'), from, text, ts: now() };
  if (attachment && (attachment.data || attachment.url)) {
    msg.attachment = {
      kind: String(attachment.kind||'file'),
      name: String(attachment.name||'file').slice(0,120),
      type: String(attachment.type||''),
      data: typeof attachment.data === 'string' ? attachment.data.slice(0, 500000) : '',
      url: typeof attachment.url === 'string' ? attachment.url.slice(0, 2000) : ''
    };
  }
  thread.messages = Array.isArray(thread.messages) ? thread.messages : [];
  thread.messages.push(msg);
  thread.status = 'pending';
  thread.reply = '';
  thread.reason = '';
  thread.updatedAt = now();
  if (from === 'user') thread.unreadForStaff = Number(thread.unreadForStaff||0) + 1;
  else thread.unreadForUser = Number(thread.unreadForUser||0) + 1;
  db.support.threads[cleanLogin(thread.userLogin)] = thread;
  saveDb();

  // notify connected staff/user via ws
  for (const [ws, meta] of sockets.entries()) {
    if (ws.readyState !== 1) continue;
    const l = cleanLogin(meta.login || '');
    if (l === cleanLogin(thread.userLogin) || isStaffLogin(l)) {
      wsSend(ws, { type:'support_update', thread: publicSupportThread(thread) });
    }
  }

  res.json({ ok:true, thread: publicSupportThread(thread) });
});

app.post('/support/status', async (req,res) => {
  const user = await requireAuth(req,res); if(!user) return;
  const me = cleanLogin(user.login);
  if (!isStaffLogin(me)) return res.status(403).json({error:'forbidden'});
  const threadId = String(req.body.threadId||'');
  const thread = Object.values(db.support.threads).find(t=>t.id===threadId) || null;
  if(!thread) return res.status(404).json({error:'thread not found'});
  const status = String(req.body.status||'');
  if (!['resolved','rejected','pending','new','review'].includes(status)) return res.status(400).json({error:'bad status'});
  thread.status = status;
  if (status === 'resolved') thread.reply = String(req.body.reply||'').slice(0,1000);
  if (status === 'rejected') thread.reason = String(req.body.reason||'').slice(0,1000);
  thread.updatedAt = now();
  thread.unreadForUser = Number(thread.unreadForUser||0) + 1;
  db.support.threads[cleanLogin(thread.userLogin)] = thread;
  saveDb();
  for (const [ws, meta] of sockets.entries()) {
    if (ws.readyState !== 1) continue;
    const l = cleanLogin(meta.login || '');
    if (l === cleanLogin(thread.userLogin) || isStaffLogin(l)) {
      wsSend(ws, { type:'support_update', thread: publicSupportThread(thread) });
    }
  }
  res.json({ ok:true, thread: publicSupportThread(thread) });
});

app.post('/support/read', async (req,res) => {
  const user = await requireAuth(req,res); if(!user) return;
  const me = cleanLogin(user.login);
  const staff = isStaffLogin(me);
  const threadId = String(req.body.threadId||'');
  const thread = Object.values(db.support.threads).find(t=>t.id===threadId) || (staff ? null : getOrCreateSupportThread(me, user));
  if(!thread) return res.status(404).json({error:'thread not found'});
  if (staff) thread.unreadForStaff = 0;
  else if (cleanLogin(thread.userLogin) === me) thread.unreadForUser = 0;
  else return res.status(403).json({error:'forbidden'});
  thread.updatedAt = now();
  db.support.threads[cleanLogin(thread.userLogin)] = thread;
  saveDb();
  res.json({ok:true});
});

// Official TwChats channel intentionally not auto-created (removed by request).
// Also purge any existing official twchats channel records.
(function purgeOfficial(){
  let changed=false;
  for (const [id,c] of Object.entries(db.chats||{})) {
    const uname = cleanLogin(c && (c.username||c.login||''));
    const name = String(c && c.name || '').trim().toLowerCase();
    if (id==='community:official-twchats' || (c && c.type==='channel' && (uname==='twchats' || name==='twchats' || name==='twchats official'))) {
      delete db.chats[id];
      delete db.messages[id];
      changed=true;
    }
  }
  if (changed) saveDb();
})();

server.listen(PORT, ()=> console.log('TwChat server listening on '+PORT));
