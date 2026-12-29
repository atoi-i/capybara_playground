/* 連線層：遊戲本體透過 window.claude.use('db' | 'user' | 'room') 取用排行榜、暱稱和對戰連線，
   這裡用自己的伺服器提供同樣的介面。 */
{
const $ = i => document.getElementById(i);
const get = k => { try { return localStorage.getItem(k); } catch { return null; } };
const put = (k, v) => { try { localStorage.setItem(k, v); } catch {} };
const key = () => [...crypto.getRandomValues(new Uint8Array(16))].map(b => b.toString(16).padStart(2, '0')).join('');

let token = get('capy-token'); if (!/^[0-9a-f]{32}$/.test(token)) put('capy-token', token = key());
let name = get('capy-name'); if (!name) put('capy-name', name = '水豚' + (100 + Math.random() * 900 | 0));
const tab = key(), room = (new URLSearchParams(location.search).get('r') || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
const inRoom = room.length >= 4 ? room : '';

let ws, on = false, wait = 500, uid = null, peer = null, lan = [], mine = {}, n = 0;
let rows = {}, names = {}, list = [];
const rowFns = [], docFns = [], peerFns = [], viewFns = [], acks = new Map();
let ready; const hi = new Promise(r => ready = r);
const meta = { fromCache: false };
const wrap = p => ({ ...p, kind: 'viewer', isMe: p.by === uid, sameTab: p.peer === peer, guest: false });
const drawRows = () => { const s = { metadata: meta, docs: Object.entries(rows).map(([id, r]) => ({ id, data: () => r })) }; rowFns.forEach(f => f(s)); };
const drawDoc = () => { const r = rows[uid], s = { metadata: meta, exists: !!r, data: () => r }; docFns.forEach(f => f(s)); };
const drawPeers = () => peerFns.forEach(f => f({ peers: list }));
const send = m => { if (!on) return false; ws.send(JSON.stringify(m)); return true; };

function connect() {
  ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/ws');
  ws.onopen = () => ws.send(JSON.stringify({ t: 'hello', token, tab, name, room: inRoom }));
  ws.onmessage = e => {
    const m = JSON.parse(e.data);
    if (m.t === 'hi') {
      on = true; wait = 500; uid = m.by; peer = m.peer; rows = m.rows; names = m.names; lan = m.lan; list = m.peers.map(wrap);
      if (Object.keys(mine).length) send({ t: 'presence', p: mine });
      ready(); drawRows(); drawDoc(); drawPeers(); status();
    } else if (m.t === 'peer') {
      const p = wrap(m.p), i = list.findIndex(x => x.peer === p.peer);
      list = i < 0 ? [...list, p] : list.map((x, k) => k === i ? p : x); drawPeers();
    } else if (m.t === 'left') { list = list.filter(p => p.peer !== m.peer); drawPeers(); }
    else if (m.t === 'view') viewFns.forEach(f => f(m.from, m.v));
    else if (m.t === 'name') { names[m.id] = m.name; window.claude.onName?.(m.id, m.name); }
    else if (m.t === 'row') { rows = { ...rows, [m.id]: m.row }; names[m.id] = m.name; drawRows(); if (m.id === uid) drawDoc(); }
    else if (m.t === 'ack') { acks.get(m.n)?.(); acks.delete(m.n); }
  };
  ws.onclose = () => {
    on = false; list = list.filter(p => p.sameTab); drawPeers(); status();
    setTimeout(connect, wait); wait = Math.min(5000, wait * 1.6);
  };
}

const score = d => new Promise((ok, no) => {
  const id = ++n; if (!send({ t: 'score', n: id, s: d.s })) return no(new Error('offline'));
  const t = setTimeout(() => { acks.delete(id); no(new Error('timeout')); }, 6000);
  acks.set(id, () => { clearTimeout(t); ok(); });
});
const api = {
  db: {
    collection: () => ({ onSnapshot(f) { rowFns.push(f); drawRows(); } }),
    doc: () => ({ set: score, update: score, onSnapshot(f) { docFns.push(f); drawDoc(); } }),
  },
  user: {
    id: async () => uid, can: async () => true,
    profiles: async ids => Object.fromEntries(ids.map(i => [i, { name: names[i] || '' }])),
  },
  room: {
    peers: () => list, connected: () => on,
    onPeers(f) { peerFns.push(f); f({ peers: list }); },
    view: (to, v) => { if (on && ws.bufferedAmount < 16384) send({ t: 'view', to, v }); }, onView(f) { viewFns.push(f); },
    presence: async p => { mine = { ...mine, ...p }; send({ t: 'presence', p: mine }); },
  },
};
window.claude = { use: async k => { await hi; return api[k] || null; } };

/* ---------- 暱稱與房間 ---------- */
const say = s => { $('ms').textContent = s; };
const status = () => { $('net').textContent = on ? '' : '連不上伺服器，正在重試…'; };
/* 第一次來先問名字；之後在大廳按「改名字」 */
const nd = $('nd');
let first = !get('capy-named') && /^水豚\d{3}$/.test(name);
const showName = () => { $('wn').textContent = name; };
const setName = v => { if (v !== name) { name = v; put('capy-name', v); send({ t: 'name', name: v }); } showName(); };
function askName() {
  $('np').textContent = (first && inRoom ? '朋友邀請你到房間 ' + inRoom + '。' : '') + '對手和排行榜會看到這個名字。';
  $('nick').value = first ? '' : name; $('ne').textContent = '';
  $('ny').textContent = first ? '開始玩' : '改好了'; $('nx').textContent = first ? '跳過，先叫我' + name : '取消';
  nd.showModal(); $('nick').focus(); $('nick').select();
}
$('nf').onsubmit = e => {
  e.preventDefault();
  const v = [...$('nick').value.replace(/[\p{C}\p{Zl}\p{Zp}]/gu, '').trim()].slice(0, 12).join('');
  if (!v) { $('ne').textContent = '還沒打名字喔。'; return $('nick').focus(); }
  setName(v); nd.close();
};
$('nick').oninput = () => { $('ne').textContent = ''; };
$('nx').onclick = () => nd.close();
nd.onclose = () => { first = false; put('capy-named', '1'); };
$('ren').onclick = askName;
showName(); if (first) askName();
$('out').hidden = !!inRoom; $('in').hidden = !inRoom; $('rc').textContent = inRoom;
const label = () => { $('go').textContent = $('code').value.trim() ? '進入房間' : '建立房間'; };
$('code').oninput = label; label();
$('out').onsubmit = e => {
  e.preventDefault();
  let c = $('code').value.toUpperCase().replace(/[^A-Z0-9]/g, '');
  if (!$('code').value.trim()) c = [...crypto.getRandomValues(new Uint8Array(5))].map(b => 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'[b % 31]).join('');
  if (c.length < 4 || c.length > 8) return say('房間代碼是 4 到 8 個英文字母或數字。');
  location.search = '?r=' + c;
};
$('leave').onclick = () => { location.href = location.pathname; };
$('inv').onclick = async () => {
  // 在主機上用 localhost 開的話，邀請連結要換成朋友連得到的區網網址
  const u = (lan[0] || location.origin) + '/?r=' + inRoom;
  let ok = false;
  try { await navigator.clipboard.writeText(u); ok = true; }
  catch { // 區網的 http 網址不能用新版剪貼簿
    const t = document.createElement('textarea'); t.value = u; t.style.cssText = 'position:fixed;opacity:0'; document.body.append(t); t.select();
    try { ok = document.execCommand('copy'); } catch {} t.remove();
  }
  say((ok ? '已複製：' : '請複製這個連結：') + u);
};
/* 換頁時馬上離線，不然瀏覽器暫存的舊頁面會變成留在大廳的幽靈玩家；按上一頁回來時重新載入 */
addEventListener('pagehide', () => ws.close());
addEventListener('pageshow', e => { if (e.persisted) location.reload(); });
connect();
}
