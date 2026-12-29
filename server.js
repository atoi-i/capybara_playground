// 水豚遊戲間伺服器：送網頁、轉傳對戰狀態、保存排行榜
const http = require('http'), fs = require('fs'), path = require('path'), os = require('os');
const { createHash } = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 28080; // 避開 Windows 會自動分配掉的埠
const DATA = process.env.DATA_DIR || path.join(__dirname, 'data');
const FILE = path.join(DATA, 'scores.json');
const DB_URL = process.env.DATABASE_URL; // 有設定就把排行榜存到 Postgres，沒有就存檔案

/* ---------- 網頁：只送這幾個檔案 ---------- */
const PUB = {
  '/': ['index.html', 'text/html; charset=utf-8'],
  '/net.js': ['net.js', 'text/javascript; charset=utf-8'],
  '/preview.png': ['preview.png', 'image/png'], // 連結預覽圖
};
const server = http.createServer((req, res) => {
  const f = PUB[req.url.split('?')[0]];
  if (!f || !['GET', 'HEAD'].includes(req.method)) { res.writeHead(404); return res.end('Not found'); }
  fs.readFile(path.join(__dirname, 'public', f[0]), (e, b) => {
    if (e) { res.writeHead(500); return res.end('Error'); }
    res.writeHead(200, { 'Content-Type': f[1], 'Cache-Control': 'no-cache', 'X-Content-Type-Options': 'nosniff' });
    res.end(req.method === 'HEAD' ? undefined : b);
  });
});

/* ---------- 排行榜：每位玩家一筆 {name, s:{遊戲:分數}, t:{遊戲:時間}} ---------- */
// 分數由瀏覽器計算，這裡只擋明顯不合理的數字
const MAX = { rope: 5000, milk: 40000, fish: 10000, robot: 7200, dance: 50000, burger: 50000, climb: 10000, jet: 200000 };
let rows = new Map();
if (!DB_URL) try { rows = new Map(Object.entries(JSON.parse(fs.readFileSync(FILE, 'utf8')))); }
catch (e) {
  if (e.code !== 'ENOENT') { // 檔案壞掉時留一份備份，不直接蓋掉
    console.error('排行榜讀取失敗：', e.message);
    try { fs.copyFileSync(FILE, FILE + '.bad-' + Date.now()); } catch {}
  }
}
let timer = null;
function write() {
  clearTimeout(timer); timer = null;
  try {
    fs.mkdirSync(DATA, { recursive: true });
    fs.writeFileSync(FILE + '.tmp', JSON.stringify(Object.fromEntries(rows)));
    fs.renameSync(FILE + '.tmp', FILE);
  } catch (e) { console.error('排行榜存檔失敗：', e.message); }
}
/* 資料庫：每次只送有變動的玩家；分數只會往上更新，新舊伺服器同時在跑也不會互相蓋掉 */
let pool = null, writing = null;
const dirty = new Set();
if (DB_URL) {
  pool = new (require('pg').Pool)({ connectionString: DB_URL, max: 2, connectionTimeoutMillis: 10000, query_timeout: 10000 });
  pool.on('error', e => console.error('資料庫連線中斷：', e.message)); // 閒置連線被關掉時不要讓伺服器跟著停
}
async function load() {
  try {
    await pool.query('CREATE TABLE IF NOT EXISTS capy_players (id text PRIMARY KEY, name text NOT NULL)');
    await pool.query('CREATE TABLE IF NOT EXISTS capy_scores (id text, game text, score integer NOT NULL, at bigint NOT NULL, PRIMARY KEY (id, game))');
    const { rows: db } = await pool.query('SELECT s.id, s.game, s.score, s.at, p.name FROM capy_scores s JOIN capy_players p ON p.id = s.id');
    const seen = new Set();
    for (const x of db) {
      const r = rows.get(x.id) || { name: x.name, s: {}, t: {} };
      if (x.score > (r.s[x.game] || 0)) { r.s[x.game] = x.score; r.t[x.game] = Number(x.at); }
      rows.set(x.id, r); seen.add(x.id);
    }
    for (const id of seen) { const r = rows.get(id); all({ t: 'row', id, row: { s: r.s, t: r.t }, name: r.name }); }
    console.log('排行榜已從資料庫載入，共 ' + seen.size + ' 位玩家。');
  } catch (e) { console.error('資料庫讀取失敗，10 秒後再試：', e.message); setTimeout(load, 10000); }
}
async function flush() {
  const ids = [...dirty]; dirty.clear();
  try {
    for (const id of ids) {
      const r = rows.get(id); if (!r) continue;
      const g = Object.keys(r.s);
      await pool.query('INSERT INTO capy_players VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET name = excluded.name', [id, r.name]);
      await pool.query('INSERT INTO capy_scores SELECT $1, * FROM unnest($2::text[], $3::int[], $4::bigint[]) ON CONFLICT (id, game) DO UPDATE SET score = excluded.score, at = excluded.at WHERE excluded.score > capy_scores.score',
        [id, g, g.map(k => r.s[k]), g.map(k => r.t[k])]);
    }
    return true;
  } catch (e) {
    for (const id of ids) dirty.add(id);
    console.error('資料庫存檔失敗，稍後再試：', e.message); return false;
  }
}
function save(id) {
  if (!pool) { timer ??= setTimeout(write, 500); return; }
  dirty.add(id); kick(500);
}
function kick(ms) {
  timer ??= setTimeout(async () => {
    writing = flush(); const ok = await writing; writing = null; timer = null;
    if (dirty.size) kick(ok ? 500 : 5000);
  }, ms);
}

/* ---------- 連線 ---------- */
const hash = s => createHash('sha256').update(s).digest('hex').slice(0, 20);
const cleanName = s => [...String(s ?? '').replace(/[\p{C}\p{Zl}\p{Zp}]/gu, '').trim()].slice(0, 12).join('') || '無名水豚';
const okKey = s => typeof s === 'string' && /^[0-9a-f]{32}$/.test(s);
const peers = new Map(); // peer -> {ws, peer, by, name, room, presence}
const tell = (ws, m) => { if (ws.readyState === 1) ws.send(JSON.stringify(m)); };
const all = (m, room) => { for (const p of peers.values()) if (room === undefined || p.room === room) tell(p.ws, m); };
const pub = p => ({ peer: p.peer, by: p.by, presence: p.presence });

// 給朋友用的區網網址，略過虛擬網卡
function lan() {
  const a = [];
  for (const [n, l] of Object.entries(os.networkInterfaces())) {
    if (/vethernet|vmware|virtualbox|wsl|docker|hyper-v/i.test(n)) continue;
    for (const i of l) if (i.family === 'IPv4' && !i.internal && !i.address.startsWith('169.254.')) a.push(`http://${i.address}:${PORT}`);
  }
  return a;
}

const wss = new WebSocketServer({
  server, path: '/ws', maxPayload: 8192,
  verifyClient: ({ origin, req }) => { try { return new URL(origin).host === req.headers.host; } catch { return false; } },
});
wss.on('connection', (ws, req) => {
  let me = null, budget = 80, at = Date.now();
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  const hello = setTimeout(() => { if (!me) ws.close(); }, 5000);

  ws.on('message', raw => {
    const now = Date.now();
    budget = Math.min(80, budget + (now - at) / 1000 * 40); at = now;
    if (--budget < 0) return ws.close(1008, 'too fast');
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;

    if (m.t === 'hello' && !me) {
      if (!okKey(m.token) || !okKey(m.tab)) return ws.close(1008, 'bad hello');
      // 公開的 id 是密鑰的雜湊，別人看得到 id 也不能冒用
      const peer = hash('tab' + m.tab), old = peers.get(peer);
      me = { ws, peer, by: hash('user' + m.token), name: cleanName(m.name), room: /^[A-Z0-9]{4,8}$/.test(m.room) ? m.room : '', presence: {} };
      if (old) old.ws.terminate();
      peers.set(peer, me);
      const r = rows.get(me.by);
      if (r && r.name !== me.name) { r.name = me.name; save(me.by); }
      const names = {};
      for (const [id, x] of rows) names[id] = x.name;
      for (const p of peers.values()) names[p.by] = p.name;
      const here = [...peers.values()].filter(p => p.room === me.room);
      const local = /^(::1|127\.|::ffff:127\.)/.test(req.socket.remoteAddress || '') && /^(localhost|127\.)/.test(req.headers.host || '');
      tell(ws, { t: 'hi', peer, by: me.by, names, peers: here.map(pub), lan: local ? lan() : [],
        rows: Object.fromEntries([...rows].map(([id, x]) => [id, { s: x.s, t: x.t }])) });
      all({ t: 'name', id: me.by, name: me.name });
      for (const p of here) if (p !== me) tell(p.ws, { t: 'peer', p: pub(me) });
      return;
    }
    if (!me) return;

    if (m.t === 'presence' && m.p && typeof m.p === 'object' && !Array.isArray(m.p)) {
      me.presence = m.p;
      all({ t: 'peer', p: pub(me) }, me.room);
    } else if (m.t === 'view' && typeof m.to === 'string' && m.v && typeof m.v === 'object') {
      // 對戰畫面只轉給對手一個人；對方網路塞住時直接丟掉，不要越積越多
      const q = peers.get(m.to);
      if (q && q !== me && q.room === me.room && q.ws.bufferedAmount < 32768) tell(q.ws, { t: 'view', from: me.peer, v: m.v });
    } else if (m.t === 'name') {
      me.name = cleanName(m.name);
      for (const p of peers.values()) if (p.by === me.by) p.name = me.name;
      const r = rows.get(me.by); if (r) { r.name = me.name; save(me.by); }
      all({ t: 'name', id: me.by, name: me.name });
    } else if (m.t === 'score') {
      const r = rows.get(me.by) || { name: me.name, s: {}, t: {} };
      let ch = false;
      for (const [g, v] of Object.entries(m.s && typeof m.s === 'object' ? m.s : {}))
        if (Object.hasOwn(MAX, g) && Number.isInteger(v) && v > 0 && v <= MAX[g] && v > (r.s[g] || 0)) { r.s[g] = v; r.t[g] = now; ch = true; }
      if (ch) { rows.set(me.by, r); save(me.by); all({ t: 'row', id: me.by, row: { s: r.s, t: r.t }, name: r.name }); }
      tell(ws, { t: 'ack', n: m.n });
    }
  });

  ws.on('close', () => {
    clearTimeout(hello);
    if (me && peers.get(me.peer) === me) { peers.delete(me.peer); all({ t: 'left', peer: me.peer }, me.room); }
  });
});
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); } }, 10000);

for (const s of ['SIGINT', 'SIGTERM']) process.on(s, async () => {
  if (!pool) { if (timer) write(); }
  else { await writing; if (dirty.size) await flush(); } // 平台重新部署前會先通知，把還沒存的存完
  process.exit(0);
});
const fail = e => { console.error(e.code === 'EADDRINUSE' ? `${PORT} 埠已被占用，遊戲可能已經開著了。` : e.message); process.exit(1); };
server.on('error', fail); wss.on('error', fail);
server.listen(PORT, '0.0.0.0', () => {
  console.log('水豚遊戲間開好了！\n  這台電腦： http://localhost:' + PORT);
  for (const u of lan()) console.log('  手機、朋友（同一個 Wi-Fi）： ' + u);
  console.log('關掉這個視窗，遊戲就會停止。');
  if (pool) load();
});
