/* TEMIR BLOCK — сервер складского учёта.
   Вся логика остатков живёт здесь: браузер только просит провести операцию,
   а склад пересчитывается внутри транзакции, поэтому одновременные продажи
   трёх менеджеров не могут затереть друг друга. */
const express = require('express');
const crypto = require('crypto');
const path = require('path');
const fs = require('fs');
const { CATALOG } = require('./catalog.js');

const PORT = process.env.PORT || 3000;
const SECRET = process.env.SESSION_SECRET || crypto.randomBytes(32).toString('hex');
const DAY = 86400e3;
if (!process.env.SESSION_SECRET)
  console.warn('[warn] SESSION_SECRET не задан — после перезапуска все менеджеры будут входить заново.');

/* ---------- справочник ---------- */
const PRICES = {};
CATALOG.forEach(p => { PRICES[p.id] = { unit: p.unit, colors: {} };
  p.colors.forEach(([c, price]) => PRICES[p.id].colors[c] = price); });
const round2 = n => Math.round(n * 100) / 100;
const sku = (id, c) => id + '|' + c;

function blank() {
  return { managers: [
      { id: 'm1', name: 'Менеджер 1', pin: '1111' },
      { id: 'm2', name: 'Менеджер 2', pin: '2222' },
      { id: 'm3', name: 'Менеджер 3', pin: '3333' }],
    stock: {}, history: [] };
}

/* ---------- хранилище: Postgres на Railway, файл при локальном запуске ---------- */
let store;
async function initStore() {
  if (process.env.DATABASE_URL) {
    const { Pool } = require('pg');
    const url = process.env.DATABASE_URL;
    const internal = /\.railway\.internal/.test(url);   /* внутренняя сеть Railway — TLS не нужен */
    const pool = new Pool({ connectionString: url, max: 5,
      ssl: (process.env.PGSSL === 'off' || internal) ? false : { rejectUnauthorized: false } });
    await pool.query(`CREATE TABLE IF NOT EXISTS warehouse (
        id int PRIMARY KEY, version bigint NOT NULL DEFAULT 1,
        data jsonb NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())`);
    await pool.query('INSERT INTO warehouse (id, version, data) VALUES (1, 1, $1) ON CONFLICT (id) DO NOTHING',
      [JSON.stringify(blank())]);
    store = {
      kind: 'postgres',
      async read() {
        const r = await pool.query('SELECT version, data FROM warehouse WHERE id = 1');
        return { version: Number(r.rows[0].version), data: r.rows[0].data };
      },
      /* транзакция со строчной блокировкой: две операции не наложатся */
      async change(fn) {
        const c = await pool.connect();
        try {
          await c.query('BEGIN');
          const r = await c.query('SELECT version, data FROM warehouse WHERE id = 1 FOR UPDATE');
          const data = r.rows[0].data, version = Number(r.rows[0].version) + 1;
          const out = fn(data);
          await c.query('UPDATE warehouse SET data = $1, version = $2, updated_at = now() WHERE id = 1',
            [JSON.stringify(data), version]);
          await c.query('COMMIT');
          return { version, data, out };
        } catch (e) { await c.query('ROLLBACK').catch(() => {}); throw e; }
        finally { c.release(); }
      }
    };
    console.log('[store] Postgres подключён');
  } else {
    const file = path.join(__dirname, 'data', 'warehouse.json');
    fs.mkdirSync(path.dirname(file), { recursive: true });
    if (!fs.existsSync(file)) fs.writeFileSync(file, JSON.stringify({ version: 1, data: blank() }));
    let chain = Promise.resolve();
    const readSync = () => JSON.parse(fs.readFileSync(file, 'utf8'));
    store = {
      kind: 'file',
      async read() { return readSync(); },
      change(fn) { /* операции выстроены в очередь — гонок нет */
        const run = () => { const s = readSync(); const out = fn(s.data); s.version++;
          fs.writeFileSync(file, JSON.stringify(s)); return { version: s.version, data: s.data, out }; };
        chain = chain.then(run, run);
        return chain;
      }
    };
    console.log('[store] Локальный файл ' + file + ' (на Railway подключите Postgres)');
  }
}

/* ---------- токены ---------- */
const sign = s => crypto.createHmac('sha256', SECRET).update(s).digest('base64url');
function makeToken(id) { const body = id + '.' + (Date.now() + 30 * DAY); return body + '.' + sign(body); }
function readToken(t) {
  if (!t) return null;
  const i = t.lastIndexOf('.');
  const body = t.slice(0, i), sig = t.slice(i + 1);
  if (sig !== sign(body)) return null;
  const [id, exp] = body.split('.');
  if (!exp || Number(exp) < Date.now()) return null;
  return id;
}

/* ---------- витрина данных: коды входа наружу не отдаём ---------- */
const publicData = d => ({
  managers: d.managers.map(m => ({ id: m.id, name: m.name })),
  stock: d.stock, history: d.history });

/* ---------- операции ---------- */
function applyOp(d, me, op) {
  const now = new Date().toISOString();
  const newId = () => Date.now() + '-' + crypto.randomBytes(3).toString('hex');

  if (op.kind === 'sale' || op.kind === 'in' || op.kind === 'set') {
    const cat = PRICES[op.pid];
    if (!cat) throw httpErr(400, 'Неизвестный товар');
    if (!(op.color in cat.colors)) throw httpErr(400, 'Неизвестный цвет');
    const qty = round2(Number(op.qty));
    if (!isFinite(qty) || qty < 0) throw httpErr(400, 'Некорректное количество');
    if (qty === 0 && op.kind !== 'set') throw httpErr(400, 'Укажите количество');
    const k = sku(op.pid, op.color);
    const cur = d.stock[k] || 0;
    if (op.kind === 'sale' && qty > cur && !op.allowNegative)
      throw httpErr(409, 'На складе уже только ' + cur + '. Обновите остаток и повторите.');
    const delta = op.kind === 'sale' ? -qty : (op.kind === 'set' ? round2(qty - cur) : qty);
    const price = op.kind === 'sale'
      ? (op.price == null || op.price === '' ? cat.colors[op.color] : round2(Number(op.price)))
      : cat.colors[op.color];
    if (!isFinite(price) || price < 0) throw httpErr(400, 'Некорректная цена');
    d.stock[k] = round2(cur + delta);
    d.history.unshift({ id: newId(), ts: now, uid: me.id, uname: me.name, type: op.kind,
      pid: op.pid, color: op.color, qty: op.kind === 'set' ? qty : round2(Math.abs(delta)),
      delta, unit: cat.unit, price, sum: op.kind === 'sale' ? round2(qty * price) : 0,
      note: String(op.note || '').slice(0, 120) });
    if (d.history.length > 5000) d.history.length = 5000;
    return { ok: true };
  }

  if (op.kind === 'undo') {
    const e = d.history.find(x => x.id === op.id);
    if (!e) throw httpErr(409, 'Запись уже отменил другой менеджер');
    const k = sku(e.pid, e.color);
    d.stock[k] = round2((d.stock[k] || 0) - e.delta);
    d.history = d.history.filter(x => x.id !== op.id);
    return { ok: true };
  }

  if (op.kind === 'profile') {
    const m = d.managers.find(x => x.id === me.id);
    const name = String(op.name || '').trim().slice(0, 30);
    if (!name) throw httpErr(400, 'Имя не может быть пустым');
    m.name = name;
    if (op.pin) {
      if (!/^\d{4,6}$/.test(String(op.pin))) throw httpErr(400, 'Код — от 4 до 6 цифр');
      m.pin = String(op.pin);
    }
    d.history.forEach(h => { if (h.uid === m.id) h.uname = m.name; });
    return { ok: true };
  }

  if (op.kind === 'clearHistory') { d.history = []; return { ok: true }; }
  if (op.kind === 'zeroStock')   { d.stock = {};   return { ok: true }; }
  if (op.kind === 'reset')       { d.stock = {}; d.history = []; return { ok: true }; }
  throw httpErr(400, 'Неизвестная операция');
}
function httpErr(code, msg) { const e = new Error(msg); e.status = code; return e; }

/* ---------- HTTP ---------- */
const app = express();
app.disable('x-powered-by');
app.set('trust proxy', 1);   /* за прокси Railway, чтобы видеть реальный IP */
app.use(express.json({ limit: '256kb' }));
app.use(express.static(path.join(__dirname, 'public'), { maxAge: '1h',
  setHeaders: (res, f) => { if (f.endsWith('.html')) res.setHeader('Cache-Control', 'no-cache'); } }));
app.get('/catalog.js', (_, res) => res.sendFile(path.join(__dirname, 'catalog.js')));
app.get('/healthz', (_, res) => res.json({ ok: true, store: store && store.kind }));

const tries = new Map(); /* защита от подбора кода */
app.post('/api/login', async (req, res, next) => {
  try {
    const ip = req.ip || 'x';
    const t = tries.get(ip) || { n: 0, until: 0 };
    if (t.until > Date.now()) return res.status(429).json({ error: 'Слишком много попыток, подождите минуту' });
    const { id, pin } = req.body || {};
    const { version, data } = await store.read();
    const m = data.managers.find(x => x.id === id);
    if (!m || String(pin) !== m.pin) {
      t.n++; if (t.n >= 6) { t.until = Date.now() + 60e3; t.n = 0; }
      tries.set(ip, t);
      return res.status(401).json({ error: 'Код не подошёл' });
    }
    tries.delete(ip);
    res.json({ token: makeToken(m.id), me: { id: m.id, name: m.name }, version, data: publicData(data) });
  } catch (e) { next(e); }
});

app.get('/api/managers', async (_, res, next) => {
  try { const { data } = await store.read();
    res.json(data.managers.map(m => ({ id: m.id, name: m.name }))); } catch (e) { next(e); }
});

async function auth(req, res, next) {
  try {
    const id = readToken((req.get('authorization') || '').replace(/^Bearer /, ''));
    if (!id) return res.status(401).json({ error: 'Нужно войти заново' });
    const { data } = await store.read();
    const m = data.managers.find(x => x.id === id);
    if (!m) return res.status(401).json({ error: 'Нужно войти заново' });
    req.me = { id: m.id, name: m.name };
    next();
  } catch (e) { next(e); }
}

app.get('/api/state', auth, async (req, res, next) => {
  try {
    const { version, data } = await store.read();
    if (req.query.v && Number(req.query.v) === version)
      return res.json({ version, unchanged: true, me: req.me });
    res.json({ version, data: publicData(data), me: req.me });
  } catch (e) { next(e); }
});

app.post('/api/op', auth, async (req, res, next) => {
  try {
    const r = await store.change(d => applyOp(d, req.me, req.body || {}));
    const me = r.data.managers.find(m => m.id === req.me.id);
    res.json({ version: r.version, data: publicData(r.data), me: { id: me.id, name: me.name } });
  } catch (e) { next(e); }
});

app.use((err, _req, res, _next) => {
  if (!err.status) console.error(err);
  res.status(err.status || 500).json({ error: err.status ? err.message : 'Ошибка на сервере' });
});

initStore()
  .then(() => app.listen(PORT, '0.0.0.0', () => console.log('TEMIR BLOCK склад слушает порт ' + PORT)))
  .catch(e => { console.error('Не удалось подключить хранилище:', e); process.exit(1); });
