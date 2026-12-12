'use strict';
/**
 * SMM Store — server (one file, no npm packages)
 * ------------------------------------------------------------------
 * Needs Node.js 22.13 or newer (uses the built-in node:sqlite database).
 *
 * Environment variables (set them in your hosting dashboard):
 *   PROVIDER_API_URL    Provider API address, usually ends with /api/v2     (required)
 *   PROVIDER_API_KEY    Your API key from the provider                       (required)
 *   ADMIN_PASSWORD      Password for the /admin panel, 10+ characters        (required)
 *   DATA_DIR            Folder for the database, must be a persistent volume (optional)
 *   TELEGRAM_BOT_TOKEN  Telegram bot token for alerts                        (optional)
 *   TELEGRAM_CHAT_ID    Your Telegram chat id for alerts                     (optional)
 *   POLL_SECONDS        How often order statuses are checked (default 120)   (optional)
 *   SYNC_HOURS          How often services and prices are synced (default 6) (optional)
 */

// Keep the logs clean: hide the one-time "SQLite is experimental" notice.
const originalEmitWarning = process.emitWarning;
process.emitWarning = function (warning, ...args) {
  const type = typeof args[0] === 'string' ? args[0] : args[0] && args[0].type;
  if (type === 'ExperimentalWarning' && String(warning).includes('SQLite')) return;
  return originalEmitWarning.call(process, warning, ...args);
};

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const zlib = require('node:zlib');
const { promisify } = require('node:util');
const { DatabaseSync } = require('node:sqlite');

const scrypt = promisify(crypto.scrypt);

// ===================================================================
// Configuration
// ===================================================================
const env = process.env;
const PORT = Number(env.PORT) || 3000;
const PROVIDER_URL = (env.PROVIDER_API_URL || '').trim();
const PROVIDER_KEY = (env.PROVIDER_API_KEY || '').trim();
const ADMIN_PASSWORD = env.ADMIN_PASSWORD || '';
const ADMIN_ENABLED = ADMIN_PASSWORD.length >= 10;
const DATA_DIR = env.DATA_DIR || env.RAILWAY_VOLUME_MOUNT_PATH || path.join(__dirname, 'data');
const ON_RAILWAY = !!(env.RAILWAY_PROJECT_ID || env.RAILWAY_SERVICE_ID || env.RAILWAY_ENVIRONMENT_NAME || env.RAILWAY_ENVIRONMENT);
const NO_VOLUME = ON_RAILWAY && !env.DATA_DIR && !env.RAILWAY_VOLUME_MOUNT_PATH; // data would be wiped on every deploy
const TG_TOKEN = (env.TELEGRAM_BOT_TOKEN || '').trim();
const TG_CHAT = (env.TELEGRAM_CHAT_ID || '').trim();
const POLL_SECONDS = Math.max(30, Number(env.POLL_SECONDS) || 120);
const SYNC_HOURS = Math.max(1, Number(env.SYNC_HOURS) || 6);

const MICRO = 1e6; // all money is stored as integer micro-units: 1.5 USD = 1500000
const USER_SESSION_TTL = 30 * 86400;
const ADMIN_SESSION_TTL = 12 * 3600;

// ===================================================================
// Database
// ===================================================================
fs.mkdirSync(DATA_DIR, { recursive: true });
const DB_FILE = path.join(DATA_DIR, 'store.db');
const db = new DatabaseSync(DB_FILE);

db.exec(`
  PRAGMA journal_mode = WAL;
  PRAGMA synchronous = NORMAL;
  PRAGMA busy_timeout = 5000;

  CREATE TABLE IF NOT EXISTS users (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    email        TEXT    NOT NULL UNIQUE COLLATE NOCASE,
    pass_hash    TEXT    NOT NULL,
    balance      INTEGER NOT NULL DEFAULT 0,
    api_key_hash TEXT    UNIQUE,
    blocked      INTEGER NOT NULL DEFAULT 0,
    created_at   INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS sessions (
    token_hash TEXT    PRIMARY KEY,
    user_id    INTEGER,
    is_admin   INTEGER NOT NULL DEFAULT 0,
    expires_at INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS services (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    provider_id TEXT    NOT NULL UNIQUE,
    name        TEXT    NOT NULL,
    custom_name TEXT,
    category    TEXT    NOT NULL DEFAULT '',
    type        TEXT    NOT NULL DEFAULT 'Default',
    rate        INTEGER NOT NULL,              -- provider price per 1000, micro-units
    min         INTEGER NOT NULL DEFAULT 1,
    max         INTEGER NOT NULL DEFAULT 1,
    refill      INTEGER NOT NULL DEFAULT 0,
    cancel      INTEGER NOT NULL DEFAULT 0,
    description TEXT,
    margin      REAL,                          -- NULL = use the default margin
    enabled     INTEGER NOT NULL DEFAULT 1,
    missing     INTEGER NOT NULL DEFAULT 0,    -- 1 = no longer offered by the provider
    updated_at  INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS orders (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id           INTEGER NOT NULL,
    service_id        INTEGER NOT NULL,
    service_name      TEXT    NOT NULL,
    link              TEXT    NOT NULL,
    quantity          INTEGER NOT NULL,
    comments          TEXT,
    charge            INTEGER NOT NULL,         -- what the customer paid
    cost              INTEGER NOT NULL DEFAULT 0, -- what the provider charged you
    refunded          INTEGER NOT NULL DEFAULT 0,
    status            TEXT    NOT NULL,
    provider_order_id TEXT,
    start_count       INTEGER,
    remains           INTEGER,
    error             TEXT,
    via_api           INTEGER NOT NULL DEFAULT 0,
    refill_at         INTEGER,
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL,
    last_check        INTEGER NOT NULL DEFAULT 0
  );
  CREATE INDEX IF NOT EXISTS idx_orders_user   ON orders(user_id, id DESC);
  CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status, last_check);

  CREATE TABLE IF NOT EXISTS transactions (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id       INTEGER NOT NULL,
    amount        INTEGER NOT NULL,
    balance_after INTEGER NOT NULL,
    type          TEXT    NOT NULL,             -- deposit | order | refund | adjust
    note          TEXT,
    order_id      INTEGER,
    created_at    INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_tx_user ON transactions(user_id, id DESC);

  CREATE TABLE IF NOT EXISTS settings (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
  );
`);

const statementCache = new Map();
function stmt(sql) {
  let s = statementCache.get(sql);
  if (!s) { s = db.prepare(sql); statementCache.set(sql, s); }
  return s;
}
const get = (sql, ...p) => stmt(sql).get(...p);
const all = (sql, ...p) => stmt(sql).all(...p);
const run = (sql, ...p) => stmt(sql).run(...p);

// Runs fn inside one database transaction. fn must be synchronous, so nothing
// else can run in between: this is what keeps wallet balances consistent.
function tx(fn) {
  db.exec('BEGIN IMMEDIATE');
  try {
    const result = fn();
    db.exec('COMMIT');
    return result;
  } catch (e) {
    try { db.exec('ROLLBACK'); } catch {}
    throw e;
  }
}

const now = () => Math.floor(Date.now() / 1000);

// Columns added in later versions (safe to run on every start).
function ensureColumn(table, column, type) {
  if (!all(`PRAGMA table_info(${table})`).some((c) => c.name === column)) {
    db.exec(`ALTER TABLE ${table} ADD COLUMN ${column} ${type}`);
  }
}
ensureColumn('services', 'custom_category', 'TEXT');
ensureColumn('services', 'custom_desc', 'TEXT');

// ===================================================================
// Text cleanup: providers often send names like "Likes &gt;&gt; <b>Fast</b>"
// ===================================================================
const NAMED_ENTITIES = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'", nbsp: ' ' };
const HTML_TAG = /<\/?(?:a|b|i|u|s|em|strong|span|p|br|div|font|small|big|h[1-6]|ul|ol|li|hr|img|center|strike|sup|sub|mark|code|table|thead|tbody|tr|td|th)\b[^>]*>/gi;

function decodeEntities(s) {
  return s.replace(/&(#\d{1,7}|#x[0-9a-f]{1,6}|[a-z]{2,6});/gi, (m, e) => {
    const k = e.toLowerCase();
    if (k[0] === '#') {
      const code = k[1] === 'x' ? parseInt(k.slice(2), 16) : parseInt(k.slice(1), 10);
      return code > 0 && code <= 0x10ffff ? String.fromCodePoint(code) : m;
    }
    return Object.hasOwn(NAMED_ENTITIES, k) ? NAMED_ENTITIES[k] : m;
  });
}

function cleanText(value, multiline = false) {
  let s = String(value ?? '');
  for (let i = 0; i < 3; i++) {
    const before = s;
    if (multiline) {
      s = s.replace(/<br\s*\/?>/gi, '\n').replace(/<li\b[^>]*>/gi, '\n• ')
        .replace(/<\/?(?:p|div|ul|ol|h[1-6]|tr)\b[^>]*>/gi, '\n');
    }
    s = decodeEntities(s.replace(HTML_TAG, multiline ? '' : ' '));
    if (s === before) break;
  }
  if (!multiline) return s.replace(/\s+/g, ' ').trim();
  return s.replace(/\r\n?/g, '\n').replace(/[^\S\n]+/g, ' ').replace(/ ?\n ?/g, '\n').replace(/\n{3,}/g, '\n\n').trim();
}

// Clean names saved by older versions of this server.
(function cleanStoredText() {
  const dirty = (col) => `(${col} LIKE '%&%' OR ${col} LIKE '%<%')`;
  const services = all(`SELECT id, name, category, description FROM services
                        WHERE ${dirty('name')} OR ${dirty('category')} OR ${dirty('description')}`);
  const orders = all(`SELECT id, service_name FROM orders WHERE ${dirty('service_name')}`);
  if (!services.length && !orders.length) return;
  tx(() => {
    for (const s of services) {
      run('UPDATE services SET name = ?, category = ?, description = ? WHERE id = ?',
        cleanText(s.name) || s.name, cleanText(s.category) || s.category,
        s.description ? cleanText(s.description, true) || null : null, s.id);
    }
    for (const o of orders) {
      run('UPDATE orders SET service_name = ? WHERE id = ?', cleanText(o.service_name) || o.service_name, o.id);
    }
  });
})();

// ===================================================================
// Settings (editable from the admin panel)
// ===================================================================
const DEFAULT_SETTINGS = {
  site_name: 'نمو',
  site_name_en: 'Numo',
  default_margin: 40,
  auto_enable_new: false,
  low_balance_alert: 10,
  topup_text: 'لشحن رصيدك: تواصل معنا وأرسل بريدك المسجّل والمبلغ، وسنضيفه إلى محفظتك فور التأكيد.',
  topup_text_en: 'To add funds, contact us with your account email and the amount. We add it to your wallet once confirmed.',
  support_link: '',
  announcement: '',
  currency: 'USD',
  last_sync: 0,
};
const settings = { ...DEFAULT_SETTINGS };
for (const row of all('SELECT key, value FROM settings')) {
  if (row.key in DEFAULT_SETTINGS) {
    try { settings[row.key] = JSON.parse(row.value); } catch {}
  }
}
function setSetting(key, value) {
  settings[key] = value;
  run('INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value',
    key, JSON.stringify(value));
}

// ===================================================================
// Small helpers
// ===================================================================
class AppError extends Error {
  constructor(code, message, status = 400) {
    super(message);
    this.code = code;
    this.status = status;
  }
}

function toMicros(x) {
  const n = Number(x);
  return Number.isFinite(n) ? Math.round(n * MICRO) : NaN;
}
function money(m, digits = 4) { return (m / MICRO).toFixed(digits); }
function truthy(v) { return v === true || v === 1 || v === '1' || String(v).toLowerCase() === 'true'; }
function sha256(s) { return crypto.createHash('sha256').update(String(s)).digest('hex'); }
function newToken(bytes = 32) { return crypto.randomBytes(bytes).toString('base64url'); }
function clampInt(v, min, max, dflt) {
  const n = parseInt(v, 10);
  return Number.isFinite(n) ? Math.min(max, Math.max(min, n)) : dflt;
}

async function hashPassword(pw) {
  const salt = crypto.randomBytes(16);
  const hash = await scrypt(pw, salt, 64);
  return `scrypt$${salt.toString('base64')}$${hash.toString('base64')}`;
}
async function verifyPassword(pw, stored) {
  const [alg, salt, hash] = String(stored || '').split('$');
  if (alg !== 'scrypt' || !salt || !hash) return false;
  const actual = await scrypt(pw, Buffer.from(salt, 'base64'), 64);
  const expected = Buffer.from(hash, 'base64');
  return expected.length === actual.length && crypto.timingSafeEqual(expected, actual);
}
const DUMMY_HASH_PROMISE = hashPassword(newToken());

// ===================================================================
// Telegram alerts (optional)
// ===================================================================
const lastAlert = new Map();
async function notify(text) {
  if (!TG_TOKEN || !TG_CHAT) return;
  try {
    await fetch(`https://api.telegram.org/bot${TG_TOKEN}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ chat_id: TG_CHAT, text: `[${settings.site_name_en || 'Store'}] ${text}`, disable_web_page_preview: true }),
    });
  } catch (e) {
    console.error('Telegram alert failed:', e.message);
  }
}
function notifyThrottled(key, text, seconds) {
  const t = Date.now();
  if (t - (lastAlert.get(key) || 0) < seconds * 1000) return;
  lastAlert.set(key, t);
  notify(text);
}

// ===================================================================
// Provider API client (standard SMM panel API v2)
// ===================================================================
class ProviderError extends Error {
  constructor(message, { notSent = false } = {}) {
    super(message);
    this.notSent = notSent; // true = the request surely never reached the provider
  }
}
const NOT_SENT_CODES = new Set([
  'ECONNREFUSED', 'ENOTFOUND', 'EAI_AGAIN', 'EHOSTUNREACH', 'ENETUNREACH',
  'CERT_HAS_EXPIRED', 'UNABLE_TO_VERIFY_LEAF_SIGNATURE', 'DEPTH_ZERO_SELF_SIGNED_CERT',
  'SELF_SIGNED_CERT_IN_CHAIN', 'ERR_TLS_CERT_ALTNAME_INVALID', 'ERR_INVALID_URL',
]);

async function provider(params, timeoutMs = 30000) {
  if (!PROVIDER_URL || !PROVIDER_KEY) {
    throw new ProviderError('Provider is not configured: set PROVIDER_API_URL and PROVIDER_API_KEY', { notSent: true });
  }
  const body = new URLSearchParams();
  body.set('key', PROVIDER_KEY);
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null) body.set(k, String(v));
  }
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  let res, text;
  try {
    res = await fetch(PROVIDER_URL, {
      method: 'POST',
      body,
      signal: ctrl.signal,
      headers: { Accept: 'application/json', 'User-Agent': 'Mozilla/5.0 (compatible; SMMStore/1.0)' },
    });
    text = await res.text();
  } catch (e) {
    const code = (e && e.cause && e.cause.code) || (e && e.code) || '';
    if (e && e.name === 'AbortError') throw new ProviderError('Provider did not answer in time');
    if (NOT_SENT_CODES.has(code) || e instanceof TypeError && /invalid url/i.test(e.message)) {
      throw new ProviderError(`Provider unreachable (${code || e.message})`, { notSent: true });
    }
    throw new ProviderError(`Provider connection error (${code || e.message})`);
  } finally {
    clearTimeout(timer);
  }
  try {
    return JSON.parse(text);
  } catch {
    throw new ProviderError(`Provider sent an unreadable answer (HTTP ${res.status}): ${String(text).slice(0, 150)}`);
  }
}

// ===================================================================
// Services & pricing
// ===================================================================
const SUPPORTED_TYPES = new Set(['default', 'custom comments']);
// Same rule in SQL: a service customers can actually see and order.
const SUPPORTED_SQL = `LOWER(TRIM(type)) IN ('default', 'custom comments')`;
const ON_SALE_SQL = `(enabled = 1 AND missing = 0 AND ${SUPPORTED_SQL})`;
const typeKey = (t) => String(t || 'Default').trim().toLowerCase();
const isSupported = (s) => SUPPORTED_TYPES.has(typeKey(s.type));

function marginOf(s) {
  return s.margin === null || s.margin === undefined ? Number(settings.default_margin) || 0 : Number(s.margin);
}
function sellRate(s) { return Math.round(s.rate * (1 + marginOf(s) / 100)); } // per 1000
function priceFor(s, quantity) { return Math.ceil(sellRate(s) * quantity / 1000); }
function costFor(s, quantity) { return Math.ceil(s.rate * quantity / 1000); }

let catalogCache = null;
function catalog() {
  if (catalogCache) return catalogCache;
  const rows = all(`SELECT * FROM services WHERE enabled = 1 AND missing = 0 ORDER BY COALESCE(custom_category, category), id`);
  const items = rows.filter(isSupported).map((s) => {
    const item = {
      id: s.id,
      name: s.custom_name || s.name,
      category: s.custom_category || s.category,
      type: typeKey(s.type) === 'custom comments' ? 'comments' : 'default',
      rate: sellRate(s),
      min: s.min,
      max: s.max,
      refill: !!s.refill,
      cancel: !!s.cancel,
      desc: s.custom_desc || s.description || '',
    };
    // The English version of the store keeps the provider's original wording.
    if (s.custom_name && s.custom_name !== s.name) item.name_en = s.name;
    if (s.custom_category && s.custom_category !== s.category) item.category_en = s.category;
    if (s.custom_desc) item.desc_en = s.description || '';
    return item;
  });
  catalogCache = { items, json: JSON.stringify(items) };
  return catalogCache;
}
const invalidateCatalog = () => { catalogCache = null; };

let syncing = false;
async function syncServices() {
  if (syncing) throw new AppError('busy', 'A sync is already running', 409);
  syncing = true;
  try {
    const list = await provider({ action: 'services' }, 90000);
    if (!Array.isArray(list)) {
      const msg = list && list.error ? list.error : JSON.stringify(list).slice(0, 200);
      throw new AppError('provider', 'Provider refused the services request: ' + msg, 502);
    }
    if (list.length === 0) throw new AppError('provider', 'Provider returned an empty service list', 502);
    const t = now();
    const result = { total: list.length, added: 0, updated: 0, missing: 0 };
    tx(() => {
      const seen = new Set();
      for (const p of list) {
        const pid = String(p.service ?? p.id ?? '').trim();
        const rate = toMicros(p.rate);
        if (!pid || !Number.isFinite(rate) || rate < 0 || seen.has(pid)) continue;
        seen.add(pid);
        const min = Math.max(1, parseInt(p.min, 10) || 1);
        const max = Math.max(min, parseInt(p.max, 10) || min);
        const fields = [
          (cleanText(p.name) || `Service ${pid}`).slice(0, 300),
          (cleanText(p.category) || 'Other').slice(0, 200),
          String(p.type || 'Default').slice(0, 60),
          rate, min, max,
          truthy(p.refill) ? 1 : 0,
          truthy(p.cancel) ? 1 : 0,
          cleanText(p.description, true).slice(0, 3000) || null,
        ];
        const existing = get('SELECT id FROM services WHERE provider_id = ?', pid);
        if (existing) {
          run(`UPDATE services SET name = ?, category = ?, type = ?, rate = ?, min = ?, max = ?, refill = ?, cancel = ?,
               description = ?, missing = 0, updated_at = ? WHERE id = ?`, ...fields, t, existing.id);
          result.updated++;
        } else {
          const enabled = settings.auto_enable_new && SUPPORTED_TYPES.has(typeKey(p.type)) ? 1 : 0;
          run(`INSERT INTO services (provider_id, name, category, type, rate, min, max, refill, cancel, description, enabled, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, pid, ...fields, enabled, t);
          result.added++;
        }
      }
      for (const row of all('SELECT id, provider_id FROM services WHERE missing = 0')) {
        if (!seen.has(row.provider_id)) {
          run('UPDATE services SET missing = 1, updated_at = ? WHERE id = ?', t, row.id);
          result.missing++;
        }
      }
    });
    setSetting('last_sync', t);
    invalidateCatalog();
    console.log(`Services synced: ${result.total} from provider, ${result.added} new, ${result.missing} removed`);
    return result;
  } finally {
    syncing = false;
  }
}

// ===================================================================
// Orders
// ===================================================================
const ACTIVE = ['pending', 'in_progress', 'processing'];
const FINAL = new Set(['completed', 'partial', 'canceled', 'failed']);
const STATUS_TEXT = {
  submitting: 'Pending', pending: 'Pending', in_progress: 'In progress', processing: 'Processing',
  completed: 'Completed', partial: 'Partial', canceled: 'Canceled', failed: 'Canceled', review: 'Pending',
};

function normStatus(s) {
  const k = String(s || '').trim().toLowerCase().replace(/[\s-]+/g, '_');
  if (['canceled', 'cancelled', 'cancel', 'refunded'].includes(k)) return 'canceled';
  if (k === 'inprogress') return 'in_progress';
  if (['pending', 'in_progress', 'processing', 'completed', 'partial'].includes(k)) return k;
  return null;
}

// Gives money back for an order. Must be called inside tx().
// Never refunds more than what is still refundable, so calling it twice is safe.
function refundInTx(orderId, amount, note, newStatus) {
  const o = get('SELECT * FROM orders WHERE id = ?', orderId);
  if (!o) return 0;
  const amt = Math.max(0, Math.min(o.charge - o.refunded, Math.floor(amount)));
  if (amt > 0) {
    const u = get('SELECT balance FROM users WHERE id = ?', o.user_id);
    const balanceAfter = u.balance + amt;
    run('UPDATE users SET balance = ? WHERE id = ?', balanceAfter, o.user_id);
    run(`INSERT INTO transactions (user_id, amount, balance_after, type, note, order_id, created_at)
         VALUES (?, ?, ?, 'refund', ?, ?, ?)`, o.user_id, amt, balanceAfter, note, o.id, now());
  }
  run('UPDATE orders SET refunded = refunded + ?, status = COALESCE(?, status), updated_at = ? WHERE id = ?',
    amt, newStatus || null, now(), o.id);
  return amt;
}

function markReview(orderId, msg) {
  run(`UPDATE orders SET status = 'review', error = ?, updated_at = ? WHERE id = ?`, String(msg).slice(0, 500), now(), orderId);
  notify(`⚠️ Order #${orderId} needs your review: ${msg}`);
}

function failOrder(orderId, msg) {
  tx(() => {
    run('UPDATE orders SET error = ? WHERE id = ?', String(msg).slice(0, 500), orderId);
    refundInTx(orderId, Number.MAX_SAFE_INTEGER, 'Order failed — refunded', 'failed');
  });
}

async function placeOrder(user, input, viaApi) {
  const serviceId = parseInt(input.service, 10);
  const svc = serviceId ? get('SELECT * FROM services WHERE id = ?', serviceId) : null;
  if (!svc || !svc.enabled || svc.missing || !isSupported(svc)) throw new AppError('bad_service', 'Service is not available');

  const link = String(input.link || '').trim();
  if (!link || link.length > 500 || /\s/.test(link)) throw new AppError('bad_link', 'Please enter a valid link or username');

  let quantity;
  let comments = null;
  if (typeKey(svc.type) === 'custom comments') {
    const lines = String(input.comments || '').split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
    if (!lines.length) throw new AppError('bad_comments', 'Write at least one comment, one per line');
    comments = lines.join('\n').slice(0, 30000);
    quantity = lines.length;
  } else {
    quantity = Number(input.quantity);
    if (!Number.isInteger(quantity)) throw new AppError('bad_quantity', 'Quantity must be a whole number');
  }
  if (quantity < svc.min || quantity > svc.max) {
    throw new AppError('bad_quantity', `Quantity must be between ${svc.min} and ${svc.max}`);
  }

  const charge = priceFor(svc, quantity);
  const cost = costFor(svc, quantity);
  if (charge <= 0) throw new AppError('bad_service', 'Service is not available');

  const t = now();
  const orderId = tx(() => {
    const u = get('SELECT balance, blocked FROM users WHERE id = ?', user.id);
    if (!u || u.blocked) throw new AppError('blocked', 'Account is blocked', 403);
    if (u.balance < charge) throw new AppError('no_funds', 'Not enough funds on balance', 402);
    const balanceAfter = u.balance - charge;
    run('UPDATE users SET balance = ? WHERE id = ?', balanceAfter, user.id);
    const r = run(`INSERT INTO orders (user_id, service_id, service_name, link, quantity, comments, charge, cost, status, via_api, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'submitting', ?, ?, ?)`,
      user.id, svc.id, svc.custom_name || svc.name, link, quantity, comments, charge, cost, viaApi ? 1 : 0, t, t);
    const id = Number(r.lastInsertRowid);
    run(`INSERT INTO transactions (user_id, amount, balance_after, type, note, order_id, created_at)
         VALUES (?, ?, ?, 'order', NULL, ?, ?)`, user.id, -charge, balanceAfter, id, t);
    return id;
  });

  await submitToProvider(orderId);
  return get('SELECT * FROM orders WHERE id = ?', orderId);
}

async function submitToProvider(orderId) {
  const o = get(`SELECT o.*, s.provider_id FROM orders o JOIN services s ON s.id = o.service_id WHERE o.id = ?`, orderId);
  if (!o || o.status !== 'submitting') return;
  const params = { action: 'add', service: o.provider_id, link: o.link };
  if (o.comments) params.comments = o.comments;
  else params.quantity = o.quantity;

  let res;
  try {
    res = await provider(params, 45000);
  } catch (e) {
    if (e.notSent) {
      failOrder(o.id, e.message);
    } else {
      // We cannot know whether the provider created the order: let a human check.
      markReview(o.id, e.message);
    }
    return;
  }

  if (res && res.order !== undefined && res.order !== null && String(res.order).trim() !== '') {
    run(`UPDATE orders SET status = 'pending', provider_order_id = ?, error = NULL, updated_at = ?, last_check = ? WHERE id = ?`,
      String(res.order), now(), now(), o.id);
  } else if (res && res.error) {
    const msg = String(res.error);
    failOrder(o.id, msg);
    console.warn(`Order #${o.id} rejected by provider: ${msg}`);
    if (/fund|balance/i.test(msg)) {
      notifyThrottled('funds', '🚨 Your provider balance is too low — new orders are failing. Top up now.', 3600);
    }
  } else {
    markReview(o.id, 'Unexpected provider answer: ' + JSON.stringify(res).slice(0, 200));
  }
}

function applyStatus(orderId, data) {
  const st = normStatus(data.status);
  if (!st) {
    run('UPDATE orders SET last_check = ? WHERE id = ?', now(), orderId);
    return;
  }
  tx(() => {
    const o = get('SELECT * FROM orders WHERE id = ?', orderId);
    if (!o || !ACTIVE.includes(o.status)) return; // already finished or under review
    const startCount = parseInt(data.start_count, 10);
    let remains = parseInt(data.remains, 10);
    if (!Number.isFinite(remains)) remains = o.remains;
    const providerCharge = data.charge !== undefined && data.charge !== null && data.charge !== '' ? toMicros(data.charge) : NaN;
    const cost = Number.isFinite(providerCharge) && providerCharge >= 0 ? providerCharge : o.cost;
    run(`UPDATE orders SET status = ?, start_count = ?, remains = ?, cost = ?, last_check = ?, updated_at = ? WHERE id = ?`,
      st, Number.isFinite(startCount) ? startCount : o.start_count, Number.isFinite(remains) ? remains : null,
      cost, now(), now(), o.id);
    if (st === 'canceled') {
      refundInTx(o.id, o.charge, 'Order canceled — refunded', 'canceled');
    } else if (st === 'partial') {
      const rem = Math.max(0, Math.min(o.quantity, Number.isFinite(remains) ? remains : 0));
      refundInTx(o.id, Math.floor(o.charge * rem / o.quantity), 'Partial delivery — difference refunded', 'partial');
    }
  });
}

async function checkOrders(rows) {
  for (let i = 0; i < rows.length; i += 100) {
    const chunk = rows.slice(i, i + 100);
    let data;
    try {
      if (chunk.length === 1) {
        data = { [chunk[0].provider_order_id]: await provider({ action: 'status', order: chunk[0].provider_order_id }) };
      } else {
        data = await provider({ action: 'status', orders: chunk.map((o) => o.provider_order_id).join(',') });
      }
    } catch (e) {
      console.error('Status check failed:', e.message);
      return;
    }
    if (!data || typeof data !== 'object' || Array.isArray(data)) {
      console.error('Unexpected status answer:', JSON.stringify(data).slice(0, 200));
      continue;
    }
    for (const o of chunk) {
      const d = data[o.provider_order_id];
      if (d && typeof d === 'object' && !d.error && d.status !== undefined) {
        applyStatus(o.id, d);
      } else {
        run('UPDATE orders SET last_check = ? WHERE id = ?', now(), o.id);
        if (d && d.error && o.created_at < now() - 2 * 86400) markReview(o.id, 'Provider status error: ' + d.error);
      }
    }
  }
}

let polling = false;
async function pollOrders() {
  if (polling) return;
  polling = true;
  try {
    const rows = all(`SELECT id, provider_order_id, created_at FROM orders
                      WHERE status IN ('pending', 'in_progress', 'processing') AND provider_order_id IS NOT NULL
                      ORDER BY last_check ASC LIMIT 1000`);
    if (rows.length) await checkOrders(rows);
  } catch (e) {
    console.error('Order polling error:', e);
  } finally {
    polling = false;
  }
}

const userRefreshAt = new Map();
function refreshUserOrders(userId) {
  const t = Date.now();
  if (t - (userRefreshAt.get(userId) || 0) < 45000) return;
  userRefreshAt.set(userId, t);
  const rows = all(`SELECT id, provider_order_id, created_at FROM orders
                    WHERE user_id = ? AND status IN ('pending', 'in_progress', 'processing')
                    AND provider_order_id IS NOT NULL AND last_check < ? LIMIT 100`, userId, now() - 45);
  if (rows.length) checkOrders(rows).catch((e) => console.error('Refresh error:', e));
}

function canRefill(o) {
  return !!o.svc_refill && (o.status === 'completed' || o.status === 'partial') && !!o.provider_order_id &&
    (!o.refill_at || now() - o.refill_at > 86400);
}
function publicOrder(o) {
  return {
    id: o.id, service: o.service_name, link: o.link, quantity: o.quantity,
    charge: o.charge, refunded: o.refunded, status: o.status,
    start_count: o.start_count, remains: o.remains, created_at: o.created_at,
    can_refill: canRefill(o),
  };
}

async function requestRefill(user, orderId) {
  const o = get(`SELECT o.*, s.refill AS svc_refill FROM orders o LEFT JOIN services s ON s.id = o.service_id
                 WHERE o.id = ? AND o.user_id = ?`, orderId, user.id);
  if (!o) throw new AppError('not_found', 'Order not found', 404);
  if (!canRefill(o)) throw new AppError('no_refill', 'Refill is not available for this order');
  let res;
  try {
    res = await provider({ action: 'refill', order: o.provider_order_id });
  } catch (e) {
    throw new AppError('provider', 'Could not request a refill right now, try again later', 502);
  }
  if (!res || res.error || res.refill === undefined) {
    console.warn(`Refill for order #${o.id} refused: ${res && res.error}`);
    throw new AppError('no_refill', 'The refill was not accepted for this order');
  }
  run('UPDATE orders SET refill_at = ?, updated_at = ? WHERE id = ?', now(), now(), o.id);
  return { ok: true };
}

// ===================================================================
// Provider balance check
// ===================================================================
let providerBalance = null;
async function checkProviderBalance() {
  try {
    const r = await provider({ action: 'balance' }, 20000);
    if (r && r.balance !== undefined && r.balance !== null) {
      providerBalance = { balance: Number(r.balance), currency: String(r.currency || settings.currency), at: now() };
      if (r.currency && String(r.currency) !== settings.currency) setSetting('currency', String(r.currency).slice(0, 8));
      const limit = Number(settings.low_balance_alert) || 0;
      if (limit > 0 && providerBalance.balance < limit) {
        notifyThrottled('lowbal', `🔔 Provider balance is low: ${providerBalance.balance} ${providerBalance.currency}`, 6 * 3600);
      }
    } else {
      providerBalance = { error: String((r && r.error) || 'Unexpected answer'), at: now() };
    }
  } catch (e) {
    providerBalance = { error: e.message, at: now() };
  }
  return providerBalance;
}

// ===================================================================
// HTTP plumbing
// ===================================================================
const SECURITY_HEADERS = {
  'X-Content-Type-Options': 'nosniff',
  'Referrer-Policy': 'same-origin',
  'X-Frame-Options': 'DENY',
};
const PAGE_CSP = [
  "default-src 'self'",
  "script-src 'self' 'unsafe-inline'",
  "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com",
  "font-src https://fonts.gstatic.com",
  "img-src 'self' data:",
  "connect-src 'self'",
  "frame-ancestors 'none'",
  "base-uri 'none'",
  "form-action 'self'",
].join('; ');
const NO_RESPONSE = Symbol('no-response');

function sendRaw(req, res, status, body, headers) {
  const buf = Buffer.isBuffer(body) ? body : Buffer.from(String(body));
  const h = { ...SECURITY_HEADERS, ...headers, Vary: 'Accept-Encoding' };
  if (req.headers['x-forwarded-proto'] === 'https') h['Strict-Transport-Security'] = 'max-age=15552000';
  let out = buf;
  if (buf.length > 1024 && /\bgzip\b/.test(req.headers['accept-encoding'] || '')) {
    out = zlib.gzipSync(buf);
    h['Content-Encoding'] = 'gzip';
  }
  h['Content-Length'] = out.length;
  res.writeHead(status, h);
  res.end(req.method === 'HEAD' ? undefined : out);
}
function sendJson(ctx, status, data, raw) {
  const headers = { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' };
  if (ctx.cookies.length) headers['Set-Cookie'] = ctx.cookies;
  sendRaw(ctx.req, ctx.res, status, raw !== undefined ? raw : JSON.stringify(data), headers);
}

const pages = {};
function loadPage(name) {
  const file = path.join(__dirname, name);
  pages[name] = fs.existsSync(file)
    ? fs.readFileSync(file)
    : Buffer.from(`<!doctype html><meta charset="utf-8"><p>${name} is missing next to server.js</p>`);
}
loadPage('index.html');
loadPage('admin.html');
function sendPage(req, res, name, status = 200) {
  sendRaw(req, res, status, pages[name], {
    'Content-Type': 'text/html; charset=utf-8',
    'Content-Security-Policy': PAGE_CSP,
    'Cache-Control': 'no-cache',
  });
}

function readBody(req, limit) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (c) => {
      size += c.length;
      if (size > limit) {
        reject(new AppError('too_large', 'Request is too large', 413));
        req.destroy();
      } else {
        chunks.push(c);
      }
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}
function parseMultipart(raw, contentType) {
  const m = /boundary=(?:"([^"]+)"|([^;]+))/i.exec(contentType);
  if (!m) return {};
  const out = {};
  for (const part of raw.split('--' + (m[1] || m[2]).trim())) {
    const idx = part.indexOf('\r\n\r\n');
    if (idx < 0) continue;
    const head = part.slice(0, idx);
    const name = /name="([^"]*)"/i.exec(head);
    if (!name || /filename=/i.test(head)) continue;
    let value = part.slice(idx + 4);
    if (value.endsWith('\r\n')) value = value.slice(0, -2);
    out[name[1]] = value;
  }
  return out;
}
async function parseBody(req) {
  const ct = String(req.headers['content-type'] || '').toLowerCase();
  const raw = await readBody(req, 256 * 1024);
  if (!raw) return {};
  if (ct.includes('application/json')) {
    try {
      const v = JSON.parse(raw);
      return v && typeof v === 'object' && !Array.isArray(v) ? v : {};
    } catch {
      throw new AppError('bad_json', 'Invalid JSON');
    }
  }
  if (ct.includes('application/x-www-form-urlencoded')) return Object.fromEntries(new URLSearchParams(raw));
  if (ct.includes('multipart/form-data')) return parseMultipart(raw, req.headers['content-type']);
  return {};
}

function parseCookies(req) {
  const out = {};
  for (const part of String(req.headers.cookie || '').split(';')) {
    const i = part.indexOf('=');
    if (i <= 0) continue;
    try { out[part.slice(0, i).trim()] = decodeURIComponent(part.slice(i + 1).trim()); } catch {}
  }
  return out;
}
function cookieString(name, value, maxAge, secure) {
  return `${name}=${value}; Path=/; HttpOnly; SameSite=Lax; Max-Age=${maxAge}${secure ? '; Secure' : ''}`;
}
function clientIp(req) {
  const xff = String(req.headers['x-forwarded-for'] || '').split(',').map((s) => s.trim()).filter(Boolean);
  return xff.length ? xff[xff.length - 1] : req.socket.remoteAddress || 'unknown';
}

const buckets = new Map();
function limited(key, max, windowSec) {
  const t = Date.now();
  let b = buckets.get(key);
  if (!b || b.reset < t) {
    b = { count: 0, reset: t + windowSec * 1000 };
    buckets.set(key, b);
  }
  b.count++;
  return b.count > max;
}

function createSession(userId, isAdmin, ttl) {
  const token = newToken();
  run('INSERT INTO sessions (token_hash, user_id, is_admin, expires_at) VALUES (?, ?, ?, ?)',
    sha256(token), userId, isAdmin ? 1 : 0, now() + ttl);
  return token;
}
function sessionFrom(ctx, cookieName) {
  const token = parseCookies(ctx.req)[cookieName];
  if (!token) return null;
  return get('SELECT * FROM sessions WHERE token_hash = ? AND expires_at > ?', sha256(token), now()) || null;
}
function requireUser(ctx) {
  const s = sessionFrom(ctx, 'sid');
  const u = s && s.user_id ? get('SELECT * FROM users WHERE id = ?', s.user_id) : null;
  if (!u) throw new AppError('auth', 'Please log in', 401);
  if (u.blocked) throw new AppError('blocked', 'Account is blocked', 403);
  return u;
}
function requireAdmin(ctx) {
  const s = sessionFrom(ctx, 'asid');
  if (!s || !s.is_admin) throw new AppError('auth', 'Admin login required', 401);
}

const routes = [];
function route(method, pattern, handler) {
  const re = new RegExp('^' + pattern.replace(/:(\w+)/g, '(?<$1>[^/]+)') + '$');
  routes.push({ method, re, handler });
}

// ===================================================================
// Routes: public & customer
// ===================================================================
route('GET', '/api/config', () => ({
  siteName: settings.site_name,
  siteNameEn: settings.site_name_en,
  currency: settings.currency,
  topupText: settings.topup_text,
  topupTextEn: settings.topup_text_en,
  supportLink: settings.support_link,
  announcement: settings.announcement,
}));

route('GET', '/api/services', (ctx) => {
  sendJson(ctx, 200, null, catalog().json);
  return NO_RESPONSE;
});

route('POST', '/api/register', async (ctx) => {
  if (limited('register:' + ctx.ip, 10, 3600)) throw new AppError('rate', 'Too many attempts, please try later', 429);
  const email = String(ctx.body.email || '').trim().toLowerCase();
  const password = String(ctx.body.password || '');
  if (email.length > 200 || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) throw new AppError('bad_email', 'Please enter a valid email');
  if (password.length < 8 || password.length > 200) throw new AppError('weak_password', 'Password must be at least 8 characters');
  if (get('SELECT 1 AS x FROM users WHERE email = ?', email)) throw new AppError('email_taken', 'This email is already registered');
  const hash = await hashPassword(password);
  let r;
  try {
    r = run('INSERT INTO users (email, pass_hash, created_at) VALUES (?, ?, ?)', email, hash, now());
  } catch (e) {
    if (/UNIQUE/i.test(e.message)) throw new AppError('email_taken', 'This email is already registered');
    throw e;
  }
  ctx.cookies.push(cookieString('sid', createSession(Number(r.lastInsertRowid), false, USER_SESSION_TTL), USER_SESSION_TTL, ctx.secure));
  return { ok: true };
});

route('POST', '/api/login', async (ctx) => {
  if (limited('login:' + ctx.ip, 20, 900)) throw new AppError('rate', 'Too many attempts, please try later', 429);
  const email = String(ctx.body.email || '').trim().toLowerCase();
  const password = String(ctx.body.password || '');
  const u = get('SELECT * FROM users WHERE email = ?', email);
  const ok = u ? await verifyPassword(password, u.pass_hash) : (await verifyPassword(password, await DUMMY_HASH_PROMISE), false);
  if (!u || !ok) throw new AppError('bad_login', 'Wrong email or password', 401);
  if (u.blocked) throw new AppError('blocked', 'Account is blocked', 403);
  ctx.cookies.push(cookieString('sid', createSession(u.id, false, USER_SESSION_TTL), USER_SESSION_TTL, ctx.secure));
  return { ok: true };
});

route('POST', '/api/logout', (ctx) => {
  const token = parseCookies(ctx.req).sid;
  if (token) run('DELETE FROM sessions WHERE token_hash = ?', sha256(token));
  ctx.cookies.push(cookieString('sid', '', 0, ctx.secure));
  return { ok: true };
});

route('GET', '/api/me', (ctx) => {
  const u = requireUser(ctx);
  return { email: u.email, balance: u.balance, currency: settings.currency, hasApiKey: !!u.api_key_hash, createdAt: u.created_at };
});

route('POST', '/api/me/password', async (ctx) => {
  const u = requireUser(ctx);
  if (limited('password:' + u.id, 10, 900)) throw new AppError('rate', 'Too many attempts, please try later', 429);
  const next = String(ctx.body.next || '');
  if (!(await verifyPassword(String(ctx.body.current || ''), u.pass_hash))) {
    throw new AppError('wrong_password', 'Current password is wrong');
  }
  if (next.length < 8 || next.length > 200) throw new AppError('weak_password', 'Password must be at least 8 characters');
  run('UPDATE users SET pass_hash = ? WHERE id = ?', await hashPassword(next), u.id);
  // Sign out every other device, keep this one.
  run('DELETE FROM sessions WHERE user_id = ? AND token_hash != ?', u.id, sha256(parseCookies(ctx.req).sid || ''));
  return { ok: true };
});

route('POST', '/api/me/apikey', (ctx) => {
  const u = requireUser(ctx);
  const key = newToken(24);
  run('UPDATE users SET api_key_hash = ? WHERE id = ?', sha256(key), u.id);
  return { apiKey: key };
});

route('POST', '/api/orders', async (ctx) => {
  const u = requireUser(ctx);
  if (limited('order:' + u.id, 30, 60)) throw new AppError('rate', 'Too many orders in a short time, slow down', 429);
  const o = await placeOrder(u, ctx.body, false);
  const full = get(`SELECT o.*, s.refill AS svc_refill FROM orders o LEFT JOIN services s ON s.id = o.service_id WHERE o.id = ?`, o.id);
  return { order: publicOrder(full), balance: get('SELECT balance FROM users WHERE id = ?', u.id).balance };
});

route('GET', '/api/orders', (ctx) => {
  const u = requireUser(ctx);
  refreshUserOrders(u.id);
  const before = clampInt(ctx.url.searchParams.get('before'), 1, Number.MAX_SAFE_INTEGER, Number.MAX_SAFE_INTEGER);
  const rows = all(`SELECT o.*, s.refill AS svc_refill FROM orders o LEFT JOIN services s ON s.id = o.service_id
                    WHERE o.user_id = ? AND o.id < ? ORDER BY o.id DESC LIMIT 50`, u.id, before);
  return { orders: rows.map(publicOrder) };
});

route('POST', '/api/orders/:id/refill', async (ctx, p) => requestRefill(requireUser(ctx), parseInt(p.id, 10)));

route('GET', '/api/transactions', (ctx) => {
  const u = requireUser(ctx);
  const rows = all(`SELECT id, amount, balance_after, type, note, order_id, created_at FROM transactions
                    WHERE user_id = ? ORDER BY id DESC LIMIT 100`, u.id);
  return { transactions: rows };
});

// ===================================================================
// Reseller API — same format as standard SMM panels, so other sites
// can connect to your store the way you connect to your provider.
// ===================================================================
const API_ERRORS = {
  bad_service: 'Incorrect service ID',
  bad_link: 'Incorrect link',
  bad_quantity: 'Incorrect quantity',
  bad_comments: 'Incorrect comments',
  no_funds: 'Not enough funds on balance',
  blocked: 'Account is blocked',
  rate: 'Too many requests',
};
function apiStatusOf(o) {
  return {
    charge: money(o.charge - o.refunded, 5),
    start_count: String(o.start_count ?? 0),
    status: STATUS_TEXT[o.status] || 'Pending',
    remains: String(o.remains ?? (FINAL.has(o.status) ? 0 : o.quantity)),
    currency: settings.currency,
  };
}

async function resellerApi(ctx) {
  const p = { ...Object.fromEntries(ctx.url.searchParams), ...ctx.body };
  const key = String(p.key || '');
  if (!key || key.length > 200) return { error: 'Invalid API key' };
  if (limited('apiip:' + ctx.ip, 300, 60)) return { error: 'Too many requests' };
  const badKeyBucket = buckets.get('apibad:' + ctx.ip);
  if (badKeyBucket && badKeyBucket.reset > Date.now() && badKeyBucket.count >= 30) return { error: 'Too many requests' };
  const u = get('SELECT * FROM users WHERE api_key_hash = ?', sha256(key));
  if (!u) {
    limited('apibad:' + ctx.ip, 30, 600); // count wrong keys: 30 tries per 10 minutes
    return { error: 'Invalid API key' };
  }
  if (u.blocked) return { error: 'Account is blocked' };

  switch (String(p.action || '').toLowerCase()) {
    case 'services':
      return catalog().items.map((s) => ({
        service: s.id, name: s.name, type: s.type === 'comments' ? 'Custom Comments' : 'Default',
        category: s.category, rate: money(s.rate), min: String(s.min), max: String(s.max),
        refill: s.refill, cancel: s.cancel,
      }));

    case 'add': {
      if (limited('order:' + u.id, 60, 60)) return { error: 'Too many requests' };
      try {
        const o = await placeOrder(u, p, true);
        if (o.status === 'failed') return { error: 'Order could not be placed, funds were returned' };
        return { order: o.id };
      } catch (e) {
        if (e instanceof AppError) return { error: API_ERRORS[e.code] || e.message };
        throw e;
      }
    }

    case 'status': {
      refreshUserOrders(u.id);
      if (p.orders !== undefined) {
        const ids = String(p.orders).split(',').map((s) => s.trim()).filter(Boolean).slice(0, 100);
        const out = {};
        for (const id of ids) {
          const o = /^\d+$/.test(id) ? get('SELECT * FROM orders WHERE id = ? AND user_id = ?', Number(id), u.id) : null;
          out[id] = o ? apiStatusOf(o) : { error: 'Incorrect order ID' };
        }
        return out;
      }
      const o = /^\d+$/.test(String(p.order || '')) ? get('SELECT * FROM orders WHERE id = ? AND user_id = ?', Number(p.order), u.id) : null;
      return o ? apiStatusOf(o) : { error: 'Incorrect order ID' };
    }

    case 'balance':
      return { balance: money(get('SELECT balance FROM users WHERE id = ?', u.id).balance), currency: settings.currency };

    case 'refill': {
      try {
        await requestRefill(u, parseInt(p.order, 10));
        return { refill: String(p.order) };
      } catch (e) {
        if (e instanceof AppError) return { error: e.message };
        throw e;
      }
    }

    default:
      return { error: 'Incorrect request' };
  }
}
route('GET', '/api/v2', resellerApi);
route('POST', '/api/v2', resellerApi);

// ===================================================================
// Routes: admin
// ===================================================================
route('POST', '/api/admin/login', async (ctx) => {
  if (!ADMIN_ENABLED) throw new AppError('admin_disabled', 'Set ADMIN_PASSWORD (10+ characters) in your hosting settings first', 503);
  if (limited('adminlogin:' + ctx.ip, 5, 900) || limited('adminlogin:all', 50, 3600)) {
    throw new AppError('rate', 'Too many attempts, wait 15 minutes', 429);
  }
  const given = Buffer.from(sha256(String(ctx.body.password || '')));
  const expected = Buffer.from(sha256(ADMIN_PASSWORD));
  if (!crypto.timingSafeEqual(given, expected)) throw new AppError('bad_login', 'Wrong password', 401);
  ctx.cookies.push(cookieString('asid', createSession(null, true, ADMIN_SESSION_TTL), ADMIN_SESSION_TTL, ctx.secure));
  return { ok: true };
});

route('POST', '/api/admin/logout', (ctx) => {
  const token = parseCookies(ctx.req).asid;
  if (token) run('DELETE FROM sessions WHERE token_hash = ?', sha256(token));
  ctx.cookies.push(cookieString('asid', '', 0, ctx.secure));
  return { ok: true };
});

route('GET', '/api/admin/me', (ctx) => {
  requireAdmin(ctx);
  return { ok: true };
});

route('GET', '/api/admin/stats', async (ctx) => {
  requireAdmin(ctx);
  if (!providerBalance || now() - providerBalance.at > 60) await checkProviderBalance();
  const users = get('SELECT COUNT(*) AS n, COALESCE(SUM(balance), 0) AS balances FROM users');
  const done = get(`SELECT COUNT(*) AS n, COALESCE(SUM(charge - refunded), 0) AS revenue, COALESCE(SUM(cost), 0) AS cost
                    FROM orders WHERE status IN ('completed', 'partial')`);
  const day = get(`SELECT COUNT(*) AS n, COALESCE(SUM(charge - refunded), 0) AS sales FROM orders
                   WHERE created_at > ? AND status NOT IN ('failed', 'canceled')`, now() - 86400);
  const counts = {};
  for (const r of all('SELECT status, COUNT(*) AS n FROM orders GROUP BY status')) counts[r.status] = r.n;
  const svc = get(`SELECT COUNT(*) AS n, COALESCE(SUM(${ON_SALE_SQL}), 0) AS on_sale FROM services`);
  return {
    provider: providerBalance,
    providerConfigured: !!(PROVIDER_URL && PROVIDER_KEY),
    telegramConfigured: !!(TG_TOKEN && TG_CHAT),
    noVolume: NO_VOLUME,
    currency: settings.currency,
    users: users.n,
    customerBalances: users.balances,
    completed: { orders: done.n, revenue: done.revenue, cost: done.cost, profit: done.revenue - done.cost },
    last24h: { orders: day.n, sales: day.sales },
    statusCounts: counts,
    services: { total: svc.n, onSale: svc.on_sale },
    lastSync: settings.last_sync,
  };
});

function serviceFilter(p) {
  const where = ['1 = 1'];
  const args = [];
  if (p.category) { where.push('category = ?'); args.push(String(p.category)); }
  if (p.q) {
    const q = String(p.q).trim();
    const like = '%' + q + '%';
    where.push(`(name LIKE ? OR custom_name LIKE ? OR category LIKE ? OR custom_category LIKE ?
                 OR provider_id = ? OR CAST(id AS TEXT) = ?)`);
    args.push(like, like, like, like, q, q);
  }
  if (p.state === 'on') where.push(ON_SALE_SQL);
  if (p.state === 'off') where.push(`NOT ${ON_SALE_SQL}`);
  return { sql: where.join(' AND '), args };
}

route('GET', '/api/admin/services', (ctx) => {
  requireAdmin(ctx);
  const sp = Object.fromEntries(ctx.url.searchParams);
  const f = serviceFilter(sp);
  const page = clampInt(sp.page, 1, 100000, 1);
  const total = get(`SELECT COUNT(*) AS n FROM services WHERE ${f.sql}`, ...f.args).n;
  const rows = all(`SELECT * FROM services WHERE ${f.sql} ORDER BY category, id LIMIT 50 OFFSET ?`, ...f.args, (page - 1) * 50);
  const categories = all(`SELECT category, COUNT(*) AS n, SUM(${ON_SALE_SQL}) AS on_sale FROM services GROUP BY category ORDER BY category`);
  const customCategories = all(`SELECT custom_category AS name, COUNT(*) AS n FROM services
                                WHERE custom_category IS NOT NULL GROUP BY custom_category ORDER BY custom_category`);
  return {
    total, page, pages: Math.max(1, Math.ceil(total / 50)), categories, customCategories,
    defaultMargin: Number(settings.default_margin),
    items: rows.map((s) => ({
      id: s.id, providerId: s.provider_id, name: s.name, customName: s.custom_name, category: s.category,
      customCategory: s.custom_category, description: s.description || '', customDesc: s.custom_desc,
      type: s.type, supported: isSupported(s), rate: s.rate, margin: s.margin, effectiveMargin: marginOf(s),
      sell: sellRate(s), min: s.min, max: s.max, refill: !!s.refill, enabled: !!s.enabled, missing: !!s.missing,
    })),
  };
});

function parseMarginInput(v) {
  if (v === null || v === '' || v === 'default') return null;
  const n = Number(v);
  if (!Number.isFinite(n) || n < 0 || n > 1000) throw new AppError('bad_margin', 'Margin must be between 0 and 1000%');
  return Math.round(n * 100) / 100;
}

function applyServiceChanges(where, args, body) {
  const sets = [];
  const vals = [];
  if ('margin' in body) { sets.push('margin = ?'); vals.push(parseMarginInput(body.margin)); }
  if ('enabled' in body) {
    // Never switch on services that customers could not order anyway.
    sets.push(truthy(body.enabled) ? `enabled = CASE WHEN missing = 0 AND ${SUPPORTED_SQL} THEN 1 ELSE enabled END` : 'enabled = 0');
  }
  if ('customName' in body) {
    const n = body.customName === null ? '' : cleanText(body.customName).slice(0, 300);
    sets.push('custom_name = ?'); vals.push(n || null);
  }
  if ('customCategory' in body) {
    const c = body.customCategory === null ? '' : cleanText(body.customCategory).slice(0, 200);
    sets.push('custom_category = ?'); vals.push(c || null);
  }
  if ('customDesc' in body) {
    const d = body.customDesc === null ? '' : cleanText(body.customDesc, true).slice(0, 3000);
    sets.push('custom_desc = ?'); vals.push(d || null);
  }
  if (!sets.length) throw new AppError('nothing', 'Nothing to change');
  const r = run(`UPDATE services SET ${sets.join(', ')} WHERE ${where}`, ...vals, ...args);
  invalidateCatalog();
  return { changed: Number(r.changes) };
}

route('POST', '/api/admin/services/update', (ctx) => {
  requireAdmin(ctx);
  const ids = (Array.isArray(ctx.body.ids) ? ctx.body.ids : []).map(Number).filter(Number.isInteger).slice(0, 1000);
  if (!ids.length) throw new AppError('nothing', 'No services selected');
  return applyServiceChanges(`id IN (${ids.map(() => '?').join(',')})`, ids, ctx.body);
});

route('POST', '/api/admin/services/bulk', (ctx) => {
  requireAdmin(ctx);
  const f = serviceFilter(ctx.body.filter || {});
  const changes = {};
  for (const k of ['margin', 'enabled', 'customCategory']) if (k in ctx.body) changes[k] = ctx.body[k];
  return applyServiceChanges(f.sql, f.args, changes);
});

// Choose and translate many services at once. One service per line:
//   provider ID | name | category | description
// Only the ID is required. "\n" inside the description starts a new line.
// All or nothing: if one line is wrong, nothing is changed.
route('POST', '/api/admin/services/import', (ctx) => {
  requireAdmin(ctx);
  const lines = String(ctx.body.text || '').split(/\r?\n/);
  if (lines.length > 5000) throw new AppError('too_many', 'Too many lines (5000 max)');
  const entries = new Map();
  const errors = [];
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i].trim();
    if (!line || line.startsWith('//')) continue;
    const [idPart = '', name = '', category = '', ...rest] = line.split('|').map((x) => x.trim());
    const pid = idPart.replace(/^#/, '');
    const svc = /^[A-Za-z0-9_-]{1,64}$/.test(pid)
      ? get('SELECT id, type, missing FROM services WHERE provider_id = ?', pid) : null;
    let error = null;
    if (!svc) error = 'not_found';
    else if (svc.missing) error = 'missing';
    else if (!isSupported(svc)) error = 'unsupported';
    if (error) {
      errors.push({ line: i + 1, id: pid.slice(0, 64), error });
      continue;
    }
    entries.set(svc.id, {
      name: cleanText(name).slice(0, 300),
      category: cleanText(category).slice(0, 200),
      desc: cleanText(rest.join(' | ').replace(/\\n/g, '\n'), true).slice(0, 3000),
    });
  }
  if (errors.length) return { applied: 0, hidden: 0, errors: errors.slice(0, 100) };
  if (!entries.size) throw new AppError('nothing', 'Write at least one line');
  const hideOthers = truthy(ctx.body.hideOthers);
  let hidden = 0;
  tx(() => {
    for (const [id, e] of entries) {
      const sets = ['enabled = 1'];
      const vals = [];
      if (e.name) { sets.push('custom_name = ?'); vals.push(e.name); }
      if (e.category) { sets.push('custom_category = ?'); vals.push(e.category); }
      if (e.desc) { sets.push('custom_desc = ?'); vals.push(e.desc); }
      run(`UPDATE services SET ${sets.join(', ')} WHERE id = ?`, ...vals, id);
    }
    if (hideOthers) {
      for (const r of all('SELECT id FROM services WHERE enabled = 1')) {
        if (!entries.has(r.id)) {
          run('UPDATE services SET enabled = 0 WHERE id = ?', r.id);
          hidden++;
        }
      }
    }
  });
  invalidateCatalog();
  return { applied: entries.size, hidden, errors: [] };
});

// The filtered services as plain text, one per line, to translate elsewhere.
route('GET', '/api/admin/services/export', (ctx) => {
  requireAdmin(ctx);
  const f = serviceFilter(Object.fromEntries(ctx.url.searchParams));
  const total = get(`SELECT COUNT(*) AS n FROM services WHERE ${f.sql}`, ...f.args).n;
  const rows = all(`SELECT * FROM services WHERE ${f.sql} ORDER BY category, id LIMIT 1000`, ...f.args);
  const plain = (v) => String(v || '').replace(/\|/g, '/');
  const text = rows.map((s) => [
    s.provider_id, plain(s.name), plain(s.category), `${money(s.rate)} ${settings.currency}/1000`,
    `${s.min}-${s.max}`, s.refill ? 'refill' : 'no refill',
  ].join(' | ')).join('\n');
  return { count: rows.length, total, text };
});

route('POST', '/api/admin/sync', async (ctx) => {
  requireAdmin(ctx);
  return syncServices();
});

route('GET', '/api/admin/users', (ctx) => {
  requireAdmin(ctx);
  const sp = ctx.url.searchParams;
  const q = String(sp.get('q') || '').trim();
  const page = clampInt(sp.get('page'), 1, 100000, 1);
  const where = q ? 'WHERE u.email LIKE ? OR CAST(u.id AS TEXT) = ?' : '';
  const args = q ? ['%' + q + '%', q] : [];
  const total = get(`SELECT COUNT(*) AS n FROM users u ${where}`, ...args).n;
  const rows = all(`SELECT u.id, u.email, u.balance, u.blocked, u.created_at, (u.api_key_hash IS NOT NULL) AS api,
                    (SELECT COUNT(*) FROM orders o WHERE o.user_id = u.id) AS orders,
                    (SELECT COALESCE(SUM(charge - refunded), 0) FROM orders o WHERE o.user_id = u.id AND o.status != 'failed') AS spent
                    FROM users u ${where} ORDER BY u.id DESC LIMIT 50 OFFSET ?`, ...args, (page - 1) * 50);
  return { total, page, pages: Math.max(1, Math.ceil(total / 50)), users: rows };
});

route('POST', '/api/admin/users/:id/balance', (ctx, p) => {
  requireAdmin(ctx);
  const userId = parseInt(p.id, 10);
  const amount = toMicros(ctx.body.amount);
  if (!Number.isFinite(amount) || amount === 0 || Math.abs(amount) > 1e6 * MICRO) throw new AppError('bad_amount', 'Enter a valid amount');
  const note = String(ctx.body.note || '').trim().slice(0, 200) || null;
  const balance = tx(() => {
    const u = get('SELECT balance FROM users WHERE id = ?', userId);
    if (!u) throw new AppError('not_found', 'User not found', 404);
    const after = u.balance + amount;
    if (after < 0) throw new AppError('bad_amount', 'Balance cannot go below zero');
    run('UPDATE users SET balance = ? WHERE id = ?', after, userId);
    run(`INSERT INTO transactions (user_id, amount, balance_after, type, note, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
      userId, amount, after, amount > 0 ? 'deposit' : 'adjust', note, now());
    return after;
  });
  return { balance };
});

route('POST', '/api/admin/users/:id/block', (ctx, p) => {
  requireAdmin(ctx);
  const userId = parseInt(p.id, 10);
  const blocked = truthy(ctx.body.blocked) ? 1 : 0;
  const r = run('UPDATE users SET blocked = ? WHERE id = ?', blocked, userId);
  if (!r.changes) throw new AppError('not_found', 'User not found', 404);
  if (blocked) run('DELETE FROM sessions WHERE user_id = ?', userId);
  return { ok: true };
});

route('POST', '/api/admin/users/:id/password', async (ctx, p) => {
  requireAdmin(ctx);
  const userId = parseInt(p.id, 10);
  if (!get('SELECT 1 AS x FROM users WHERE id = ?', userId)) throw new AppError('not_found', 'User not found', 404);
  const password = newToken(9);
  run('UPDATE users SET pass_hash = ? WHERE id = ?', await hashPassword(password), userId);
  run('DELETE FROM sessions WHERE user_id = ?', userId);
  return { password };
});

route('GET', '/api/admin/orders', (ctx) => {
  requireAdmin(ctx);
  const sp = ctx.url.searchParams;
  const status = String(sp.get('status') || '');
  const q = String(sp.get('q') || '').trim();
  const page = clampInt(sp.get('page'), 1, 100000, 1);
  const where = ['1 = 1'];
  const args = [];
  if (status === 'active') where.push(`o.status IN ('submitting', 'pending', 'in_progress', 'processing')`);
  else if (status) { where.push('o.status = ?'); args.push(status); }
  if (q) {
    where.push('(CAST(o.id AS TEXT) = ? OR o.provider_order_id = ? OR o.link LIKE ? OR u.email LIKE ?)');
    args.push(q, q, '%' + q + '%', '%' + q + '%');
  }
  const sql = where.join(' AND ');
  const total = get(`SELECT COUNT(*) AS n FROM orders o JOIN users u ON u.id = o.user_id WHERE ${sql}`, ...args).n;
  const rows = all(`SELECT o.*, u.email FROM orders o JOIN users u ON u.id = o.user_id WHERE ${sql}
                    ORDER BY o.id DESC LIMIT 50 OFFSET ?`, ...args, (page - 1) * 50);
  return {
    total, page, pages: Math.max(1, Math.ceil(total / 50)),
    orders: rows.map((o) => ({
      id: o.id, email: o.email, userId: o.user_id, service: o.service_name, link: o.link, quantity: o.quantity,
      charge: o.charge, cost: o.cost, refunded: o.refunded, status: o.status, providerOrderId: o.provider_order_id,
      startCount: o.start_count, remains: o.remains, error: o.error, viaApi: !!o.via_api, createdAt: o.created_at,
    })),
  };
});

function adminOrder(id) {
  const o = get('SELECT * FROM orders WHERE id = ?', id);
  if (!o) throw new AppError('not_found', 'Order not found', 404);
  return o;
}

route('POST', '/api/admin/orders/:id/refund', (ctx, p) => {
  requireAdmin(ctx);
  const o = adminOrder(parseInt(p.id, 10));
  if (!['review', 'submitting', ...ACTIVE].includes(o.status)) throw new AppError('bad_state', 'Only active or review orders can be refunded here');
  const amount = tx(() => refundInTx(o.id, Number.MAX_SAFE_INTEGER, 'Refunded by support', 'canceled'));
  return { refunded: amount };
});

route('POST', '/api/admin/orders/:id/resend', async (ctx, p) => {
  requireAdmin(ctx);
  const o = adminOrder(parseInt(p.id, 10));
  if (o.status !== 'review' || o.provider_order_id) throw new AppError('bad_state', 'Only review orders without a provider ID can be resent');
  run(`UPDATE orders SET status = 'submitting', error = NULL, updated_at = ? WHERE id = ?`, now(), o.id);
  await submitToProvider(o.id);
  const after = adminOrder(o.id);
  return { status: after.status, error: after.error };
});

route('POST', '/api/admin/orders/:id/link', (ctx, p) => {
  requireAdmin(ctx);
  const o = adminOrder(parseInt(p.id, 10));
  const pid = String(ctx.body.providerOrderId || '').trim();
  if (o.status !== 'review') throw new AppError('bad_state', 'Only review orders can be linked');
  if (!/^[A-Za-z0-9_-]{1,64}$/.test(pid)) throw new AppError('bad_id', 'Enter the provider order number');
  run(`UPDATE orders SET status = 'pending', provider_order_id = ?, error = NULL, last_check = 0, updated_at = ? WHERE id = ?`, pid, now(), o.id);
  return { ok: true };
});

route('POST', '/api/admin/orders/:id/check', async (ctx, p) => {
  requireAdmin(ctx);
  const o = adminOrder(parseInt(p.id, 10));
  if (!o.provider_order_id) throw new AppError('bad_state', 'This order has no provider ID yet');
  await checkOrders([o]);
  return { status: adminOrder(o.id).status };
});

const SETTING_RULES = {
  site_name: (v) => String(v).trim().slice(0, 60) || DEFAULT_SETTINGS.site_name,
  site_name_en: (v) => String(v).trim().slice(0, 60) || DEFAULT_SETTINGS.site_name_en,
  default_margin: (v) => {
    const n = Number(v);
    if (!Number.isFinite(n) || n < 0 || n > 1000) throw new AppError('bad_margin', 'Default margin must be between 0 and 1000%');
    return Math.round(n * 100) / 100;
  },
  auto_enable_new: (v) => truthy(v),
  low_balance_alert: (v) => {
    const n = Number(v);
    if (!Number.isFinite(n) || n < 0) throw new AppError('bad_value', 'Alert level must be 0 or more');
    return n;
  },
  topup_text: (v) => String(v).slice(0, 2000),
  topup_text_en: (v) => String(v).slice(0, 2000),
  support_link: (v) => {
    const s = String(v).trim().slice(0, 300);
    if (s && !/^https:\/\//i.test(s)) throw new AppError('bad_link', 'Support link must start with https://');
    return s;
  },
  announcement: (v) => String(v).slice(0, 500),
};

route('GET', '/api/admin/settings', (ctx) => {
  requireAdmin(ctx);
  const out = {};
  for (const k of Object.keys(SETTING_RULES)) out[k] = settings[k];
  return {
    settings: out,
    info: {
      providerUrl: PROVIDER_URL ? PROVIDER_URL.replace(/^(https?:\/\/[^/]+).*/, '$1/…') : '',
      providerConfigured: !!(PROVIDER_URL && PROVIDER_KEY),
      telegramConfigured: !!(TG_TOKEN && TG_CHAT),
      dataDir: DATA_DIR,
      pollSeconds: POLL_SECONDS,
      syncHours: SYNC_HOURS,
    },
  };
});

route('POST', '/api/admin/settings', (ctx) => {
  requireAdmin(ctx);
  const updates = {};
  for (const [k, rule] of Object.entries(SETTING_RULES)) if (k in ctx.body) updates[k] = rule(ctx.body[k]);
  tx(() => { for (const [k, v] of Object.entries(updates)) setSetting(k, v); });
  if ('default_margin' in updates) invalidateCatalog();
  return { ok: true };
});

route('GET', '/api/admin/backup', (ctx) => {
  requireAdmin(ctx);
  const file = path.join(DATA_DIR, `backup-${Date.now()}.db`);
  db.exec(`VACUUM INTO '${file.replace(/'/g, "''")}'`);
  const size = fs.statSync(file).size;
  ctx.res.writeHead(200, {
    ...SECURITY_HEADERS,
    'Content-Type': 'application/octet-stream',
    'Content-Length': size,
    'Content-Disposition': `attachment; filename="store-backup-${new Date().toISOString().slice(0, 10)}.db"`,
    'Cache-Control': 'no-store',
  });
  const stream = fs.createReadStream(file);
  const cleanup = () => fs.unlink(file, () => {});
  stream.on('close', cleanup);
  stream.on('error', cleanup);
  stream.pipe(ctx.res);
  return NO_RESPONSE;
});

// ===================================================================
// Request handler
// ===================================================================
const server = http.createServer(async (req, res) => {
  const ctx = {
    req, res, cookies: [], body: {},
    ip: clientIp(req),
    secure: req.headers['x-forwarded-proto'] === 'https' || !!req.socket.encrypted,
  };
  try {
    const url = new URL(req.url, 'http://localhost');
    ctx.url = url;
    const method = req.method === 'HEAD' ? 'GET' : req.method;
    const p = url.pathname;

    if (method === 'GET' && (p === '/' || p === '/index.html')) return sendPage(req, res, 'index.html');
    if (method === 'GET' && (p === '/admin' || p === '/admin/')) return sendPage(req, res, 'admin.html');
    if (method === 'GET' && p === '/health') return sendRaw(req, res, 200, 'ok', { 'Content-Type': 'text/plain' });
    if (method === 'GET' && p === '/robots.txt') {
      return sendRaw(req, res, 200, 'User-agent: *\nDisallow: /admin\nDisallow: /api/\n', { 'Content-Type': 'text/plain' });
    }

    let match = null;
    for (const r of routes) {
      if (r.method !== method) continue;
      const m = r.re.exec(p);
      if (m) { match = { handler: r.handler, params: m.groups || {} }; break; }
    }
    if (!match) {
      if (p.startsWith('/api/')) return sendJson(ctx, 404, { error: 'not_found', message: 'Not found' });
      return sendRaw(req, res, 404, '<!doctype html><meta charset="utf-8"><title>404</title><p style="font-family:sans-serif">Page not found — <a href="/">home</a></p>',
        { 'Content-Type': 'text/html; charset=utf-8' });
    }

    if (limited('ip:' + ctx.ip, 600, 60)) throw new AppError('rate', 'Too many requests, slow down', 429);

    if (method === 'POST') {
      if (p !== '/api/v2') {
        // Browser calls must be JSON from this same site (blocks cross-site form attacks).
        if (!String(req.headers['content-type'] || '').toLowerCase().includes('application/json')) {
          throw new AppError('bad_request', 'JSON body required', 415);
        }
        const origin = req.headers.origin;
        if (origin) {
          const host = req.headers['x-forwarded-host'] || req.headers.host;
          let originHost = '';
          try { originHost = new URL(origin).host; } catch {}
          if (originHost !== host) throw new AppError('forbidden', 'Cross-site request blocked', 403);
        }
      }
      ctx.body = await parseBody(req);
    }

    const out = await match.handler(ctx, match.params);
    if (out !== NO_RESPONSE) sendJson(ctx, 200, out);
  } catch (e) {
    if (e instanceof AppError) {
      if (!res.headersSent) sendJson(ctx, e.status, { error: e.code, message: e.message });
    } else {
      console.error('Request failed:', req.method, req.url, e);
      if (!res.headersSent) sendJson(ctx, 500, { error: 'server', message: 'Server error, please try again' });
    }
  }
});

// ===================================================================
// Start
// ===================================================================
// Leftover backup copies from an interrupted download.
for (const f of fs.readdirSync(DATA_DIR)) {
  if (/^backup-\d+\.db$/.test(f)) fs.unlink(path.join(DATA_DIR, f), () => {});
}

// Orders that were being sent when the server stopped: a human must check them.
const stuck = run(`UPDATE orders SET status = 'review', error = COALESCE(error, 'Server restarted while sending to provider'),
                   updated_at = ? WHERE status = 'submitting'`, now());
if (stuck.changes) {
  console.warn(`${stuck.changes} order(s) moved to review after restart`);
  notify(`⚠️ ${stuck.changes} order(s) need review after a server restart`);
}

setInterval(pollOrders, POLL_SECONDS * 1000);
setInterval(() => syncServices().catch((e) => console.error('Scheduled sync failed:', e.message)), SYNC_HOURS * 3600 * 1000);
setInterval(checkProviderBalance, 15 * 60 * 1000);
setInterval(() => {
  run('DELETE FROM sessions WHERE expires_at < ?', now());
  const t = Date.now();
  for (const [k, b] of buckets) if (b.reset < t) buckets.delete(k);
}, 3600 * 1000);

setTimeout(() => {
  if (!PROVIDER_URL || !PROVIDER_KEY) return;
  const count = get('SELECT COUNT(*) AS n FROM services').n;
  if (!count || now() - Number(settings.last_sync || 0) > SYNC_HOURS * 3600) {
    syncServices().catch((e) => console.error('Startup sync failed:', e.message));
  }
  checkProviderBalance();
  pollOrders();
}, 3000);

server.listen(PORT, () => {
  console.log(`Store running on port ${PORT}`);
  console.log(`  Database:  ${DB_FILE}`);
  console.log(`  Provider:  ${PROVIDER_URL && PROVIDER_KEY ? 'configured' : 'NOT configured — set PROVIDER_API_URL and PROVIDER_API_KEY'}`);
  console.log(`  Admin:     ${ADMIN_ENABLED ? 'enabled at /admin' : 'DISABLED — set ADMIN_PASSWORD (10+ characters)'}`);
  console.log(`  Telegram:  ${TG_TOKEN && TG_CHAT ? 'alerts on' : 'alerts off'}`);
  if (NO_VOLUME) {
    console.warn('  WARNING: no volume attached — the database will be wiped on every deploy. Attach a volume!');
  }
});

function shutdown() {
  server.close(() => {
    try { db.close(); } catch {}
    process.exit(0);
  });
  setTimeout(() => process.exit(0), 5000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
