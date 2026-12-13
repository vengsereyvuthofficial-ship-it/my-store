'use strict';
/**
 * SMM Store — server (one file, no npm packages)
 * ------------------------------------------------------------------
 * Needs Node.js 22.13 or newer (uses the built-in node:sqlite database).
 *
 * Environment variables (set them in your hosting dashboard):
 *   PROVIDER_API_URL      Provider API address, usually ends with /api/v2       (required)
 *   PROVIDER_API_KEY      Your API key from the provider                         (required)
 *   ADMIN_PASSWORD        Password for the /admin panel, 10+ characters          (required)
 *   PORT                  Port the store listens on (Railway sets it)            (optional)
 *   DATA_DIR              Folder for the database, must be a persistent volume   (optional)
 *   PUBLIC_URL            Your site address, e.g. https://followersgood.com      (optional)
 *   TELEGRAM_BOT_TOKEN    Telegram bot token for alerts to you                   (optional)
 *   TELEGRAM_CHAT_ID      Your Telegram chat id for alerts                       (optional)
 *   RESEND_API_KEY        Email through Resend (https://resend.com)              (optional)
 *   BREVO_API_KEY         …or email through Brevo (https://brevo.com)            (optional)
 *   EMAIL_FROM            Sender, e.g.  FollowersGood <support@yourdomain.com>   (needed for email)
 *   GOOGLE_CLIENT_ID      "Continue with Google" sign-in                         (optional)
 *   GOOGLE_CLIENT_SECRET                                                         (optional)
 *   POLL_SECONDS          How often order statuses are checked (default 120)     (optional)
 *   SYNC_HOURS            How often services and prices are synced (default 6)   (optional)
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
const PUBLIC_URL = String(env.PUBLIC_URL || (env.RAILWAY_PUBLIC_DOMAIN ? 'https://' + env.RAILWAY_PUBLIC_DOMAIN : ''))
  .trim().replace(/\/+$/, '');
const TG_TOKEN = (env.TELEGRAM_BOT_TOKEN || '').trim();
const TG_CHAT = (env.TELEGRAM_CHAT_ID || '').trim();
const TG_API = (env.TELEGRAM_API_URL || 'https://api.telegram.org').replace(/\/+$/, '');
const POLL_SECONDS = Math.max(30, Number(env.POLL_SECONDS) || 120);
const SYNC_HOURS = Math.max(1, Number(env.SYNC_HOURS) || 6);

const RESEND_KEY = (env.RESEND_API_KEY || '').trim();
const BREVO_KEY = (env.BREVO_API_KEY || '').trim();
const EMAIL_FROM = (env.EMAIL_FROM || '').trim();
const EMAIL_PROVIDER = RESEND_KEY ? 'resend' : BREVO_KEY ? 'brevo' : '';
const EMAIL_ENABLED = !!(EMAIL_PROVIDER && EMAIL_FROM);
const RESEND_URL = env.RESEND_API_URL || 'https://api.resend.com/emails';
const BREVO_URL = env.BREVO_API_URL || 'https://api.brevo.com/v3/smtp/email';

const GOOGLE_ID = (env.GOOGLE_CLIENT_ID || '').trim();
const GOOGLE_SECRET = (env.GOOGLE_CLIENT_SECRET || '').trim();
const GOOGLE_ENABLED = !!(GOOGLE_ID && GOOGLE_SECRET);
const GOOGLE_AUTH_URL = env.GOOGLE_AUTH_URL || 'https://accounts.google.com/o/oauth2/v2/auth';
const GOOGLE_TOKEN_URL = env.GOOGLE_TOKEN_URL || 'https://oauth2.googleapis.com/token';
const GOOGLE_USERINFO_URL = env.GOOGLE_USERINFO_URL || 'https://openidconnect.googleapis.com/v1/userinfo';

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
    pass_hash    TEXT    NOT NULL,              -- 'oauth' for Google-only accounts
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
    provider_id TEXT    NOT NULL UNIQUE,        -- 'manual-…' for services you deliver yourself
    name        TEXT    NOT NULL,
    custom_name TEXT,
    category    TEXT    NOT NULL DEFAULT '',
    type        TEXT    NOT NULL DEFAULT 'Default',
    rate        INTEGER NOT NULL,               -- your cost per unit block (1000, or 1 for manual), micro-units
    min         INTEGER NOT NULL DEFAULT 1,
    max         INTEGER NOT NULL DEFAULT 1,
    refill      INTEGER NOT NULL DEFAULT 0,
    cancel      INTEGER NOT NULL DEFAULT 0,
    description TEXT,
    margin      REAL,                           -- NULL = use the default margin
    enabled     INTEGER NOT NULL DEFAULT 1,
    missing     INTEGER NOT NULL DEFAULT 0,     -- 1 = no longer offered by the provider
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
    charge            INTEGER NOT NULL,          -- what the customer paid
    cost              INTEGER NOT NULL DEFAULT 0, -- what the order cost you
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
    type          TEXT    NOT NULL,              -- deposit | bonus | referral | order | refund | adjust
    note          TEXT,
    order_id      INTEGER,
    created_at    INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_tx_user ON transactions(user_id, id DESC);

  CREATE TABLE IF NOT EXISTS settings (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
  );

  CREATE TABLE IF NOT EXISTS favorites (
    user_id    INTEGER NOT NULL,
    service_id INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (user_id, service_id)
  );

  CREATE TABLE IF NOT EXISTS payment_methods (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT    NOT NULL,
    details         TEXT,                        -- address / account number customers copy
    instructions    TEXT,
    reference_label TEXT,                        -- e.g. "Transaction ID (TXID)"
    min_amount      INTEGER NOT NULL DEFAULT 0,
    bonus_percent   REAL    NOT NULL DEFAULT 0,
    local_currency  TEXT,                        -- e.g. DZD
    local_rate      REAL,                        -- local units for 1 unit of the store currency
    enabled         INTEGER NOT NULL DEFAULT 1,
    sort            INTEGER NOT NULL DEFAULT 0,
    created_at      INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS deposits (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id        INTEGER NOT NULL,
    method_id      INTEGER,
    method_name    TEXT    NOT NULL,
    amount         INTEGER NOT NULL,             -- requested, store currency
    bonus_percent  REAL    NOT NULL DEFAULT 0,
    local_amount   REAL,
    local_currency TEXT,
    reference      TEXT    NOT NULL,
    note           TEXT,
    status         TEXT    NOT NULL DEFAULT 'pending', -- pending | approved | rejected
    credited       INTEGER NOT NULL DEFAULT 0,
    bonus          INTEGER NOT NULL DEFAULT 0,
    admin_note     TEXT,
    created_at     INTEGER NOT NULL,
    updated_at     INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_deposits_user   ON deposits(user_id, id DESC);
  CREATE INDEX IF NOT EXISTS idx_deposits_status ON deposits(status, id);

  -- Optional payment screenshot sent by the customer with a deposit (one per deposit).
  CREATE TABLE IF NOT EXISTS deposit_proofs (
    deposit_id  INTEGER PRIMARY KEY,
    mime        TEXT    NOT NULL,                -- image/jpeg | image/png | image/webp
    data        BLOB    NOT NULL,
    size        INTEGER NOT NULL,
    created_at  INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS tickets (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id      INTEGER NOT NULL,
    subject      TEXT    NOT NULL,
    status       TEXT    NOT NULL DEFAULT 'open', -- open (waiting for you) | answered | closed
    user_unread  INTEGER NOT NULL DEFAULT 0,
    admin_unread INTEGER NOT NULL DEFAULT 0,
    created_at   INTEGER NOT NULL,
    updated_at   INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_tickets_user ON tickets(user_id, updated_at DESC);

  CREATE TABLE IF NOT EXISTS ticket_messages (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ticket_id  INTEGER NOT NULL,
    sender     TEXT    NOT NULL,                  -- user | admin
    body       TEXT    NOT NULL,
    created_at INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_messages_ticket ON ticket_messages(ticket_id, id);

  CREATE TABLE IF NOT EXISTS password_resets (
    token_hash TEXT    PRIMARY KEY,
    user_id    INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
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
ensureColumn('services', 'source', `TEXT NOT NULL DEFAULT 'api'`);   // api | manual
ensureColumn('services', 'price', 'INTEGER');                         // manual: selling price per unit block
ensureColumn('services', 'unit', 'INTEGER NOT NULL DEFAULT 1000');    // 1000, or 1 for "per item"
ensureColumn('services', 'input_label', 'TEXT');                      // manual: what the customer must give you
ensureColumn('services', 'delivery_note', 'TEXT');                    // manual: e.g. "Delivered within 1-6 hours"
ensureColumn('services', 'platform', 'TEXT');                         // icon/platform override
ensureColumn('users', 'google_sub', 'TEXT');
ensureColumn('users', 'name', 'TEXT');
ensureColumn('users', 'ref_code', 'TEXT');
ensureColumn('users', 'referred_by', 'INTEGER');
ensureColumn('orders', 'manual', 'INTEGER NOT NULL DEFAULT 0');
ensureColumn('orders', 'delivery', 'TEXT');                           // what you delivered (shown to the customer)
ensureColumn('orders', 'eta', 'INTEGER');                             // scheduled delivery time
ensureColumn('orders', 'delivered_at', 'INTEGER');
db.exec(`
  CREATE UNIQUE INDEX IF NOT EXISTS idx_users_google ON users(google_sub) WHERE google_sub IS NOT NULL;
  CREATE UNIQUE INDEX IF NOT EXISTS idx_users_ref    ON users(ref_code)   WHERE ref_code IS NOT NULL;
  CREATE INDEX IF NOT EXISTS idx_users_referred      ON users(referred_by);
`);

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
  brand: 'FollowersGood',
  telegram_link: 'https://t.me/followersgood',
  announcement: '',
  default_margin: 40,
  auto_enable_new: false,
  low_balance_alert: 10,
  referral_percent: 0,
  email_order_updates: true,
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
function usd(m) {
  const v = (Number(m) || 0) / MICRO;
  const digits = Math.abs(v) >= 1 || v === 0 ? 2 : 4;
  const text = Math.abs(v).toFixed(digits);
  const sign = v < 0 ? '-' : '';
  return settings.currency === 'USD' ? `${sign}$${text}` : `${sign}${text} ${settings.currency}`;
}
function truthy(v) { return v === true || v === 1 || v === '1' || String(v).toLowerCase() === 'true'; }
function sha256(s) { return crypto.createHash('sha256').update(String(s)).digest('hex'); }
function newToken(bytes = 32) { return crypto.randomBytes(bytes).toString('base64url'); }
function clampInt(v, min, max, dflt) {
  const n = parseInt(v, 10);
  return Number.isFinite(n) ? Math.min(max, Math.max(min, n)) : dflt;
}
function escHtml(v) {
  return String(v ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}
function maskEmail(email) {
  const [user, domain] = String(email).split('@');
  return `${user.slice(0, 2)}***@${domain || ''}`;
}
function str(v, max) { return String(v ?? '').trim().slice(0, max); }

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
const hasPassword = (u) => String(u.pass_hash || '').startsWith('scrypt$');
const DUMMY_HASH_PROMISE = hashPassword(newToken());

async function fetchWithTimeout(url, options = {}, ms = 15000) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), ms);
  try {
    return await fetch(url, { ...options, signal: ctrl.signal });
  } finally {
    clearTimeout(timer);
  }
}

// ===================================================================
// Telegram alerts to you (optional)
// ===================================================================
const lastAlert = new Map();
async function notify(text) {
  if (!TG_TOKEN || !TG_CHAT) return;
  try {
    await fetchWithTimeout(`${TG_API}/bot${TG_TOKEN}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ chat_id: TG_CHAT, text: `[${settings.brand}] ${text}`, disable_web_page_preview: true }),
    });
  } catch (e) {
    console.error('Telegram alert failed:', e.message);
  }
}
// Sends a picture (a payment screenshot) with a caption; falls back to a text alert.
async function notifyPhoto(caption, image) {
  if (!TG_TOKEN || !TG_CHAT) return;
  try {
    const form = new FormData();
    form.append('chat_id', TG_CHAT);
    form.append('caption', `[${settings.brand}] ${caption}`.slice(0, 1000));
    form.append('photo', new Blob([image.data], { type: image.mime }), 'payment.' + (PROOF_EXT[image.mime] || 'jpg'));
    const r = await fetchWithTimeout(`${TG_API}/bot${TG_TOKEN}/sendPhoto`, { method: 'POST', body: form }, 30000);
    if (!r.ok) throw new Error('HTTP ' + r.status);
  } catch (e) {
    console.error('Telegram photo failed:', e.message);
    notify(caption);
  }
}
function notifyThrottled(key, text, seconds) {
  const t = Date.now();
  if (t - (lastAlert.get(key) || 0) < seconds * 1000) return;
  lastAlert.set(key, t);
  notify(text);
}

// ===================================================================
// Site address (for links in emails and the Google sign-in)
// ===================================================================
let knownBase = PUBLIC_URL || `http://localhost:${PORT}`;
function baseUrl(ctx) {
  if (PUBLIC_URL) return PUBLIC_URL;
  if (!ctx) return knownBase;
  const host = String(ctx.req.headers.host || ctx.req.headers['x-forwarded-host'] || `localhost:${PORT}`).split(',')[0].trim();
  return `${ctx.secure ? 'https' : 'http'}://${host}`;
}

// ===================================================================
// Email to customers (HTTPS API: Resend or Brevo)
// ===================================================================
let emailStatus = null;
function parseFrom(value) {
  const m = /^\s*"?([^"<]*?)"?\s*<([^>]+)>\s*$/.exec(value);
  return m ? { name: m[1].trim() || settings.brand, email: m[2].trim() } : { name: settings.brand, email: value.trim() };
}

async function sendEmail(to, subject, html, text) {
  if (!EMAIL_ENABLED) return { ok: false, error: 'Email is not set up' };
  const from = parseFrom(EMAIL_FROM);
  try {
    let res;
    if (EMAIL_PROVIDER === 'resend') {
      res = await fetchWithTimeout(RESEND_URL, {
        method: 'POST',
        headers: { Authorization: `Bearer ${RESEND_KEY}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ from: `${from.name} <${from.email}>`, to: [to], subject, html, text }),
      });
    } else {
      res = await fetchWithTimeout(BREVO_URL, {
        method: 'POST',
        headers: { 'api-key': BREVO_KEY, 'Content-Type': 'application/json', Accept: 'application/json' },
        body: JSON.stringify({ sender: from, to: [{ email: to }], subject, htmlContent: html, textContent: text }),
      });
    }
    if (!res.ok) throw new Error(`HTTP ${res.status}: ${(await res.text()).slice(0, 300)}`);
    emailStatus = { ok: true, at: now() };
    return { ok: true };
  } catch (e) {
    emailStatus = { ok: false, error: e.message, at: now() };
    console.error('Email failed:', e.message);
    return { ok: false, error: e.message };
  }
}

// One simple, clean layout for every email.
function emailLayout({ title, intro, rows = [], box = '', button = null, outro = '' }) {
  const brand = escHtml(settings.brand);
  const rowHtml = rows.map(([k, v]) => `
      <tr><td style="padding:8px 0;color:#667085;font-size:14px">${escHtml(k)}</td>
          <td style="padding:8px 0;color:#101828;font-size:14px;font-weight:600;text-align:right">${escHtml(v)}</td></tr>`).join('');
  const html = `<!doctype html><html><body style="margin:0;background:#F3F4F8;font-family:Arial,Helvetica,sans-serif">
  <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#F3F4F8;padding:24px 12px"><tr><td align="center">
  <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="max-width:520px;background:#ffffff;border-radius:16px;overflow:hidden">
    <tr><td style="background:#3F3CF0;padding:18px 24px;color:#ffffff;font-size:18px;font-weight:700">${brand}</td></tr>
    <tr><td style="padding:24px">
      <h1 style="margin:0 0 12px;font-size:20px;color:#101828">${escHtml(title)}</h1>
      ${intro ? `<p style="margin:0 0 16px;color:#344054;font-size:15px;line-height:1.6">${escHtml(intro)}</p>` : ''}
      ${rows.length ? `<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="border-top:1px solid #EAECF0;border-bottom:1px solid #EAECF0;margin:0 0 16px">${rowHtml}</table>` : ''}
      ${box ? `<div style="background:#F5F5FF;border:1px solid #E0E0FF;border-radius:12px;padding:14px 16px;margin:0 0 16px;color:#101828;font-size:14px;line-height:1.6;white-space:pre-wrap;font-family:Consolas,Menlo,monospace">${escHtml(box)}</div>` : ''}
      ${button ? `<p style="margin:0 0 16px"><a href="${escHtml(button.url)}" style="display:inline-block;background:#3F3CF0;color:#ffffff;text-decoration:none;font-weight:700;font-size:15px;padding:12px 22px;border-radius:10px">${escHtml(button.text)}</a></p>` : ''}
      ${outro ? `<p style="margin:0;color:#667085;font-size:13px;line-height:1.6">${escHtml(outro)}</p>` : ''}
    </td></tr>
    <tr><td style="padding:16px 24px;border-top:1px solid #EAECF0;color:#98A2B3;font-size:12px">${brand}${settings.telegram_link ? ` · Support: ${escHtml(settings.telegram_link)}` : ''}</td></tr>
  </table></td></tr></table></body></html>`;
  const text = [title, intro, ...rows.map(([k, v]) => `${k}: ${v}`), box, button ? `${button.text}: ${button.url}` : '', outro]
    .filter(Boolean).join('\n\n');
  return { html, text };
}

function mail(to, subject, content) {
  if (!EMAIL_ENABLED || !to) return;
  const { html, text } = emailLayout(content);
  sendEmail(to, subject, html, text).catch(() => {});
}

function utcTime(ts) {
  return new Date(ts * 1000).toISOString().replace('T', ' ').slice(0, 16) + ' UTC';
}

const emails = {
  welcome(u) {
    mail(u.email, `Welcome to ${settings.brand}`, {
      title: 'Your account is ready',
      intro: 'Add funds to your wallet, pick a service and paste your link — orders start automatically.',
      button: { text: 'Open my account', url: `${baseUrl()}/#/home` },
      outro: 'Questions? Reply on Telegram or open a ticket from the Support page.',
    });
  },
  reset(u, link) {
    mail(u.email, 'Reset your password', {
      title: 'Reset your password',
      intro: 'Use the button below to choose a new password. The link works for 1 hour. If you did not ask for this, ignore this email.',
      button: { text: 'Choose a new password', url: link },
    });
  },
  depositApproved(u, d, balance) {
    const rows = [['Deposit', `#${d.id}`], ['Method', d.method_name], ['Added', usd(d.amount)]];
    if (d.bonus > 0) rows.push(['Bonus', usd(d.bonus)]);
    rows.push(['New balance', usd(balance)]);
    mail(u.email, `Funds added: ${usd(d.credited)}`, {
      title: 'Your funds are in your wallet', rows,
      button: { text: 'Place an order', url: `${baseUrl()}/#/new` },
    });
  },
  depositRejected(u, d) {
    mail(u.email, `Deposit #${d.id} was not approved`, {
      title: 'We could not confirm your payment',
      intro: d.admin_note ? `Reason: ${d.admin_note}` : 'Contact support and we will sort it out.',
      rows: [['Deposit', `#${d.id}`], ['Method', d.method_name], ['Amount', usd(d.amount)], d.reference ? ['Reference', d.reference] : null].filter(Boolean),
      button: { text: 'Contact support', url: `${baseUrl()}/#/support` },
    });
  },
  orderUpdate(o, u) {
    const rows = [['Order', `#${o.id}`], ['Service', o.service_name], ['Quantity', String(o.quantity)]];
    let title;
    let subject;
    if (o.status === 'completed') {
      title = 'Your order is complete';
      subject = `Order #${o.id} completed`;
    } else if (o.status === 'partial') {
      title = 'Your order was partly delivered';
      subject = `Order #${o.id} partly delivered`;
      rows.push(['Refunded to wallet', usd(o.refunded)]);
    } else {
      title = 'Your order was canceled';
      subject = `Order #${o.id} canceled`;
      rows.push(['Refunded to wallet', usd(o.refunded)]);
    }
    mail(u.email, subject, { title, rows, button: { text: 'View my orders', url: `${baseUrl()}/#/orders` } });
  },
  manualReceived(o, u, svc) {
    mail(u.email, `Order #${o.id} received`, {
      title: 'We got your order',
      intro: svc && svc.delivery_note ? svc.delivery_note : 'We will deliver it to your account and let you know by email.',
      rows: [['Order', `#${o.id}`], ['Service', o.service_name], ['Quantity', String(o.quantity)], ['Paid', usd(o.charge)]],
      button: { text: 'Track my order', url: `${baseUrl()}/#/orders` },
    });
  },
  manualScheduled(o, u) {
    mail(u.email, `Order #${o.id} is scheduled`, {
      title: 'Your delivery is scheduled',
      intro: `We will deliver your order on ${utcTime(o.eta)}. You can also see the time in your local time zone in your account.`,
      rows: [['Order', `#${o.id}`], ['Service', o.service_name]],
      button: { text: 'Track my order', url: `${baseUrl()}/#/orders` },
    });
  },
  manualDelivered(o, u) {
    mail(u.email, `Order #${o.id} delivered`, {
      title: 'Your order is delivered',
      intro: 'Here are your delivery details. You can always find them again in your orders.',
      rows: [['Order', `#${o.id}`], ['Service', o.service_name]],
      box: o.delivery || '',
      button: { text: 'View my order', url: `${baseUrl()}/#/orders` },
    });
  },
  supportReply(u, t, body) {
    mail(u.email, `Re: ${t.subject}`, {
      title: 'New reply from support',
      box: body.length > 1500 ? body.slice(0, 1500) + '…' : body,
      button: { text: 'Open the conversation', url: `${baseUrl()}/#/support/${t.id}` },
    });
  },
};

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
// Platforms (icons and grouping in the store)
// ===================================================================
const PLATFORMS = [
  ['instagram', 'Instagram', /insta|\big\b/i],
  ['tiktok', 'TikTok', /tik\s?tok/i],
  ['youtube', 'YouTube', /you\s?tube|\byt\b/i],
  ['facebook', 'Facebook', /face\s?book|\bfb\b/i],
  ['telegram', 'Telegram', /telegram|\btg\b/i],
  ['x', 'X / Twitter', /twitter|tweet|\bx\b/i],
  ['threads', 'Threads', /threads/i],
  ['snapchat', 'Snapchat', /snap\s?chat/i],
  ['spotify', 'Spotify', /spotify/i],
  ['twitch', 'Twitch', /twitch/i],
  ['kick', 'Kick', /\bkick\b/i],
  ['discord', 'Discord', /discord/i],
  ['linkedin', 'LinkedIn', /linked\s?in/i],
  ['whatsapp', 'WhatsApp', /whats\s?app/i],
  ['soundcloud', 'SoundCloud', /soundcloud/i],
  ['pinterest', 'Pinterest', /pinterest/i],
  ['reddit', 'Reddit', /reddit/i],
  ['netflix', 'Netflix', /netflix/i],
  ['subscriptions', 'Subscriptions', /premium|subscription|chatgpt|canva|disney|shahid|prime video|\bhbo\b|iptv|gift card/i],
  ['google', 'Google', /google/i],
  ['website', 'Website traffic', /traffic|website|visitors/i],
];
const PLATFORM_IDS = new Set([...PLATFORMS.map((p) => p[0]), 'other']);
function detectPlatform(s) {
  if (s.platform && PLATFORM_IDS.has(s.platform)) return s.platform;
  for (const text of [s.custom_category, s.category, s.custom_name, s.name]) {
    if (!text) continue;
    for (const [id, , re] of PLATFORMS) if (re.test(text)) return id;
  }
  return 'other';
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
const isManual = (s) => s.source === 'manual';

function marginOf(s) {
  return s.margin === null || s.margin === undefined ? Number(settings.default_margin) || 0 : Number(s.margin);
}
const unitOf = (s) => (isManual(s) && Number(s.unit) === 1 ? 1 : 1000);
// Selling price per unit block (per 1000, or per item for manual services sold "each").
function sellRate(s) { return isManual(s) ? Math.max(0, Number(s.price) || 0) : Math.round(s.rate * (1 + marginOf(s) / 100)); }
function priceFor(s, quantity) { return Math.ceil(sellRate(s) * quantity / unitOf(s)); }
function costFor(s, quantity) { return Math.ceil(s.rate * quantity / unitOf(s)); }

let catalogCache = null;
function catalog() {
  if (catalogCache && Date.now() - catalogCache.at < 10 * 60 * 1000) return catalogCache;
  const since = now() - 30 * 86400;
  const popular = new Set(all(`SELECT service_id, COUNT(*) AS n FROM orders
                               WHERE created_at > ? AND status NOT IN ('failed', 'canceled')
                               GROUP BY service_id HAVING n >= 3 ORDER BY n DESC LIMIT 12`, since).map((r) => r.service_id));
  const speed = new Map(all(`SELECT service_id, AVG(delivered_at - created_at) AS secs, COUNT(*) AS n FROM orders
                             WHERE status = 'completed' AND delivered_at IS NOT NULL AND created_at > ?
                             GROUP BY service_id HAVING n >= 3`, since).map((r) => [r.service_id, r.secs]));
  const rows = all(`SELECT * FROM services WHERE enabled = 1 AND missing = 0 ORDER BY COALESCE(custom_category, category), id`);
  const items = rows.filter(isSupported).map((s) => ({
    id: s.id,
    name: s.custom_name || s.name,
    category: s.custom_category || s.category,
    platform: detectPlatform(s),
    type: typeKey(s.type) === 'custom comments' ? 'comments' : 'default',
    rate: sellRate(s),
    unit: unitOf(s),
    min: s.min,
    max: s.max,
    refill: !!s.refill,
    cancel: !!s.cancel,
    desc: s.custom_desc || s.description || '',
    manual: isManual(s),
    input: isManual(s) ? (s.input_label || '') : 'Link',
    delivery: isManual(s) ? (s.delivery_note || '') : '',
    popular: popular.has(s.id),
    avg: speed.has(s.id) ? Math.max(1, Math.round(speed.get(s.id) / 60)) : null, // minutes
  }));
  catalogCache = { items, json: JSON.stringify(items), at: Date.now() };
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
        if (!pid || pid.startsWith('manual-') || !Number.isFinite(rate) || rate < 0 || seen.has(pid)) continue;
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
        const existing = get(`SELECT id FROM services WHERE provider_id = ? AND source = 'api'`, pid);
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
      for (const row of all(`SELECT id, provider_id FROM services WHERE missing = 0 AND source = 'api'`)) {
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

// Email the customer about a finished order (not for reseller API orders).
function emailOrderFinished(orderId) {
  if (!EMAIL_ENABLED || !settings.email_order_updates) return;
  const o = get('SELECT * FROM orders WHERE id = ?', orderId);
  if (!o || o.via_api || !['completed', 'partial', 'canceled'].includes(o.status)) return;
  const u = get('SELECT email FROM users WHERE id = ?', o.user_id);
  if (u) emails.orderUpdate(o, u);
}

async function placeOrder(user, input, viaApi) {
  const serviceId = parseInt(input.service, 10);
  const svc = serviceId ? get('SELECT * FROM services WHERE id = ?', serviceId) : null;
  if (!svc || !svc.enabled || svc.missing || !isSupported(svc)) throw new AppError('bad_service', 'Service is not available');
  const manual = isManual(svc);
  if (manual && viaApi) throw new AppError('bad_service', 'Service is not available');

  let link = String(input.link || '').trim();
  if (manual) {
    const needs = String(svc.input_label || '').trim();
    if (needs && (!link || link.length > 500)) throw new AppError('bad_link', `Please fill in: ${needs}`);
    link = needs ? link : (link.slice(0, 500) || '—');
  } else if (!link || link.length > 500 || /\s/.test(link)) {
    throw new AppError('bad_link', 'Please enter a valid link or username');
  }

  let quantity;
  let comments = null;
  if (!manual && typeKey(svc.type) === 'custom comments') {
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
    const r = run(`INSERT INTO orders (user_id, service_id, service_name, link, quantity, comments, charge, cost, status, via_api, manual, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      user.id, svc.id, svc.custom_name || svc.name, link, quantity, comments, charge, cost,
      manual ? 'pending' : 'submitting', viaApi ? 1 : 0, manual ? 1 : 0, t, t);
    const id = Number(r.lastInsertRowid);
    run(`INSERT INTO transactions (user_id, amount, balance_after, type, note, order_id, created_at)
         VALUES (?, ?, ?, 'order', NULL, ?, ?)`, user.id, -charge, balanceAfter, id, t);
    return id;
  });

  if (manual) {
    const o = get('SELECT * FROM orders WHERE id = ?', orderId);
    notify(`🛒 New order to deliver: #${orderId} ${o.service_name} × ${quantity} (${usd(charge)}) from ${user.email}. Deliver it from /admin.`);
    emails.manualReceived(o, user, svc);
    return o;
  }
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
  const finished = tx(() => {
    const o = get('SELECT * FROM orders WHERE id = ?', orderId);
    if (!o || !ACTIVE.includes(o.status)) return false; // already finished or under review
    const startCount = parseInt(data.start_count, 10);
    let remains = parseInt(data.remains, 10);
    if (!Number.isFinite(remains)) remains = o.remains;
    const providerCharge = data.charge !== undefined && data.charge !== null && data.charge !== '' ? toMicros(data.charge) : NaN;
    const cost = Number.isFinite(providerCharge) && providerCharge >= 0 ? providerCharge : o.cost;
    const deliveredAt = st === 'completed' || st === 'partial' ? (o.delivered_at || now()) : o.delivered_at;
    run(`UPDATE orders SET status = ?, start_count = ?, remains = ?, cost = ?, delivered_at = ?, last_check = ?, updated_at = ? WHERE id = ?`,
      st, Number.isFinite(startCount) ? startCount : o.start_count, Number.isFinite(remains) ? remains : null,
      cost, deliveredAt, now(), now(), o.id);
    if (st === 'canceled') {
      refundInTx(o.id, o.charge, 'Order canceled — refunded', 'canceled');
    } else if (st === 'partial') {
      const rem = Math.max(0, Math.min(o.quantity, Number.isFinite(remains) ? remains : 0));
      refundInTx(o.id, Math.floor(o.charge * rem / o.quantity), 'Partial delivery — difference refunded', 'partial');
    }
    return st === 'completed' || st === 'partial' || st === 'canceled';
  });
  if (finished) emailOrderFinished(orderId);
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
    id: o.id, service_id: o.service_id, service: o.service_name, link: o.link, quantity: o.quantity,
    charge: o.charge, refunded: o.refunded, status: o.status,
    start_count: o.start_count, remains: o.remains, created_at: o.created_at,
    can_refill: canRefill(o), manual: !!o.manual, delivery: o.delivery || null, eta: o.eta || null,
    delivered_at: o.delivered_at || null,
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
// Accounts: referral codes
// ===================================================================
const REF_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
function ensureRefCode(u) {
  if (u.ref_code) return u.ref_code;
  for (let i = 0; i < 10; i++) {
    const bytes = crypto.randomBytes(7);
    const code = [...bytes].map((b) => REF_ALPHABET[b % REF_ALPHABET.length]).join('');
    try {
      run('UPDATE users SET ref_code = ? WHERE id = ? AND ref_code IS NULL', code, u.id);
      const fresh = get('SELECT ref_code FROM users WHERE id = ?', u.id);
      if (fresh && fresh.ref_code) return fresh.ref_code;
    } catch (e) {
      if (!/UNIQUE/i.test(e.message)) throw e;
    }
  }
  return null;
}
function referrerFor(code, excludeEmail) {
  const c = String(code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 16);
  if (!c) return null;
  const r = get('SELECT id, email FROM users WHERE ref_code = ?', c);
  return r && r.email.toLowerCase() !== String(excludeEmail || '').toLowerCase() ? r.id : null;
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
  if (buf.length > 1024 && !String(h['Content-Type'] || '').startsWith('image/') && /\bgzip\b/.test(req.headers['accept-encoding'] || '')) {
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
function redirect(ctx, location) {
  const headers = { ...SECURITY_HEADERS, Location: location, 'Cache-Control': 'no-store', 'Content-Length': 0 };
  if (ctx.cookies.length) headers['Set-Cookie'] = ctx.cookies;
  ctx.res.writeHead(302, headers);
  ctx.res.end();
  return NO_RESPONSE;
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
const BODY_LIMIT = 256 * 1024;
async function parseBody(req, limit = BODY_LIMIT) {
  const ct = String(req.headers['content-type'] || '').toLowerCase();
  if (Number(req.headers['content-length']) > limit) throw new AppError('too_large', 'Request is too large', 413);
  const raw = await readBody(req, limit);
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
function signIn(ctx, userId) {
  ctx.cookies.push(cookieString('sid', createSession(userId, false, USER_SESSION_TTL), USER_SESSION_TTL, ctx.secure));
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
function route(method, pattern, handler, opts = {}) {
  const re = new RegExp('^' + pattern.replace(/:(\w+)/g, '(?<$1>[^/]+)') + '$');
  routes.push({ method, re, handler, bodyLimit: opts.bodyLimit || BODY_LIMIT });
}

// ===================================================================
// Routes: public
// ===================================================================
let publicStats = null;
function getPublicStats() {
  if (publicStats && Date.now() - publicStats.at < 60000) return publicStats;
  publicStats = {
    services: catalog().items.length,
    completed: get(`SELECT COUNT(*) AS n FROM orders WHERE status IN ('completed', 'partial')`).n,
    at: Date.now(),
  };
  return publicStats;
}

route('GET', '/api/config', () => {
  const stats = getPublicStats();
  return {
    brand: settings.brand,
    telegram: settings.telegram_link,
    announcement: settings.announcement,
    currency: settings.currency,
    google: GOOGLE_ENABLED,
    emailReset: EMAIL_ENABLED,
    referralPercent: Number(settings.referral_percent) || 0,
    platforms: PLATFORMS.map(([id, label]) => ({ id, label })),
    stats: { services: stats.services, completed: stats.completed },
  };
});

route('GET', '/api/services', (ctx) => {
  sendJson(ctx, 200, null, catalog().json);
  return NO_RESPONSE;
});

// ===================================================================
// Routes: sign up, sign in, password reset, Google
// ===================================================================
const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

route('POST', '/api/register', async (ctx) => {
  if (limited('register:' + ctx.ip, 10, 3600)) throw new AppError('rate', 'Too many attempts, please try later', 429);
  const email = String(ctx.body.email || '').trim().toLowerCase();
  const password = String(ctx.body.password || '');
  if (email.length > 200 || !EMAIL_RE.test(email)) throw new AppError('bad_email', 'Please enter a valid email');
  if (password.length < 8 || password.length > 200) throw new AppError('weak_password', 'Password must be at least 8 characters');
  if (get('SELECT 1 AS x FROM users WHERE email = ?', email)) throw new AppError('email_taken', 'This email is already registered');
  const hash = await hashPassword(password);
  const referredBy = referrerFor(ctx.body.ref, email);
  let r;
  try {
    r = run('INSERT INTO users (email, pass_hash, referred_by, created_at) VALUES (?, ?, ?, ?)', email, hash, referredBy, now());
  } catch (e) {
    if (/UNIQUE/i.test(e.message)) throw new AppError('email_taken', 'This email is already registered');
    throw e;
  }
  const id = Number(r.lastInsertRowid);
  signIn(ctx, id);
  emails.welcome({ email });
  return { ok: true };
});

route('POST', '/api/login', async (ctx) => {
  if (limited('login:' + ctx.ip, 20, 900)) throw new AppError('rate', 'Too many attempts, please try later', 429);
  const email = String(ctx.body.email || '').trim().toLowerCase();
  const password = String(ctx.body.password || '');
  const u = get('SELECT * FROM users WHERE email = ?', email);
  if (u && !hasPassword(u)) throw new AppError('use_google', 'This account signs in with Google', 401);
  const ok = u ? await verifyPassword(password, u.pass_hash) : (await verifyPassword(password, await DUMMY_HASH_PROMISE), false);
  if (!u || !ok) throw new AppError('bad_login', 'Wrong email or password', 401);
  if (u.blocked) throw new AppError('blocked', 'Account is blocked', 403);
  signIn(ctx, u.id);
  return { ok: true };
});

route('POST', '/api/logout', (ctx) => {
  const token = parseCookies(ctx.req).sid;
  if (token) run('DELETE FROM sessions WHERE token_hash = ?', sha256(token));
  ctx.cookies.push(cookieString('sid', '', 0, ctx.secure));
  return { ok: true };
});

route('POST', '/api/password/forgot', (ctx) => {
  if (!EMAIL_ENABLED) throw new AppError('email_off', 'Password reset by email is not available. Contact support.', 503);
  const email = String(ctx.body.email || '').trim().toLowerCase();
  if (!EMAIL_RE.test(email)) throw new AppError('bad_email', 'Please enter a valid email');
  if (limited('forgot:' + ctx.ip, 5, 3600) || limited('forgot:' + email, 3, 3600)) {
    throw new AppError('rate', 'Too many attempts, please try later', 429);
  }
  const u = get('SELECT * FROM users WHERE email = ?', email);
  if (u && !u.blocked) {
    const token = newToken();
    run('INSERT INTO password_resets (token_hash, user_id, expires_at) VALUES (?, ?, ?)', sha256(token), u.id, now() + 3600);
    emails.reset(u, `${baseUrl(ctx)}/#/reset/${token}`);
  }
  return { ok: true }; // same answer whether or not the account exists
});

route('POST', '/api/password/reset', async (ctx) => {
  if (limited('reset:' + ctx.ip, 10, 3600)) throw new AppError('rate', 'Too many attempts, please try later', 429);
  const token = String(ctx.body.token || '');
  const password = String(ctx.body.password || '');
  if (password.length < 8 || password.length > 200) throw new AppError('weak_password', 'Password must be at least 8 characters');
  const r = token ? get('SELECT * FROM password_resets WHERE token_hash = ? AND expires_at > ?', sha256(token), now()) : null;
  if (!r) throw new AppError('bad_token', 'This link has expired. Ask for a new one.');
  const u = get('SELECT * FROM users WHERE id = ?', r.user_id);
  if (!u || u.blocked) throw new AppError('bad_token', 'This link has expired. Ask for a new one.');
  const hash = await hashPassword(password);
  tx(() => {
    run('UPDATE users SET pass_hash = ? WHERE id = ?', hash, u.id);
    run('DELETE FROM password_resets WHERE user_id = ?', u.id);
    run('DELETE FROM sessions WHERE user_id = ?', u.id);
  });
  signIn(ctx, u.id);
  return { ok: true };
});

function googleRedirectUri(ctx) { return `${baseUrl(ctx)}/auth/google/callback`; }

route('GET', '/auth/google', (ctx) => {
  if (!GOOGLE_ENABLED) return redirect(ctx, '/#/login?error=google_off');
  const state = newToken(16);
  const ref = String(ctx.url.searchParams.get('ref') || '').replace(/[^A-Za-z0-9]/g, '').slice(0, 16);
  ctx.cookies.push(cookieString('g_state', `${state}.${ref}`, 600, ctx.secure));
  const params = new URLSearchParams({
    client_id: GOOGLE_ID,
    redirect_uri: googleRedirectUri(ctx),
    response_type: 'code',
    scope: 'openid email profile',
    state,
    prompt: 'select_account',
  });
  return redirect(ctx, `${GOOGLE_AUTH_URL}?${params}`);
});

route('GET', '/auth/google/callback', async (ctx) => {
  const q = ctx.url.searchParams;
  const [saved = '', ref = ''] = String(parseCookies(ctx.req).g_state || '').split('.');
  ctx.cookies.push(cookieString('g_state', '', 0, ctx.secure));
  if (!GOOGLE_ENABLED || !q.get('code') || !saved || q.get('state') !== saved) return redirect(ctx, '/#/login?error=google');
  try {
    const tokenRes = await fetchWithTimeout(GOOGLE_TOKEN_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded', Accept: 'application/json' },
      body: new URLSearchParams({
        code: q.get('code'), client_id: GOOGLE_ID, client_secret: GOOGLE_SECRET,
        redirect_uri: googleRedirectUri(ctx), grant_type: 'authorization_code',
      }),
    });
    const tok = await tokenRes.json();
    if (!tok.access_token) throw new Error('No access token: ' + JSON.stringify(tok).slice(0, 200));
    const infoRes = await fetchWithTimeout(GOOGLE_USERINFO_URL, { headers: { Authorization: `Bearer ${tok.access_token}` } });
    const info = await infoRes.json();
    const verified = info.email_verified === true || info.email_verified === 'true';
    if (!info.sub || !info.email || !verified) throw new Error('Google did not confirm the email');
    const email = String(info.email).trim().toLowerCase();
    const sub = String(info.sub);
    const name = str(cleanText(info.name || ''), 80) || null;

    let u = get('SELECT * FROM users WHERE google_sub = ?', sub) || get('SELECT * FROM users WHERE email = ?', email);
    let isNew = false;
    if (!u) {
      const r = run('INSERT INTO users (email, pass_hash, google_sub, name, referred_by, created_at) VALUES (?, ?, ?, ?, ?, ?)',
        email, 'oauth', sub, name, referrerFor(ref, email), now());
      u = get('SELECT * FROM users WHERE id = ?', Number(r.lastInsertRowid));
      isNew = true;
    } else if (!u.google_sub || (!u.name && name)) {
      run('UPDATE users SET google_sub = COALESCE(google_sub, ?), name = COALESCE(name, ?) WHERE id = ?', sub, name, u.id);
    }
    if (u.blocked) return redirect(ctx, '/#/login?error=blocked');
    signIn(ctx, u.id);
    if (isNew) emails.welcome(u);
    return redirect(ctx, '/#/home');
  } catch (e) {
    console.error('Google sign-in failed:', e.message);
    return redirect(ctx, '/#/login?error=google');
  }
});

// ===================================================================
// Routes: customer account
// ===================================================================
route('GET', '/api/me', (ctx) => {
  const u = requireUser(ctx);
  const stats = get(`SELECT COUNT(*) AS n, COALESCE(SUM(charge - refunded), 0) AS spent FROM orders
                     WHERE user_id = ? AND status NOT IN ('failed', 'canceled')`, u.id);
  const ref = get(`SELECT (SELECT COUNT(*) FROM users WHERE referred_by = ?) AS n,
                          (SELECT COALESCE(SUM(amount), 0) FROM transactions WHERE user_id = ? AND type = 'referral') AS earned`, u.id, u.id);
  return {
    email: u.email,
    name: u.name || '',
    balance: u.balance,
    currency: settings.currency,
    hasApiKey: !!u.api_key_hash,
    hasPassword: hasPassword(u),
    google: !!u.google_sub,
    createdAt: u.created_at,
    orders: stats.n,
    spent: stats.spent,
    refCode: ensureRefCode(u),
    refCount: ref.n,
    refEarned: ref.earned,
    supportUnread: get('SELECT COUNT(*) AS n FROM tickets WHERE user_id = ? AND user_unread > 0', u.id).n,
    pendingDeposits: get(`SELECT COUNT(*) AS n FROM deposits WHERE user_id = ? AND status = 'pending'`, u.id).n,
    favorites: all('SELECT service_id FROM favorites WHERE user_id = ? ORDER BY created_at DESC', u.id).map((r) => r.service_id),
  };
});

route('POST', '/api/me/password', async (ctx) => {
  const u = requireUser(ctx);
  if (limited('password:' + u.id, 10, 900)) throw new AppError('rate', 'Too many attempts, please try later', 429);
  const next = String(ctx.body.next || '');
  if (hasPassword(u) && !(await verifyPassword(String(ctx.body.current || ''), u.pass_hash))) {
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

route('POST', '/api/favorites/:id', (ctx, p) => {
  const u = requireUser(ctx);
  const sid = parseInt(p.id, 10);
  if (!get('SELECT 1 AS x FROM services WHERE id = ?', sid)) throw new AppError('not_found', 'Service not found', 404);
  if (truthy(ctx.body.on)) {
    if (get('SELECT COUNT(*) AS n FROM favorites WHERE user_id = ?', u.id).n >= 200) throw new AppError('too_many', 'You can save up to 200 favorites');
    run('INSERT OR IGNORE INTO favorites (user_id, service_id, created_at) VALUES (?, ?, ?)', u.id, sid, now());
  } else {
    run('DELETE FROM favorites WHERE user_id = ? AND service_id = ?', u.id, sid);
  }
  return { favorites: all('SELECT service_id FROM favorites WHERE user_id = ? ORDER BY created_at DESC', u.id).map((r) => r.service_id) };
});

// ===================================================================
// Routes: orders
// ===================================================================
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
// Routes: add funds (payment methods + deposit requests)
// ===================================================================
function publicMethod(m) {
  return {
    id: m.id, name: m.name, details: m.details || '', instructions: m.instructions || '',
    referenceLabel: m.reference_label || 'Transaction ID / reference',
    min: m.min_amount, bonus: m.bonus_percent, localCurrency: m.local_currency || '', localRate: m.local_rate || null,
  };
}
function publicDeposit(d) {
  return {
    id: d.id, method: d.method_name, amount: d.amount, bonus: d.bonus, credited: d.credited, status: d.status,
    reference: d.reference, localAmount: d.local_amount, localCurrency: d.local_currency, note: d.admin_note || '',
    hasProof: !!d.proof_at, proofAt: d.proof_at || null,
    created_at: d.created_at, updated_at: d.updated_at,
  };
}
const DEPOSIT_SELECT = `SELECT d.*, p.created_at AS proof_at, p.size AS proof_size
  FROM deposits d LEFT JOIN deposit_proofs p ON p.deposit_id = d.id`;
const depositById = (id) => get(`${DEPOSIT_SELECT} WHERE d.id = ?`, id);

// ---------- payment screenshots ----------
const PROOF_MAX_BYTES = 3 * 1024 * 1024;
const PROOF_BODY_LIMIT = 5 * 1024 * 1024; // the picture travels as base64 text, about a third bigger
const PROOF_EXT = { 'image/jpeg': 'jpg', 'image/png': 'png', 'image/webp': 'webp' };
// The type is read from the file's first bytes, not from what the browser claims.
function sniffImage(b) {
  if (b.length > 3 && b[0] === 0xFF && b[1] === 0xD8 && b[2] === 0xFF) return 'image/jpeg';
  if (b.length > 8 && b.readUInt32BE(0) === 0x89504E47 && b.readUInt32BE(4) === 0x0D0A1A0A) return 'image/png';
  if (b.length > 12 && b.toString('latin1', 0, 4) === 'RIFF' && b.toString('latin1', 8, 12) === 'WEBP') return 'image/webp';
  return null;
}
// Takes a data URL ("data:image/jpeg;base64,...") and returns { mime, data }, or null when nothing was attached.
function parseProof(v) {
  if (v === undefined || v === null || v === '') return null;
  const s = String(v);
  const comma = s.indexOf(',');
  if (!s.startsWith('data:image/') || comma < 0 || comma > 64 || !s.slice(0, comma).endsWith(';base64')) {
    throw new AppError('bad_image', 'Attach the screenshot as a JPG, PNG or WebP picture');
  }
  const data = Buffer.from(s.slice(comma + 1), 'base64');
  if (data.length > PROOF_MAX_BYTES) throw new AppError('image_too_large', 'The picture is too large. Use one under 3 MB', 413);
  const mime = sniffImage(data);
  if (!mime || data.length < 64) throw new AppError('bad_image', 'Attach the screenshot as a JPG, PNG or WebP picture');
  return { mime, data };
}
function saveProof(depositId, proof) {
  run(`INSERT INTO deposit_proofs (deposit_id, mime, data, size, created_at) VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(deposit_id) DO UPDATE SET mime = excluded.mime, data = excluded.data, size = excluded.size, created_at = excluded.created_at`,
    depositId, proof.mime, proof.data, proof.data.length, now());
}
function sendProof(ctx, depositId) {
  const p = get('SELECT mime, data FROM deposit_proofs WHERE deposit_id = ?', depositId);
  if (!p) throw new AppError('not_found', 'No screenshot for this payment', 404);
  sendRaw(ctx.req, ctx.res, 200, Buffer.from(p.data), {
    'Content-Type': p.mime,
    'Cache-Control': 'private, max-age=86400',
    'Content-Disposition': `inline; filename="payment-${depositId}.${PROOF_EXT[p.mime] || 'jpg'}"`,
    'Content-Security-Policy': "default-src 'none'; img-src 'self'; style-src 'unsafe-inline'",
  });
  return NO_RESPONSE;
}

route('GET', '/api/payment-methods', (ctx) => {
  requireUser(ctx);
  return { methods: all('SELECT * FROM payment_methods WHERE enabled = 1 ORDER BY sort, id').map(publicMethod) };
});

route('GET', '/api/deposits', (ctx) => {
  const u = requireUser(ctx);
  return { deposits: all(`${DEPOSIT_SELECT} WHERE d.user_id = ? ORDER BY d.id DESC LIMIT 50`, u.id).map(publicDeposit) };
});

route('POST', '/api/deposits', (ctx) => {
  const u = requireUser(ctx);
  if (limited('deposit:' + u.id, 10, 3600)) throw new AppError('rate', 'Too many requests, please try later', 429);
  const m = get('SELECT * FROM payment_methods WHERE id = ? AND enabled = 1', parseInt(ctx.body.method, 10));
  if (!m) throw new AppError('bad_method', 'Choose a payment method');
  const amount = toMicros(ctx.body.amount);
  const min = Math.max(m.min_amount, 0.01 * MICRO);
  if (!Number.isFinite(amount) || amount < min) throw new AppError('bad_amount', `The minimum for ${m.name} is ${usd(min)}`);
  if (amount > 100000 * MICRO) throw new AppError('bad_amount', 'Amount is too large');
  const reference = str(ctx.body.reference, 200);
  const proof = parseProof(ctx.body.proof);
  if (!proof && reference.length < 3) throw new AppError('bad_reference', 'Enter the transaction ID or attach a screenshot of your payment');
  if (reference && get(`SELECT 1 AS x FROM deposits WHERE reference = ? AND method_id = ? AND status != 'rejected'`, reference, m.id)) {
    throw new AppError('duplicate_reference', 'This reference was already sent');
  }
  if (get(`SELECT COUNT(*) AS n FROM deposits WHERE user_id = ? AND status = 'pending'`, u.id).n >= 5) {
    throw new AppError('too_many', 'You already have 5 payments waiting for confirmation');
  }
  const localAmount = m.local_currency && m.local_rate ? Math.round(amount / MICRO * m.local_rate * 100) / 100 : null;
  const t = now();
  const id = tx(() => {
    const r = run(`INSERT INTO deposits (user_id, method_id, method_name, amount, bonus_percent, local_amount, local_currency, reference, note, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      u.id, m.id, m.name, amount, m.bonus_percent || 0, localAmount, m.local_currency || null, reference, str(ctx.body.note, 300) || null, t, t);
    const newId = Number(r.lastInsertRowid);
    if (proof) saveProof(newId, proof);
    return newId;
  });
  const d = depositById(id);
  const alert = `💰 New payment to confirm: #${d.id} ${usd(amount)}${localAmount ? ` (${localAmount} ${m.local_currency})` : ''} via ${m.name} from ${u.email}.`
    + (reference ? ` Ref: ${reference}` : '') + (proof ? ' Screenshot attached.' : '');
  if (proof) notifyPhoto(alert, proof); else notify(alert);
  return { deposit: publicDeposit(d) };
}, { bodyLimit: PROOF_BODY_LIMIT });

// Attach or replace the screenshot of a payment that is still waiting for confirmation.
route('POST', '/api/deposits/:id/proof', (ctx, p) => {
  const u = requireUser(ctx);
  if (limited('proof:' + u.id, 10, 3600)) throw new AppError('rate', 'Too many uploads, please try later', 429);
  const d = get('SELECT * FROM deposits WHERE id = ? AND user_id = ?', parseInt(p.id, 10), u.id);
  if (!d) throw new AppError('not_found', 'Payment not found', 404);
  if (d.status !== 'pending') throw new AppError('bad_state', 'This payment was already handled');
  const proof = parseProof(ctx.body.proof);
  if (!proof) throw new AppError('bad_image', 'Attach a screenshot of your payment');
  saveProof(d.id, proof);
  run('UPDATE deposits SET updated_at = ? WHERE id = ?', now(), d.id);
  notifyPhoto(`📎 Screenshot added to payment #${d.id} (${usd(d.amount)} via ${d.method_name}) from ${u.email}.`, proof);
  return { deposit: publicDeposit(depositById(d.id)) };
}, { bodyLimit: PROOF_BODY_LIMIT });

route('GET', '/api/deposits/:id/proof', (ctx, p) => {
  const u = requireUser(ctx);
  const d = get('SELECT id FROM deposits WHERE id = ? AND user_id = ?', parseInt(p.id, 10), u.id);
  if (!d) throw new AppError('not_found', 'Payment not found', 404);
  return sendProof(ctx, d.id);
});

// ===================================================================
// Routes: support tickets
// ===================================================================
function ticketSummary(t) {
  const last = get('SELECT sender, body, created_at FROM ticket_messages WHERE ticket_id = ? ORDER BY id DESC LIMIT 1', t.id);
  return {
    id: t.id, subject: t.subject, status: t.status, unread: t.user_unread, updated_at: t.updated_at,
    last: last ? { from: last.sender, text: last.body.slice(0, 140), at: last.created_at } : null,
  };
}
function messagesOf(ticketId) {
  return all('SELECT id, sender, body, created_at FROM ticket_messages WHERE ticket_id = ? ORDER BY id', ticketId);
}
function cleanMessage(v) {
  const body = String(v ?? '').replace(/\r\n?/g, '\n').trim().slice(0, 4000);
  if (!body) throw new AppError('bad_message', 'Write a message');
  return body;
}

route('GET', '/api/tickets', (ctx) => {
  const u = requireUser(ctx);
  return { tickets: all('SELECT * FROM tickets WHERE user_id = ? ORDER BY updated_at DESC LIMIT 100', u.id).map(ticketSummary) };
});

route('POST', '/api/tickets', (ctx) => {
  const u = requireUser(ctx);
  if (limited('ticket:' + u.id, 6, 3600)) throw new AppError('rate', 'Too many new tickets, please use an open one', 429);
  const subject = str(cleanText(ctx.body.subject), 120);
  if (subject.length < 3) throw new AppError('bad_subject', 'Write a short subject');
  const body = cleanMessage(ctx.body.message);
  const t = now();
  const id = tx(() => {
    const r = run(`INSERT INTO tickets (user_id, subject, status, admin_unread, created_at, updated_at) VALUES (?, ?, 'open', 1, ?, ?)`,
      u.id, subject, t, t);
    const ticketId = Number(r.lastInsertRowid);
    run(`INSERT INTO ticket_messages (ticket_id, sender, body, created_at) VALUES (?, 'user', ?, ?)`, ticketId, body, t);
    return ticketId;
  });
  notify(`💬 New ticket #${id} from ${u.email}: ${subject}\n${body.slice(0, 300)}`);
  return { ticket: ticketSummary(get('SELECT * FROM tickets WHERE id = ?', id)) };
});

route('GET', '/api/tickets/:id', (ctx, p) => {
  const u = requireUser(ctx);
  const t = get('SELECT * FROM tickets WHERE id = ? AND user_id = ?', parseInt(p.id, 10), u.id);
  if (!t) throw new AppError('not_found', 'Conversation not found', 404);
  if (t.user_unread) run('UPDATE tickets SET user_unread = 0 WHERE id = ?', t.id);
  return { ticket: { ...ticketSummary(t), unread: 0 }, messages: messagesOf(t.id) };
});

route('POST', '/api/tickets/:id/messages', (ctx, p) => {
  const u = requireUser(ctx);
  if (limited('message:' + u.id, 30, 600)) throw new AppError('rate', 'Too many messages, please wait a moment', 429);
  const t = get('SELECT * FROM tickets WHERE id = ? AND user_id = ?', parseInt(p.id, 10), u.id);
  if (!t) throw new AppError('not_found', 'Conversation not found', 404);
  const body = cleanMessage(ctx.body.message);
  const ts = now();
  tx(() => {
    run(`INSERT INTO ticket_messages (ticket_id, sender, body, created_at) VALUES (?, 'user', ?, ?)`, t.id, body, ts);
    run(`UPDATE tickets SET status = 'open', admin_unread = admin_unread + 1, user_unread = 0, updated_at = ? WHERE id = ?`, ts, t.id);
  });
  notifyThrottled('ticket:' + t.id, `💬 New message on ticket #${t.id} from ${u.email}: ${body.slice(0, 300)}`, 120);
  return { messages: messagesOf(t.id) };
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
      return catalog().items.filter((s) => !s.manual).map((s) => ({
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

function adminCounts() {
  return {
    pendingDeposits: get(`SELECT COUNT(*) AS n FROM deposits WHERE status = 'pending'`).n,
    openTickets: get(`SELECT COUNT(*) AS n FROM tickets WHERE admin_unread > 0 OR status = 'open'`).n,
    manualWaiting: get(`SELECT COUNT(*) AS n FROM orders WHERE manual = 1 AND status IN ('pending', 'in_progress', 'processing')`).n,
    review: get(`SELECT COUNT(*) AS n FROM orders WHERE status = 'review'`).n,
  };
}

route('GET', '/api/admin/counts', (ctx) => {
  requireAdmin(ctx);
  return adminCounts();
});

route('GET', '/api/admin/stats', async (ctx) => {
  requireAdmin(ctx);
  if (!providerBalance || now() - providerBalance.at > 60) await checkProviderBalance();
  const users = get('SELECT COUNT(*) AS n, COALESCE(SUM(balance), 0) AS balances FROM users');
  const done = get(`SELECT COUNT(*) AS n, COALESCE(SUM(charge - refunded), 0) AS revenue, COALESCE(SUM(cost), 0) AS cost
                    FROM orders WHERE status IN ('completed', 'partial')`);
  const day = get(`SELECT COUNT(*) AS n, COALESCE(SUM(charge - refunded), 0) AS sales FROM orders
                   WHERE created_at > ? AND status NOT IN ('failed', 'canceled')`, now() - 86400);
  const deposits30 = get(`SELECT COUNT(*) AS n, COALESCE(SUM(amount), 0) AS total FROM deposits
                          WHERE status = 'approved' AND updated_at > ?`, now() - 30 * 86400);
  const counts = {};
  for (const r of all('SELECT status, COUNT(*) AS n FROM orders GROUP BY status')) counts[r.status] = r.n;
  const svc = get(`SELECT COUNT(*) AS n, COALESCE(SUM(${ON_SALE_SQL}), 0) AS on_sale FROM services`);
  return {
    provider: providerBalance,
    providerConfigured: !!(PROVIDER_URL && PROVIDER_KEY),
    telegramConfigured: !!(TG_TOKEN && TG_CHAT),
    emailEnabled: EMAIL_ENABLED,
    googleEnabled: GOOGLE_ENABLED,
    noVolume: NO_VOLUME,
    currency: settings.currency,
    users: users.n,
    customerBalances: users.balances,
    completed: { orders: done.n, revenue: done.revenue, cost: done.cost, profit: done.revenue - done.cost },
    last24h: { orders: day.n, sales: day.sales },
    deposits30: { count: deposits30.n, total: deposits30.total },
    statusCounts: counts,
    services: { total: svc.n, onSale: svc.on_sale },
    counts: adminCounts(),
    lastSync: settings.last_sync,
  };
});

// ---------- services ----------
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
  if (p.source === 'manual' || p.source === 'api') { where.push('source = ?'); args.push(p.source); }
  return { sql: where.join(' AND '), args };
}

function adminService(s) {
  return {
    id: s.id, providerId: s.provider_id, name: s.name, customName: s.custom_name, category: s.category,
    customCategory: s.custom_category, description: s.description || '', customDesc: s.custom_desc,
    type: s.type, supported: isSupported(s), rate: s.rate, margin: s.margin, effectiveMargin: marginOf(s),
    sell: sellRate(s), unit: unitOf(s), min: s.min, max: s.max, refill: !!s.refill, enabled: !!s.enabled, missing: !!s.missing,
    source: s.source, manual: isManual(s), price: s.price, inputLabel: s.input_label || '', deliveryNote: s.delivery_note || '',
    platform: s.platform || '', detectedPlatform: detectPlatform(s),
  };
}

route('GET', '/api/admin/services', (ctx) => {
  requireAdmin(ctx);
  const sp = Object.fromEntries(ctx.url.searchParams);
  const f = serviceFilter(sp);
  const page = clampInt(sp.page, 1, 100000, 1);
  const total = get(`SELECT COUNT(*) AS n FROM services WHERE ${f.sql}`, ...f.args).n;
  const rows = all(`SELECT * FROM services WHERE ${f.sql} ORDER BY source DESC, category, id LIMIT 50 OFFSET ?`, ...f.args, (page - 1) * 50);
  const categories = all(`SELECT category, COUNT(*) AS n, SUM(${ON_SALE_SQL}) AS on_sale FROM services GROUP BY category ORDER BY category`);
  const customCategories = all(`SELECT custom_category AS name, COUNT(*) AS n FROM services
                                WHERE custom_category IS NOT NULL GROUP BY custom_category ORDER BY custom_category`);
  return {
    total, page, pages: Math.max(1, Math.ceil(total / 50)), categories, customCategories,
    defaultMargin: Number(settings.default_margin),
    platforms: PLATFORMS.map(([id, label]) => ({ id, label })),
    items: rows.map(adminService),
  };
});

function parseMarginInput(v) {
  if (v === null || v === '' || v === 'default') return null;
  const n = Number(v);
  if (!Number.isFinite(n) || n < 0 || n > 1000) throw new AppError('bad_margin', 'Margin must be between 0 and 1000%');
  return Math.round(n * 100) / 100;
}
function parsePlatform(v) {
  if (v === null || v === undefined || v === '') return null;
  if (!PLATFORM_IDS.has(String(v))) throw new AppError('bad_platform', 'Unknown platform');
  return String(v);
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
  if ('platform' in body) { sets.push('platform = ?'); vals.push(parsePlatform(body.platform)); }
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

// Services you deliver yourself (Netflix, accounts, anything not from the provider).
function manualFields(b) {
  const name = str(cleanText(b.name), 200);
  if (name.length < 2) throw new AppError('bad_name', 'Write the service name');
  const category = str(cleanText(b.category), 120) || 'Digital products';
  const price = toMicros(b.price);
  if (!Number.isFinite(price) || price <= 0 || price > 1e6 * MICRO) throw new AppError('bad_price', 'Enter the selling price');
  const cost = b.cost === undefined || b.cost === null || b.cost === '' ? 0 : toMicros(b.cost);
  if (!Number.isFinite(cost) || cost < 0) throw new AppError('bad_price', 'Cost must be 0 or more');
  const unit = Number(b.unit) === 1000 ? 1000 : 1;
  const min = parseInt(b.min, 10) || 1;
  const max = parseInt(b.max, 10) || min;
  if (min < 1 || max < min || max > 1e9) throw new AppError('bad_quantity', 'Check the minimum and maximum quantity');
  return {
    name, category, price, cost, unit, min, max,
    platform: parsePlatform(b.platform),
    description: cleanText(b.description, true).slice(0, 3000) || null,
    inputLabel: str(cleanText(b.inputLabel), 80) || null,
    deliveryNote: str(cleanText(b.deliveryNote), 200) || null,
    enabled: b.enabled === undefined ? 1 : truthy(b.enabled) ? 1 : 0,
  };
}

route('POST', '/api/admin/services/manual', (ctx) => {
  requireAdmin(ctx);
  const f = manualFields(ctx.body);
  const r = run(`INSERT INTO services (provider_id, name, category, type, rate, min, max, description, enabled, updated_at,
                                       source, price, unit, input_label, delivery_note, platform)
                 VALUES (?, ?, ?, 'Default', ?, ?, ?, ?, ?, ?, 'manual', ?, ?, ?, ?, ?)`,
    'manual-' + newToken(6), f.name, f.category, f.cost, f.min, f.max, f.description, f.enabled, now(),
    f.price, f.unit, f.inputLabel, f.deliveryNote, f.platform);
  invalidateCatalog();
  return { service: adminService(get('SELECT * FROM services WHERE id = ?', Number(r.lastInsertRowid))) };
});

route('POST', '/api/admin/services/:id/manual', (ctx, p) => {
  requireAdmin(ctx);
  const s = get(`SELECT * FROM services WHERE id = ? AND source = 'manual'`, parseInt(p.id, 10));
  if (!s) throw new AppError('not_found', 'Service not found', 404);
  const f = manualFields(ctx.body);
  run(`UPDATE services SET name = ?, category = ?, rate = ?, min = ?, max = ?, description = ?, enabled = ?, updated_at = ?,
       price = ?, unit = ?, input_label = ?, delivery_note = ?, platform = ?, custom_name = NULL, custom_category = NULL, custom_desc = NULL
       WHERE id = ?`,
    f.name, f.category, f.cost, f.min, f.max, f.description, f.enabled, now(), f.price, f.unit, f.inputLabel, f.deliveryNote, f.platform, s.id);
  invalidateCatalog();
  return { service: adminService(get('SELECT * FROM services WHERE id = ?', s.id)) };
});

route('POST', '/api/admin/services/:id/delete', (ctx, p) => {
  requireAdmin(ctx);
  const s = get(`SELECT * FROM services WHERE id = ? AND source = 'manual'`, parseInt(p.id, 10));
  if (!s) throw new AppError('not_found', 'Only services you added yourself can be deleted', 404);
  if (get('SELECT 1 AS x FROM orders WHERE service_id = ?', s.id)) {
    run('UPDATE services SET enabled = 0 WHERE id = ?', s.id); // keep it for order history
    invalidateCatalog();
    return { deleted: false, hidden: true };
  }
  tx(() => {
    run('DELETE FROM favorites WHERE service_id = ?', s.id);
    run('DELETE FROM services WHERE id = ?', s.id);
  });
  invalidateCatalog();
  return { deleted: true };
});

// Choose and rename many provider services at once. One service per line:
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
      for (const r of all(`SELECT id FROM services WHERE enabled = 1 AND source = 'api'`)) {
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

// The filtered services as plain text, one per line.
route('GET', '/api/admin/services/export', (ctx) => {
  requireAdmin(ctx);
  const f = serviceFilter(Object.fromEntries(ctx.url.searchParams));
  const total = get(`SELECT COUNT(*) AS n FROM services WHERE ${f.sql}`, ...f.args).n;
  const rows = all(`SELECT * FROM services WHERE ${f.sql} ORDER BY category, id LIMIT 1000`, ...f.args);
  const plain = (v) => String(v || '').replace(/\|/g, '/');
  const text = rows.map((s) => [
    s.provider_id, plain(s.name), plain(s.category), `${money(s.rate)} ${settings.currency}/${unitOf(s)}`,
    `${s.min}-${s.max}`, s.refill ? 'refill' : 'no refill',
  ].join(' | ')).join('\n');
  return { count: rows.length, total, text };
});

route('POST', '/api/admin/sync', async (ctx) => {
  requireAdmin(ctx);
  return syncServices();
});

// ---------- customers ----------
route('GET', '/api/admin/users', (ctx) => {
  requireAdmin(ctx);
  const sp = ctx.url.searchParams;
  const q = String(sp.get('q') || '').trim();
  const page = clampInt(sp.get('page'), 1, 100000, 1);
  const where = q ? 'WHERE u.email LIKE ? OR CAST(u.id AS TEXT) = ? OR u.name LIKE ?' : '';
  const args = q ? ['%' + q + '%', q, '%' + q + '%'] : [];
  const total = get(`SELECT COUNT(*) AS n FROM users u ${where}`, ...args).n;
  const rows = all(`SELECT u.id, u.email, u.name, u.balance, u.blocked, u.created_at, (u.api_key_hash IS NOT NULL) AS api,
                    (u.google_sub IS NOT NULL) AS google,
                    (SELECT COUNT(*) FROM orders o WHERE o.user_id = u.id) AS orders,
                    (SELECT COALESCE(SUM(charge - refunded), 0) FROM orders o WHERE o.user_id = u.id AND o.status != 'failed') AS spent,
                    (SELECT COUNT(*) FROM users r WHERE r.referred_by = u.id) AS referrals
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

// ---------- orders ----------
route('GET', '/api/admin/orders', (ctx) => {
  requireAdmin(ctx);
  const sp = ctx.url.searchParams;
  const status = String(sp.get('status') || '');
  const q = String(sp.get('q') || '').trim();
  const page = clampInt(sp.get('page'), 1, 100000, 1);
  const where = ['1 = 1'];
  const args = [];
  if (status === 'active') where.push(`o.status IN ('submitting', 'pending', 'in_progress', 'processing')`);
  else if (status === 'manual') where.push(`o.manual = 1 AND o.status IN ('pending', 'in_progress', 'processing')`);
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
      manual: !!o.manual, delivery: o.delivery || '', eta: o.eta || null, deliveredAt: o.delivered_at || null,
      comments: o.comments || '',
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
  emailOrderFinished(o.id);
  return { refunded: amount };
});

route('POST', '/api/admin/orders/:id/resend', async (ctx, p) => {
  requireAdmin(ctx);
  const o = adminOrder(parseInt(p.id, 10));
  if (o.status !== 'review' || o.provider_order_id || o.manual) throw new AppError('bad_state', 'Only review orders without a provider ID can be resent');
  run(`UPDATE orders SET status = 'submitting', error = NULL, updated_at = ? WHERE id = ?`, now(), o.id);
  await submitToProvider(o.id);
  const after = adminOrder(o.id);
  return { status: after.status, error: after.error };
});

route('POST', '/api/admin/orders/:id/link', (ctx, p) => {
  requireAdmin(ctx);
  const o = adminOrder(parseInt(p.id, 10));
  const pid = String(ctx.body.providerOrderId || '').trim();
  if (o.status !== 'review' || o.manual) throw new AppError('bad_state', 'Only review orders can be linked');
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

// Deliver an order you fulfil yourself (e.g. a Netflix account). The text is shown to the customer.
route('POST', '/api/admin/orders/:id/deliver', (ctx, p) => {
  requireAdmin(ctx);
  const o = adminOrder(parseInt(p.id, 10));
  if (!o.manual || !(ACTIVE.includes(o.status) || o.status === 'completed')) throw new AppError('bad_state', 'Only manual orders can be delivered here');
  const delivery = String(ctx.body.delivery ?? '').replace(/\r\n?/g, '\n').trim().slice(0, 4000);
  if (!delivery) throw new AppError('bad_delivery', 'Write what you are delivering');
  run(`UPDATE orders SET status = 'completed', delivery = ?, remains = 0, delivered_at = COALESCE(delivered_at, ?), updated_at = ? WHERE id = ?`,
    delivery, now(), now(), o.id);
  const after = adminOrder(o.id);
  const u = get('SELECT email FROM users WHERE id = ?', o.user_id);
  if (u) emails.manualDelivered(after, u);
  invalidateCatalog();
  return { ok: true };
});

// Choose when you will deliver; the customer sees the time in their account.
route('POST', '/api/admin/orders/:id/schedule', (ctx, p) => {
  requireAdmin(ctx);
  const o = adminOrder(parseInt(p.id, 10));
  if (!o.manual || !ACTIVE.includes(o.status)) throw new AppError('bad_state', 'Only waiting manual orders can be scheduled');
  const eta = parseInt(ctx.body.eta, 10);
  if (!Number.isFinite(eta) || eta < now() - 3600 || eta > now() + 365 * 86400) throw new AppError('bad_time', 'Choose a delivery time');
  run(`UPDATE orders SET status = 'in_progress', eta = ?, updated_at = ? WHERE id = ?`, eta, now(), o.id);
  const u = get('SELECT email FROM users WHERE id = ?', o.user_id);
  if (u) emails.manualScheduled(adminOrder(o.id), u);
  return { ok: true };
});

// ---------- payment methods ----------
function adminMethod(m) {
  return {
    id: m.id, name: m.name, details: m.details || '', instructions: m.instructions || '', referenceLabel: m.reference_label || '',
    minAmount: m.min_amount, bonusPercent: m.bonus_percent, localCurrency: m.local_currency || '', localRate: m.local_rate,
    enabled: !!m.enabled, sort: m.sort,
  };
}
function methodFields(b) {
  const name = str(cleanText(b.name), 60);
  if (name.length < 2) throw new AppError('bad_name', 'Write the method name');
  const minAmount = b.minAmount === '' || b.minAmount === undefined || b.minAmount === null ? 0 : toMicros(b.minAmount);
  if (!Number.isFinite(minAmount) || minAmount < 0) throw new AppError('bad_amount', 'Minimum must be 0 or more');
  const bonus = b.bonusPercent === '' || b.bonusPercent === undefined ? 0 : Number(b.bonusPercent);
  if (!Number.isFinite(bonus) || bonus < 0 || bonus > 100) throw new AppError('bad_bonus', 'Bonus must be between 0 and 100%');
  const localCurrency = str(b.localCurrency, 8).toUpperCase().replace(/[^A-Z]/g, '') || null;
  const localRate = localCurrency ? Number(b.localRate) : null;
  if (localCurrency && (!Number.isFinite(localRate) || localRate <= 0)) throw new AppError('bad_rate', 'Enter the exchange rate for the local currency');
  return {
    name,
    details: String(b.details ?? '').trim().slice(0, 500) || null,
    instructions: String(b.instructions ?? '').replace(/\r\n?/g, '\n').trim().slice(0, 2000) || null,
    referenceLabel: str(cleanText(b.referenceLabel), 60) || null,
    minAmount, bonus: Math.round(bonus * 100) / 100, localCurrency, localRate,
    enabled: b.enabled === undefined ? 1 : truthy(b.enabled) ? 1 : 0,
    sort: clampInt(b.sort, -1000, 1000, 0),
  };
}

route('GET', '/api/admin/payment-methods', (ctx) => {
  requireAdmin(ctx);
  return { methods: all('SELECT * FROM payment_methods ORDER BY sort, id').map(adminMethod) };
});

route('POST', '/api/admin/payment-methods', (ctx) => {
  requireAdmin(ctx);
  const f = methodFields(ctx.body);
  const r = run(`INSERT INTO payment_methods (name, details, instructions, reference_label, min_amount, bonus_percent, local_currency, local_rate, enabled, sort, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    f.name, f.details, f.instructions, f.referenceLabel, f.minAmount, f.bonus, f.localCurrency, f.localRate, f.enabled, f.sort, now());
  return { method: adminMethod(get('SELECT * FROM payment_methods WHERE id = ?', Number(r.lastInsertRowid))) };
});

route('POST', '/api/admin/payment-methods/:id', (ctx, p) => {
  requireAdmin(ctx);
  const m = get('SELECT * FROM payment_methods WHERE id = ?', parseInt(p.id, 10));
  if (!m) throw new AppError('not_found', 'Method not found', 404);
  const f = methodFields(ctx.body);
  run(`UPDATE payment_methods SET name = ?, details = ?, instructions = ?, reference_label = ?, min_amount = ?, bonus_percent = ?,
       local_currency = ?, local_rate = ?, enabled = ?, sort = ? WHERE id = ?`,
    f.name, f.details, f.instructions, f.referenceLabel, f.minAmount, f.bonus, f.localCurrency, f.localRate, f.enabled, f.sort, m.id);
  return { method: adminMethod(get('SELECT * FROM payment_methods WHERE id = ?', m.id)) };
});

route('POST', '/api/admin/payment-methods/:id/delete', (ctx, p) => {
  requireAdmin(ctx);
  const r = run('DELETE FROM payment_methods WHERE id = ?', parseInt(p.id, 10));
  if (!r.changes) throw new AppError('not_found', 'Method not found', 404);
  return { ok: true };
});

// ---------- deposits ----------
route('GET', '/api/admin/deposits', (ctx) => {
  requireAdmin(ctx);
  const sp = ctx.url.searchParams;
  const status = String(sp.get('status') || '');
  const page = clampInt(sp.get('page'), 1, 100000, 1);
  const where = status ? 'WHERE d.status = ?' : '';
  const args = status ? [status] : [];
  const total = get(`SELECT COUNT(*) AS n FROM deposits d ${where}`, ...args).n;
  const rows = all(`SELECT d.*, u.email, p.created_at AS proof_at, p.size AS proof_size
                    FROM deposits d JOIN users u ON u.id = d.user_id LEFT JOIN deposit_proofs p ON p.deposit_id = d.id ${where}
                    ORDER BY (d.status = 'pending') DESC, d.id DESC LIMIT 50 OFFSET ?`, ...args, (page - 1) * 50);
  return {
    total, page, pages: Math.max(1, Math.ceil(total / 50)),
    deposits: rows.map((d) => ({
      ...publicDeposit(d), email: d.email, userId: d.user_id, customerNote: d.note || '', bonusPercent: d.bonus_percent,
      proofSize: d.proof_size || 0,
    })),
  };
});

route('GET', '/api/admin/deposits/:id/proof', (ctx, p) => {
  requireAdmin(ctx);
  return sendProof(ctx, parseInt(p.id, 10));
});

route('POST', '/api/admin/deposits/:id/approve', (ctx, p) => {
  requireAdmin(ctx);
  const id = parseInt(p.id, 10);
  const override = ctx.body.amount === undefined || ctx.body.amount === '' || ctx.body.amount === null ? null : toMicros(ctx.body.amount);
  if (override !== null && (!Number.isFinite(override) || override <= 0 || override > 100000 * MICRO)) {
    throw new AppError('bad_amount', 'Enter a valid amount');
  }
  const result = tx(() => {
    const d = get('SELECT * FROM deposits WHERE id = ?', id);
    if (!d) throw new AppError('not_found', 'Deposit not found', 404);
    if (d.status !== 'pending') throw new AppError('bad_state', 'This deposit was already handled');
    const amount = override ?? d.amount;
    const bonus = Math.floor(amount * (d.bonus_percent || 0) / 100);
    const u = get('SELECT * FROM users WHERE id = ?', d.user_id);
    let balance = u.balance + amount;
    const t = now();
    run('UPDATE users SET balance = ? WHERE id = ?', balance, u.id);
    run(`INSERT INTO transactions (user_id, amount, balance_after, type, note, created_at) VALUES (?, ?, ?, 'deposit', ?, ?)`,
      u.id, amount, balance, `Deposit #${d.id} via ${d.method_name}`, t);
    if (bonus > 0) {
      balance += bonus;
      run('UPDATE users SET balance = ? WHERE id = ?', balance, u.id);
      run(`INSERT INTO transactions (user_id, amount, balance_after, type, note, created_at) VALUES (?, ?, ?, 'bonus', ?, ?)`,
        u.id, bonus, balance, `${d.bonus_percent}% bonus on deposit #${d.id}`, t);
    }
    run(`UPDATE deposits SET status = 'approved', amount = ?, bonus = ?, credited = ?, updated_at = ? WHERE id = ?`,
      amount, bonus, amount + bonus, t, d.id);
    // Referral commission for whoever invited this customer.
    const pct = Number(settings.referral_percent) || 0;
    if (pct > 0 && u.referred_by) {
      const ref = get('SELECT * FROM users WHERE id = ? AND blocked = 0', u.referred_by);
      const commission = Math.floor(amount * pct / 100);
      if (ref && commission > 0) {
        const after = ref.balance + commission;
        run('UPDATE users SET balance = ? WHERE id = ?', after, ref.id);
        run(`INSERT INTO transactions (user_id, amount, balance_after, type, note, created_at) VALUES (?, ?, ?, 'referral', ?, ?)`,
          ref.id, commission, after, `${pct}% of a deposit by ${maskEmail(u.email)}`, t);
      }
    }
    return { deposit: depositById(d.id), user: u, balance };
  });
  emails.depositApproved(result.user, result.deposit, result.balance);
  return { deposit: publicDeposit(result.deposit), balance: result.balance };
});

route('POST', '/api/admin/deposits/:id/reject', (ctx, p) => {
  requireAdmin(ctx);
  const d = get('SELECT * FROM deposits WHERE id = ?', parseInt(p.id, 10));
  if (!d) throw new AppError('not_found', 'Deposit not found', 404);
  if (d.status !== 'pending') throw new AppError('bad_state', 'This deposit was already handled');
  const reason = str(ctx.body.reason, 300) || null;
  run(`UPDATE deposits SET status = 'rejected', admin_note = ?, updated_at = ? WHERE id = ?`, reason, now(), d.id);
  const u = get('SELECT email FROM users WHERE id = ?', d.user_id);
  if (u) emails.depositRejected(u, get('SELECT * FROM deposits WHERE id = ?', d.id));
  return { ok: true };
});

// ---------- support ----------
const lastSupportEmail = new Map();
function adminTicketRow(t) {
  const last = get('SELECT sender, body, created_at FROM ticket_messages WHERE ticket_id = ? ORDER BY id DESC LIMIT 1', t.id);
  return {
    id: t.id, subject: t.subject, status: t.status, unread: t.admin_unread, updated_at: t.updated_at, created_at: t.created_at,
    userId: t.user_id, email: t.email,
    last: last ? { from: last.sender, text: last.body.slice(0, 140), at: last.created_at } : null,
  };
}

route('GET', '/api/admin/tickets', (ctx) => {
  requireAdmin(ctx);
  const sp = ctx.url.searchParams;
  const status = String(sp.get('status') || '');
  const q = String(sp.get('q') || '').trim();
  const page = clampInt(sp.get('page'), 1, 100000, 1);
  const where = ['1 = 1'];
  const args = [];
  if (status === 'waiting') where.push(`(t.status = 'open' OR t.admin_unread > 0)`);
  else if (status) { where.push('t.status = ?'); args.push(status); }
  if (q) { where.push('(u.email LIKE ? OR t.subject LIKE ? OR CAST(t.id AS TEXT) = ?)'); args.push('%' + q + '%', '%' + q + '%', q); }
  const sql = where.join(' AND ');
  const total = get(`SELECT COUNT(*) AS n FROM tickets t JOIN users u ON u.id = t.user_id WHERE ${sql}`, ...args).n;
  const rows = all(`SELECT t.*, u.email FROM tickets t JOIN users u ON u.id = t.user_id WHERE ${sql}
                    ORDER BY (t.admin_unread > 0) DESC, t.updated_at DESC LIMIT 50 OFFSET ?`, ...args, (page - 1) * 50);
  return { total, page, pages: Math.max(1, Math.ceil(total / 50)), tickets: rows.map(adminTicketRow) };
});

route('GET', '/api/admin/tickets/:id', (ctx, p) => {
  requireAdmin(ctx);
  const t = get('SELECT t.*, u.email FROM tickets t JOIN users u ON u.id = t.user_id WHERE t.id = ?', parseInt(p.id, 10));
  if (!t) throw new AppError('not_found', 'Conversation not found', 404);
  if (t.admin_unread) run('UPDATE tickets SET admin_unread = 0 WHERE id = ?', t.id);
  const u = get('SELECT id, email, name, balance, created_at FROM users WHERE id = ?', t.user_id);
  const orders = all('SELECT id, service_name, status, charge, created_at FROM orders WHERE user_id = ? ORDER BY id DESC LIMIT 5', t.user_id);
  return { ticket: { ...adminTicketRow(t), unread: 0 }, messages: messagesOf(t.id), user: u, orders };
});

function adminSend(ticket, body) {
  const t = now();
  tx(() => {
    run(`INSERT INTO ticket_messages (ticket_id, sender, body, created_at) VALUES (?, 'admin', ?, ?)`, ticket.id, body, t);
    run(`UPDATE tickets SET status = 'answered', user_unread = user_unread + 1, admin_unread = 0, updated_at = ? WHERE id = ?`, t, ticket.id);
  });
  const u = get('SELECT email FROM users WHERE id = ?', ticket.user_id);
  const last = lastSupportEmail.get(ticket.id) || 0;
  if (u && Date.now() - last > 10 * 60 * 1000) {
    lastSupportEmail.set(ticket.id, Date.now());
    emails.supportReply(u, ticket, body);
  }
}

route('POST', '/api/admin/tickets/:id/reply', (ctx, p) => {
  requireAdmin(ctx);
  const t = get('SELECT * FROM tickets WHERE id = ?', parseInt(p.id, 10));
  if (!t) throw new AppError('not_found', 'Conversation not found', 404);
  adminSend(t, cleanMessage(ctx.body.message));
  return { messages: messagesOf(t.id) };
});

route('POST', '/api/admin/tickets/:id/status', (ctx, p) => {
  requireAdmin(ctx);
  const status = ctx.body.status === 'closed' ? 'closed' : 'answered';
  const r = run('UPDATE tickets SET status = ?, admin_unread = 0, updated_at = ? WHERE id = ?', status, now(), parseInt(p.id, 10));
  if (!r.changes) throw new AppError('not_found', 'Conversation not found', 404);
  return { ok: true };
});

// Start a conversation with a customer.
route('POST', '/api/admin/tickets', (ctx) => {
  requireAdmin(ctx);
  const u = get('SELECT id FROM users WHERE id = ?', parseInt(ctx.body.userId, 10));
  if (!u) throw new AppError('not_found', 'Customer not found', 404);
  const subject = str(cleanText(ctx.body.subject), 120) || 'Message from support';
  const body = cleanMessage(ctx.body.message);
  const t = now();
  const r = run(`INSERT INTO tickets (user_id, subject, status, created_at, updated_at) VALUES (?, ?, 'answered', ?, ?)`, u.id, subject, t, t);
  const ticket = get('SELECT * FROM tickets WHERE id = ?', Number(r.lastInsertRowid));
  adminSend(ticket, body);
  return { id: ticket.id };
});

// ---------- settings ----------
const SETTING_RULES = {
  brand: (v) => str(cleanText(v), 40) || DEFAULT_SETTINGS.brand,
  telegram_link: (v) => {
    const s = str(v, 200);
    if (s && !/^https:\/\//i.test(s)) throw new AppError('bad_link', 'The Telegram link must start with https://');
    return s;
  },
  announcement: (v) => str(v, 300),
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
  referral_percent: (v) => {
    const n = Number(v);
    if (!Number.isFinite(n) || n < 0 || n > 50) throw new AppError('bad_value', 'Referral commission must be between 0 and 50%');
    return Math.round(n * 100) / 100;
  },
  email_order_updates: (v) => truthy(v),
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
      email: { enabled: EMAIL_ENABLED, provider: EMAIL_PROVIDER, from: EMAIL_FROM, hasKey: !!EMAIL_PROVIDER, status: emailStatus },
      google: { enabled: GOOGLE_ENABLED, redirectUri: googleRedirectUri(ctx), origin: baseUrl(ctx) },
      siteUrl: baseUrl(ctx),
      dataDir: DATA_DIR,
      noVolume: NO_VOLUME,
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
  publicStats = null;
  return { ok: true };
});

route('POST', '/api/admin/email-test', async (ctx) => {
  requireAdmin(ctx);
  const to = String(ctx.body.to || '').trim();
  if (!EMAIL_RE.test(to)) throw new AppError('bad_email', 'Enter a valid email');
  if (!EMAIL_ENABLED) throw new AppError('email_off', 'Email is not set up: add RESEND_API_KEY (or BREVO_API_KEY) and EMAIL_FROM', 400);
  const { html, text } = emailLayout({
    title: 'Your store emails work',
    intro: 'This is a test email from your store. Customers will receive messages like this one.',
    button: { text: 'Open the store', url: baseUrl(ctx) },
  });
  const r = await sendEmail(to, `Test email from ${settings.brand}`, html, text);
  if (!r.ok) throw new AppError('email_failed', r.error, 502);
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
    if (!PUBLIC_URL && req.headers.host) knownBase = baseUrl(ctx);

    if (method === 'GET' && (p === '/' || p === '/index.html')) return sendPage(req, res, 'index.html');
    if (method === 'GET' && (p === '/admin' || p === '/admin/')) return sendPage(req, res, 'admin.html');
    if (method === 'GET' && p === '/health') return sendRaw(req, res, 200, 'ok', { 'Content-Type': 'text/plain' });
    if (method === 'GET' && p === '/robots.txt') {
      return sendRaw(req, res, 200, 'User-agent: *\nDisallow: /admin\nDisallow: /api/\nDisallow: /auth/\n', { 'Content-Type': 'text/plain' });
    }

    let match = null;
    for (const r of routes) {
      if (r.method !== method) continue;
      const m = r.re.exec(p);
      if (m) { match = { handler: r.handler, params: m.groups || {}, bodyLimit: r.bodyLimit }; break; }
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
      if (match.bodyLimit > BODY_LIMIT) {
        // Big uploads (payment screenshots): only from signed-in customers, checked before reading the body.
        if (!sessionFrom(ctx, 'sid')) throw new AppError('auth', 'Please log in', 401);
        if (limited('upload:' + ctx.ip, 120, 3600)) throw new AppError('rate', 'Too many uploads, please try later', 429);
      }
      ctx.body = await parseBody(req, match.bodyLimit);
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
  run('DELETE FROM password_resets WHERE expires_at < ?', now());
  const t = Date.now();
  for (const [k, b] of buckets) if (b.reset < t) buckets.delete(k);
}, 3600 * 1000);

setTimeout(() => {
  if (!PROVIDER_URL || !PROVIDER_KEY) return;
  const count = get(`SELECT COUNT(*) AS n FROM services WHERE source = 'api'`).n;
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
  console.log(`  Email:     ${EMAIL_ENABLED ? `on (${EMAIL_PROVIDER})` : EMAIL_PROVIDER ? 'key found but EMAIL_FROM is missing' : 'off'}`);
  console.log(`  Google:    ${GOOGLE_ENABLED ? 'sign-in on' : 'off'}`);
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
