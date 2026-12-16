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
 *   PUBLIC_URL            Your site address, e.g. https://followersgood.com      (recommended)
 *                         Google then sees one address only: other addresses
 *                         (the Railway one, www.) are sent to it with a 301.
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
// The address you chose yourself. Only this one is used to send visitors from other addresses to it.
const MAIN_URL = /^https?:\/\/[a-z0-9.-]+(:\d+)?$/i.test(String(env.PUBLIC_URL || '').trim().replace(/\/+$/, ''))
  ? String(env.PUBLIC_URL).trim().replace(/\/+$/, '').toLowerCase() : '';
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
// A backup restored from the admin waits as store.db.restore until the next start, then takes the database's
// place. The database it replaces is kept next to it as store.db.before-restore-<time> (with its -wal/-shm files).
{
  const pending = DB_FILE + '.restore';
  if (fs.existsSync(pending)) {
    const stamp = new Date().toISOString().replace(/[:.]/g, '-');
    for (const ext of ['', '-wal', '-shm']) {
      if (fs.existsSync(DB_FILE + ext)) fs.renameSync(DB_FILE + ext, `${DB_FILE}.before-restore-${stamp}${ext}`);
    }
    fs.renameSync(pending, DB_FILE);
    console.log(`Backup restored. The previous database was kept as store.db.before-restore-${stamp}`);
  }
}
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
    provider_id TEXT    NOT NULL,               -- its number at the provider ('manual-…' for services you deliver yourself)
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

  -- Your own title, description, heading and first paragraph for a public page (empty = automatic text).
  CREATE TABLE IF NOT EXISTS seo_pages (
    path        TEXT    PRIMARY KEY,               -- '/', '/services', '/facebook-followers' ...
    title       TEXT,
    description TEXT,
    h1          TEXT,
    intro       TEXT,
    hidden      INTEGER,                           -- 1 = keep out of Google (noindex), NULL = automatic
    updated_at  INTEGER NOT NULL
  );

  -- Blog articles.
  CREATE TABLE IF NOT EXISTS posts (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    slug         TEXT    NOT NULL UNIQUE,
    title        TEXT    NOT NULL,
    description  TEXT,
    body         TEXT    NOT NULL DEFAULT '',
    published    INTEGER NOT NULL DEFAULT 0,
    created_at   INTEGER NOT NULL,
    updated_at   INTEGER NOT NULL,
    published_at INTEGER
  );

  -- Old page addresses that moved (an article got a new address): visitors and Google are sent on with a 301.
  CREATE TABLE IF NOT EXISTS redirects (
    from_path  TEXT    PRIMARY KEY,
    to_path    TEXT    NOT NULL,
    created_at INTEGER NOT NULL
  );

  -- SMM providers (their APIs). The one in Railway variables (PROVIDER_API_URL + PROVIDER_API_KEY) is added on its own.
  CREATE TABLE IF NOT EXISTS providers (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    name          TEXT    NOT NULL,
    url           TEXT    NOT NULL DEFAULT '',
    api_key       TEXT,                            -- added from the admin; never sent back in full
    from_env      INTEGER NOT NULL DEFAULT 0,      -- 1 = the provider set in Railway variables
    enabled       INTEGER NOT NULL DEFAULT 1,
    fx            REAL    NOT NULL DEFAULT 1,      -- 1 unit of its currency = fx units of the store currency
    low_balance   REAL,                            -- alert below this balance; NULL = the general setting
    balance       REAL,
    currency      TEXT,
    balance_at    INTEGER,
    balance_error TEXT,
    last_sync     INTEGER,
    sync_error    TEXT,
    synced_once   INTEGER NOT NULL DEFAULT 0,      -- 0 = its services were never fetched yet
    created_at    INTEGER NOT NULL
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
ensureColumn('seo_pages', 'hidden', 'INTEGER');
ensureColumn('services', 'name_ar', 'TEXT');                            // optional Arabic name shown on /ar/ pages
ensureColumn('services', 'desc_ar', 'TEXT');                            // optional Arabic description
ensureColumn('services', 'input_label_ar', 'TEXT');                     // manual: Arabic version of input_label
ensureColumn('services', 'delivery_note_ar', 'TEXT');                   // manual: Arabic version of delivery_note
ensureColumn('payment_methods', 'instructions_ar', 'TEXT');             // Arabic payment instructions (Arabic pages)
ensureColumn('payment_methods', 'reference_label_ar', 'TEXT');          // Arabic name of the reference field
ensureColumn('users', 'lang', "TEXT NOT NULL DEFAULT 'en'");            // site language the customer uses (emails follow it)
ensureColumn('posts', 'lang', "TEXT NOT NULL DEFAULT 'en'");            // article language: en (/blog) or ar (/ar/blog)
ensureColumn('services', 'provider', 'INTEGER');                        // providers.id of an API service (NULL for your own)
ensureColumn('orders', 'provider', 'INTEGER');                          // the provider the order goes to
ensureColumn('orders', 'queued_at', 'INTEGER');                         // waiting for your balance at the provider since
ensureColumn('users', 'username', 'TEXT');                              // chosen at sign-up; sign in with it or the email
ensureColumn('payment_methods', 'gateway', 'TEXT');                     // NULL = you confirm payments; chargily | oxapay = automatic
ensureColumn('payment_methods', 'gateway_key', 'TEXT');                 // the gateway's secret key (never sent back in full)
ensureColumn('payment_methods', 'gateway_opts', 'TEXT');                // JSON: who pays the fees
ensureColumn('deposits', 'gateway', 'TEXT');
ensureColumn('deposits', 'gateway_ref', 'TEXT');                        // checkout id (Chargily) or track id (OxaPay)
ensureColumn('deposits', 'pay_url', 'TEXT');                            // the gateway page where the customer pays
ensureColumn('deposits', 'checked_at', 'INTEGER');                      // last time the gateway was asked about it
db.exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_users_username ON users(username COLLATE NOCASE)`);
db.exec(`CREATE INDEX IF NOT EXISTS idx_deposits_gateway ON deposits(gateway, gateway_ref)`);
db.exec(`CREATE TABLE IF NOT EXISTS platform_logos (
  platform   TEXT    PRIMARY KEY,                 -- instagram, tiktok, facebook, netflix ...
  mime       TEXT    NOT NULL,
  data       BLOB    NOT NULL,                    -- the picture you uploaded (PNG, JPEG or WebP)
  updated_at INTEGER NOT NULL
)`);

// Older versions had one provider, so a service number was unique on its own. Two providers can use
// the same number: rebuild the table without that rule (every row and id is kept).
(function allowSameNumberAtTwoProviders() {
  const row = get(`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'services'`);
  const re = /provider_id\s+TEXT\s+NOT\s+NULL\s+UNIQUE/i;
  if (!row || !re.test(row.sql)) return;
  const seq = get(`SELECT seq FROM sqlite_sequence WHERE name = 'services'`);
  const create = row.sql.replace(re, 'provider_id TEXT NOT NULL')
    .replace(/^CREATE TABLE\s+(IF NOT EXISTS\s+)?["`]?services["`]?/i, 'CREATE TABLE services_new');
  tx(() => {
    db.exec(create);
    db.exec('INSERT INTO services_new SELECT * FROM services');
    db.exec('DROP TABLE services');
    db.exec('ALTER TABLE services_new RENAME TO services');
    if (seq) run(`UPDATE sqlite_sequence SET seq = MAX(seq, ?) WHERE name = 'services'`, seq.seq);
  });
  statementCache.clear();
  console.log('Services table updated for several providers');
})();
db.exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_services_provider ON services(provider, provider_id)`);
db.exec(`CREATE INDEX IF NOT EXISTS idx_orders_provider ON orders(provider, status)`);

// The provider in Railway variables is kept as a provider row, so it shows next to the ones added in the admin.
const hostLabel = (u) => { try { return new URL(u).hostname.replace(/^(www|api)\./i, '') || 'Provider'; } catch { return 'Provider'; } };
if (PROVIDER_URL) {
  const row = get('SELECT id, url FROM providers WHERE from_env = 1');
  if (!row) {
    const had = get(`SELECT COUNT(*) AS n FROM services WHERE source = 'api'`).n;
    run(`INSERT INTO providers (name, url, from_env, synced_once, created_at) VALUES (?, ?, 1, ?, ?)`,
      hostLabel(PROVIDER_URL), PROVIDER_URL, had ? 1 : 0, now());
  } else if (row.url !== PROVIDER_URL) {
    run('UPDATE providers SET url = ? WHERE id = ?', PROVIDER_URL, row.id);
  }
}
// ---------- usernames ----------
const USERNAME_RE = /^[A-Za-z0-9_]{3,20}$/;
const RESERVED_USERNAMES = new Set(['admin', 'administrator', 'support', 'root', 'system', 'api', 'help', 'owner', 'staff', 'moderator', 'null', 'undefined']);
const usernameTaken = (name, exceptId = 0) => !!get('SELECT 1 AS x FROM users WHERE username = ? COLLATE NOCASE AND id != ?', name, exceptId);
// A free username made from an email or a name: "dario.m@gmail.com" -> "dariom", then "dariom2" ...
function freeUsername(text) {
  let base = String(text || '').toLowerCase().replace(/[^a-z0-9_]+/g, '').slice(0, 16);
  if (base.length < 3) base = (base + 'user').slice(0, 16);
  if (RESERVED_USERNAMES.has(base)) base += '1';
  if (!usernameTaken(base)) return base;
  for (let i = 2; i < 100000; i++) {
    const c = base.slice(0, 20 - String(i).length) + i;
    if (!usernameTaken(c)) return c;
  }
  return 'user' + crypto.randomBytes(6).toString('hex');
}
for (const u of all('SELECT id, email FROM users WHERE username IS NULL')) {
  run('UPDATE users SET username = ? WHERE id = ?', freeUsername(String(u.email).split('@')[0]), u.id);
}

{
  // Services and orders from before several providers existed belong to the Railway provider.
  const envP = get('SELECT id FROM providers WHERE from_env = 1');
  if (envP) {
    run(`UPDATE services SET provider = ? WHERE source = 'api' AND provider IS NULL`, envP.id);
    run(`UPDATE orders SET provider = ? WHERE manual = 0 AND provider IS NULL`, envP.id);
  }
}                        // 1 = keep the page out of Google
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
// Languages: English at the root, Arabic under /ar/ (right to left)
// ===================================================================
const langOf = (v) => (v === 'ar' ? 'ar' : 'en');
const pathLang = (p) => (p === '/ar' || String(p).startsWith('/ar/') ? 'ar' : 'en');
const stripLang = (p) => (pathLang(p) === 'ar' ? p.slice(3) || '/' : p);
const langPath = (p, lang) => (lang === 'ar' ? (p === '/' ? '/ar/' : '/ar' + p) : p);

// ===================================================================
// Settings (editable from the admin panel)
// ===================================================================
const DEFAULT_SETTINGS = {
  brand: 'FollowersGood',
  telegram_link: 'https://t.me/followersgood',
  announcement: '',
  announcement_ar: '',
  default_margin: 40,
  auto_enable_new: false,
  low_balance_alert: 10,
  referral_percent: 0,
  email_order_updates: true,
  currency: 'USD',
  google_verification: '',
  last_sync: 0,
  queue_when_no_funds: true,  // provider balance too low: keep the order waiting instead of refunding it
  auto_send_queue: true,      // send waiting orders on their own once the provider balance is enough
  tg_token: '',               // Telegram bot linked from the admin (never sent back in full)
  tg_bot: '',
  tg_chat: '',
  tg_chat_name: '',
  google_client_id: '',       // Google sign-in set from the admin (Railway variables win if they are set)
  google_client_secret: '',
};
const settings = { ...DEFAULT_SETTINGS };
for (const row of all('SELECT key, value FROM settings')) {
  if (row.key in DEFAULT_SETTINGS) {
    try { settings[row.key] = JSON.parse(row.value); } catch {}
  }
}
// Google sign-in: Railway variables first, otherwise the Client ID and secret saved in the admin (Settings).
function googleConf() {
  if (GOOGLE_ID && GOOGLE_SECRET) return { id: GOOGLE_ID, secret: GOOGLE_SECRET, source: 'env' };
  if (settings.google_client_id && settings.google_client_secret) return { id: settings.google_client_id, secret: settings.google_client_secret, source: 'panel' };
  return null;
}
const googleOn = () => !!googleConf();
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
// The bot set in Railway variables wins; otherwise the one linked from the admin (Settings).
function tgCreds() {
  if (TG_TOKEN && TG_CHAT) return { token: TG_TOKEN, chat: TG_CHAT, source: 'env' };
  if (settings.tg_token && settings.tg_chat) return { token: settings.tg_token, chat: settings.tg_chat, source: 'panel' };
  return null;
}
const tgReady = () => !!tgCreds();
async function notify(text) {
  const c = tgCreds();
  if (!c) return false;
  try {
    const r = await fetchWithTimeout(`${TG_API}/bot${c.token}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ chat_id: c.chat, text: `[${settings.brand}] ${text}`.slice(0, 4000), disable_web_page_preview: true }),
    });
    if (!r.ok) throw new Error('HTTP ' + r.status);
    return true;
  } catch (e) {
    console.error('Telegram alert failed:', e.message);
    return false;
  }
}
// Sends a picture (a payment screenshot) with a caption; falls back to a text alert.
async function notifyPhoto(caption, image) {
  const c = tgCreds();
  if (!c) return;
  try {
    const form = new FormData();
    form.append('chat_id', c.chat);
    form.append('caption', `[${settings.brand}] ${caption}`.slice(0, 1000));
    form.append('photo', new Blob([image.data], { type: image.mime }), 'payment.' + (PROOF_EXT[image.mime] || 'jpg'));
    const r = await fetchWithTimeout(`${TG_API}/bot${c.token}/sendPhoto`, { method: 'POST', body: form }, 30000);
    if (!r.ok) throw new Error('HTTP ' + r.status);
  } catch (e) {
    console.error('Telegram photo failed:', e.message);
    notify(caption);
  }
}
function notifyThrottled(key, text, seconds) {
  if (!tgReady()) return; // nothing is sent, so nothing is held back once Telegram is linked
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

// One simple, clean layout for every email (right to left for Arabic).
function emailLayout({ title, intro, rows = [], box = '', button = null, outro = '', lang = 'en' }) {
  const brand = escHtml(settings.brand);
  const ar = lang === 'ar';
  const start = ar ? 'right' : 'left';
  const end = ar ? 'left' : 'right';
  const rowHtml = rows.map(([k, v]) => `
      <tr><td style="padding:8px 0;color:#667085;font-size:14px;text-align:${start}">${escHtml(k)}</td>
          <td style="padding:8px 0;color:#101828;font-size:14px;font-weight:600;text-align:${end}" dir="auto">${escHtml(v)}</td></tr>`).join('');
  const html = `<!doctype html><html lang="${ar ? 'ar' : 'en'}" dir="${ar ? 'rtl' : 'ltr'}"><body style="margin:0;background:#F3F4F8;font-family:${ar ? 'Tahoma,Arial' : 'Arial,Helvetica'},sans-serif">
  <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#F3F4F8;padding:24px 12px" dir="${ar ? 'rtl' : 'ltr'}"><tr><td align="center">
  <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="max-width:520px;background:#ffffff;border-radius:16px;overflow:hidden;text-align:${start}">
    <tr><td style="background:#3F3CF0;padding:18px 24px;color:#ffffff;font-size:18px;font-weight:700">${brand}</td></tr>
    <tr><td style="padding:24px">
      <h1 style="margin:0 0 12px;font-size:20px;color:#101828">${escHtml(title)}</h1>
      ${intro ? `<p style="margin:0 0 16px;color:#344054;font-size:15px;line-height:1.6">${escHtml(intro)}</p>` : ''}
      ${rows.length ? `<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="border-top:1px solid #EAECF0;border-bottom:1px solid #EAECF0;margin:0 0 16px">${rowHtml}</table>` : ''}
      ${box ? `<div dir="auto" style="background:#F5F5FF;border:1px solid #E0E0FF;border-radius:12px;padding:14px 16px;margin:0 0 16px;color:#101828;font-size:14px;line-height:1.6;white-space:pre-wrap;font-family:Consolas,Menlo,monospace">${escHtml(box)}</div>` : ''}
      ${button ? `<p style="margin:0 0 16px"><a href="${escHtml(button.url)}" style="display:inline-block;background:#3F3CF0;color:#ffffff;text-decoration:none;font-weight:700;font-size:15px;padding:12px 22px;border-radius:10px">${escHtml(button.text)}</a></p>` : ''}
      ${outro ? `<p style="margin:0;color:#667085;font-size:13px;line-height:1.6">${escHtml(outro)}</p>` : ''}
    </td></tr>
    <tr><td style="padding:16px 24px;border-top:1px solid #EAECF0;color:#98A2B3;font-size:12px">${brand}${settings.telegram_link ? ` · ${ar ? 'الدعم' : 'Support'}: ${escHtml(settings.telegram_link)}` : ''}</td></tr>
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

// Every customer email, in the customer's language (English or Arabic).
const emails = {
  welcome(u) {
    const ar = u.lang === 'ar';
    mail(u.email, ar ? `مرحبًا بك في ${settings.brand}` : `Welcome to ${settings.brand}`, {
      lang: u.lang,
      title: ar ? 'حسابك جاهز' : 'Your account is ready',
      intro: ar ? 'اشحن رصيد محفظتك، واختر خدمة، والصق رابطك، ويبدأ الطلب تلقائيًا.'
        : 'Add funds to your wallet, pick a service and paste your link — orders start automatically.',
      button: { text: ar ? 'افتح حسابي' : 'Open my account', url: `${baseUrl()}${langPath('/home', u.lang)}` },
      outro: ar ? 'لديك سؤال؟ راسلنا على تيليجرام أو من صفحة الدعم.' : 'Questions? Reply on Telegram or open a ticket from the Support page.',
    });
  },
  reset(u, link) {
    const ar = u.lang === 'ar';
    mail(u.email, ar ? 'إعادة تعيين كلمة السر' : 'Reset your password', {
      lang: u.lang,
      title: ar ? 'إعادة تعيين كلمة السر' : 'Reset your password',
      intro: ar ? 'اضغط الزر لاختيار كلمة سر جديدة. الرابط صالح لمدة ساعة. إن لم تطلب هذا، تجاهل الرسالة.'
        : 'Use the button below to choose a new password. The link works for 1 hour. If you did not ask for this, ignore this email.',
      button: { text: ar ? 'اختر كلمة سر جديدة' : 'Choose a new password', url: link },
    });
  },
  depositApproved(u, d, balance) {
    const ar = u.lang === 'ar';
    const rows = [[ar ? 'الإيداع' : 'Deposit', `#${d.id}`], [ar ? 'الطريقة' : 'Method', d.method_name], [ar ? 'المبلغ المضاف' : 'Added', usd(d.amount)]];
    if (d.bonus > 0) rows.push([ar ? 'المكافأة' : 'Bonus', usd(d.bonus)]);
    rows.push([ar ? 'الرصيد الجديد' : 'New balance', usd(balance)]);
    mail(u.email, ar ? `أُضيف إلى رصيدك ${usd(d.credited)}` : `Funds added: ${usd(d.credited)}`, {
      lang: u.lang, rows,
      title: ar ? 'وصل المبلغ إلى محفظتك' : 'Your funds are in your wallet',
      button: { text: ar ? 'اطلب الآن' : 'Place an order', url: `${baseUrl()}${langPath('/new', u.lang)}` },
    });
  },
  depositRejected(u, d) {
    const ar = u.lang === 'ar';
    mail(u.email, ar ? `لم نقبل الإيداع رقم ${d.id}` : `Deposit #${d.id} was not approved`, {
      lang: u.lang,
      title: ar ? 'لم نتمكن من تأكيد دفعتك' : 'We could not confirm your payment',
      intro: d.admin_note ? `${ar ? 'السبب' : 'Reason'}: ${d.admin_note}` : ar ? 'راسل الدعم وسنحلّ الأمر.' : 'Contact support and we will sort it out.',
      rows: [[ar ? 'الإيداع' : 'Deposit', `#${d.id}`], [ar ? 'الطريقة' : 'Method', d.method_name], [ar ? 'المبلغ' : 'Amount', usd(d.amount)],
        d.reference ? [ar ? 'رقم العملية' : 'Reference', d.reference] : null].filter(Boolean),
      button: { text: ar ? 'راسل الدعم' : 'Contact support', url: `${baseUrl()}${langPath('/support', u.lang)}` },
    });
  },
  orderUpdate(o, u) {
    const ar = u.lang === 'ar';
    const rows = [[ar ? 'الطلب' : 'Order', `#${o.id}`], [ar ? 'الخدمة' : 'Service', o.service_name], [ar ? 'الكمية' : 'Quantity', String(o.quantity)]];
    let title;
    let subject;
    if (o.status === 'completed') {
      title = ar ? 'اكتمل طلبك' : 'Your order is complete';
      subject = ar ? `اكتمل الطلب رقم ${o.id}` : `Order #${o.id} completed`;
    } else if (o.status === 'partial') {
      title = ar ? 'نُفّذ جزء من طلبك' : 'Your order was partly delivered';
      subject = ar ? `نُفّذ الطلب رقم ${o.id} جزئيًا` : `Order #${o.id} partly delivered`;
      rows.push([ar ? 'أُعيد إلى المحفظة' : 'Refunded to wallet', usd(o.refunded)]);
    } else {
      title = ar ? 'أُلغي طلبك' : 'Your order was canceled';
      subject = ar ? `أُلغي الطلب رقم ${o.id}` : `Order #${o.id} canceled`;
      rows.push([ar ? 'أُعيد إلى المحفظة' : 'Refunded to wallet', usd(o.refunded)]);
    }
    mail(u.email, subject, { lang: u.lang, title, rows, button: { text: ar ? 'عرض طلباتي' : 'View my orders', url: `${baseUrl()}${langPath('/orders', u.lang)}` } });
  },
  manualReceived(o, u, svc) {
    const ar = u.lang === 'ar';
    mail(u.email, ar ? `استلمنا الطلب رقم ${o.id}` : `Order #${o.id} received`, {
      lang: u.lang,
      title: ar ? 'وصلنا طلبك' : 'We got your order',
      intro: svc && ((ar && svc.delivery_note_ar) || svc.delivery_note) ? (ar && svc.delivery_note_ar) || svc.delivery_note
        : ar ? 'سنسلّمه إلى حسابك ونخبرك بالبريد.' : 'We will deliver it to your account and let you know by email.',
      rows: [[ar ? 'الطلب' : 'Order', `#${o.id}`], [ar ? 'الخدمة' : 'Service', o.service_name], [ar ? 'الكمية' : 'Quantity', String(o.quantity)], [ar ? 'المدفوع' : 'Paid', usd(o.charge)]],
      button: { text: ar ? 'تابع طلبي' : 'Track my order', url: `${baseUrl()}${langPath('/orders', u.lang)}` },
    });
  },
  manualScheduled(o, u) {
    const ar = u.lang === 'ar';
    mail(u.email, ar ? `موعد تسليم الطلب رقم ${o.id}` : `Order #${o.id} is scheduled`, {
      lang: u.lang,
      title: ar ? 'حُدّد موعد التسليم' : 'Your delivery is scheduled',
      intro: ar ? `سنسلّم طلبك في ${utcTime(o.eta)}. وتجد الموعد بتوقيتك المحلي في حسابك.`
        : `We will deliver your order on ${utcTime(o.eta)}. You can also see the time in your local time zone in your account.`,
      rows: [[ar ? 'الطلب' : 'Order', `#${o.id}`], [ar ? 'الخدمة' : 'Service', o.service_name]],
      button: { text: ar ? 'تابع طلبي' : 'Track my order', url: `${baseUrl()}${langPath('/orders', u.lang)}` },
    });
  },
  manualDelivered(o, u) {
    const ar = u.lang === 'ar';
    mail(u.email, ar ? `تم تسليم الطلب رقم ${o.id}` : `Order #${o.id} delivered`, {
      lang: u.lang,
      title: ar ? 'تم تسليم طلبك' : 'Your order is delivered',
      intro: ar ? 'هذه تفاصيل التسليم، وتجدها دائمًا في صفحة طلباتك.' : 'Here are your delivery details. You can always find them again in your orders.',
      rows: [[ar ? 'الطلب' : 'Order', `#${o.id}`], [ar ? 'الخدمة' : 'Service', o.service_name]],
      box: o.delivery || '',
      button: { text: ar ? 'عرض طلبي' : 'View my order', url: `${baseUrl()}${langPath('/orders', u.lang)}` },
    });
  },
  supportReply(u, t, body) {
    const ar = u.lang === 'ar';
    mail(u.email, `${ar ? 'رد' : 'Re'}: ${t.subject}`, {
      lang: u.lang,
      title: ar ? 'رد جديد من الدعم' : 'New reply from support',
      box: body.length > 1500 ? body.slice(0, 1500) + '…' : body,
      button: { text: ar ? 'افتح المحادثة' : 'Open the conversation', url: `${baseUrl()}${langPath('/support/' + t.id, u.lang)}` },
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

// ===================================================================
// Providers (several SMM panels; each API service belongs to one)
// ===================================================================
let providerList = null;
function providers() {
  if (!providerList) providerList = all('SELECT * FROM providers ORDER BY id');
  return providerList;
}
const providerById = (id) => providers().find((p) => p.id === id) || null;
// Address and key: Railway variables for the Railway provider, the saved ones for the others.
function providerConn(p) {
  if (p.from_env) return { url: PROVIDER_URL || p.url, key: PROVIDER_KEY || p.api_key || '' };
  return { url: p.url, key: p.api_key || '' };
}
const providerReady = (p) => { const c = providerConn(p); return !!(c.url && c.key); };
const providerOn = (id) => { const p = providerById(id); return !!(p && p.enabled); };
const fxOf = (p) => (p && Number(p.fx) > 0 ? Number(p.fx) : 1);

async function provider(p, params, timeoutMs = 30000) {
  const conn = p ? providerConn(p) : {};
  if (!conn.url || !conn.key) {
    throw new ProviderError(p ? `${p.name}: the API address or key is missing` : 'This service has no provider', { notSent: true });
  }
  const body = new URLSearchParams();
  body.set('key', conn.key);
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null) body.set(k, String(v));
  }
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  let res, text;
  try {
    res = await fetch(conn.url, {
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
const PROVIDER_ON_SQL = `(source = 'manual' OR provider IN (SELECT id FROM providers WHERE enabled = 1))`;
const ON_SALE_SQL = `(enabled = 1 AND missing = 0 AND ${SUPPORTED_SQL} AND ${PROVIDER_ON_SQL})`;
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
  const rows = all(`SELECT * FROM services WHERE enabled = 1 AND missing = 0 AND ${PROVIDER_ON_SQL} ORDER BY COALESCE(custom_category, category), id`);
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
    name_ar: s.name_ar || '',
    desc_ar: s.desc_ar || '',
    manual: isManual(s),
    input: isManual(s) ? (s.input_label || '') : 'Link',
    delivery: isManual(s) ? (s.delivery_note || '') : '',
    input_ar: isManual(s) ? (s.input_label_ar || '') : '',
    delivery_ar: isManual(s) ? (s.delivery_note_ar || '') : '',
    popular: popular.has(s.id),
    avg: speed.has(s.id) ? Math.max(1, Math.round(speed.get(s.id) / 60)) : null, // minutes
  }));
  catalogCache = { items, json: null, at: Date.now() };
  return catalogCache;
}
// The list for the browser, with the Arabic category names worked out by site().
function catalogJson() {
  const cat = catalog();
  if (!cat.json) { site(); cat.json = JSON.stringify(cat.items); }
  return cat.json;
}
const invalidateCatalog = () => { catalogCache = null; };

const syncing = new Set();
async function syncServices(p) {
  if (!p) throw new AppError('not_found', 'Provider not found', 404);
  if (syncing.has(p.id)) throw new AppError('busy', 'A sync is already running', 409);
  syncing.add(p.id);
  try {
    let list;
    try {
      list = await provider(p, { action: 'services' }, 90000);
      if (!Array.isArray(list)) {
        const msg = list && list.error ? list.error : JSON.stringify(list).slice(0, 200);
        throw new AppError('provider', `${p.name} refused the services request: ${msg}`, 502);
      }
      if (list.length === 0) throw new AppError('provider', `${p.name} returned an empty service list`, 502);
    } catch (e) {
      run('UPDATE providers SET sync_error = ? WHERE id = ?', String(e.message).slice(0, 300), p.id);
      providerList = null;
      throw e instanceof AppError ? e : new AppError('provider', e.message, 502);
    }
    const t = now();
    const fx = fxOf(p);
    // A provider's first list stays hidden: you pick what to sell. Later new services follow your setting.
    const autoEnable = settings.auto_enable_new && !!p.synced_once;
    const result = { total: list.length, added: 0, updated: 0, missing: 0 };
    tx(() => {
      const seen = new Set();
      for (const x of list) {
        const pid = String(x.service ?? x.id ?? '').trim();
        const base = toMicros(x.rate);
        if (!pid || pid.length > 64 || pid.startsWith('manual-') || !Number.isFinite(base) || base < 0 || seen.has(pid)) continue;
        seen.add(pid);
        const rate = Math.round(base * fx);
        const min = Math.max(1, parseInt(x.min, 10) || 1);
        const max = Math.max(min, parseInt(x.max, 10) || min);
        const fields = [
          (cleanText(x.name) || `Service ${pid}`).slice(0, 300),
          (cleanText(x.category) || 'Other').slice(0, 200),
          String(x.type || 'Default').slice(0, 60),
          rate, min, max,
          truthy(x.refill) ? 1 : 0,
          truthy(x.cancel) ? 1 : 0,
          cleanText(x.description, true).slice(0, 3000) || null,
        ];
        const existing = get(`SELECT id FROM services WHERE provider = ? AND provider_id = ? AND source = 'api'`, p.id, pid);
        if (existing) {
          run(`UPDATE services SET name = ?, category = ?, type = ?, rate = ?, min = ?, max = ?, refill = ?, cancel = ?,
               description = ?, missing = 0, updated_at = ? WHERE id = ?`, ...fields, t, existing.id);
          result.updated++;
        } else {
          const enabled = autoEnable && SUPPORTED_TYPES.has(typeKey(x.type)) ? 1 : 0;
          run(`INSERT INTO services (provider, provider_id, name, category, type, rate, min, max, refill, cancel, description, enabled, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, p.id, pid, ...fields, enabled, t);
          result.added++;
        }
      }
      for (const row of all(`SELECT id, provider_id FROM services WHERE missing = 0 AND source = 'api' AND provider = ?`, p.id)) {
        if (!seen.has(row.provider_id)) {
          run('UPDATE services SET missing = 1, updated_at = ? WHERE id = ?', t, row.id);
          result.missing++;
        }
      }
      run('UPDATE providers SET last_sync = ?, sync_error = NULL, synced_once = 1 WHERE id = ?', t, p.id);
    });
    providerList = null;
    setSetting('last_sync', t);
    invalidateCatalog();
    console.log(`Services synced from ${p.name}: ${result.total} listed, ${result.added} new, ${result.missing} removed`);
    return { provider: p.id, name: p.name, ...result };
  } finally {
    syncing.delete(p.id);
  }
}
// Every switched-on provider, one after the other; one failing does not stop the others.
async function syncAll() {
  const results = [];
  for (const p of providers().filter((x) => x.enabled && providerReady(x))) {
    try {
      results.push(await syncServices(p));
    } catch (e) {
      results.push({ provider: p.id, name: p.name, error: e.message });
    }
  }
  return results;
}

// ===================================================================
// Orders
// ===================================================================
const ACTIVE = ['pending', 'in_progress', 'processing'];
const FINAL = new Set(['completed', 'partial', 'canceled', 'failed']);
const STATUS_TEXT = {
  submitting: 'Pending', pending: 'Pending', in_progress: 'In progress', processing: 'Processing',
  completed: 'Completed', partial: 'Partial', canceled: 'Canceled', failed: 'Canceled', review: 'Pending',
  queued: 'In progress',
};
// "Not enough funds on balance", "insufficient balance", "not enough money" (but not "refund").
const NO_FUNDS_RE = /(?<!re)fund|balance|insufficient|not enough money/i;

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
  notify(`⚠️ الطلب #${orderId} يحتاج مراجعتك في لوحة التحكم: ${msg}`);
}

// ---------- orders waiting for your balance at the provider ----------
// The customer already paid and sees the order "in progress". It is sent when you top up:
// with the button in the admin, or on its own when the balance check sees enough money.
const queueOf = (pid) => get(`SELECT COUNT(*) AS n, COALESCE(SUM(cost), 0) AS cost FROM orders WHERE status = 'queued' AND provider = ?`, pid);
function queueOrder(orderId, p, msg) {
  run(`UPDATE orders SET status = 'queued', error = ?, queued_at = COALESCE(queued_at, ?), updated_at = ? WHERE id = ?`,
    String(msg).slice(0, 500), now(), now(), orderId);
  console.warn(`Order #${orderId} waits for your balance at ${p.name}: ${msg}`);
  const q = queueOf(p.id);
  notifyThrottled('queue:' + p.id,
    `⏳ رصيدك عند ${p.name} لا يكفي. طلبات تنتظر الآن: ${q.n} (تكلفتها نحو ${usd(q.cost)}). العملاء يرونها «قيد التنفيذ».\n`
    + 'اشحن رصيدك عند المزوّد ثم اضغط «إرسال الطلبات المنتظرة» في لوحة التحكم'
    + (settings.auto_send_queue ? '، أو انتظر: تُرسل وحدها عندما يكفي الرصيد.' : '.'), 15 * 60);
}
// Sends waiting orders, oldest first. Stops at a provider as soon as it says the balance is still too low.
async function sendQueued({ providerId, orderId } = {}) {
  const rows = orderId ? all(`SELECT id, provider FROM orders WHERE status = 'queued' AND id = ?`, orderId)
    : providerId ? all(`SELECT id, provider FROM orders WHERE status = 'queued' AND provider = ? ORDER BY id`, providerId)
    : all(`SELECT id, provider FROM orders WHERE status = 'queued' ORDER BY id`);
  const result = { sent: 0, waiting: 0, failed: 0, review: 0 };
  const stillShort = new Set();
  for (const r of rows) {
    if (stillShort.has(r.provider)) { result.waiting++; continue; }
    // Claim it first, so the button and the automatic sending never send the same order twice.
    if (!run(`UPDATE orders SET status = 'submitting', updated_at = ? WHERE id = ? AND status = 'queued'`, now(), r.id).changes) continue;
    await submitToProvider(r.id, { requeue: true });
    const st = get('SELECT status FROM orders WHERE id = ?', r.id).status;
    if (st === 'queued') { stillShort.add(r.provider); result.waiting++; }
    else if (st === 'failed') result.failed++;
    else if (st === 'review') result.review++;
    else result.sent++;
  }
  return result;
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
  const u = get('SELECT email, lang FROM users WHERE id = ?', o.user_id);
  if (u) emails.orderUpdate(o, u);
}

async function placeOrder(user, input, viaApi) {
  const serviceId = parseInt(input.service, 10);
  const svc = serviceId ? get('SELECT * FROM services WHERE id = ?', serviceId) : null;
  if (!svc || !svc.enabled || svc.missing || !isSupported(svc)) throw new AppError('bad_service', 'Service is not available');
  const manual = isManual(svc);
  if (!manual && !providerOn(svc.provider)) throw new AppError('bad_service', 'Service is not available');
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
    const r = run(`INSERT INTO orders (user_id, service_id, service_name, link, quantity, comments, charge, cost, status, via_api, manual, provider, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      user.id, svc.id, svc.custom_name || svc.name, link, quantity, comments, charge, cost,
      manual ? 'pending' : 'submitting', viaApi ? 1 : 0, manual ? 1 : 0, manual ? null : svc.provider, t, t);
    const id = Number(r.lastInsertRowid);
    run(`INSERT INTO transactions (user_id, amount, balance_after, type, note, order_id, created_at)
         VALUES (?, ?, ?, 'order', NULL, ?, ?)`, user.id, -charge, balanceAfter, id, t);
    return id;
  });

  if (manual) {
    const o = get('SELECT * FROM orders WHERE id = ?', orderId);
    notify(`🛒 طلب جديد تسلّمه بنفسك: #${orderId} ${o.service_name} × ${quantity} (${usd(charge)}) من ${user.email}. سلّمه من لوحة التحكم.`);
    emails.manualReceived(o, user, svc);
    return o;
  }
  await submitToProvider(orderId);
  return get('SELECT * FROM orders WHERE id = ?', orderId);
}

// opts.requeue: a waiting order goes back to waiting if the balance is still too low (whatever the setting).
async function submitToProvider(orderId, opts = {}) {
  const o = get(`SELECT o.*, s.provider_id FROM orders o JOIN services s ON s.id = o.service_id WHERE o.id = ?`, orderId);
  if (!o || o.status !== 'submitting') return;
  const p = providerById(o.provider);
  const params = { action: 'add', service: o.provider_id, link: o.link };
  if (o.comments) params.comments = o.comments;
  else params.quantity = o.quantity;

  let res;
  try {
    res = await provider(p, params, 45000);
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
    if (p && NO_FUNDS_RE.test(msg) && (opts.requeue || settings.queue_when_no_funds)) {
      queueOrder(o.id, p, msg);
      return;
    }
    failOrder(o.id, msg);
    console.warn(`Order #${o.id} rejected by provider: ${msg}`);
    if (NO_FUNDS_RE.test(msg)) {
      notifyThrottled('funds:' + o.provider, `🚨 رصيدك عند ${p ? p.name : 'المزوّد'} لا يكفي: الطلبات الجديدة تُلغى ويعود مبلغها للعملاء. اشحن رصيدك الآن.`, 3600);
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

// rows need id, provider, provider_order_id, created_at. Each provider is asked about its own orders.
async function checkOrders(rows) {
  const groups = new Map();
  for (const r of rows) {
    if (!groups.has(r.provider)) groups.set(r.provider, []);
    groups.get(r.provider).push(r);
  }
  for (const [pid, list] of groups) {
    const p = providerById(pid);
    if (p) await checkProviderOrders(p, list);
  }
}
async function checkProviderOrders(p, rows) {
  for (let i = 0; i < rows.length; i += 100) {
    const chunk = rows.slice(i, i + 100);
    let data;
    try {
      if (chunk.length === 1) {
        data = { [chunk[0].provider_order_id]: await provider(p, { action: 'status', order: chunk[0].provider_order_id }) };
      } else {
        data = await provider(p, { action: 'status', orders: chunk.map((o) => o.provider_order_id).join(',') });
      }
    } catch (e) {
      console.error(`Status check failed (${p.name}):`, e.message);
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
    const rows = all(`SELECT id, provider, provider_order_id, created_at FROM orders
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
  const rows = all(`SELECT id, provider, provider_order_id, created_at FROM orders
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
    charge: o.charge, refunded: o.refunded, status: o.status === 'queued' ? 'in_progress' : o.status, // waiting for your balance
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
    res = await provider(providerById(o.provider), { action: 'refill', order: o.provider_order_id });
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
const autoSentAt = new Map();
const balText = (n, cur) => `${Number(n).toFixed(2)} ${cur || settings.currency}`;
async function checkProviderBalance(p) {
  let out;
  try {
    const r = await provider(p, { action: 'balance' }, 20000);
    const bal = r && r.balance !== undefined && r.balance !== null && r.balance !== '' ? Number(r.balance) : NaN;
    if (Number.isFinite(bal)) {
      const cur = r.currency ? String(r.currency).toUpperCase().replace(/[^A-Z]/g, '').slice(0, 8) || null : null;
      run('UPDATE providers SET balance = ?, currency = ?, balance_at = ?, balance_error = NULL WHERE id = ?', bal, cur, now(), p.id);
      // A store with one provider uses its currency.
      if (cur && cur !== settings.currency && providers().length === 1) setSetting('currency', cur);
      const own = p.low_balance !== null && p.low_balance !== undefined;
      const limit = own ? Number(p.low_balance) : Number(settings.low_balance_alert) || 0;
      if (limit > 0 && bal < limit) {
        notifyThrottled('lowbal:' + p.id, `🔔 رصيدك عند ${p.name} منخفض: ${balText(bal, cur)} (حد التنبيه ${balText(limit, cur)}). اشحنه قبل أن تبدأ الطلبات بالانتظار.`, 6 * 3600);
      } else {
        lastAlert.delete('lowbal:' + p.id); // next drop alerts again
      }
      out = { balance: bal, currency: cur, at: now() };
      maybeAutoSend(p, bal);
    } else {
      const err = String((r && r.error) || 'Unexpected answer').slice(0, 300);
      run('UPDATE providers SET balance_error = ?, balance_at = ? WHERE id = ?', err, now(), p.id);
      out = { error: err, at: now() };
    }
  } catch (e) {
    run('UPDATE providers SET balance_error = ?, balance_at = ? WHERE id = ?', String(e.message).slice(0, 300), now(), p.id);
    out = { error: e.message, at: now() };
  }
  providerList = null;
  return out;
}
// Enough balance for the oldest waiting order: send the waiting orders (at most every 10 minutes per provider).
function maybeAutoSend(p, bal) {
  if (!settings.auto_send_queue) return;
  const first = get(`SELECT cost FROM orders WHERE status = 'queued' AND provider = ? ORDER BY id LIMIT 1`, p.id);
  if (!first || bal * fxOf(p) * MICRO < first.cost) return;
  const t = Date.now();
  if (t - (autoSentAt.get(p.id) || 0) < 10 * 60 * 1000) return;
  autoSentAt.set(p.id, t);
  sendQueued({ providerId: p.id }).then((r) => {
    if (r.sent) notify(`✅ أُرسل ${r.sent} من الطلبات المنتظرة إلى ${p.name} بعد شحن رصيدك.${r.waiting ? ` وما زال ${r.waiting} ينتظر رصيدًا أكثر.` : ''}`);
  }).catch((e) => console.error('Automatic sending failed:', e.message));
}
async function checkAllBalances() {
  for (const p of providers().filter((x) => x.enabled && providerReady(x))) await checkProviderBalance(p);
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

// index.html is a template: <!--HEAD-->, <!--BRAND-->, <!--MAIN--> and <!--BOOT--> are filled in for
// each page (title and description for Google, the page content, start-up data for the browser).
// admin.html is sent as it is.
const pages = {};
function loadPage(name) {
  const file = path.join(__dirname, name);
  const text = fs.existsSync(file)
    ? fs.readFileSync(file, 'utf8')
    : `<!doctype html><meta charset="utf-8"><p>${name} is missing next to server.js</p>`;
  pages[name] = { raw: Buffer.from(text), parts: text.split(/<!--([A-Z]+)-->/) };
}
loadPage('index.html');
loadPage('admin.html');
function fillPage(name, values) {
  return pages[name].parts.map((part, i) => (i % 2 ? String(values[part] ?? '') : part)).join('');
}
function sendHtml(req, res, status, html, extra = {}) {
  sendRaw(req, res, status, html, {
    'Content-Type': 'text/html; charset=utf-8',
    'Content-Security-Policy': PAGE_CSP,
    'Cache-Control': 'no-cache',
    ...extra,
  });
}
function sendPage(req, res, name, status = 200) {
  sendHtml(req, res, status, pages[name].raw, { 'X-Robots-Tag': 'noindex' });
}

// ===================================================================
// Public pages, built here on the server so Google (and every visitor)
// gets real content and a real address for each page: home, services,
// one page per category, how it works, FAQ, refill policy, reseller API
// and the blog. English at the root, Arabic under /ar/ (right to left).
// The account area is drawn by the browser script and is kept out of
// Google (noindex).
// ===================================================================
// Pages the browser script draws itself (the account area).
const APP_PAGES = new Set(['home', 'new', 'orders', 'funds', 'support', 'account', 'login', 'signup', 'forgot', 'reset']);
const APP_TITLES = {
  home: ['Home', 'الرئيسية'], new: ['New order', 'طلب جديد'], orders: ['Orders', 'الطلبات'], funds: ['Add funds', 'شحن الرصيد'],
  support: ['Support', 'الدعم'], account: ['Account', 'الحساب'], login: ['Sign in', 'تسجيل الدخول'], signup: ['Create account', 'إنشاء حساب'],
  forgot: ['Reset password', 'استعادة كلمة السر'], reset: ['New password', 'كلمة سر جديدة'],
};
// Fixed public pages, in sitemap order (the same list exists under /ar/).
const FIXED_PAGES = ['/', '/services', '/how-it-works', '/faq', '/refill-policy', '/api', '/blog'];
// Addresses a category page can never take.
const RESERVED_SLUGS = new Set([...APP_PAGES, 'services', 'how-it-works', 'faq', 'refill-policy', 'api', 'blog', 'admin',
  'auth', 'health', 'robots.txt', 'sitemap.xml', 'favicon.svg', 'favicon.ico', 'index.html', 'ar', 'en', 'fr', 'es',
  'terms', 'privacy', 'contact', 'about', 'pricing', 'static', 'assets', 'images', 'category']);
const FONTS = {
  en: 'https://fonts.googleapis.com/css2?family=Bricolage+Grotesque:opsz,wght@12..96,600..800&family=Figtree:wght@400..700&display=swap',
  ar: 'https://fonts.googleapis.com/css2?family=Readex+Pro:wght@300..700&display=swap',
};

/* ---------- text helpers ---------- */
const NF_EN = new Intl.NumberFormat('en-US');
const numText = (n) => NF_EN.format(Number(n) || 0);
function priceText(m) {
  const v = (Number(m) || 0) / MICRO;
  const a = Math.abs(v);
  const t = a.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: a === 0 || a >= 1 ? 2 : 4 });
  const sign = v < 0 ? '−' : '';
  return settings.currency === 'USD' ? `${sign}$${t}` : `${sign}${t} ${settings.currency}`;
}
function shortNum(n) {
  n = Number(n) || 0;
  if (n >= 1e6 && n % 1e5 === 0) return n / 1e6 + 'M';
  if (n >= 1000 && n % 1000 === 0) return n / 1000 + 'K';
  if (n >= 10000 && n % 100 === 0) return n / 1000 + 'K';
  return numText(n);
}
// Counted words. Arabic: 1 and 2 have their own words, 3–10 take the plural, the rest the singular.
const AR_WORDS = {
  service: ['خدمة واحدة', 'خدمتان', 'خدمات', 'خدمة'],
  platform: ['منصة واحدة', 'منصتان', 'منصات', 'منصة'],
  category: ['فئة واحدة', 'فئتان', 'فئات', 'فئة'],
  order: ['طلب واحد مكتمل', 'طلبان مكتملان', 'طلبات مكتملة', 'طلبًا مكتملًا'],
  minute: ['دقيقة واحدة', 'دقيقتين', 'دقائق', 'دقيقة'],
  hour: ['ساعة واحدة', 'ساعتين', 'ساعات', 'ساعة'],
  day: ['يوم واحد', 'يومين', 'أيام', 'يومًا'],
};
function countText(n, lang, en1, enN, arKey) {
  if (lang !== 'ar') return `${numText(n)} ${n === 1 ? en1 : enN}`;
  const w = AR_WORDS[arKey];
  if (n === 1) return w[0];
  if (n === 2) return w[1];
  return `${numText(n)} ${n % 100 >= 3 && n % 100 <= 10 ? w[2] : w[3]}`;
}
function durText(min, lang) {
  const ar = lang === 'ar';
  if (min < 60) return `~${min} ${ar ? 'د' : 'min'}`;
  if (min < 1440) return `~${Math.round(min / 60)} ${ar ? 'س' : 'h'}`;
  const d = Math.round(min / 1440);
  return ar ? `~${d} يوم` : `~${d} ${d === 1 ? 'day' : 'days'}`;
}
function aboutText(min, lang) {
  const [n, en1, enN, key] = min < 60 ? [min, 'min', 'min', 'minute'] : min < 1440 ? [Math.round(min / 60), 'hour', 'hours', 'hour'] : [Math.round(min / 1440), 'day', 'days', 'day'];
  return lang === 'ar' ? `حوالي ${countText(n, 'ar', '', '', key)}` : `About ${n} ${n === 1 ? en1 : enN}`;
}
const perText = (s, lang) => (lang === 'ar' ? (s.unit === 1 ? 'للواحدة' : 'لكل 1000') : s.unit === 1 ? 'each' : 'per 1000');
const cap = (t) => (t ? t[0].toUpperCase() + t.slice(1) : '');
const titleCase = (t) => String(t || '').split(' ').map((w) => (w === 'and' ? w : cap(w))).join(' ');
function listText(words, lang) {
  if (words.length <= 1) return words[0] || '';
  if (lang === 'ar') return words[0] + words.slice(1).map((w) => ' و' + w).join('');
  return words.slice(0, -1).join(', ') + ' and ' + words[words.length - 1];
}
// Shorten at a word boundary (for meta descriptions).
function clip(text, max) {
  const t = String(text || '').replace(/\s+/g, ' ').trim();
  if (t.length <= max) return t;
  const cut = t.slice(0, max - 1);
  const i = cut.lastIndexOf(' ');
  return (i > max * 0.6 ? cut.slice(0, i) : cut).replace(/[\s,.;:–،-]+$/, '') + '…';
}
const jsonForHtml = (v) => JSON.stringify(v).replace(/</g, '\\u003c'); // safe inside <script> blocks
const xmlEsc = (v) => String(v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&apos;' }[c]));
function slugify(text) {
  return String(text || '').normalize('NFKD').replace(/[̀-ͯ]/g, '').toLowerCase()
    .replace(/&/g, ' and ').replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 60).replace(/-+$/, '');
}
const telegramLink = () => (/^https:\/\//i.test(settings.telegram_link || '') ? settings.telegram_link : '');
function telegramHandle() {
  const m = /t\.me\/([^/?#]+)/i.exec(telegramLink());
  return m ? '@' + m[1] : 'Telegram';
}
// Small kit for one page in one language: t('English', 'عربي'), u('/faq') → '/ar/faq' on Arabic pages.
function kit(lang) {
  const ar = lang === 'ar';
  return { lang, ar, t: (en, a) => (ar ? a : en), u: (p) => langPath(p, lang) };
}
const dateText = (ts, lang) => new Date(ts * 1000).toLocaleDateString(lang === 'ar' ? 'ar-DZ-u-nu-latn' : 'en-US', { year: 'numeric', month: 'long', day: 'numeric', timeZone: 'UTC' });

// Simple, safe formatting for page texts and blog articles:
//   ## Heading   ### Smaller heading   - list item   1. numbered item
//   **bold**   [link text](/faq)   [link text](https://example.com)   blank line = new paragraph
function mdInline(text) {
  let s = escHtml(text);
  s = s.replace(/\[([^\]\n]{1,200})\]\(((?:https?:\/\/|\/(?!\/))[^\s()<>"']{0,500})\)/g, (m, label, url) => `<a href="${url}">${label}</a>`);
  s = s.replace(/\*\*([^*\n]{1,300})\*\*/g, '<strong>$1</strong>');
  return s;
}
function renderMd(src) {
  const out = [];
  let para = [];
  let list = null;
  const flushPara = () => { if (para.length) out.push(`<p>${para.map(mdInline).join('<br>')}</p>`); para = []; };
  const flushList = () => {
    if (list) out.push(`<${list.tag}>${list.items.map((t) => `<li>${mdInline(t)}</li>`).join('')}</${list.tag}>`);
    list = null;
  };
  for (const raw of String(src || '').replace(/\r\n?/g, '\n').split('\n')) {
    const line = raw.trim();
    let m;
    if (!line) { flushPara(); flushList(); continue; }
    if ((m = /^(#{1,3})\s+(.+)$/.exec(line))) {
      flushPara(); flushList();
      const lvl = Math.max(2, m[1].length);
      out.push(`<h${lvl}>${mdInline(m[2])}</h${lvl}>`);
      continue;
    }
    if ((m = /^[-*•]\s+(.+)$/.exec(line)) || (m = /^\d{1,3}[.)]\s+(.+)$/.exec(line))) {
      const tag = /^\d/.test(line) ? 'ol' : 'ul';
      flushPara();
      if (!list || list.tag !== tag) { flushList(); list = { tag, items: [] }; }
      list.items.push(m[1]);
      continue;
    }
    flushList();
    para.push(line);
  }
  flushPara(); flushList();
  return out.join('\n');
}
const firstParagraph = (src) => String(src || '').trim().split(/\n\s*\n/)[0].replace(/\s*\n\s*/g, ' ');
const wordCount = (text) => String(text || '').trim().split(/\s+/).filter(Boolean).length;

/* ---------- icons and small pieces (same look as the browser script) ---------- */
const MARK_SVG = '<svg viewBox="0 0 32 32" aria-hidden="true"><rect width="32" height="32" rx="9" fill="#3F3CF0"/><path d="M8 21l5-5 3.5 3.5L24 12" fill="none" stroke="#fff" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/><path d="M18.5 12H24v5.5" fill="none" stroke="#fff" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/></svg>';
const FAVICON_SVG = MARK_SVG.replace('<svg ', '<svg xmlns="http://www.w3.org/2000/svg" ').replace(' aria-hidden="true"', '');
const GROWTH_SVG = '<svg class="growth" viewBox="0 0 220 120" preserveAspectRatio="none" aria-hidden="true"><path d="M4 112 L60 72 L98 90 L158 34 L216 6" fill="none" stroke="rgba(255,255,255,.16)" stroke-width="10" stroke-linecap="round" stroke-linejoin="round" vector-effect="non-scaling-stroke"/></svg>';
const ICON_PATHS = {
  check: '<path d="m5 12.5 4.5 4.5L19 7.5"/>',
  chevR: '<path d="m9.5 6 6 6-6 6"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  star: '<path d="m12 3.8 2.5 5.1 5.6.8-4 3.9.9 5.6L12 16.6l-5 2.6.9-5.6-4-3.9 5.6-.8z"/>',
  search: '<circle cx="11" cy="11" r="6.5"/><path d="m20 20-4.2-4.2"/>',
  shield: '<path d="M12 3.5 5.5 6v5.2c0 4.1 2.7 7.4 6.5 9.3 3.8-1.9 6.5-5.2 6.5-9.3V6z"/><path d="m9.2 12 2 2 3.8-3.8"/>',
  clock: '<circle cx="12" cy="12" r="8.5"/><path d="M12 7.5V12l3 2"/>',
  send: '<path d="M20.5 3.5 10 14"/><path d="m20.5 3.5-6.6 17-3.9-6.5-6.5-3.9z"/>',
  chat: '<path d="M20 11.5a7.5 7.5 0 0 1-10.9 6.7L4.5 19.5l1.3-4.2A7.5 7.5 0 1 1 20 11.5z"/>',
  lock: '<rect x="5" y="10.5" width="14" height="9.5" rx="2"/><path d="M8.5 10.5V8a3.5 3.5 0 0 1 7 0v2.5"/>',
  bolt: '<path d="M13 3 5.5 13.5H12l-1 7.5 7.5-10.5H12z"/>',
  wallet: '<path d="M18 8V6.5A1.5 1.5 0 0 0 16.5 5H6a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h12.5a1.5 1.5 0 0 0 1.5-1.5v-8A1.5 1.5 0 0 0 18.5 8H6"/><path d="M16 13.5h.01" stroke-width="2.8"/>',
  megaphone: '<path d="M4 10v4a1 1 0 0 0 1 1h2l5 4V5L7 9H5a1 1 0 0 0-1 1z"/><path d="M16 9a4 4 0 0 1 0 6"/>',
  info: '<circle cx="12" cy="12" r="8.5"/><path d="M12 11v5"/><path d="M12 7.8h.01" stroke-width="2.8"/>',
};
// Arrows that point the other way on right-to-left pages.
const FLIP_ICONS = new Set(['chevR', 'send']);
function icon(name, cls) {
  const c = [cls, FLIP_ICONS.has(name) ? 'flip' : ''].filter(Boolean).join(' ');
  return `<svg class="ic${c ? ' ' + c : ''}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${ICON_PATHS[name] || ''}</svg>`;
}
// Platform badges: two-letter monograms in a platform tint (no logos).
const PLAT_TILE = {
  instagram: ['IG', '#C1246B'], tiktok: ['TT', '#1C1B33'], youtube: ['YT', '#D11A2A'], facebook: ['FB', '#1B5FE0'],
  telegram: ['TG', '#1A86C0'], x: ['X', '#1C1B33'], threads: ['TH', '#1C1B33'], snapchat: ['SN', '#8C7300'],
  spotify: ['SP', '#13853F'], twitch: ['TW', '#7B3FE4'], kick: ['KI', '#2F8A00'], discord: ['DC', '#4D59E0'],
  linkedin: ['IN', '#0A5DB0'], whatsapp: ['WA', '#128C46'], soundcloud: ['SC', '#D9480F'], pinterest: ['PI', '#C8102E'],
  reddit: ['RD', '#D63C00'], netflix: ['NF', '#C8102E'], subscriptions: ['PR', '#6D3BD8'], google: ['GO', '#2563EB'],
  website: ['WB', '#0277B5'], other: ['', '#3F3CF0'],
};
const PLATFORM_AR = {
  instagram: 'إنستغرام', tiktok: 'تيك توك', youtube: 'يوتيوب', facebook: 'فيسبوك', telegram: 'تيليجرام', x: 'إكس (تويتر)',
  threads: 'ثريدز', snapchat: 'سناب شات', spotify: 'سبوتيفاي', twitch: 'تويتش', kick: 'كيك', discord: 'ديسكورد',
  linkedin: 'لينكدإن', whatsapp: 'واتساب', soundcloud: 'ساوند كلاود', pinterest: 'بنترست', reddit: 'ريديت', netflix: 'نتفليكس',
  subscriptions: 'اشتراكات', google: 'جوجل', website: 'زيارات المواقع', other: 'أخرى',
};
// Platform pictures you upload in the admin (Services -> Platform images). Version = upload time, for caching.
let logoVersions = {};
function loadLogos() {
  logoVersions = Object.fromEntries(all('SELECT platform, updated_at FROM platform_logos').map((r) => [r.platform, r.updated_at]));
}
loadLogos();
const logoTag = (pid) => `<span class="tile tile-logo" aria-hidden="true"><img src="/logo/${pid}?v=${logoVersions[pid]}" alt="" loading="lazy" decoding="async"></span>`;
function tileHtml(pid, name) {
  if (logoVersions[pid]) return logoTag(pid);
  const [mono, hex] = PLAT_TILE[pid] || PLAT_TILE.other;
  const n = parseInt(hex.slice(1), 16);
  const words = String(name || '').replace(/[^A-Za-z0-9À-￿ ]+/g, ' ').trim().split(/\s+/).filter(Boolean);
  const text = mono || (words.length ? ((words[0][0] || '') + ((words[1] || '')[0] || '')).toUpperCase() : '•');
  return `<span class="tile" style="color:${hex};background:rgba(${n >> 16},${(n >> 8) & 255},${n & 255},.11)" aria-hidden="true">${escHtml(text)}</span>`;
}
const platformLabel = (id, lang) => (lang === 'ar' ? PLATFORM_AR[id] : null) || (PLATFORMS.find((p) => p[0] === id) || [id, 'Other'])[1];
const svcName = (s, lang) => (lang === 'ar' && s.name_ar ? s.name_ar : s.name);
const svcDesc = (s, lang) => (lang === 'ar' && s.desc_ar ? s.desc_ar : s.desc);
const catName = (g, lang) => (lang === 'ar' ? g.nameAr : g.name);
function svcTagsHtml(s, k) {
  const tg = [];
  if (s.manual) tg.push(`<span class="tag tag-brand">${k.t('Delivered by our team', 'يسلّمها فريقنا')}</span>`);
  if (s.popular) tg.push(`<span class="tag tag-warm">${k.t('Popular', 'الأكثر طلبًا')}</span>`);
  if (s.refill) tg.push(`<span class="tag tag-ok">${icon('shield')}${k.t('Refill', 'تعويض')}</span>`);
  if (s.avg) tg.push(`<span class="tag">${icon('clock')}${durText(s.avg, k.lang)}</span>`);
  if (s.type === 'comments') tg.push(`<span class="tag">${k.t('Your own comments', 'تعليقاتك الخاصة')}</span>`);
  return tg.length ? `<span class="tags">${tg.join('')}</span>` : '';
}
// One service with its price; tapping it opens the order form (the browser script handles data-act).
function svcRowHtml(s, withTile, k) {
  return `<div class="svc"><button class="svc-btn" type="button" data-act="open" data-id="${s.id}">`
    + (withTile ? tileHtml(s.platform, s.category) : '')
    + `<span class="svc-main"><span class="svc-name" dir="auto">${escHtml(svcName(s, k.lang))}</span>`
    + `<span class="svc-meta"><span><b>${priceText(s.rate)}</b> ${perText(s, k.lang)}</span><span>${k.t('Min', 'أقل')} ${shortNum(s.min)}</span><span>${k.t('Max', 'أقصى')} ${shortNum(s.max)}</span></span>`
    + svcTagsHtml(s, k) + '</span></button>'
    + `<button class="star" type="button" data-act="fav" data-id="${s.id}" aria-pressed="false" aria-label="${k.t('Save to favorites', 'أضف إلى المفضلة')}">${icon('star')}</button></div>`;
}
function catRowHtml(g, k, cls) {
  const f = g.from;
  return `<a class="row${cls ? ' ' + cls : ''}" href="${k.u(g.path)}">${tileHtml(g.platform, g.name)}<span class="row-main"><span class="row-title" dir="auto">${escHtml(catName(g, k.lang))}</span>`
    + `<span class="row-sub">${countText(g.items.length, k.lang, 'service', 'services', 'service')}${k.t(', from ', '، تبدأ من ')}${priceText(f.rate)} ${perText(f, k.lang)}</span></span>`
    + `${icon('chevR', 'row-chev')}</a>`;
}
function emptyHtml(title, text, actions) {
  return `<div class="empty"><h3>${title}</h3>${text ? `<p>${text}</p>` : ''}${actions ? `<div class="empty-actions">${actions}</div>` : ''}</div>`;
}
function tgButtonHtml(k, cls) {
  const tg = telegramLink();
  return tg ? `<a class="btn ${cls || 'btn-ghost'}" href="${escHtml(tg)}" target="_blank" rel="noopener">${icon('send')}${k.t('Telegram', 'تيليجرام')}</a>` : '';
}
function announcementHtml(k) {
  const a = (k.ar && settings.announcement_ar) || settings.announcement;
  return a ? `<div class="announce" role="note">${icon('megaphone')}<div dir="auto">${escHtml(a)}</div></div>` : '';
}
function signupButtonsHtml(k, size = '') {
  if (googleOn()) {
    return `<a class="btn btn-primary ${size}" href="/auth/google${k.ar ? '?lang=ar' : ''}" data-act="google">${k.t('Continue with Google', 'المتابعة باستخدام Google')}</a>`
      + `<a class="btn btn-ghost ${size}" href="${k.u('/signup')}">${k.t('Sign up with email', 'التسجيل بالبريد')}</a>`;
  }
  return `<a class="btn btn-primary ${size}" href="${k.u('/signup')}">${k.t('Create free account', 'أنشئ حسابًا مجانيًا')}</a>`
    + `<a class="btn btn-ghost ${size}" href="${k.u('/login')}">${k.t('Sign in', 'تسجيل الدخول')}</a>`;
}
function crumbsHtml(items, k) {
  return `<nav class="crumbs" aria-label="${k.t('Breadcrumb', 'مسار الصفحة')}">${items.map(([href, label], i) => (i ? '<span class="sep" aria-hidden="true">/</span>' : '')
    + (href ? `<a href="${k.u(href)}">${escHtml(label)}</a>` : `<span aria-current="page">${escHtml(label)}</span>`)).join('')}</nav>`;
}
function crumbsLd(base, items, k) {
  return {
    '@type': 'BreadcrumbList',
    itemListElement: items.map(([href, label], i) => ({ '@type': 'ListItem', position: i + 1, name: label, ...(href ? { item: base + k.u(href) } : {}) })),
  };
}

/* ---------- what the store sells: categories and their page addresses ---------- */
// What a category sells, read from its name. Gives addresses like /facebook-followers or /tiktok-views.
const KINDS = [
  ['followers', /follow/i],
  ['subscribers', /subscri/i],
  ['members', /member/i],
  ['likes', /\blikes?\b/i],
  ['watch-time', /watch\s*(?:time|hours?)/i],
  ['viewers', /viewers?\b/i],
  ['views', /view/i],
  ['reactions', /reaction|emoji/i],
  ['comments', /comment/i],
  ['shares', /share|repost|retweet/i],
  ['saves', /\bsaves?\b/i],
  ['plays', /\bplays?\b|stream|listen/i],
  ['votes', /vote|poll/i],
  ['traffic', /traffic|visit/i],
];
const KIND_TEXT = { 'watch-time': 'watch time', traffic: 'website traffic' };
const KIND_AR = {
  followers: 'متابعين', subscribers: 'مشتركين', members: 'أعضاء', likes: 'لايكات', 'watch-time': 'ساعات مشاهدة',
  viewers: 'مشاهدين بث مباشر', views: 'مشاهدات', reactions: 'تفاعلات', comments: 'تعليقات', shares: 'مشاركات',
  saves: 'حفظ منشورات', plays: 'استماعات', votes: 'أصوات', traffic: 'زيارات',
};
const kindText = (k, lang) => (lang === 'ar' ? KIND_AR[k] : KIND_TEXT[k] || k);
const SLUG_PLATFORM = { x: 'twitter' };
// Not social networks: they still get pages, but do not set the store's main topic.
const NOT_SOCIAL = new Set(['other', 'subscriptions', 'website', 'google', 'netflix']);
function kindOf(text) {
  for (const [k, re] of KINDS) if (re.test(text)) return k;
  return '';
}
// Refill period written in the service name or details, e.g. "Refill 365D", "30 Days Refill".
function refillDays(s) {
  if (!s.refill) return 0;
  const t = `${s.name} ${s.desc || ''}`;
  const m = /(\d{1,4})\s*-?\s*(?:days?|d)\b[\s:–-]*refill|refill[^.\n\d|]{0,25}?(\d{1,4})\s*-?\s*(?:days?|d)\b/i.exec(t);
  const n = m ? Number(m[1] || m[2]) : 0;
  return n >= 7 && n <= 3650 ? n : 0;
}
function refillInfo(items) {
  const withRefill = items.filter((s) => s.refill);
  const days = [...new Set(withRefill.map(refillDays))];
  return {
    any: withRefill.length > 0,
    all: withRefill.length > 0 && withRefill.length === items.length,
    days: days.length === 1 ? days[0] : 0, // same period on every refill service (0 = not written or different)
  };
}
// Who the link points to, for texts like "Paste the public link to your page or profile".
function targetNoun(platform, kind, lang) {
  const ar = lang === 'ar';
  if (['followers', 'subscribers', 'members'].includes(kind)) {
    if (platform === 'facebook') return ar ? 'صفحتك أو حسابك' : 'page or profile';
    if (platform === 'youtube') return ar ? 'قناتك' : 'channel';
    if (platform === 'telegram') return ar ? 'قناتك أو مجموعتك' : 'channel or group';
    return ar ? 'حسابك' : 'profile';
  }
  if (['viewers', 'watch-time'].includes(kind)) return platform === 'youtube' ? (ar ? 'الفيديو' : 'video') : (ar ? 'البث' : 'stream');
  if (kind) {
    if (['youtube', 'tiktok'].includes(platform)) return ar ? 'الفيديو' : 'video';
    if (['spotify', 'soundcloud'].includes(platform)) return ar ? 'المقطع' : 'track';
    return ar ? 'المنشور' : 'post';
  }
  return ar ? 'حسابك أو منشورك' : 'profile or post';
}

let siteCache = null;
// Categories grouped like the store shows them, each with a stable page address and an Arabic name.
function site() {
  const cat = catalog();
  if (siteCache && siteCache.at === cat.at) return siteCache;
  const groups = new Map();
  for (const s of cat.items) {
    let g = groups.get(s.category);
    if (!g) groups.set(s.category, (g = { name: s.category, items: [], counts: {} }));
    g.items.push(s);
    g.counts[s.platform] = (g.counts[s.platform] || 0) + 1;
  }
  const cats = [...groups.values()];
  for (const g of cats) {
    g.platform = Object.keys(g.counts).sort((a, b) => g.counts[b] - g.counts[a])[0];
    const kinds = new Set(g.items.map((s) => kindOf(s.name)));
    g.kind = kindOf(g.name) || (kinds.size === 1 ? [...kinds][0] : '');
    g.firstId = Math.min(...g.items.map((s) => s.id));
    g.from = g.items.reduce((a, s) => (s.rate / s.unit < a.rate / a.unit ? s : a));
    g.manual = g.items.every((s) => s.manual);
    g.refill = refillInfo(g.items);
  }
  // Older categories pick first, so adding a category never moves an existing page.
  const bySlug = new Map();
  const usedAr = new Set();
  for (const g of [...cats].sort((a, b) => a.firstId - b.firstId)) {
    const own = slugify(g.name);
    const tries = [];
    if (g.kind && !NOT_SOCIAL.has(g.platform)) tries.push(`${SLUG_PLATFORM[g.platform] || g.platform}-${g.kind}`);
    if (own) tries.push(own);
    let slug = tries.find((x) => !RESERVED_SLUGS.has(x) && !bySlug.has(x));
    if (!slug) {
      const base = own ? (RESERVED_SLUGS.has(own) ? `${own}-services` : own)
        : g.platform === 'other' ? 'more-services' : `${SLUG_PLATFORM[g.platform] || g.platform}-services`;
      slug = base;
      for (let n = 2; RESERVED_SLUGS.has(slug) || bySlug.has(slug); n++) slug = `${base}-${n}`;
    }
    g.slug = slug;
    g.path = '/' + slug;
    bySlug.set(slug, g);
    // Arabic name: "متابعين فيسبوك" from the platform and what it sells; otherwise the English name.
    let ar = '';
    if (g.kind && !NOT_SOCIAL.has(g.platform)) ar = `${KIND_AR[g.kind]} ${PLATFORM_AR[g.platform]}`;
    else if (own && (own === g.platform || own === slugify(platformLabel(g.platform)))) ar = PLATFORM_AR[g.platform] || '';
    g.nameAr = ar && !usedAr.has(ar) ? ar : g.name;
    usedAr.add(g.nameAr);
    for (const s of g.items) s.cat_ar = g.nameAr;
  }
  const rank = new Map(PLATFORMS.map(([id], i) => [id, i]));
  const order = (g) => (g.platform === 'other' ? 999 : rank.has(g.platform) ? rank.get(g.platform) : 998);
  const ordered = cats.map((g, i) => [g, i]).sort((a, b) => order(a[0]) - order(b[0]) || a[1] - b[1]).map((x) => x[0]);
  siteCache = { at: cat.at, items: cat.items, cats: ordered, bySlug };
  return siteCache;
}
function platformsPresent(m) {
  const counts = {};
  for (const s of m.items) counts[s.platform] = (counts[s.platform] || 0) + 1;
  const out = PLATFORMS.filter(([id]) => counts[id]).map(([id, label]) => ({ id, label, count: counts[id] }));
  if (counts.other) out.push({ id: 'other', label: 'Other', count: counts.other });
  return out;
}
// The store's main topic, for default titles: "Facebook followers" / "متابعين فيسبوك".
function storeFocus(m, lang) {
  const ar = lang === 'ar';
  const social = m.cats.filter((g) => !NOT_SOCIAL.has(g.platform));
  const plats = [...new Set(social.map((g) => g.platform))];
  const kinds = KINDS.map(([k]) => k).filter((k) => social.some((g) => g.kind === k));
  const kindsText = listText(kinds.slice(0, 3).map((k) => kindText(k, lang)), lang);
  const names = plats.map((p) => platformLabel(p, lang));
  const platsText = plats.length > 3 ? names.slice(0, 3).join(ar ? '، ' : ', ') + (ar ? ' وغيرها' : ' and more') : listText(names, lang);
  const one = plats.length === 1 ? names[0] : '';
  const autoItems = m.items.filter((s) => !s.manual);
  let what = '';
  if (one) what = ar ? `${kindsText || 'خدمات'} ${one}` : `${one} ${kindsText || 'services'}`;
  else if (kindsText) what = ar ? `${kindsText}${platsText ? ' على ' + platsText : ''}` : `${kindsText}${platsText ? ' for ' + platsText : ''}`;
  else if (plats.length) what = ar ? `خدمات ${platsText}` : `services for ${platsText}`;
  return { one, kindsText, platsText, social: social.length > 0, what, auto: autoItems.length > 0, refill: refillInfo(autoItems) };
}

/* ---------- default texts (your own texts from the admin panel replace them) ---------- */
function pageDefaults(pagePath, g, m, lang) {
  const k = kit(lang);
  const { t } = k;
  const brand = settings.brand;
  const f = storeFocus(m, lang);
  if (g) {
    const r = g.refill;
    const name = catName(g, lang);
    const min = numText(Math.min(...g.items.map((s) => s.min)));
    const max = numText(Math.max(...g.items.map((s) => s.max)));
    const target = targetNoun(g.platform, g.kind, lang);
    let title = r.all && r.days ? t(`${name} – ${r.days}-Day Refill`, `${name} – تعويض ${r.days} يومًا`)
      : r.all ? t(`${name} with Refill – ${brand}`, `${name} مع تعويض – ${brand}`) : `${name} – ${brand}`;
    if (title.length > 65) title = name;
    if (g.manual) {
      return {
        title,
        description: clip(t(`Order ${name} from ${brand}. Delivered by our team and paid from your wallet.`,
          `اطلب ${name} من ${brand}. يسلّمها فريقنا وتدفع من محفظتك.`), 160),
        h1: name,
        intro: t(`${name}, delivered by our team. Choose what you need and pay from your wallet, and we deliver it to you. The delivery time shows in Orders.`,
          `${name}، يسلّمها فريقنا. اختر ما تحتاجه وادفع من محفظتك، ونسلّمه إليك. يظهر موعد التسليم في صفحة الطلبات.`),
      };
    }
    const refillEnd = r.all ? (r.days ? t(` and a ${r.days}-day refill`, `، وتعويض أي نقص لمدة ${r.days} يومًا`) : t(' and a refill', '، مع تعويض')) : '';
    const refillSentence = r.all
      ? (r.days ? t(`, and a ${r.days}-day refill covers drops in the count`, `، ويعوَّض أي نقص في العدد لمدة ${r.days} يومًا`)
        : t(', and a refill covers drops in the count', '، مع تعويض أي نقص في العدد'))
      : r.any ? t('. Services marked Refill are topped up again if the count drops', '. والخدمات التي تحمل علامة «تعويض» يُعاد ملؤها إذا نقص العدد') : '';
    return {
      title,
      description: clip(t(`Order ${name} from ${min} to ${max}. No password needed, automatic start${refillEnd}.`,
        `اطلب ${name} من ${min} إلى ${max}. بدون كلمة سر، وبدء تلقائي${refillEnd}.`), 160),
      h1: name,
      intro: t(`Order ${name} from ${min} to ${max} per order. Paste the public link to your ${target}, choose the quantity and pay from your wallet. The order starts automatically${refillSentence}.`,
        `اطلب ${name} من ${min} إلى ${max} في الطلب الواحد. الصق رابط ${target}، واختر الكمية، وادفع من محفظتك. يبدأ الطلب تلقائيًا${refillSentence}.`),
    };
  }
  const rf = f.refill;
  switch (pagePath) {
    case '/': {
      const refill = rf.all && rf.days ? t(`, ${rf.days}-day refill`, `، مع تعويض لمدة ${rf.days} يومًا`) : rf.all ? t(', refill included', '، مع تعويض') : '';
      return {
        title: f.one ? t(`${brand} – SMM Panel for ${f.one} ${titleCase(f.kindsText || 'services')}`, `${brand} – لوحة SMM لزيادة ${f.kindsText || 'متابعين'} ${f.one}`)
          : t(`${brand} – SMM Panel${f.platsText ? ' for ' + f.platsText : ''}`, `${brand} – لوحة SMM لزيادة المتابعين والتفاعل`),
        description: clip(f.what
          ? t(`Order ${f.what} in a few taps. No password needed${f.auto ? ', orders start on their own' : ''}${refill}.`,
            `اطلب ${f.what} بخطوات بسيطة. بدون كلمة سر${f.auto ? '، ويبدأ الطلب تلقائيًا' : ''}${refill}.`)
          : t('Followers, likes and views in a few taps. No password needed, and orders start on their own.',
            'متابعين ولايكات ومشاهدات بخطوات بسيطة. بدون كلمة سر، ويبدأ الطلب تلقائيًا.'), 160),
        h1: f.one ? t(`SMM panel for ${f.one} ${f.kindsText || 'services'}`, `لوحة SMM لزيادة ${f.kindsText || 'متابعين'} ${f.one}`)
          : t(`${cap(f.kindsText || 'followers, likes and views')} in a few taps.`, `${f.kindsText || 'متابعين ولايكات ومشاهدات'} بخطوات بسيطة.`),
        intro: f.auto
          ? t(`${f.what ? `Order ${f.what} in a few taps.` : 'Pick a service in a few taps.'} Paste your link, pay from your wallet, and your order starts on its own. No password needed.`,
            `${f.what ? `اطلب ${f.what} بخطوات بسيطة.` : 'اختر خدمة بخطوات بسيطة.'} الصق رابطك وادفع من محفظتك، ويبدأ طلبك وحده. بدون كلمة سر.`)
          : t(`${f.what ? `Order ${f.what} in a few taps.` : 'Pick a service in a few taps.'} Pay from your wallet, and we deliver it to you. No password needed.`,
            `${f.what ? `اطلب ${f.what} بخطوات بسيطة.` : 'اختر خدمة بخطوات بسيطة.'} ادفع من محفظتك ونسلّمه إليك. بدون كلمة سر.`),
      };
    }
    case '/services': return {
      title: t(`Services & Prices – ${brand} SMM Panel`, `الخدمات والأسعار – لوحة ${brand}`),
      description: t(`See every ${brand} service with live prices per 1,000 and order limits. Pay from one wallet and follow every order live.`,
        `كل خدمات ${brand} بأسعارها لكل 1000 وحدود الطلب. ادفع من محفظة واحدة وتابع كل طلب مباشرة.`),
      h1: t('Services and prices', 'الخدمات والأسعار'),
      intro: t('Every service we sell right now, with its price, minimum and maximum order. Tap a service to order it, or open a category for the details.',
        'كل الخدمات المتاحة الآن، مع السعر والحد الأدنى والأقصى للطلب. اضغط على خدمة لطلبها، أو افتح الفئة لترى تفاصيلها.'),
    };
    case '/how-it-works': return {
      title: t(`How ${brand} Works – Order in 3 Steps`, `كيف يعمل ${brand} – اطلب في 3 خطوات`),
      description: t('Top up your wallet, pick a service and paste your link. Your order starts on its own and you can follow it live in Orders.',
        'اشحن محفظتك، واختر خدمة، والصق رابطك. يبدأ طلبك وحده وتتابعه مباشرة من صفحة الطلبات.'),
      h1: t(`How ${brand} works`, `كيف يعمل ${brand}`),
      intro: t('Top up your wallet once, pick a service and paste your link. Your order starts on its own, and you can follow it live in Orders.',
        'اشحن محفظتك مرة واحدة، واختر خدمة، والصق رابطك. يبدأ طلبك وحده، وتتابعه مباشرة من صفحة الطلبات.'),
    };
    case '/faq': {
      const ref = Number(settings.referral_percent) > 0;
      return {
        title: t(`FAQ – Orders, Refills and Payments – ${brand}`, `الأسئلة الشائعة: الطلبات والتعويض والدفع – ${brand}`),
        description: t(`Answers about passwords, start times, refills, undelivered orders, adding funds${ref ? ', referrals' : ''} and connecting your own panel.`,
          `إجابات عن كلمة السر ووقت البدء والتعويض والطلبات غير المكتملة وشحن الرصيد${ref ? ' والإحالة' : ''} وربط لوحتك الخاصة.`),
        h1: t('Questions and answers', 'أسئلة وأجوبة'),
        intro: t('What customers usually ask before and after their first order.', 'ما يسأل عنه الزبائن عادةً قبل أول طلب وبعده.'),
      };
    }
    case '/refill-policy': return {
      title: t(`Refill Policy – ${brand}`, `سياسة التعويض – ${brand}`),
      description: rf.all && rf.days
        ? t(`How the ${rf.days}-day refill works, which drops it covers and how to request a refill for your order.`,
          `كيف يعمل التعويض لمدة ${rf.days} يومًا، وما النقص الذي يشمله، وكيف تطلب التعويض لطلبك.`)
        : t('How refills work, which drops they cover and how to request a refill for your order. Refunds for undelivered orders explained.',
          'كيف يعمل التعويض، وما النقص الذي يشمله، وكيف تطلبه لطلبك، وكيف يُعاد المال للطلبات غير المكتملة.'),
      h1: t('Refill and refund policy', 'سياسة التعويض والاسترجاع'),
      intro: t('Counts can drop over time. This page explains when we top them up again, how to ask for it, and how refunds work.',
        'قد ينقص العدد مع الوقت. تشرح هذه الصفحة متى نعيد ملأه، وكيف تطلب ذلك، وكيف يُعاد المال.'),
    };
    case '/api': return {
      title: t(`SMM Panel API for Resellers – ${brand}`, `API لوحة SMM للموزعين – ${brand}`),
      description: clip(t(`Connect your own panel to ${brand} through our API and resell ${f.one ? f.one + ' services' : 'our services'} with automatic order handling.`,
        `اربط لوحتك بـ ${brand} عبر API وأعد بيع ${f.one ? 'خدمات ' + f.one : 'خدماتنا'} مع تنفيذ تلقائي للطلبات.`), 160),
      h1: t('SMM panel API for resellers', 'API لوحة SMM للموزعين'),
      intro: t(`Connect your own panel to ${brand} and resell our services. Orders sent through the API are paid from your wallet and handled automatically.`,
        `اربط لوحتك الخاصة بـ ${brand} وأعد بيع خدماتنا. الطلبات المرسلة عبر API تُدفع من محفظتك وتُنفَّذ تلقائيًا.`),
    };
    case '/blog': return {
      title: t(`Blog – ${brand}`, `المدونة – ${brand}`),
      description: t(`Guides and answers about social media growth, refills and SMM panels from the ${brand} team.`,
        `أدلة وإجابات عن النمو على مواقع التواصل والتعويض ولوحات SMM من فريق ${brand}.`),
      h1: t('Blog', 'المدونة'),
      intro: t('Guides and answers to the questions our customers ask most.', 'أدلة وإجابات عن أكثر ما يسأل عنه زبائننا.'),
    };
    default: return { title: brand, description: '', h1: brand, intro: '' };
  }
}
let seoCache = null;
function seoOverrides() {
  if (!seoCache) seoCache = new Map(all('SELECT * FROM seo_pages').map((r) => [r.path, r]));
  return seoCache;
}
// Account and subscription resale (Netflix and similar) stays out of Google unless you switch it on:
// those brands do not allow reselling, and pages about them can bring complaints.
const HIDDEN_BY_DEFAULT = new Set(['netflix', 'subscriptions']);
const hiddenByDefault = (fullPath, g) => !!(g && HIDDEN_BY_DEFAULT.has(g.platform));
function pageHidden(fullPath, g) {
  if (fullPath === '/' || fullPath === '/ar/') return false;
  const o = seoOverrides().get(fullPath);
  return o && o.hidden !== null && o.hidden !== undefined ? !!o.hidden : hiddenByDefault(fullPath, g);
}
// Texts of one page: your own texts from the admin panel, or the automatic ones. fullPath includes /ar/.
function pageText(fullPath, g, m) {
  const lang = pathLang(fullPath);
  const d = pageDefaults(stripLang(fullPath), g, m, lang);
  const o = seoOverrides().get(fullPath) || {};
  return {
    title: o.title || d.title, description: o.description || d.description, h1: o.h1 || d.h1, intro: o.intro || d.intro,
    noindex: pageHidden(fullPath, g),
  };
}

/* ---------- shared page parts ---------- */
function faqItems(k) {
  const { t, u } = k;
  const tg = telegramLink();
  const pct = Number(settings.referral_percent) || 0;
  const items = [
    [t('Do you need my password?', 'هل تحتاجون كلمة سر حسابي؟'),
      t('No. We only need a public link or username. Never share your password with anyone, including us.',
        'لا. نحتاج فقط رابطًا عامًا أو اسم المستخدم. لا تشارك كلمة سرك مع أي أحد، حتى معنا.')],
    [t('Does my profile need to be public?', 'هل يجب أن يكون حسابي عامًا؟'),
      t('Yes. Keep the profile or post public and the link unchanged until the order is complete. We cannot deliver to a private, deleted or changed link.',
        'نعم. اجعل الحساب أو المنشور عامًا، ولا تغيّر الرابط حتى يكتمل الطلب. لا يمكننا التسليم إلى رابط خاص أو محذوف أو متغيّر.')],
    [t('How fast does an order start?', 'متى يبدأ الطلب؟'),
      t('Automatic services are sent for delivery as soon as you place the order. Start time and speed depend on the service: once a service has enough completed orders, its usual delivery time is shown next to it. You can follow every order live in Orders.',
        'الخدمات التلقائية تُرسل للتنفيذ فور طلبها. وقت البدء والسرعة يختلفان حسب الخدمة: عندما تكتمل طلبات كافية لخدمة ما، يظهر بجانبها وقتها المعتاد. وتتابع كل طلب مباشرة من صفحة الطلبات.')],
    [t('What if an order is not delivered?', 'ماذا لو لم يكتمل الطلب؟'),
      t('If an order is canceled, the full amount goes back to your wallet automatically. If only part of it is delivered, the rest is refunded to your wallet.',
        'إذا أُلغي الطلب يعود المبلغ كاملًا إلى محفظتك تلقائيًا. وإذا نُفّذ جزء منه فقط، يُعاد إلى محفظتك ثمن الباقي.')],
    [t('What is a refill?', 'ما هو التعويض (Refill)؟'),
      t(`Some services include a refill period. If the count drops during that time, open the order in Orders and tap Refill. Read the <a class="link" href="${u('/refill-policy')}">refill policy</a> for the details.`,
        `بعض الخدمات تشمل فترة تعويض. إذا نقص العدد خلالها، افتح الطلب من صفحة الطلبات واضغط «تعويض». اقرأ <a class="link" href="${u('/refill-policy')}">سياسة التعويض</a> لمعرفة التفاصيل.`)],
    [t('How do I add funds?', 'كيف أشحن رصيدي؟'),
      t('Open Add funds, choose a payment method and send the payment. Then enter the transaction ID or attach a screenshot of the payment. Your balance goes up as soon as we confirm it.',
        'افتح «شحن الرصيد»، واختر طريقة دفع وأرسل المبلغ، ثم اكتب رقم العملية أو أرفق لقطة شاشة للدفع. يُضاف الرصيد فور تأكيدنا للدفع.')],
    [t('Can I connect my own panel?', 'هل يمكنني ربط لوحتي الخاصة؟'),
      t(`Yes. Create an API key in your account and connect with the standard SMM panel API. See the <a class="link" href="${u('/api')}">API page</a> for the details.`,
        `نعم. أنشئ مفتاح API من حسابك واربط لوحتك بواجهة SMM القياسية. التفاصيل في <a class="link" href="${u('/api')}">صفحة API</a>.`)],
  ];
  if (pct > 0) {
    items.push([t('Do you have a referral program?', 'هل لديكم برنامج إحالة؟'),
      t(`Yes. Share your invite link from your account and get ${pct}% of every deposit your friends make.`,
        `نعم. شارك رابط الدعوة من حسابك، واحصل على ${pct}% من كل إيداع يقوم به أصدقاؤك.`)]);
  }
  const tgLink = tg ? `<a class="link" href="${escHtml(tg)}" target="_blank" rel="noopener">${escHtml(telegramHandle())}</a>` : '';
  items.push([t('How do I reach you?', 'كيف أتواصل معكم؟'),
    t(`Send us a message from the <a class="link" href="${u('/support')}">Support page</a>${tg ? ` or on Telegram at ${tgLink}` : ''}.`,
      `راسلنا من <a class="link" href="${u('/support')}">صفحة الدعم</a>${tg ? ` أو على تيليجرام ${tgLink}` : ''}.`)]);
  return items;
}
function faqHtml(items) {
  return `<div class="faq">${items.map(([q, a]) => `<details><summary>${escHtml(q)}${icon('plus')}</summary><p>${a}</p></details>`).join('')}</div>`;
}
const postsCount = (lang) => get('SELECT COUNT(*) AS n FROM posts WHERE published = 1 AND lang = ?', lang).n;
// alt: the same page in the other language (for the language link).
function footHtml(m, k, alt) {
  const { t, u } = k;
  const tg = telegramLink();
  const links = [['/services', t('Services', 'الخدمات')], ['/how-it-works', t('How it works', 'كيف يعمل')], ['/faq', t('FAQ', 'الأسئلة الشائعة')],
    ['/refill-policy', t('Refill policy', 'سياسة التعويض')], ['/api', 'API']];
  if (postsCount(k.lang)) links.push(['/blog', t('Blog', 'المدونة')]);
  links.push(['/support', t('Support', 'الدعم')]);
  const cats = m.cats.slice(0, 8);
  return `<footer class="foot"><a class="brand" href="${u('/')}">${MARK_SVG}<span>${escHtml(settings.brand)}</span></a>`
    + `<nav aria-label="${t('Site', 'الموقع')}">${links.map(([href, label]) => `<a href="${u(href)}">${label}</a>`).join('')}`
    + `${tg ? `<a href="${escHtml(tg)}" target="_blank" rel="noopener">${t('Telegram', 'تيليجرام')}</a>` : ''}</nav>`
    + (cats.length > 1 ? `<nav class="foot-cats" aria-label="${t('Services', 'الخدمات')}">${cats.map((g) => `<a href="${u(g.path)}" dir="auto">${escHtml(catName(g, k.lang))}</a>`).join('')}</nav>` : '')
    + `<span>© ${new Date().getFullYear()} ${escHtml(settings.brand)}</span>`
    + (alt ? `<a class="lang-link" href="${alt}" hreflang="${k.ar ? 'en' : 'ar'}" lang="${k.ar ? 'en' : 'ar'}">${k.ar ? 'English' : 'العربية'}</a>` : '')
    + '</footer>';
}
function finalCtaHtml(k) {
  return `<section class="final">${GROWTH_SVG}<h2>${k.t('Ready when you are.', 'جاهز متى شئت.')}</h2>`
    + `<p>${k.t('Create a free account, add funds and place your first order in minutes.', 'أنشئ حسابًا مجانيًا، واشحن رصيدك، واطلب أول طلب خلال دقائق.')}</p>`
    + `<div class="cta-row">${signupButtonsHtml(k, 'lg')}</div></section>`;
}
function helpBoxHtml(title, k) {
  const tg = telegramLink();
  return `<section class="help"><div><h2 class="h3">${title}</h2><p>${k.t('Message us in Support', 'راسلنا من صفحة الدعم')}${tg ? k.t(' or on Telegram ', ' أو على تيليجرام ') + escHtml(telegramHandle()) : ''}.</p></div>`
    + `<div class="help-actions"><a class="btn btn-ghost sm" href="${k.u('/support')}">${icon('chat')}${k.t('Support', 'الدعم')}</a>${tg ? tgButtonHtml(k, 'btn-ghost sm') : ''}</div></section>`;
}
function specHtml(s, k) {
  const { t } = k;
  const days = refillDays(s);
  const rows = [
    [t('Price', 'السعر'), `${priceText(s.rate)} ${perText(s, k.lang)}`],
    [t('Minimum order', 'الحد الأدنى للطلب'), numText(s.min)],
    [t('Maximum order', 'الحد الأقصى للطلب'), numText(s.max)],
    [t('Start', 'البدء'), s.manual ? t('Delivered by our team', 'يسلّمها فريقنا') : t('Automatic', 'تلقائي')],
  ];
  if (s.avg) rows.push([t('Usual delivery time', 'مدة التسليم المعتادة'), aboutText(s.avg, k.lang)]);
  if (!s.manual) {
    rows.push([t('Refill', 'التعويض'), s.refill ? (days ? t(`${days} days`, `${days} يومًا`) : t('Included', 'مشمول')) : t('Not included', 'غير مشمول')],
      [t('Password', 'كلمة السر'), t('Not needed', 'غير مطلوبة')]);
  }
  if (s.type === 'comments') rows.push([t('Comments', 'التعليقات'), t('You write them', 'تكتبها أنت')]);
  return `<dl class="spec">${rows.map(([key, v]) => `<div><dt>${key}</dt><dd>${escHtml(v)}</dd></div>`).join('')}</dl>`;
}
function descHtml(s, k) {
  const d = svcDesc(s, k.lang);
  return d ? `<details class="desc"><summary>${k.t('Service details', 'تفاصيل الخدمة')}${icon('chevR')}</summary><div class="desc-text" dir="auto">${escHtml(d)}</div></details>` : '';
}
function howtoHtml(steps) {
  return `<ol class="howto">${steps.map(([b, p]) => `<li><div><h3>${b}</h3>${p ? `<p>${p}</p>` : ''}</div></li>`).join('')}</ol>`;
}

/* ---------- the pages ---------- */
function viewLanding(m, tx, k, alt) {
  const { t, u } = k;
  const f = storeFocus(m, k.lang);
  const ps = platformsPresent(m);
  let card;
  if (!m.items.length) {
    card = emptyHtml(t('Services are on their way', 'الخدمات في الطريق'),
      t('We are setting up the catalog right now.', 'نجهّز قائمة الخدمات الآن.') + (telegramLink() ? t(' Message us on Telegram if you need something today.', ' راسلنا على تيليجرام إن احتجت شيئًا اليوم.') : ''),
      tgButtonHtml(k));
  } else {
    const sel = ps[0].id;
    const mine = m.items.filter((s) => s.platform === sel);
    const list = mine.slice().sort((a, b) => (b.popular ? 1 : 0) - (a.popular ? 1 : 0)).slice(0, 5);
    card = `<div class="hc-head"><b>${t('Prices right now', 'الأسعار الآن')}</b><span>${t('Tap a service to order', 'اضغط على خدمة لطلبها')}</span></div>`
      + (ps.length > 1 ? `<div class="chips scroll">${ps.map((p) => `<button type="button" class="chip${p.id === sel ? ' on' : ''}" data-act="hero-plat" data-p="${p.id}">${escHtml(platformLabel(p.id, k.lang))} <span class="n">${p.count}</span></button>`).join('')}</div>` : '')
      + `<div class="list">${list.map((s) => svcRowHtml(s, false, k)).join('')}</div>`
      + `<a class="hc-more" href="${u('/services')}#${sel}">${mine.length > list.length
        ? t(`See all ${mine.length} ${escHtml(platformLabel(sel))} services`, `كل خدمات ${escHtml(platformLabel(sel, 'ar'))} (${mine.length})`)
        : t('See all services and prices', 'كل الخدمات والأسعار')}${icon('chevR')}</a>`;
  }
  const trust = [];
  if (m.items.length) {
    trust.push(countText(m.items.length, k.lang, 'service', 'services', 'service'));
    const n = ps.filter((p) => p.id !== 'other').length;
    if (n > 1) trust.push(countText(n, k.lang, 'platform', 'platforms', 'platform'));
  }
  const done = getPublicStats().completed;
  if (done >= 50) trust.push(k.ar ? countText(done, 'ar', '', '', 'order') : `${numText(done)} orders delivered`);
  trust.push(t('No password needed', 'بدون كلمة سر'));
  const r = f.refill;
  const focus = f.one && f.kindsText ? (k.ar ? `${f.kindsText} ${f.one}` : cap(`${f.one} ${f.kindsText}`)) : '';
  const why = [
    ['lock', t('No password', 'بدون كلمة سر'), t('You only share the public link to your page, profile or post.', 'تشارك فقط الرابط العام لصفحتك أو حسابك أو منشورك.')],
    f.auto && ['bolt', t('Automatic start', 'بدء تلقائي'), t('Every order starts on its own, and you can follow it live in Orders.', 'يبدأ كل طلب وحده، وتتابعه مباشرة من صفحة الطلبات.')],
    r.any && ['shield', r.all && r.days ? t(`${r.days}-day refill`, `تعويض ${r.days} يومًا`) : t('Refill', 'التعويض'),
      r.all ? t(`${focus || 'Our services'} come with a refill if the count drops${r.days ? ` within ${r.days} days` : ''}.`,
        `${focus || 'خدماتنا'} مع تعويض إذا نقص العدد${r.days ? ` خلال ${r.days} يومًا` : ''}.`)
        : t('Services marked Refill are topped up again if the count drops during the refill period.',
          'الخدمات التي تحمل علامة «تعويض» يُعاد ملؤها إذا نقص العدد خلال فترة التعويض.')],
    ['wallet', t('One wallet', 'محفظة واحدة'), t('Top up once and place as many orders as you need.', 'اشحن مرة واحدة واطلب ما تشاء.')],
  ].filter(Boolean);
  const faq = faqItems(k);
  return announcementHtml(k)
    + '<section class="hero"><div class="hero-copy">'
    + `<h1 class="display">${escHtml(tx.h1)}</h1>`
    + `<p class="lead">${mdInline(firstParagraph(tx.intro))}</p>`
    + `<div class="cta-row">${signupButtonsHtml(k, 'lg')}</div>`
    + `<ul class="trust">${trust.map((x) => `<li>${icon('check')}${x}</li>`).join('')}</ul>`
    + `</div><div class="hero-card" id="heroCard">${card}</div></section>`
    + `<section class="section"><h2 class="h2 big">${t(`Why ${escHtml(settings.brand)}`, `لماذا ${escHtml(settings.brand)}`)}</h2><ul class="why">`
    + why.map(([ic, b, p]) => `<li><span class="why-ic">${icon(ic)}</span><div><h3>${escHtml(b)}</h3><p>${escHtml(p)}</p></div></li>`).join('')
    + '</ul></section>'
    + `<section class="section"><h2 class="h2 big">${t('How it works', 'كيف يعمل')}</h2><ol class="steps">`
    + `<li><span class="n">1</span><div><h3>${t('Add funds', 'اشحن رصيدك')}</h3><p>${t('Top up your wallet once with a payment method that suits you.', 'اشحن محفظتك مرة واحدة بطريقة الدفع التي تناسبك.')}</p></div></li>`
    + `<li><span class="n">2</span><div><h3>${t('Pick a service', 'اختر خدمة')}</h3><p>${t('Choose the platform, then paste the link to your profile or post.', 'اختر المنصة، ثم الصق رابط حسابك أو منشورك.')}</p></div></li>`
    + `<li><span class="n">3</span><div><h3>${t('Watch it arrive', 'تابع وصول طلبك')}</h3><p>${t(`Your order starts on its own. Follow it live in Orders${EMAIL_ENABLED ? ' and get an email when it is done' : ''}.`,
      `يبدأ طلبك وحده، وتتابعه مباشرة من صفحة الطلبات${EMAIL_ENABLED ? '، ويصلك بريد عند اكتماله' : ''}.`)}</p></div></li>`
    + `</ol><p class="more"><a class="link" href="${u('/how-it-works')}">${t('How it works, step by step', 'كيف يعمل الموقع خطوة بخطوة')}</a></p></section>`
    + (m.cats.length ? `<section class="section"><h2 class="h2 big">${t('Services', 'الخدمات')}</h2>`
      + `<div class="list">${m.cats.slice(0, 8).map((g) => catRowHtml(g, k)).join('')}</div>`
      + `<p class="more"><a class="link" href="${u('/services')}">${m.cats.length > 8
        ? t(`All ${m.cats.length} categories and prices`, `كل الفئات (${m.cats.length}) والأسعار`) : t('All services and prices', 'كل الخدمات والأسعار')}</a></p></section>` : '')
    + `<section class="section"><h2 class="h2 big">${t('Questions and answers', 'أسئلة وأجوبة')}</h2>${faqHtml(faq.slice(0, 5))}`
    + `<p class="more"><a class="link" href="${u('/faq')}">${t('All questions and answers', 'كل الأسئلة والأجوبة')}</a></p></section>`
    + finalCtaHtml(k)
    + footHtml(m, k, alt);
}

function viewServices(m, tx, k, alt) {
  const { t, u } = k;
  let body;
  if (!m.items.length) {
    body = emptyHtml(t('Services are on their way', 'الخدمات في الطريق'),
      t('We are setting up the catalog right now.', 'نجهّز قائمة الخدمات الآن.') + (telegramLink() ? t(' Message us on Telegram if you need something today.', ' راسلنا على تيليجرام إن احتجت شيئًا اليوم.') : ''),
      tgButtonHtml(k));
  } else {
    // One section per platform, each category with its own page link and its services.
    const ps = platformsPresent(m).map((p) => ({ ...p, cats: m.cats.filter((g) => g.platform === p.id) })).filter((p) => p.cats.length);
    const count = (p) => p.cats.reduce((n, g) => n + g.items.length, 0);
    body = (ps.length > 1 ? `<div class="chips scroll jump">${ps.map((p) => `<a class="chip" href="#${p.id}">${escHtml(platformLabel(p.id, k.lang))} <span class="n">${count(p)}</span></a>`).join('')}</div>` : '')
      + ps.map((p) => `<section class="plat-sec" id="${p.id}"><h2 class="h2">${escHtml(platformLabel(p.id, k.lang))}</h2>`
        + p.cats.map((g) => `<div class="list cat-card">${catRowHtml(g, k, 'cat-head')}${g.items.map((s) => svcRowHtml(s, false, k)).join('')}</div>`).join('')
        + '</section>').join('');
  }
  return announcementHtml(k) + crumbsHtml([['/', t('Home', 'الرئيسية')], [null, t('Services', 'الخدمات')]], k)
    + `<h1 class="h1">${escHtml(tx.h1)}</h1><div class="prose intro">${renderMd(tx.intro)}</div>`
    + `<a class="fake-search" href="${u('/new')}" data-act="focus-search">${icon('search')}<span>${t('Search services', 'ابحث عن خدمة')}</span></a>`
    + body + helpBoxHtml(t('Looking for something else?', 'تبحث عن شيء آخر؟'), k) + footHtml(m, k, alt);
}

function viewCategory(m, g, tx, k, alt) {
  const { t, u } = k;
  const r = g.refill;
  const target = targetNoun(g.platform, g.kind, k.lang);
  const first = g.items.find((s) => s.popular) || g.items[0];
  const faq = faqItems(k);
  const steps = g.manual ? [
    [t('Choose what you need', 'اختر ما تحتاجه'), t('Tap a service above to open the order form.', 'اضغط على خدمة بالأعلى لفتح نموذج الطلب.')],
    [t('Fill in the details', 'املأ التفاصيل'), t('Some services ask for details such as an email address. Type them in the form.', 'بعض الخدمات تطلب معلومات مثل البريد الإلكتروني. اكتبها في النموذج.')],
    [t('Pay from your wallet', 'ادفع من محفظتك'), t('The price is taken from your wallet balance. Add funds first if you need to.', 'يُخصم السعر من رصيد محفظتك. اشحن رصيدك أولًا إن احتجت.')],
    [t('Get your delivery', 'استلم طلبك'), t('We deliver the order ourselves. The delivery time and details show in Orders.', 'نسلّم الطلب بأنفسنا، ويظهر موعد التسليم وتفاصيله في صفحة الطلبات.')],
  ] : [
    [t(`Make sure your ${target} is public`, `تأكد أن ${target} عام`),
      g.platform === 'facebook' && g.kind === 'followers'
        ? t('For a profile, set "Who can follow me" to Public in your Facebook settings.', 'للحساب الشخصي: اجعل خيار «من يمكنه متابعتي؟» على «العامة» من إعدادات فيسبوك.')
        : t('We cannot deliver to a private or hidden account.', 'لا يمكننا التسليم إلى حساب خاص أو مخفي.')],
    [t(`Copy the link to your ${target}`, `انسخ رابط ${target}`), ''],
    [t('Paste it on the order form', 'الصقه في نموذج الطلب'), t('Choose the quantity and confirm. The price is taken from your wallet.', 'اختر الكمية وأكّد. يُخصم السعر من محفظتك.')],
    [t('Follow the progress in Orders', 'تابع التقدّم من صفحة الطلبات'), t(`Keep the link unchanged and the ${target} public until the order is complete.`, `لا تغيّر الرابط، وأبقِ ${target} عامًا حتى يكتمل الطلب.`)],
  ];
  const pickQ = g.manual ? [3, 5, faq.length - 1] : [0, 1, 3, ...(r.any ? [4] : []), 5];
  const related = m.cats.filter((x) => x !== g && x.platform === g.platform).slice(0, 6);
  return announcementHtml(k) + crumbsHtml([['/', t('Home', 'الرئيسية')], ['/services', t('Services', 'الخدمات')], [null, catName(g, k.lang)]], k)
    + `<div class="page-title">${tileHtml(g.platform, g.name)}<h1 class="h1" dir="auto">${escHtml(tx.h1)}</h1></div>`
    + `<div class="prose intro">${renderMd(tx.intro)}</div>`
    + `<div class="list">${g.items.map((s) => svcRowHtml(s, false, k)).join('')}</div>`
    + `<h2 class="h2">${t('Order details', 'تفاصيل الطلب')}</h2>`
    + (g.items.length === 1 ? specHtml(first, k) + descHtml(first, k)
      : g.items.map((s) => `<article class="spec-card"><h3 class="h3" dir="auto">${escHtml(svcName(s, k.lang))}</h3>${specHtml(s, k)}${descHtml(s, k)}</article>`).join(''))
    + `<h2 class="h2">${t('How to order', 'طريقة الطلب')}</h2>${howtoHtml(steps.map(([b, p]) => [escHtml(b), escHtml(p)]))}`
    + (r.any ? `<h2 class="h2">${t('Refill', 'التعويض')}</h2><div class="prose"><p>`
      + (r.all ? t(`Counts can drop over time. Every service on this page includes a refill${r.days ? ` for ${r.days} days` : ''}: if the count drops in that time, open the order in Orders and tap Refill.`,
        `قد ينقص العدد مع الوقت. كل خدمات هذه الصفحة تشمل التعويض${r.days ? ` لمدة ${r.days} يومًا` : ''}: إذا نقص العدد خلالها، افتح الطلب من صفحة الطلبات واضغط «تعويض».`)
        : t('Services marked Refill include a refill period. If the count drops during that time, open the order in Orders and tap Refill.',
          'الخدمات التي تحمل علامة «تعويض» تشمل فترة تعويض. إذا نقص العدد خلالها، افتح الطلب من صفحة الطلبات واضغط «تعويض».'))
      + t(` Read our <a href="${u('/refill-policy')}">refill policy</a> for the details.`, ` اقرأ <a href="${u('/refill-policy')}">سياسة التعويض</a> لمعرفة التفاصيل.`) + '</p></div>' : '')
    + `<h2 class="h2">${t('Questions', 'أسئلة')}</h2>${faqHtml(pickQ.map((i) => faq[i]).filter(Boolean))}`
    + `<p class="more"><a class="link" href="${u('/faq')}">${t('All questions and answers', 'كل الأسئلة والأجوبة')}</a></p>`
    + `<div class="cta-band"><div><b>${t('Ready to order?', 'جاهز للطلب؟')}</b><p>${g.items.length === 1
      ? t('Paste your link and choose the quantity.', 'الصق رابطك واختر الكمية.') : t('Pick a service above, or start with the most popular one.', 'اختر خدمة من الأعلى، أو ابدأ بالأكثر طلبًا.')}</p></div>`
    + `<div class="cta-row"><button class="btn btn-primary" type="button" data-act="open" data-id="${first.id}">${t('Order now', 'اطلب الآن')}</button>`
    + `${r.any ? `<a class="btn btn-ghost" href="${u('/refill-policy')}">${t('Refill policy', 'سياسة التعويض')}</a>` : ''}</div></div>`
    + (related.length ? `<h2 class="h2">${t(`More ${escHtml(platformLabel(g.platform))} services`, `خدمات ${escHtml(platformLabel(g.platform, 'ar'))} أخرى`)}</h2><div class="list">${related.map((x) => catRowHtml(x, k)).join('')}</div>` : '')
    + footHtml(m, k, alt);
}

function viewHow(m, tx, k, alt) {
  const { t, u } = k;
  const methods = all('SELECT name FROM payment_methods WHERE enabled = 1 ORDER BY sort, id').map((x) => `<bdi>${escHtml(x.name)}</bdi>`);
  const tg = telegramLink();
  const tgA = tg ? `<a href="${escHtml(tg)}" target="_blank" rel="noopener">${t('Telegram', 'تيليجرام')}</a>` : '';
  return crumbsHtml([['/', t('Home', 'الرئيسية')], [null, t('How it works', 'كيف يعمل الموقع')]], k)
    + `<h1 class="h1">${escHtml(tx.h1)}</h1><div class="prose intro">${renderMd(tx.intro)}</div>`
    + `<div class="note note-brand page-note">${icon('info')}<div>${t(`<b>Before you start:</b> create a free account${googleOn() ? ' with Google or your email' : ' with your email'}. It takes a few seconds.`,
      `<b>قبل أن تبدأ:</b> أنشئ حسابًا مجانيًا${googleOn() ? ' بحساب Google أو ببريدك' : ' ببريدك'}. يستغرق ذلك ثواني.`)}</div></div>`
    + howtoHtml([
      [t('Add funds', 'اشحن رصيدك'), t(`Open Add funds and choose a payment method${methods.length ? ` (${listText(methods.slice(0, 6), 'en')})` : ''}. Send the payment, then enter its transaction ID or attach a screenshot of it. Your balance goes up as soon as we confirm the payment.`,
        `افتح «شحن الرصيد» واختر طريقة دفع${methods.length ? ` (${listText(methods.slice(0, 6), 'ar')})` : ''}. أرسل المبلغ، ثم اكتب رقم العملية أو أرفق لقطة شاشة للدفع. يُضاف الرصيد فور تأكيدنا للدفع.`)],
      [t('Pick a service and paste your link', 'اختر خدمة والصق رابطك'), t('Browse by platform or search. Paste the public link to your profile or post, choose the quantity and confirm. The price is taken from your wallet.',
        'تصفّح حسب المنصة أو ابحث. الصق الرابط العام لحسابك أو منشورك، واختر الكمية وأكّد. يُخصم السعر من محفظتك.')],
      [t('Watch it arrive', 'تابع وصول طلبك'), t(`Automatic services start on their own. Services delivered by our team show their delivery time in Orders. Follow every order live${EMAIL_ENABLED ? ' and get an email when it is done' : ''}.`,
        `الخدمات التلقائية تبدأ وحدها، والخدمات التي يسلّمها فريقنا يظهر موعدها في صفحة الطلبات. تابع كل طلب مباشرة${EMAIL_ENABLED ? '، ويصلك بريد عند اكتماله' : ''}.`)],
    ])
    + `<h2 class="h2">${t('What you need', 'ما تحتاجه')}</h2><div class="prose"><ul>`
    + `<li>${t('A free account.', 'حساب مجاني.')}</li><li>${t('A public profile or post, and its link. We never ask for your password.', 'حساب أو منشور عام، ورابطه. لا نطلب كلمة سرك أبدًا.')}</li>`
    + `<li>${t('Enough balance in your wallet for the order.', 'رصيد كافٍ في محفظتك لثمن الطلب.')}</li></ul></div>`
    + `<h2 class="h2">${t('If something goes wrong', 'إذا حدثت مشكلة')}</h2><div class="prose"><ul>`
    + `<li>${t('If an order is canceled, the full amount goes back to your wallet automatically.', 'إذا أُلغي الطلب يعود المبلغ كاملًا إلى محفظتك تلقائيًا.')}</li>`
    + `<li>${t('If only part of an order is delivered, the rest is refunded to your wallet.', 'إذا نُفّذ جزء من الطلب فقط، يُعاد إلى محفظتك ثمن الباقي.')}</li>`
    + `<li>${t(`Services with a refill are topped up again if the count drops. See the <a href="${u('/refill-policy')}">refill policy</a>.`,
      `الخدمات التي تشمل التعويض يُعاد ملؤها إذا نقص العدد. اقرأ <a href="${u('/refill-policy')}">سياسة التعويض</a>.`)}</li>`
    + `<li>${t(`Questions? Message us from the <a href="${u('/support')}">Support page</a>${tg ? ` or on ${tgA}` : ''}.`,
      `لديك سؤال؟ راسلنا من <a href="${u('/support')}">صفحة الدعم</a>${tg ? ` أو على ${tgA}` : ''}.`)}</li></ul></div>`
    + finalCtaHtml(k) + footHtml(m, k, alt);
}

function viewFaq(m, tx, k, alt) {
  const { t } = k;
  return crumbsHtml([['/', t('Home', 'الرئيسية')], [null, t('FAQ', 'الأسئلة الشائعة')]], k)
    + `<h1 class="h1">${escHtml(tx.h1)}</h1><div class="prose intro">${renderMd(tx.intro)}</div>`
    + faqHtml(faqItems(k)) + helpBoxHtml(t('Still have a question?', 'لديك سؤال آخر؟'), k) + footHtml(m, k, alt);
}

function viewRefill(m, tx, k, alt) {
  const { t, u } = k;
  const covered = m.items.filter((s) => !s.manual && s.refill);
  const catOf = (s) => m.cats.find((g) => g.items.includes(s));
  return crumbsHtml([['/', t('Home', 'الرئيسية')], [null, t('Refill policy', 'سياسة التعويض')]], k)
    + `<h1 class="h1">${escHtml(tx.h1)}</h1><div class="prose intro">${renderMd(tx.intro)}</div>`
    + '<div class="prose">'
    + `<h2>${t('What a refill is', 'ما هو التعويض (Refill)')}</h2><p>${t('Some services include a refill period. If the count drops during that period, it is topped up again at no extra cost.',
      'بعض الخدمات تشمل فترة تعويض. إذا نقص العدد خلالها، يُعاد ملؤه دون أي تكلفة إضافية.')}</p>`
    + `<h2>${t('Which services include a refill', 'الخدمات التي تشمل التعويض')}</h2>`
    + (covered.length
      ? `<p>${t('The services marked Refill in our list. The refill period is written in the service details.', 'الخدمات التي تحمل علامة «تعويض» في قائمتنا، ومدة التعويض مكتوبة في تفاصيل الخدمة.')}</p><ul>`
        + covered.slice(0, 40).map((s) => {
          const d = refillDays(s);
          const g = catOf(s);
          const name = `<bdi>${escHtml(svcName(s, k.lang))}</bdi>`;
          return `<li>${g ? `<a href="${u(g.path)}">${name}</a>` : name}${d ? t(`: ${d} days`, `: ${d} يومًا`) : ''}</li>`;
        }).join('')
        + `</ul><p>${t('Services without the Refill mark are not covered.', 'الخدمات التي لا تحمل هذه العلامة لا يشملها التعويض.')}</p>`
      : `<p>${t('None of the services we sell right now include a refill.', 'لا تشمل أي من خدماتنا الحالية التعويض.')}</p>`)
    + `<h2>${t('How to ask for a refill', 'كيف تطلب التعويض')}</h2><ol>`
    + `<li>${t('Open Orders in your account.', 'افتح صفحة الطلبات في حسابك.')}</li>`
    + `<li>${t('Find the order. Refill becomes available once the order is completed or partly completed.', 'اختر الطلب. يظهر زر «تعويض» بعد اكتمال الطلب كليًا أو جزئيًا.')}</li>`
    + `<li>${t('Tap Refill. You can ask again 24 hours after each request.', 'اضغط «تعويض». ويمكنك الطلب مرة أخرى بعد 24 ساعة من كل طلب.')}</li></ol>`
    + `<p>${t('The drop is then topped up again. This can take some time, and you can follow the order in Orders.', 'بعدها يُعاد ملء النقص. قد يستغرق ذلك بعض الوقت، وتتابع الطلب من صفحة الطلبات.')}</p>`
    + `<h2>${t('When a refill is not possible', 'متى لا يمكن التعويض')}</h2><ul>`
    + `<li>${t('The service does not include a refill, or its refill period has ended.', 'الخدمة لا تشمل التعويض، أو انتهت مدة التعويض.')}</li>`
    + `<li>${t('The link was changed or deleted, or the profile or post was made private.', 'تغيّر الرابط أو حُذف، أو أصبح الحساب أو المنشور خاصًا.')}</li></ul>`
    + `<h2>${t('Refunds', 'استرجاع المال')}</h2><ul>`
    + `<li>${t('If an order is canceled, the full amount goes back to your wallet automatically.', 'إذا أُلغي الطلب يعود المبلغ كاملًا إلى محفظتك تلقائيًا.')}</li>`
    + `<li>${t('If only part of an order is delivered, the undelivered part is refunded to your wallet automatically.', 'إذا نُفّذ جزء من الطلب فقط، يُعاد ثمن الجزء غير المنفَّذ إلى محفظتك تلقائيًا.')}</li>`
    + `<li>${t('Refunds go to your wallet balance, and you can use them for any order.', 'يُعاد المال إلى رصيد محفظتك، وتستعمله في أي طلب.')}</li></ul>`
    + '</div>' + helpBoxHtml(t('Questions about an order?', 'لديك سؤال عن طلب؟'), k) + footHtml(m, k, alt);
}

function viewApi(m, tx, k, base, alt) {
  const { t } = k;
  const ex = (o) => `<pre class="code" dir="ltr">${escHtml(JSON.stringify(o, null, 2))}</pre>`;
  const sample = m.items.find((s) => !s.manual);
  const keyText = t('Your API key', 'مفتاح API الخاص بك');
  const actions = [
    ['services', t('List of services', 'قائمة الخدمات'), [['key', keyText], ['action', 'services']],
      [{ service: sample ? sample.id : 1, name: sample ? sample.name : 'Facebook Followers', type: 'Default', category: sample ? sample.category : 'Facebook Followers',
        rate: sample ? money(sample.rate) : '1.4000', min: String(sample ? sample.min : 100), max: String(sample ? sample.max : 50000), refill: sample ? sample.refill : true, cancel: false }]],
    ['add', t('Place an order', 'إرسال طلب'), [['key', keyText], ['action', 'add'], ['service', t('Service ID', 'رقم الخدمة')], ['link', t('Link to the profile or post', 'رابط الحساب أو المنشور')],
      ['quantity', t('Quantity', 'الكمية')], ['comments', t('Custom comments only: one per line', 'للتعليقات المخصصة فقط: تعليق في كل سطر')]],
      { order: 23501 }],
    ['status', t('Order status', 'حالة الطلب'), [['key', keyText], ['action', 'status'], ['order', t('Order ID, or orders=1,2,3 for up to 100 orders', 'رقم الطلب، أو orders=1,2,3 لحتى 100 طلب')]],
      { charge: '0.27819', start_count: '3572', status: 'Partial', remains: '157', currency: settings.currency }],
    ['balance', t('Your balance', 'رصيدك'), [['key', keyText], ['action', 'balance']], { balance: '100.8429', currency: settings.currency }],
    ['refill', t('Ask for a refill', 'طلب تعويض'), [['key', keyText], ['action', 'refill'], ['order', t('Order ID', 'رقم الطلب')]], { refill: '23501' }],
  ];
  return crumbsHtml([['/', t('Home', 'الرئيسية')], [null, 'API']], k)
    + `<h1 class="h1">${escHtml(tx.h1)}</h1><div class="prose intro">${renderMd(tx.intro)}</div>`
    + `<dl class="spec"><div><dt>${t('API URL', 'رابط API')}</dt><dd dir="ltr">${escHtml(base)}/api/v2</dd></div><div><dt>${t('HTTP method', 'طريقة الطلب')}</dt><dd>${t('POST (GET also works)', 'POST (وتعمل GET أيضًا)')}</dd></div>`
    + `<div><dt>${t('Parameters', 'المعاملات')}</dt><dd>${t('key, action and the fields below', 'key وaction والحقول بالأسفل')}</dd></div><div><dt>${t('Response', 'الرد')}</dt><dd>JSON</dd></div>`
    + `<div><dt>${t('Services', 'الخدمات')}</dt><dd>${t('Every automatic service. Services delivered by our team are ordered on the site.', 'كل الخدمات التلقائية. أما الخدمات التي يسلّمها فريقنا فتُطلب من الموقع.')}</dd></div></dl>`
    + `<h2 class="h2">${t('Get started', 'ابدأ')}</h2>`
    + howtoHtml([
      [t('Create an account and add funds', 'أنشئ حسابًا واشحن رصيدك'), t('API orders are paid from the same wallet as orders on the site.', 'طلبات API تُدفع من نفس المحفظة التي تطلب بها من الموقع.')],
      [t('Create your API key', 'أنشئ مفتاح API'), t('Open Account, then API, and create a key. Keep it secret: anyone with the key can spend your balance.', 'افتح «الحساب» ثم API وأنشئ مفتاحًا. احفظه سرًّا: من يملكه يستطيع صرف رصيدك.')],
      [t('Connect your panel', 'اربط لوحتك'), t(`Add ${escHtml(base)}/api/v2 as a provider in your panel and paste your key.`, `أضف <bdi>${escHtml(base)}/api/v2</bdi> كمزوّد في لوحتك، والصق مفتاحك.`)],
    ])
    + `<h2 class="h2">${t('Actions', 'الأوامر')}</h2>`
    + actions.map(([name, label, params, out]) => `<article class="spec-card"><h3 class="h3">${label} <code dir="ltr">action=${name}</code></h3>`
      + `<dl class="spec">${params.map(([key, v]) => `<div><dt><code>${key}</code></dt><dd>${escHtml(v)}</dd></div>`).join('')}</dl>${ex(out)}</article>`).join('')
    + `<div class="cta-band"><div><b>${t('Ready to connect?', 'جاهز للربط؟')}</b><p>${t('Create a free account and get your API key in your account.', 'أنشئ حسابًا مجانيًا واحصل على مفتاح API من حسابك.')}</p></div><div class="cta-row">${signupButtonsHtml(k)}</div></div>`
    + footHtml(m, k, alt);
}

function viewBlog(m, tx, k, posts, alt) {
  const { t, u } = k;
  return crumbsHtml([['/', t('Home', 'الرئيسية')], [null, t('Blog', 'المدونة')]], k)
    + `<h1 class="h1">${escHtml(tx.h1)}</h1><div class="prose intro">${renderMd(tx.intro)}</div>`
    + (posts.length
      ? `<div class="posts">${posts.map((p) => `<article class="post-card"><h2><a href="${u('/blog/' + p.slug)}" dir="auto">${escHtml(p.title)}</a></h2>`
        + (p.description ? `<p dir="auto">${escHtml(p.description)}</p>` : '')
        + `<time datetime="${new Date(p.published_at * 1000).toISOString().slice(0, 10)}">${dateText(p.published_at, k.lang)}</time></article>`).join('')}</div>`
      : emptyHtml(t('No articles yet', 'لا توجد مقالات بعد'), t('Our first guides are on their way.', 'أول الأدلة في الطريق.'),
        `<a class="btn btn-primary sm" href="${u('/services')}">${t('See our services', 'تصفّح خدماتنا')}</a>`))
    + footHtml(m, k, alt);
}

// Links inside articles: "/instagram-followers" opens that page in the article's language. A link to a services page
// that does not exist (yet) goes to the nearest one: the platform's first page, otherwise all services. A link to an
// article that is not published (yet) goes to the blog. So an article never sends readers to a missing page.
function articleHref(href, lang, m) {
  const [, path0 = '/', rest = ''] = /^([^?#]*)(.*)$/.exec(href) || [];
  let p = path0.replace(/^\/ar(?=\/|$)/, '') || '/';
  if (p.length > 1) p = p.replace(/\/+$/, '');
  const seg = p.split('/').filter(Boolean);
  if (seg[0] === 'blog' && seg[1]) {
    const ok = get('SELECT 1 AS x FROM posts WHERE slug = ? AND published = 1 AND lang = ?', seg[1], lang);
    return ok ? langPath(p, lang) + rest : langPath('/blog', lang);
  }
  if (seg.length === 1 && !RESERVED_SLUGS.has(seg[0]) && !m.bySlug.has(seg[0])) {
    const plat = seg[0].split('-')[0];
    const g = m.cats.find((c) => (SLUG_PLATFORM[c.platform] || c.platform) === plat);
    return langPath(g ? g.path : '/services', lang);
  }
  return langPath(p, lang) + rest;
}
const articleLinks = (md, lang, m) => String(md || '').replace(/\]\((\/(?!\/)[^\s()]*)\)/g, (all, href) => `](${articleHref(href, lang, m)})`);

function viewPost(m, p, draft, k, alt) {
  const { t, u } = k;
  const more = all('SELECT slug, title FROM posts WHERE published = 1 AND lang = ? AND id != ? ORDER BY published_at DESC LIMIT 3', k.lang, p.id);
  const changed = p.published_at && p.updated_at - p.published_at > 86400;
  return (draft ? `<div class="announce" role="note">${icon('info')}<div>${t('Draft: only you can see this page, because you are signed in to the admin panel.', 'مسودة: لا يرى هذه الصفحة غيرك، لأنك داخل لوحة التحكم.')}</div></div>` : '')
    + crumbsHtml([['/', t('Home', 'الرئيسية')], ['/blog', t('Blog', 'المدونة')], [null, p.title]], k)
    + `<article><h1 class="h1" dir="auto">${escHtml(p.title)}</h1>`
    + (p.published_at ? `<p class="post-meta"><time datetime="${new Date(p.published_at * 1000).toISOString().slice(0, 10)}">${dateText(p.published_at, k.lang)}</time>${changed ? ` · ${t('Updated', 'حُدّث في')} ${dateText(p.updated_at, k.lang)}` : ''}</p>` : '')
    + `<div class="prose post" dir="auto">${renderMd(articleLinks(p.body, k.lang, m))}</div></article>`
    + `<div class="cta-band"><div><b>${t('Ready to grow?', 'جاهز للنمو؟')}</b><p>${t('See every service with its price, and order in a few taps.', 'اطّلع على كل الخدمات وأسعارها، واطلب بخطوات بسيطة.')}</p></div>`
    + `<div class="cta-row"><a class="btn btn-primary" href="${u('/services')}">${t('See services and prices', 'الخدمات والأسعار')}</a></div></div>`
    + (more.length ? `<h2 class="h2">${t('More articles', 'مقالات أخرى')}</h2><div class="list">${more.map((x) => `<a class="row" href="${u('/blog/' + x.slug)}"><span class="row-main"><span class="row-title" dir="auto">${escHtml(x.title)}</span></span>${icon('chevR', 'row-chev')}</a>`).join('')}</div>` : '')
    + footHtml(m, k, alt);
}

function viewLost(m, k, alt) {
  const { t, u } = k;
  return `<div class="lost"><h1 class="h1">${t('This page does not exist', 'هذه الصفحة غير موجودة')}</h1><p class="muted">${t('The link may be old or mistyped.', 'ربما الرابط قديم أو فيه خطأ.')}</p>`
    + `<div class="cta-row"><a class="btn btn-primary" href="${u('/')}">${t('Go to the home page', 'الصفحة الرئيسية')}</a><a class="btn btn-ghost" href="${u('/services')}">${t('See all services', 'كل الخدمات')}</a></div></div>`
    + (m.cats.length ? `<h2 class="h2">${t('Our services', 'خدماتنا')}</h2><div class="list">${m.cats.slice(0, 6).map((g) => catRowHtml(g, k)).join('')}</div>` : '')
    + footHtml(m, k, alt);
}

/* ---------- serving ---------- */
// The one address Google should see: PUBLIC_URL when you set it, otherwise the address the visitor used.
function requestOrigin(ctx) {
  let host = String(ctx.req.headers.host || ctx.req.headers['x-forwarded-host'] || `localhost:${PORT}`).split(',')[0].trim();
  if (!/^[a-z0-9.-]+(:\d+)?$/i.test(host)) host = `localhost:${PORT}`;
  return `${ctx.secure ? 'https' : 'http'}://${host.toLowerCase()}`;
}
const siteBase = (ctx) => MAIN_URL || requestOrigin(ctx);
// Visitors on the Railway address, on www. (or the other way round), or on http:// are sent to PUBLIC_URL.
function mainAddressFor(ctx) {
  if (!MAIN_URL) return '';
  const main = new URL(MAIN_URL);
  const host = String(ctx.req.headers.host || '').toLowerCase();
  if (!host) return '';
  const bare = (h) => h.replace(/^www\./, '');
  const other = host !== main.host && (/\.up\.railway\.app$/.test(host.split(':')[0]) || bare(host) === bare(main.host));
  const insecure = host === main.host && main.protocol === 'https:' && ctx.req.headers['x-forwarded-proto'] === 'http';
  return other || insecure ? MAIN_URL + ctx.url.pathname + ctx.url.search : '';
}
function movedTo(ctx, location) {
  ctx.res.writeHead(301, { ...SECURITY_HEADERS, Location: location, 'Cache-Control': 'public, max-age=3600', 'Content-Length': 0 });
  ctx.res.end();
  return NO_RESPONSE;
}
function headHtml(ctx, page) {
  const base = siteBase(ctx);
  const url = base + page.path;
  const out = [`<title>${escHtml(page.title)}</title>`, `<link rel="stylesheet" href="${FONTS[page.lang] || FONTS.en}">`];
  if (page.description) out.push(`<meta name="description" content="${escHtml(page.description)}">`);
  if (page.noindex) {
    out.push('<meta name="robots" content="noindex">');
  } else {
    out.push(`<link rel="canonical" href="${escHtml(url)}">`);
    // The same page in the other language (both versions must be open to Google).
    if (page.hreflang) {
      out.push(`<link rel="alternate" hreflang="en" href="${escHtml(base + page.hreflang.en)}">`,
        `<link rel="alternate" hreflang="ar" href="${escHtml(base + page.hreflang.ar)}">`,
        `<link rel="alternate" hreflang="x-default" href="${escHtml(base + page.hreflang.en)}">`);
    }
    out.push(`<meta property="og:type" content="${page.type || 'website'}">`,
      `<meta property="og:locale" content="${page.lang === 'ar' ? 'ar_AR' : 'en_US'}">`,
      `<meta property="og:site_name" content="${escHtml(settings.brand)}">`,
      `<meta property="og:title" content="${escHtml(page.title)}">`,
      ...(page.description ? [`<meta property="og:description" content="${escHtml(page.description)}">`] : []),
      `<meta property="og:url" content="${escHtml(url)}">`,
      '<meta name="twitter:card" content="summary">');
  }
  if (page.path === '/' && settings.google_verification) {
    out.push(`<meta name="google-site-verification" content="${escHtml(settings.google_verification)}">`);
  }
  for (const data of page.jsonld || []) out.push(`<script type="application/ld+json">${jsonForHtml({ '@context': 'https://schema.org', ...data })}</script>`);
  return out.join('\n');
}
function sendStorePage(ctx, status, page) {
  const lang = page.lang === 'ar' ? 'ar' : 'en';
  const html = fillPage('index.html', {
    HTML: lang === 'ar' ? '<html lang="ar" dir="rtl">' : '<html lang="en" dir="ltr">',
    HEAD: headHtml(ctx, { ...page, lang }),
    BRAND: `${MARK_SVG}<span>${escHtml(settings.brand)}</span>`,
    MAIN: `<main id="view"${page.wide ? ' class="wide"' : ''}${page.ssr ? ' data-ssr' : ''}>${page.view || ''}</main>`,
    BOOT: `<script id="boot" type="application/json">${jsonForHtml({
      page: page.ssr || null, path: ctx.url.pathname, lang, alt: page.alt || null,
      signedIn: ctx.user !== undefined ? !!ctx.user : !!signedInUser(ctx), config: publicConfig(),
    })}</script>`,
  });
  sendHtml(ctx.req, ctx.res, status, html, page.noindex ? { 'X-Robots-Tag': 'noindex' } : {});
  return NO_RESPONSE;
}
function signedInUser(ctx) {
  const s = sessionFrom(ctx, 'sid');
  const u = s && s.user_id ? get('SELECT id, blocked, lang FROM users WHERE id = ?', s.user_id) : null;
  return u && !u.blocked ? u : null;
}
function adminSignedIn(ctx) {
  const s = sessionFrom(ctx, 'asid');
  return !!(s && s.is_admin);
}
// Both languages of a page, when Google may show both.
function hreflangFor(p, g) {
  const en = langPath(p, 'en');
  const ar = langPath(p, 'ar');
  return pageHidden(en, g) || pageHidden(ar, g) ? null : { en, ar };
}

function serveFixedPage(ctx, p, lang) {
  const m = site();
  const k = kit(lang);
  const full = langPath(p, lang);
  const tx = pageText(full, null, m);
  const base = siteBase(ctx);
  const brand = settings.brand;
  const alt = langPath(p, lang === 'ar' ? 'en' : 'ar');
  const common = { ...tx, lang, path: full, alt, hreflang: hreflangFor(p, null) };
  const crumb = (label) => [crumbsLd(base, [['/', k.t('Home', 'الرئيسية')], [null, label]], k)];
  switch (p) {
    case '/': return sendStorePage(ctx, 200, {
      ...common, ssr: 'landing', wide: true, view: viewLanding(m, tx, k, alt),
      jsonld: [
        { '@type': 'WebSite', name: brand, url: base + '/', inLanguage: lang },
        { '@type': 'Organization', name: brand, url: base + '/', ...(telegramLink() ? { sameAs: [telegramLink()] } : {}) },
      ],
    });
    case '/services': return sendStorePage(ctx, 200, { ...common, ssr: 'services', view: viewServices(m, tx, k, alt), jsonld: crumb(k.t('Services', 'الخدمات')) });
    case '/how-it-works': return sendStorePage(ctx, 200, { ...common, ssr: 'how', view: viewHow(m, tx, k, alt), jsonld: crumb(k.t('How it works', 'كيف يعمل الموقع')) });
    case '/faq': return sendStorePage(ctx, 200, { ...common, ssr: 'faq', view: viewFaq(m, tx, k, alt), jsonld: crumb(k.t('FAQ', 'الأسئلة الشائعة')) });
    case '/refill-policy': return sendStorePage(ctx, 200, { ...common, ssr: 'refill', view: viewRefill(m, tx, k, alt), jsonld: crumb(k.t('Refill policy', 'سياسة التعويض')) });
    case '/api': return sendStorePage(ctx, 200, { ...common, ssr: 'api', view: viewApi(m, tx, k, base, alt), jsonld: crumb('API') });
    case '/blog': {
      const posts = all('SELECT id, slug, title, description, published_at FROM posts WHERE published = 1 AND lang = ? ORDER BY published_at DESC, id DESC', lang);
      // A blog without articles in this language stays out of Google until the first one is published.
      const both = postsCount('en') && postsCount('ar');
      return sendStorePage(ctx, 200, {
        ...common, hreflang: both ? common.hreflang : null, ssr: 'blog', noindex: tx.noindex || !posts.length,
        view: viewBlog(m, tx, k, posts, alt), jsonld: crumb(k.t('Blog', 'المدونة')),
      });
    }
  }
  return null;
}

// Every GET request that is not an API call or a file lands here.
function servePage(ctx) {
  const full = ctx.url.pathname;
  const qs = ctx.url.search;
  // One address per page: /index.html → /, /faq/ → /faq, /FAQ → /faq, /ar → /ar/.
  if (full === '/index.html') return movedTo(ctx, '/' + qs);
  if (full === '/ar') return movedTo(ctx, '/ar/' + qs);
  if (full.length > 1 && full.endsWith('/') && full !== '/ar/') return movedTo(ctx, (full.replace(/\/+$/, '') || '/') + qs);
  const lang = pathLang(full);
  const p = stripLang(full);
  const seg = p.split('/')[1] || '';
  if (/[A-Z]/.test(full) && !APP_PAGES.has(seg)) return movedTo(ctx, full.toLowerCase() + qs);
  if (limited('page:' + ctx.ip, 300, 60)) throw new AppError('rate', 'Too many requests, slow down', 429);
  const user = signedInUser(ctx);
  ctx.user = user;
  const k = kit(lang);
  const other = lang === 'ar' ? 'en' : 'ar';

  // Account area: the browser script draws it. Kept out of Google.
  if (APP_PAGES.has(seg)) {
    if (user && user.lang !== lang) run('UPDATE users SET lang = ? WHERE id = ?', lang, user.id); // emails follow the site language
    return sendStorePage(ctx, 200, {
      lang, title: `${APP_TITLES[seg][lang === 'ar' ? 1 : 0]} · ${settings.brand}`, path: full, noindex: true, view: '', alt: langPath(p, other) + qs,
    });
  }
  if (p === '/' && user) return redirect(ctx, langPath('/home', lang));
  if (FIXED_PAGES.includes(p)) return serveFixedPage(ctx, p, lang);

  const m = site();
  const base = siteBase(ctx);
  let match;
  if ((match = /^\/blog\/([a-z0-9-]{1,80})$/.exec(p))) {
    const post = get('SELECT * FROM posts WHERE slug = ?', match[1]);
    const draft = post && !post.published && adminSignedIn(ctx);
    if (post && (post.published || draft)) {
      if (post.lang !== lang) return movedTo(ctx, langPath(p, post.lang) + qs); // the article lives in its own language
      const desc = post.description || clip(post.body.replace(/[#*[\]()>-]+/g, ' '), 155);
      const iso = (ts) => new Date(ts * 1000).toISOString();
      const alt = langPath('/blog', other);
      return sendStorePage(ctx, 200, {
        lang, title: `${post.title} – ${settings.brand}`, description: desc, path: full, ssr: 'post', type: 'article', noindex: draft, alt,
        view: viewPost(m, post, draft, k, alt),
        jsonld: draft ? [] : [
          {
            '@type': 'BlogPosting', headline: post.title, description: desc, url: base + full, mainEntityOfPage: base + full, inLanguage: lang,
            datePublished: iso(post.published_at || post.created_at), dateModified: iso(post.updated_at),
            author: { '@type': 'Organization', name: settings.brand, url: base + '/' },
            publisher: { '@type': 'Organization', name: settings.brand, url: base + '/' },
          },
          crumbsLd(base, [['/', k.t('Home', 'الرئيسية')], ['/blog', k.t('Blog', 'المدونة')], [null, post.title]], k),
        ],
      });
    }
  }
  if ((match = /^\/([a-z0-9-]{1,80})$/.exec(p)) && m.bySlug.has(match[1])) {
    const g = m.bySlug.get(match[1]);
    const tx = pageText(langPath(g.path, lang), g, m);
    const alt = langPath(g.path, other);
    return sendStorePage(ctx, 200, {
      ...tx, lang, path: full, ssr: 'category', alt, hreflang: hreflangFor(g.path, g), view: viewCategory(m, g, tx, k, alt),
      jsonld: [crumbsLd(base, [['/', k.t('Home', 'الرئيسية')], ['/services', k.t('Services', 'الخدمات')], [null, catName(g, lang)]], k)],
    });
  }
  const moved = get('SELECT to_path FROM redirects WHERE from_path = ?', full);
  if (moved) return movedTo(ctx, moved.to_path + qs);
  return sendStorePage(ctx, 404, {
    lang, title: `${k.t('Page not found', 'الصفحة غير موجودة')} · ${settings.brand}`, path: full, ssr: 'lost', noindex: true,
    alt: langPath('/', other), view: viewLost(m, k, langPath('/', other)),
  });
}

function robotsTxt(ctx) {
  return `User-agent: *\nAllow: /\nDisallow: /admin\nDisallow: /api/\nDisallow: /auth/\n\nSitemap: ${siteBase(ctx)}/sitemap.xml\n`;
}
// Public pages only, in both languages. Account pages (sign in, orders, wallet) never go in here.
function sitemapXml(ctx) {
  const base = siteBase(ctx);
  const m = site();
  const day = (ts) => new Date(ts * 1000).toISOString().slice(0, 10);
  const urls = [];
  for (const lang of ['en', 'ar']) {
    const pages = [['/'], ['/services'], ...m.cats.map((g) => [g.path, null, g]), ['/how-it-works'], ['/faq'], ['/refill-policy'], ['/api']];
    for (const [p, , g] of pages) {
      const full = langPath(p, lang);
      if (!pageHidden(full, g || null)) urls.push([full]);
    }
    const posts = all('SELECT slug, updated_at FROM posts WHERE published = 1 AND lang = ? ORDER BY published_at DESC, id DESC', lang);
    if (posts.length && !pageHidden(langPath('/blog', lang), null)) {
      urls.push([langPath('/blog', lang), Math.max(...posts.map((x) => x.updated_at))]);
      for (const x of posts) urls.push([langPath('/blog/' + x.slug, lang), x.updated_at]);
    }
  }
  return '<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
    + urls.map(([u, lm]) => `  <url><loc>${xmlEsc(base + u)}</loc>${lm ? `<lastmod>${day(lm)}</lastmod>` : ''}</url>`).join('\n')
    + '\n</urlset>\n';
}

// ===================================================================
// HTTP plumbing (continued): request bodies, cookies, sessions
// ===================================================================
function readBuffer(req, limit) {
  if (Number(req.headers['content-length']) > limit) return Promise.reject(new AppError('too_large', 'Request is too large', 413));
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
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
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
// opts.webhook: a call from a payment gateway (raw body kept for its signature, no same-site check).
// opts.binary: an admin upload sent as a file (application/octet-stream).
function route(method, pattern, handler, opts = {}) {
  const re = new RegExp('^' + pattern.replace(/:(\w+)/g, '(?<$1>[^/]+)') + '$');
  routes.push({ method, re, handler, bodyLimit: opts.bodyLimit || BODY_LIMIT, webhook: !!opts.webhook, binary: !!opts.binary });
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

// Public store settings for the browser (also built into every page, so it starts without waiting).
function publicConfig() {
  const stats = getPublicStats();
  return {
    brand: settings.brand,
    telegram: settings.telegram_link,
    announcement: settings.announcement,
    announcementAr: settings.announcement_ar,
    currency: settings.currency,
    google: googleOn(),
    emailReset: EMAIL_ENABLED,
    logos: logoVersions,
    referralPercent: Number(settings.referral_percent) || 0,
    platforms: PLATFORMS.map(([id, label]) => ({ id, label, ar: PLATFORM_AR[id] || label })),
    stats: { services: stats.services, completed: stats.completed },
  };
}
route('GET', '/api/config', () => publicConfig());

// Platform pictures (uploaded in the admin). The address carries the upload time, so browsers keep them a year.
route('GET', '/logo/:pid', (ctx, p) => {
  const row = get('SELECT mime, data, updated_at FROM platform_logos WHERE platform = ?', String(p.pid));
  if (!row) throw new AppError('not_found', 'Not found', 404);
  sendRaw(ctx.req, ctx.res, 200, Buffer.from(row.data), {
    'Content-Type': row.mime,
    'Cache-Control': ctx.url.searchParams.get('v') ? 'public, max-age=31536000, immutable' : 'public, max-age=300',
    'Content-Security-Policy': "default-src 'none'",
  });
  return NO_RESPONSE;
});

route('GET', '/api/services', (ctx) => {
  sendJson(ctx, 200, null, catalogJson());
  return NO_RESPONSE;
});

// ===================================================================
// Routes: sign up, sign in, password reset, Google
// ===================================================================
const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

function checkUsername(name, exceptId = 0) {
  if (!USERNAME_RE.test(name)) throw new AppError('bad_username', 'Username: 3 to 20 English letters, numbers or _');
  if (RESERVED_USERNAMES.has(name.toLowerCase()) || usernameTaken(name, exceptId)) throw new AppError('username_taken', 'This username is taken');
}
route('POST', '/api/register', async (ctx) => {
  if (limited('register:' + ctx.ip, 10, 3600)) throw new AppError('rate', 'Too many attempts, please try later', 429);
  const email = String(ctx.body.email || '').trim().toLowerCase();
  const password = String(ctx.body.password || '');
  const username = String(ctx.body.username ?? '').trim();
  if (username) checkUsername(username);
  if (email.length > 200 || !EMAIL_RE.test(email)) throw new AppError('bad_email', 'Please enter a valid email');
  if (password.length < 8 || password.length > 200) throw new AppError('weak_password', 'Password must be at least 8 characters');
  if (ctx.body.password2 !== undefined && String(ctx.body.password2) !== password) throw new AppError('password_mismatch', 'The two passwords are different');
  if (get('SELECT 1 AS x FROM users WHERE email = ?', email)) throw new AppError('email_taken', 'This email is already registered');
  const hash = await hashPassword(password);
  const referredBy = referrerFor(ctx.body.ref, email);
  let r;
  try {
    r = run('INSERT INTO users (email, pass_hash, referred_by, lang, username, created_at) VALUES (?, ?, ?, ?, ?, ?)',
      email, hash, referredBy, langOf(ctx.body.lang), username || freeUsername(email.split('@')[0]), now());
  } catch (e) {
    if (/UNIQUE/i.test(e.message)) {
      if (/username/i.test(e.message)) throw new AppError('username_taken', 'This username is taken');
      throw new AppError('email_taken', 'This email is already registered');
    }
    throw e;
  }
  const id = Number(r.lastInsertRowid);
  signIn(ctx, id);
  emails.welcome({ email, lang: langOf(ctx.body.lang) });
  return { ok: true };
});

route('POST', '/api/login', async (ctx) => {
  if (limited('login:' + ctx.ip, 20, 900)) throw new AppError('rate', 'Too many attempts, please try later', 429);
  // One field: an email or a username.
  const login = String(ctx.body.email ?? ctx.body.login ?? '').trim();
  const password = String(ctx.body.password || '');
  const u = login.includes('@') ? get('SELECT * FROM users WHERE email = ?', login.toLowerCase())
    : login ? get('SELECT * FROM users WHERE username = ? COLLATE NOCASE', login) : null;
  if (u && !hasPassword(u)) throw new AppError('use_google', 'This account signs in with Google', 401);
  const ok = u ? await verifyPassword(password, u.pass_hash) : (await verifyPassword(password, await DUMMY_HASH_PROMISE), false);
  if (!u || !ok) throw new AppError('bad_login', 'Wrong email, username or password', 401);
  if (u.blocked) throw new AppError('blocked', 'Account is blocked', 403);
  if (ctx.body.lang && langOf(ctx.body.lang) !== u.lang) run('UPDATE users SET lang = ? WHERE id = ?', langOf(ctx.body.lang), u.id);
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
    const lang = ctx.body.lang ? langOf(ctx.body.lang) : u.lang;
    emails.reset({ ...u, lang }, `${baseUrl(ctx)}${langPath('/reset', lang)}#${token}`); // after #: never sent to servers or logs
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
  const lang = langOf(ctx.url.searchParams.get('lang'));
  const gc = googleConf();
  if (!gc) return redirect(ctx, langPath('/login', lang) + '?error=google_off');
  const state = newToken(16);
  const ref = String(ctx.url.searchParams.get('ref') || '').replace(/[^A-Za-z0-9]/g, '').slice(0, 16);
  ctx.cookies.push(cookieString('g_state', `${state}.${ref}.${lang}`, 600, ctx.secure));
  const params = new URLSearchParams({
    client_id: gc.id,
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
  const [saved = '', ref = '', savedLang = ''] = String(parseCookies(ctx.req).g_state || '').split('.');
  const lang = langOf(savedLang);
  const back = (p) => langPath(p, lang);
  ctx.cookies.push(cookieString('g_state', '', 0, ctx.secure));
  const gc = googleConf();
  if (!gc || !q.get('code') || !saved || q.get('state') !== saved) return redirect(ctx, back('/login') + '?error=google');
  try {
    const tokenRes = await fetchWithTimeout(GOOGLE_TOKEN_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded', Accept: 'application/json' },
      body: new URLSearchParams({
        code: q.get('code'), client_id: gc.id, client_secret: gc.secret,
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
      const r = run('INSERT INTO users (email, pass_hash, google_sub, name, referred_by, lang, username, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
        email, 'oauth', sub, name, referrerFor(ref, email), lang, freeUsername(email.split('@')[0]), now());
      u = get('SELECT * FROM users WHERE id = ?', Number(r.lastInsertRowid));
      isNew = true;
    } else if (!u.google_sub || (!u.name && name)) {
      run('UPDATE users SET google_sub = COALESCE(google_sub, ?), name = COALESCE(name, ?) WHERE id = ?', sub, name, u.id);
    }
    if (u.blocked) return redirect(ctx, back('/login') + '?error=blocked');
    if (!isNew && u.lang !== lang) run('UPDATE users SET lang = ? WHERE id = ?', lang, u.id);
    signIn(ctx, u.id);
    if (isNew) emails.welcome(u);
    return redirect(ctx, back('/home'));
  } catch (e) {
    console.error('Google sign-in failed:', e.message);
    return redirect(ctx, back('/login') + '?error=google');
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
    username: u.username || '',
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

route('POST', '/api/me/username', (ctx) => {
  const u = requireUser(ctx);
  if (limited('username:' + u.id, 10, 3600)) throw new AppError('rate', 'Too many attempts, please try later', 429);
  const name = String(ctx.body.username || '').trim();
  checkUsername(name, u.id);
  try {
    run('UPDATE users SET username = ? WHERE id = ?', name, u.id);
  } catch (e) {
    if (/UNIQUE/i.test(e.message)) throw new AppError('username_taken', 'This username is taken');
    throw e;
  }
  return { username: name };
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
    id: m.id, name: m.name, auto: !!m.gateway, gateway: m.gateway || '',
    payerFee: m.gateway === 'chargily' ? (gatewayOpts(m).fees || 'customer') !== 'merchant' : m.gateway === 'oxapay' ? gatewayOpts(m).payerFee !== false : false,
    details: m.gateway ? '' : m.details || '', instructions: m.instructions || '',
    referenceLabel: m.reference_label || 'Transaction ID / reference',
    instructionsAr: m.instructions_ar || '', referenceLabelAr: m.reference_label_ar || '',
    min: m.min_amount, bonus: m.bonus_percent, localCurrency: m.local_currency || '', localRate: m.local_rate || null,
  };
}
function publicDeposit(d) {
  return {
    id: d.id, method: d.method_name, amount: d.amount, bonus: d.bonus, credited: d.credited, status: d.status,
    reference: d.reference, localAmount: d.local_amount, localCurrency: d.local_currency, note: d.gateway ? '' : d.admin_note || '',
    hasProof: !!d.proof_at, proofAt: d.proof_at || null,
    auto: !!d.gateway, payUrl: d.gateway && d.status === 'waiting' ? d.pay_url || '' : '',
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
  const m = get('SELECT * FROM payment_methods WHERE id = ? AND enabled = 1 AND gateway IS NULL', parseInt(ctx.body.method, 10));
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
  const alert = `💰 دفعة جديدة تنتظر تأكيدك: #${d.id} ${usd(amount)}${localAmount ? ` (${localAmount} ${m.local_currency})` : ''} عبر ${m.name} من ${u.email}.`
    + (reference ? ` رقم العملية: ${reference}` : '') + (proof ? ' مع صورة الإثبات.' : '');
  if (proof) notifyPhoto(alert, proof); else notify(alert);
  return { deposit: publicDeposit(d) };
}, { bodyLimit: PROOF_BODY_LIMIT });

// ===================================================================
// Automatic top-ups: Chargily Pay (Edahabia / CIB, in DZD) and OxaPay (crypto)
// ===================================================================
// The customer pays on the gateway's page; the gateway tells the store (a signed webhook), and the store also
// asks the gateway itself when the customer comes back, and every few minutes, in case a webhook is lost.
const GATEWAYS = { chargily: 'Chargily Pay', oxapay: 'OxaPay' };
const CHARGILY_URL = (env.CHARGILY_API_URL || '').replace(/\/+$/, ''); // only to test against a fake gateway
const OXAPAY_URL = (env.OXAPAY_API_URL || 'https://api.oxapay.com/v1').replace(/\/+$/, '');
const chargilyBase = (key) => CHARGILY_URL || (String(key).startsWith('test_') ? 'https://pay.chargily.net/test/api/v2' : 'https://pay.chargily.net/api/v2');
function gatewayOpts(m) { try { return JSON.parse(m.gateway_opts || '{}') || {}; } catch { return {}; } }
async function gatewayFetch(url, options) {
  let r, text;
  try {
    r = await fetchWithTimeout(url, options, 20000);
    text = await r.text();
  } catch (e) {
    throw new Error('no answer (' + ((e.cause && e.cause.code) || e.message) + ')');
  }
  let data = null;
  try { data = JSON.parse(text); } catch {}
  return { ok: r.ok, status: r.status, data };
}
const GATEWAY_MIN = MICRO; // $1: smaller payments are not worth the gateway fees

async function createCheckout(m, d, ctx, lang) {
  const base = baseUrl(ctx);
  const back = (q) => `${base}${langPath('/funds', lang)}?${q}=${d.id}`;
  if (m.gateway === 'chargily') {
    const opts = gatewayOpts(m);
    const r = await gatewayFetch(`${chargilyBase(m.gateway_key)}/checkouts`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${m.gateway_key}`, 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({
        amount: Math.round(d.local_amount), currency: 'dzd',
        success_url: back('paid'), failure_url: back('unpaid'),
        webhook_endpoint: `${base}/pay/chargily/webhook`,
        description: `${settings.brand} #${d.id}`, locale: lang === 'ar' ? 'ar' : 'en',
        metadata: { deposit_id: String(d.id) },
        chargily_pay_fees_allocation: opts.fees || 'customer',
      }),
    });
    if (!r.ok || !r.data || !r.data.id || !r.data.checkout_url) {
      throw new Error(`Chargily: ${(r.data && (r.data.message || r.data.error)) || 'HTTP ' + r.status}`);
    }
    return { ref: String(r.data.id), url: String(r.data.checkout_url) };
  }
  if (m.gateway === 'oxapay') {
    const r = await gatewayFetch(`${OXAPAY_URL}/payment/invoice`, {
      method: 'POST',
      headers: { merchant_api_key: m.gateway_key, 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({
        amount: Number((d.amount / MICRO).toFixed(2)), currency: settings.currency || 'USD', lifetime: 60,
        fee_paid_by_payer: gatewayOpts(m).payerFee === false ? 0 : 1,
        callback_url: `${base}/pay/oxapay/webhook`, return_url: back('paid'),
        order_id: `dep-${d.id}`, description: `${settings.brand} #${d.id}`,
      }),
    });
    const data = r.data && r.data.data;
    if (!r.ok || !data || !data.track_id || !data.payment_url) {
      throw new Error(`OxaPay: ${(r.data && r.data.error && r.data.error.message) || (r.data && r.data.message) || 'HTTP ' + r.status}`);
    }
    return { ref: String(data.track_id), url: String(data.payment_url) };
  }
  throw new Error('Unknown gateway');
}

// Asks the gateway about a payment: 'paid', 'failed', 'expired' or 'waiting'.
async function gatewayStatus(m, ref) {
  if (m.gateway === 'chargily') {
    const r = await gatewayFetch(`${chargilyBase(m.gateway_key)}/checkouts/${encodeURIComponent(ref)}`, {
      headers: { Authorization: `Bearer ${m.gateway_key}`, Accept: 'application/json' },
    });
    if (!r.ok || !r.data) throw new Error(`Chargily: HTTP ${r.status}`);
    const st = String(r.data.status || '').toLowerCase();
    return st === 'paid' ? 'paid' : ['failed', 'canceled', 'cancelled'].includes(st) ? 'failed' : st === 'expired' ? 'expired' : 'waiting';
  }
  if (m.gateway === 'oxapay') {
    const r = await gatewayFetch(`${OXAPAY_URL}/payment/${encodeURIComponent(ref)}`, {
      headers: { merchant_api_key: m.gateway_key, Accept: 'application/json' },
    });
    const data = r.data && r.data.data;
    if (!r.ok || !data) throw new Error(`OxaPay: HTTP ${r.status}`);
    const st = String(data.status || '').toLowerCase();
    return st === 'paid' || st === 'manual_accept' ? 'paid' : st === 'expired' ? 'expired' : st === 'refunded' || st === 'refunding' ? 'failed' : 'waiting';
  }
  throw new Error('Unknown gateway');
}

// Settles a gateway deposit: adds the money when paid (once), or closes it when it failed or expired.
function settleDeposit(d, status) {
  run('UPDATE deposits SET checked_at = ? WHERE id = ?', now(), d.id);
  if (status === 'paid') {
    // An expired checkout that was paid late still counts: the customer paid.
    const res = creditDeposit(d.id, ['waiting', 'expired', 'failed']);
    if (res) {
      emails.depositApproved(res.user, res.deposit, res.balance);
      notify(`✅ شحن تلقائي: ${usd(res.deposit.credited)} أُضيف لمحفظة ${res.user.email} عبر ${d.method_name} (#${d.id}).`);
    }
    return 'paid';
  }
  if (status === 'failed' || status === 'expired') {
    run(`UPDATE deposits SET status = ?, updated_at = ? WHERE id = ? AND status = 'waiting'`, status, now(), d.id);
  }
  return status;
}
async function checkGatewayDeposit(d) {
  const m = get('SELECT * FROM payment_methods WHERE id = ?', d.method_id);
  if (!m || !m.gateway || !m.gateway_key || !d.gateway_ref) return d.status;
  return settleDeposit(d, await gatewayStatus(m, d.gateway_ref));
}

// The customer chose an automatic method: create the payment on the gateway and send the customer there.
route('POST', '/api/deposits/checkout', async (ctx) => {
  const u = requireUser(ctx);
  if (limited('checkout:' + u.id, 12, 3600)) throw new AppError('rate', 'Too many requests, please try later', 429);
  const m = get('SELECT * FROM payment_methods WHERE id = ? AND enabled = 1 AND gateway IS NOT NULL', parseInt(ctx.body.method, 10));
  if (!m || !m.gateway_key) throw new AppError('bad_method', 'Choose a payment method');
  const amount = toMicros(ctx.body.amount);
  const min = Math.max(m.min_amount, GATEWAY_MIN);
  if (!Number.isFinite(amount) || amount < min) throw new AppError('bad_amount', `The minimum for ${m.name} is ${usd(min)}`);
  if (amount > 100000 * MICRO) throw new AppError('bad_amount', 'Amount is too large');
  if (get(`SELECT COUNT(*) AS n FROM deposits WHERE user_id = ? AND status = 'waiting' AND created_at > ?`, u.id, now() - 3 * 3600).n >= 5) {
    throw new AppError('too_many', 'You have unfinished payments. Finish one or try again later');
  }
  let localAmount = null;
  if (m.gateway === 'chargily') {
    localAmount = Math.ceil(amount / MICRO * (m.local_rate || 0));
    if (!(localAmount >= 50)) throw new AppError('bad_amount', `The minimum for ${m.name} is ${usd(min)}`);
  }
  const lang = langOf(ctx.body.lang || u.lang);
  const t = now();
  const id = Number(run(`INSERT INTO deposits (user_id, method_id, method_name, amount, bonus_percent, local_amount, local_currency, reference, status, gateway, created_at, updated_at)
                         VALUES (?, ?, ?, ?, ?, ?, ?, '', 'waiting', ?, ?, ?)`,
    u.id, m.id, m.name, amount, m.bonus_percent || 0, localAmount, localAmount ? 'DZD' : null, m.gateway, t, t).lastInsertRowid);
  let co;
  try {
    co = await createCheckout(m, get('SELECT * FROM deposits WHERE id = ?', id), ctx, lang);
  } catch (e) {
    co = { error: e.message };
  }
  if (co.error || !/^https?:\/\//i.test(co.url)) {
    // Nothing was paid: remove the line, and tell you (a wrong key is the usual reason).
    const why = co.error || 'the gateway gave no payment address';
    console.error(`Checkout for deposit #${id} failed:`, why);
    run('DELETE FROM deposits WHERE id = ?', id);
    notifyThrottled('checkout:' + m.id, `⚠️ تعذّر فتح صفحة الدفع لطريقة «${m.name}»: ${String(why).slice(0, 300)}\nتحقّق من المفتاح في لوحة التحكم ← طرق الدفع.`, 3600);
    throw new AppError('gateway', 'The payment page could not be opened. Try again, or choose another method', 502);
  }
  run('UPDATE deposits SET gateway_ref = ?, pay_url = ?, updated_at = ? WHERE id = ?', co.ref, co.url, now(), id);
  return { deposit: publicDeposit(depositById(id)), url: co.url };
});

// Back from the gateway page: ask the gateway now instead of waiting for its webhook.
route('POST', '/api/deposits/:id/check', async (ctx, p) => {
  const u = requireUser(ctx);
  const d = get('SELECT * FROM deposits WHERE id = ? AND user_id = ?', parseInt(p.id, 10), u.id);
  if (!d) throw new AppError('not_found', 'Payment not found', 404);
  if (d.gateway && d.status === 'waiting' && !limited('check:' + d.id, 12, 60)) {
    try { await checkGatewayDeposit(d); } catch (e) { console.warn(`Payment check #${d.id}:`, e.message); }
  }
  return { deposit: publicDeposit(depositById(d.id)), balance: get('SELECT balance FROM users WHERE id = ?', u.id).balance };
});

// Webhooks. Each is signed with the method's secret key: anything else is refused.
const sameHex = (a, b) => {
  const x = Buffer.from(String(a)), y = Buffer.from(String(b).trim().toLowerCase());
  return x.length === y.length && crypto.timingSafeEqual(x, y);
};
const methodForSignature = (gateway, ok) => all('SELECT * FROM payment_methods WHERE gateway = ? AND gateway_key IS NOT NULL', gateway).find((m) => ok(m.gateway_key)) || null;

route('POST', '/pay/chargily/webhook', (ctx) => {
  const sig = String(ctx.req.headers.signature || '');
  const m = sig && methodForSignature('chargily', (k) => sameHex(crypto.createHmac('sha256', k).update(ctx.rawBuf).digest('hex'), sig));
  if (!m) throw new AppError('bad_signature', 'Invalid signature', 401);
  const ev = ctx.body;
  const ck = ev.data && typeof ev.data === 'object' ? ev.data : {};
  const d = ck.id ? get(`SELECT * FROM deposits WHERE gateway = 'chargily' AND gateway_ref = ?`, String(ck.id)) : null;
  if (d && d.method_id === m.id) {
    const st = String(ck.status || '').toLowerCase();
    if (ev.type === 'checkout.paid' && st === 'paid') settleDeposit(d, 'paid');
    else if (['checkout.failed', 'checkout.canceled', 'checkout.expired'].includes(ev.type)) settleDeposit(d, ev.type === 'checkout.expired' ? 'expired' : 'failed');
  }
  return { ok: true };
}, { webhook: true });

route('POST', '/pay/oxapay/webhook', (ctx) => {
  const sig = String(ctx.req.headers.hmac || '');
  const m = sig && methodForSignature('oxapay', (k) => sameHex(crypto.createHmac('sha512', k).update(ctx.rawBuf).digest('hex'), sig));
  if (!m) throw new AppError('bad_signature', 'Invalid signature', 401);
  const ev = ctx.body;
  const ref = String(ev.track_id ?? ev.trackId ?? '');
  const d = ref ? get(`SELECT * FROM deposits WHERE gateway = 'oxapay' AND gateway_ref = ?`, ref) : null;
  if (d && d.method_id === m.id) {
    const st = String(ev.status || '').toLowerCase();
    if (st === 'paid' || st === 'manual_accept') settleDeposit(d, 'paid');
    else if (st === 'expired') settleDeposit(d, 'expired');
  }
  sendRaw(ctx.req, ctx.res, 200, 'ok', { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store' });
  return NO_RESPONSE;
}, { webhook: true });

// In case a webhook never arrives: ask the gateways about recent unpaid checkouts (often at first, then less).
let checkingPayments = false;
async function checkWaitingDeposits() {
  if (checkingPayments) return;
  checkingPayments = true;
  try {
    const t = now();
    const rows = all(`SELECT * FROM deposits WHERE status = 'waiting' AND gateway IS NOT NULL AND gateway_ref IS NOT NULL
                      AND ((created_at > ? AND COALESCE(checked_at, 0) < ?) OR (created_at <= ? AND COALESCE(checked_at, 0) < ?))
                      ORDER BY id LIMIT 30`, t - 3600, t - 150, t - 3600, t - 1800);
    for (const d of rows) {
      try { await checkGatewayDeposit(d); } catch (e) { console.warn(`Payment check #${d.id}:`, e.message); run('UPDATE deposits SET checked_at = ? WHERE id = ?', t, d.id); }
    }
    run(`UPDATE deposits SET status = 'expired', updated_at = ? WHERE status = 'waiting' AND created_at < ?`, t, t - 2 * 86400);
  } finally {
    checkingPayments = false;
  }
}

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
  notifyPhoto(`📎 صورة إثبات جديدة للدفعة #${d.id} (${usd(d.amount)} عبر ${d.method_name}) من ${u.email}.`, proof);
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
  notify(`💬 محادثة دعم جديدة #${id} من ${u.email}: ${subject}\n${body.slice(0, 300)}`);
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
  notifyThrottled('ticket:' + t.id, `💬 رسالة جديدة في المحادثة #${t.id} من ${u.email}: ${body.slice(0, 300)}`, 120);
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
    queued: get(`SELECT COUNT(*) AS n FROM orders WHERE status = 'queued'`).n,
  };
}

// What the admin sees of a provider. The key is never sent back, only its last 4 characters.
function providerSummary(p) {
  const conn = providerConn(p);
  const q = queueOf(p.id);
  const svc = get(`SELECT COUNT(*) AS n, COALESCE(SUM(${ON_SALE_SQL}), 0) AS on_sale FROM services WHERE provider = ?`, p.id);
  const used = get('SELECT COUNT(*) AS n FROM orders WHERE provider = ?', p.id).n;
  return {
    id: p.id, name: p.name, url: conn.url, keyHint: conn.key ? '••••' + conn.key.slice(-4) : '',
    fromEnv: !!p.from_env, envUrl: !!(p.from_env && PROVIDER_URL), envKey: !!(p.from_env && PROVIDER_KEY),
    ready: !!(conn.url && conn.key), enabled: !!p.enabled, fx: p.fx, lowBalance: p.low_balance,
    balance: p.balance, currency: p.currency, balanceAt: p.balance_at, balanceError: p.balance_error,
    lastSync: p.last_sync, syncError: p.sync_error, services: svc.n, onSale: svc.on_sale,
    queued: q.n, queuedCost: q.cost, orders: used, canDelete: !used && !(p.from_env && PROVIDER_URL),
  };
}

route('GET', '/api/admin/counts', (ctx) => {
  requireAdmin(ctx);
  return adminCounts();
});

route('GET', '/api/admin/stats', async (ctx) => {
  requireAdmin(ctx);
  const stale = providers().filter((p) => p.enabled && providerReady(p) && (!p.balance_at || now() - p.balance_at > 60));
  if (stale.length) await Promise.all(stale.map((p) => checkProviderBalance(p)));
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
    providers: providers().map(providerSummary),
    providerConfigured: providers().some(providerReady),
    telegramConfigured: tgReady(),
    autoSendQueue: !!settings.auto_send_queue,
    emailEnabled: EMAIL_ENABLED,
    googleEnabled: googleOn(),
    noVolume: NO_VOLUME,
    mainUrl: MAIN_URL,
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
    where.push(`(name LIKE ? OR custom_name LIKE ? OR name_ar LIKE ? OR category LIKE ? OR custom_category LIKE ?
                 OR provider_id = ? OR CAST(id AS TEXT) = ?)`);
    args.push(like, like, like, like, like, q, q);
  }
  if (p.state === 'on') where.push(ON_SALE_SQL);
  if (p.state === 'off') where.push(`NOT ${ON_SALE_SQL}`);
  if (p.source === 'manual' || p.source === 'api') { where.push('source = ?'); args.push(p.source); }
  if (p.provider) { where.push('provider = ?'); args.push(parseInt(p.provider, 10) || 0); }
  return { sql: where.join(' AND '), args };
}

function adminService(s) {
  return {
    id: s.id, provider: s.provider, providerId: s.provider_id, name: s.name, customName: s.custom_name, category: s.category,
    customCategory: s.custom_category, description: s.description || '', customDesc: s.custom_desc,
    nameAr: s.name_ar || '', descAr: s.desc_ar || '',
    type: s.type, supported: isSupported(s), rate: s.rate, margin: s.margin, effectiveMargin: marginOf(s),
    sell: sellRate(s), unit: unitOf(s), min: s.min, max: s.max, refill: !!s.refill, enabled: !!s.enabled, missing: !!s.missing,
    source: s.source, manual: isManual(s), price: s.price, inputLabel: s.input_label || '', deliveryNote: s.delivery_note || '',
    inputLabelAr: s.input_label_ar || '', deliveryNoteAr: s.delivery_note_ar || '',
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
  const byProvider = sp.provider ? parseInt(sp.provider, 10) || 0 : null;
  const categories = byProvider !== null
    ? all(`SELECT category, COUNT(*) AS n, SUM(${ON_SALE_SQL}) AS on_sale FROM services WHERE provider = ? GROUP BY category ORDER BY category`, byProvider)
    : all(`SELECT category, COUNT(*) AS n, SUM(${ON_SALE_SQL}) AS on_sale FROM services GROUP BY category ORDER BY category`);
  const customCategories = all(`SELECT custom_category AS name, COUNT(*) AS n FROM services
                                WHERE custom_category IS NOT NULL GROUP BY custom_category ORDER BY custom_category`);
  return {
    total, page, pages: Math.max(1, Math.ceil(total / 50)), categories, customCategories,
    defaultMargin: Number(settings.default_margin),
    platforms: PLATFORMS.map(([id, label]) => ({ id, label })),
    providers: providers().map((x) => ({ id: x.id, name: x.name, enabled: !!x.enabled })),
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
  if ('nameAr' in body) { sets.push('name_ar = ?'); vals.push(str(cleanText(body.nameAr ?? ''), 300) || null); }
  if ('descAr' in body) { sets.push('desc_ar = ?'); vals.push(cleanText(body.descAr ?? '', true).slice(0, 3000) || null); }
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
    nameAr: str(cleanText(b.nameAr), 200) || null,
    descAr: cleanText(b.descAr, true).slice(0, 3000) || null,
    inputLabelAr: str(cleanText(b.inputLabelAr), 80) || null,
    deliveryNoteAr: str(cleanText(b.deliveryNoteAr), 200) || null,
    enabled: b.enabled === undefined ? 1 : truthy(b.enabled) ? 1 : 0,
  };
}

route('POST', '/api/admin/services/manual', (ctx) => {
  requireAdmin(ctx);
  const f = manualFields(ctx.body);
  const r = run(`INSERT INTO services (provider_id, name, category, type, rate, min, max, description, enabled, updated_at,
                                       source, price, unit, input_label, delivery_note, platform, name_ar, desc_ar,
                                       input_label_ar, delivery_note_ar)
                 VALUES (?, ?, ?, 'Default', ?, ?, ?, ?, ?, ?, 'manual', ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    'manual-' + newToken(6), f.name, f.category, f.cost, f.min, f.max, f.description, f.enabled, now(),
    f.price, f.unit, f.inputLabel, f.deliveryNote, f.platform, f.nameAr, f.descAr, f.inputLabelAr, f.deliveryNoteAr);
  invalidateCatalog();
  return { service: adminService(get('SELECT * FROM services WHERE id = ?', Number(r.lastInsertRowid))) };
});

route('POST', '/api/admin/services/:id/manual', (ctx, p) => {
  requireAdmin(ctx);
  const s = get(`SELECT * FROM services WHERE id = ? AND source = 'manual'`, parseInt(p.id, 10));
  if (!s) throw new AppError('not_found', 'Service not found', 404);
  const f = manualFields(ctx.body);
  run(`UPDATE services SET name = ?, category = ?, rate = ?, min = ?, max = ?, description = ?, enabled = ?, updated_at = ?,
       price = ?, unit = ?, input_label = ?, delivery_note = ?, platform = ?, name_ar = ?, desc_ar = ?,
       input_label_ar = ?, delivery_note_ar = ?,
       custom_name = NULL, custom_category = NULL, custom_desc = NULL
       WHERE id = ?`,
    f.name, f.category, f.cost, f.min, f.max, f.description, f.enabled, now(), f.price, f.unit, f.inputLabel, f.deliveryNote, f.platform,
    f.nameAr, f.descAr, f.inputLabelAr, f.deliveryNoteAr, s.id);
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
  // Service numbers belong to one provider: the list is for the provider you chose.
  const provs = providers();
  const prov = parseInt(ctx.body.provider, 10) || (provs.length === 1 ? provs[0].id : 0);
  if (!prov && provs.length > 1) throw new AppError('pick_provider', 'Choose the provider of this list');
  const entries = new Map();
  const errors = [];
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i].trim();
    if (!line || line.startsWith('//')) continue;
    const [idPart = '', name = '', category = '', ...rest] = line.split('|').map((x) => x.trim());
    const pid = idPart.replace(/^#/, '');
    const svc = /^[A-Za-z0-9_-]{1,64}$/.test(pid)
      ? get(`SELECT id, type, missing FROM services WHERE provider = ? AND provider_id = ? AND source = 'api'`, prov, pid) : null;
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
      for (const r of all(`SELECT id FROM services WHERE enabled = 1 AND source = 'api' AND provider = ?`, prov)) {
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

// Fetch services from every switched-on provider (or one: { provider: id }).
route('POST', '/api/admin/sync', async (ctx) => {
  requireAdmin(ctx);
  const id = parseInt(ctx.body.provider, 10);
  if (id) return { results: [await syncServices(providerById(id))] };
  if (!providers().some(providerReady)) throw new AppError('no_provider', 'Add a provider first');
  return { results: await syncAll() };
});

// ---------- platform pictures ----------
route('GET', '/api/admin/platforms', (ctx) => {
  requireAdmin(ctx);
  const counts = new Map();
  for (const s of catalog().items) counts.set(s.platform, (counts.get(s.platform) || 0) + 1);
  return {
    platforms: PLATFORMS.map(([id, label]) => ({ id, label, ar: PLATFORM_AR[id] || label, logo: logoVersions[id] || null, services: counts.get(id) || 0 })),
  };
});
route('POST', '/api/admin/platforms/:pid/logo', (ctx, p) => {
  requireAdmin(ctx);
  const pid = String(p.pid);
  if (!PLATFORM_IDS.has(pid) || pid === 'other') throw new AppError('not_found', 'Unknown platform', 404);
  const m = /^data:image\/[a-z+.-]+;base64,([A-Za-z0-9+/=\s]+)$/i.exec(String(ctx.body.image || ''));
  const data = m ? Buffer.from(m[1], 'base64') : null;
  const mime = data && data.length >= 64 ? sniffImage(data) : null;
  if (!mime) throw new AppError('bad_image', 'Choose a PNG, JPG or WebP picture');
  if (data.length > 180 * 1024) throw new AppError('image_too_large', 'The picture is too large');
  const t = now();
  run(`INSERT INTO platform_logos (platform, mime, data, updated_at) VALUES (?, ?, ?, ?)
       ON CONFLICT(platform) DO UPDATE SET mime = excluded.mime, data = excluded.data, updated_at = excluded.updated_at`, pid, mime, data, t);
  loadLogos();
  return { logo: logoVersions[pid] };
});
route('POST', '/api/admin/platforms/:pid/logo/delete', (ctx, p) => {
  requireAdmin(ctx);
  run('DELETE FROM platform_logos WHERE platform = ?', String(p.pid));
  loadLogos();
  return { ok: true };
});

// ---------- Google sign-in, set from the admin ----------
function googleStatus(ctx) {
  const c = googleConf();
  return {
    enabled: !!c, source: c ? c.source : '', clientId: c ? c.id : '',
    secretHint: c ? '••••' + c.secret.slice(-4) : '', envSet: !!(GOOGLE_ID && GOOGLE_SECRET),
    redirectUri: googleRedirectUri(ctx), origin: baseUrl(ctx),
  };
}
route('POST', '/api/admin/google', (ctx) => {
  requireAdmin(ctx);
  if (GOOGLE_ID && GOOGLE_SECRET) throw new AppError('google_env', 'Google sign-in is set in Railway variables');
  const id = String(ctx.body.clientId || '').trim();
  const typed = String(ctx.body.clientSecret || '').trim();
  const secret = typed || settings.google_client_secret;
  if (!/^[0-9]+-[A-Za-z0-9_]+\.apps\.googleusercontent\.com$/.test(id)) throw new AppError('bad_client_id', 'This is not a Google Client ID');
  if (!secret || secret.length < 10 || secret.length > 200 || /\s/.test(secret)) throw new AppError('bad_secret', 'Paste the Client secret');
  tx(() => { setSetting('google_client_id', id); setSetting('google_client_secret', secret); });
  return googleStatus(ctx);
});
route('POST', '/api/admin/google/remove', (ctx) => {
  requireAdmin(ctx);
  tx(() => { setSetting('google_client_id', ''); setSetting('google_client_secret', ''); });
  return googleStatus(ctx);
});

// ---------- restore a backup (e.g. after attaching a Volume) ----------
// The file waits next to the database; the store restarts and swaps it in (the old database is kept aside).
route('POST', '/api/admin/restore', (ctx) => {
  const buf = ctx.buf;
  if (!buf || buf.length < 4096 || buf.toString('latin1', 0, 16) !== 'SQLite format 3\u0000') {
    throw new AppError('bad_backup', 'This is not a backup file from the store');
  }
  const tmp = path.join(DATA_DIR, `restore-check-${Date.now()}.db`);
  fs.writeFileSync(tmp, buf);
  let check;
  try {
    const t = new DatabaseSync(tmp, { readOnly: true });
    try {
      const tables = new Set(t.prepare(`SELECT name FROM sqlite_master WHERE type = 'table'`).all().map((r) => r.name));
      const ok = t.prepare('PRAGMA integrity_check').get();
      check = { tables, ok: ok && Object.values(ok)[0] === 'ok', users: tables.has('users') ? t.prepare('SELECT COUNT(*) AS n FROM users').get().n : 0 };
    } finally { t.close(); }
  } catch (e) {
    fs.rmSync(tmp, { force: true });
    throw new AppError('bad_backup', 'This is not a backup file from the store');
  }
  if (!check.ok || !['users', 'services', 'orders', 'settings'].every((x) => check.tables.has(x))) {
    fs.rmSync(tmp, { force: true });
    throw new AppError('bad_backup', 'This is not a backup file from the store');
  }
  fs.renameSync(tmp, DB_FILE + '.restore');
  const s = sessionFrom(ctx, 'asid');
  if (s) fs.writeFileSync(DB_FILE + '.restore-admin', JSON.stringify({ token_hash: s.token_hash, expires_at: s.expires_at }));
  console.log(`Backup received (${check.users} customers). Restarting to restore it…`);
  // Exit after the answer is sent: Railway starts the store again, and the start swaps the backup in.
  setTimeout(() => process.exit(1), 700);
  return { ok: true, customers: check.users };
}, { binary: true, bodyLimit: 200 * 1024 * 1024 });

// ---------- providers ----------
function providerFields(b, old) {
  const name = str(cleanText(b.name), 40);
  if (name.length < 2) throw new AppError('bad_name', 'Write the provider name');
  const envUrl = !!(old && old.from_env && PROVIDER_URL);
  const envKey = !!(old && old.from_env && PROVIDER_KEY);
  const url = envUrl ? old.url : String(b.url ?? (old ? old.url : '')).trim();
  if (!envUrl && (url.length > 300 || !/^https?:\/\/[^\s/?#]+\.[^\s]+$/i.test(url))) {
    throw new AppError('bad_url', 'Enter the API address, like https://example.com/api/v2');
  }
  const typed = String(b.key ?? '').trim();
  const key = envKey ? (old.api_key || null) : typed || (old ? old.api_key : null);
  if (!envKey && !key) throw new AppError('bad_key', 'Paste the API key');
  if (typed && (typed.length > 200 || /\s/.test(typed))) throw new AppError('bad_key', 'This API key looks wrong: copy it again');
  const fx = b.fx === undefined || b.fx === null || b.fx === '' ? (old ? old.fx : 1) : Number(b.fx);
  if (!Number.isFinite(fx) || fx <= 0 || fx > 100000) throw new AppError('bad_fx', 'The exchange rate must be more than 0');
  const low = b.lowBalance === undefined ? (old ? old.low_balance : null)
    : b.lowBalance === null || b.lowBalance === '' ? null : Number(b.lowBalance);
  if (low !== null && (!Number.isFinite(low) || low < 0)) throw new AppError('bad_value', 'Alert level must be 0 or more');
  return { name, url, key, fx, low };
}
// Asks the provider for its balance with this address and key before saving them.
async function testProvider(url, key) {
  let r;
  try {
    r = await provider({ id: 0, name: 'Provider', from_env: 0, url, api_key: key }, { action: 'balance' }, 20000);
  } catch (e) {
    throw new AppError('provider_test', e.message, 400);
  }
  if (!r || r.error || r.balance === undefined || r.balance === null) {
    throw new AppError('provider_test', String((r && r.error) || 'The answer has no balance: check the API address'), 400);
  }
}
function providerOr404(id) {
  const p = providerById(parseInt(id, 10));
  if (!p) throw new AppError('not_found', 'Provider not found', 404);
  return p;
}

route('GET', '/api/admin/providers', (ctx) => {
  requireAdmin(ctx);
  return {
    providers: providers().map(providerSummary), currency: settings.currency,
    queueWhenNoFunds: !!settings.queue_when_no_funds, autoSendQueue: !!settings.auto_send_queue,
    lowBalanceAlert: Number(settings.low_balance_alert) || 0,
  };
});

// Add a provider: the address and key are tested, then its services are fetched (hidden until you pick).
route('POST', '/api/admin/providers', async (ctx) => {
  requireAdmin(ctx);
  if (providers().length >= 20) throw new AppError('too_many', 'You can add up to 20 providers');
  const f = providerFields(ctx.body, null);
  if (providers().some((x) => providerConn(x).url === f.url && providerConn(x).key === f.key)) {
    throw new AppError('duplicate', 'This provider is already added');
  }
  await testProvider(f.url, f.key);
  const r = run(`INSERT INTO providers (name, url, api_key, fx, low_balance, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
    f.name, f.url, f.key, f.fx, f.low, now());
  providerList = null;
  const id = Number(r.lastInsertRowid);
  await checkProviderBalance(providerById(id));
  let sync;
  try { sync = await syncServices(providerById(id)); } catch (e) { sync = { error: e.message }; }
  return { provider: providerSummary(providerById(id)), sync };
});

route('POST', '/api/admin/providers/:id', async (ctx, prm) => {
  requireAdmin(ctx);
  const p = providerOr404(prm.id);
  const f = providerFields(ctx.body, p);
  const connChanged = f.url !== p.url || f.key !== p.api_key;
  if (connChanged) await testProvider(f.url, f.key);
  run('UPDATE providers SET name = ?, url = ?, api_key = ?, fx = ?, low_balance = ? WHERE id = ?', f.name, f.url, f.key, f.fx, f.low, p.id);
  providerList = null;
  invalidateCatalog();
  let sync = null;
  if (Number(f.fx) !== Number(p.fx) && p.synced_once) {
    // New exchange rate: fetch the list again so every cost is converted with it.
    try { sync = await syncServices(providerById(p.id)); } catch (e) { sync = { error: e.message }; }
  }
  if (connChanged) await checkProviderBalance(providerById(p.id));
  return { provider: providerSummary(providerById(p.id)), sync };
});

// Switched off: its services leave the store and no new order goes to it (running orders are still followed).
route('POST', '/api/admin/providers/:id/enabled', (ctx, prm) => {
  requireAdmin(ctx);
  const p = providerOr404(prm.id);
  run('UPDATE providers SET enabled = ? WHERE id = ?', truthy(ctx.body.enabled) ? 1 : 0, p.id);
  providerList = null;
  invalidateCatalog();
  publicStats = null;
  return { provider: providerSummary(providerById(p.id)) };
});

route('POST', '/api/admin/providers/:id/sync', async (ctx, prm) => {
  requireAdmin(ctx);
  return syncServices(providerOr404(prm.id));
});

route('POST', '/api/admin/providers/:id/balance', async (ctx, prm) => {
  requireAdmin(ctx);
  const p = providerOr404(prm.id);
  await checkProviderBalance(p);
  return { provider: providerSummary(providerById(p.id)) };
});

route('POST', '/api/admin/providers/:id/delete', (ctx, prm) => {
  requireAdmin(ctx);
  const p = providerOr404(prm.id);
  if (p.from_env && PROVIDER_URL) throw new AppError('from_env', 'This provider comes from Railway variables');
  if (get('SELECT COUNT(*) AS n FROM orders WHERE provider = ?', p.id).n) throw new AppError('in_use', 'This provider has orders');
  tx(() => {
    run('DELETE FROM favorites WHERE service_id IN (SELECT id FROM services WHERE provider = ?)', p.id);
    run('DELETE FROM services WHERE provider = ?', p.id);
    run('DELETE FROM providers WHERE id = ?', p.id);
  });
  providerList = null;
  invalidateCatalog();
  publicStats = null;
  return { ok: true };
});

// ---------- Telegram alerts: link a bot from the admin ----------
async function tgCall(token, method, body) {
  let r, data;
  try {
    r = await fetchWithTimeout(`${TG_API}/bot${token}/${method}`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}),
    }, 15000);
    data = await r.json();
  } catch (e) {
    throw new AppError('telegram', 'Telegram did not answer: ' + e.message, 502);
  }
  if (!data || !data.ok) throw new AppError('telegram', String((data && data.description) || `HTTP ${r.status}`), 400);
  return data.result;
}
function tgStatus() {
  const env = !!(TG_TOKEN && TG_CHAT);
  return {
    source: env ? 'env' : settings.tg_token ? 'panel' : '',
    connected: tgReady(),
    bot: env ? '' : settings.tg_bot || '',
    chatName: env ? '' : settings.tg_chat_name || '',
    tokenHint: !env && settings.tg_token ? '••••' + settings.tg_token.slice(-4) : '',
  };
}
route('GET', '/api/admin/telegram', (ctx) => {
  requireAdmin(ctx);
  return tgStatus();
});
// Step 1: the token from @BotFather. Checked with Telegram before it is saved.
route('POST', '/api/admin/telegram/token', async (ctx) => {
  requireAdmin(ctx);
  const token = String(ctx.body.token || '').trim();
  if (!/^\d{5,15}:[A-Za-z0-9_-]{30,60}$/.test(token)) throw new AppError('bad_token', 'This is not a bot token');
  const me = await tgCall(token, 'getMe');
  tx(() => {
    setSetting('tg_token', token);
    setSetting('tg_bot', String(me.username || ''));
    setSetting('tg_chat', '');
    setSetting('tg_chat_name', '');
  });
  return tgStatus();
});
// Step 2: after you press Start in your bot, find your chat and send a first message there.
route('POST', '/api/admin/telegram/connect', async (ctx) => {
  requireAdmin(ctx);
  if (!settings.tg_token) throw new AppError('no_token', 'Save the bot token first');
  const updates = await tgCall(settings.tg_token, 'getUpdates', { limit: 100, timeout: 0 });
  const msgs = (Array.isArray(updates) ? updates : []).map((u) => u.message || u.edited_message)
    .filter((m) => m && m.chat && m.chat.type === 'private');
  const m = msgs[msgs.length - 1];
  if (!m) throw new AppError('no_message', 'No message from you yet');
  const c = m.chat;
  const name = ([c.first_name, c.last_name].filter(Boolean).join(' ') || 'Telegram') + (c.username ? ` (@${c.username})` : '');
  tx(() => {
    setSetting('tg_chat', String(c.id));
    setSetting('tg_chat_name', name.slice(0, 80));
  });
  const sent = await notify('✅ تم ربط تنبيهات المتجر بهذا الحساب. ستصلك هنا: نقص رصيدك عند المزوّدين، والطلبات التي تنتظر الرصيد، والدفعات الجديدة، ورسائل الدعم، والطلبات التي تسلّمها بنفسك.');
  return { ...tgStatus(), sent };
});
route('POST', '/api/admin/telegram/test', async (ctx) => {
  requireAdmin(ctx);
  if (!tgReady()) throw new AppError('not_connected', 'Telegram alerts are not linked yet');
  if (!(await notify('🔔 رسالة تجربة من لوحة التحكم: التنبيهات تعمل.'))) throw new AppError('telegram', 'Telegram did not accept the message', 502);
  return { ok: true };
});
route('POST', '/api/admin/telegram/remove', (ctx) => {
  requireAdmin(ctx);
  tx(() => { for (const k of ['tg_token', 'tg_bot', 'tg_chat', 'tg_chat_name']) setSetting(k, ''); });
  return tgStatus();
});

// ---------- customers ----------
route('GET', '/api/admin/users', (ctx) => {
  requireAdmin(ctx);
  const sp = ctx.url.searchParams;
  const q = String(sp.get('q') || '').trim();
  const page = clampInt(sp.get('page'), 1, 100000, 1);
  const where = q ? 'WHERE u.email LIKE ? OR CAST(u.id AS TEXT) = ? OR u.name LIKE ? OR u.username LIKE ?' : '';
  const args = q ? ['%' + q + '%', q, '%' + q + '%', '%' + q + '%'] : [];
  const total = get(`SELECT COUNT(*) AS n FROM users u ${where}`, ...args).n;
  const rows = all(`SELECT u.id, u.email, u.username, u.name, u.balance, u.blocked, u.created_at, (u.api_key_hash IS NOT NULL) AS api,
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
  const rows = all(`SELECT o.*, u.email, u.lang AS user_lang, pr.name AS provider_name FROM orders o JOIN users u ON u.id = o.user_id
                    LEFT JOIN providers pr ON pr.id = o.provider WHERE ${sql}
                    ORDER BY o.id DESC LIMIT 50 OFFSET ?`, ...args, (page - 1) * 50);
  return {
    total, page, pages: Math.max(1, Math.ceil(total / 50)),
    orders: rows.map((o) => ({
      id: o.id, email: o.email, lang: langOf(o.user_lang), userId: o.user_id, service: o.service_name, link: o.link, quantity: o.quantity,
      charge: o.charge, cost: o.cost, refunded: o.refunded, status: o.status, providerOrderId: o.provider_order_id,
      startCount: o.start_count, remains: o.remains, error: o.error, viaApi: !!o.via_api, createdAt: o.created_at,
      manual: !!o.manual, delivery: o.delivery || '', eta: o.eta || null, deliveredAt: o.delivered_at || null,
      comments: o.comments || '', provider: o.provider, providerName: o.provider_name || '', queuedAt: o.queued_at || null,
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
  if (!['review', 'submitting', 'queued', ...ACTIVE].includes(o.status)) throw new AppError('bad_state', 'Only active or review orders can be refunded here');
  const amount = tx(() => refundInTx(o.id, Number.MAX_SAFE_INTEGER, 'Refunded by support', 'canceled'));
  emailOrderFinished(o.id);
  return { refunded: amount };
});

// Orders waiting for your provider balance: send them all now ({ provider } for one provider only).
route('POST', '/api/admin/orders/send-queued', async (ctx) => {
  requireAdmin(ctx);
  const pid = parseInt(ctx.body.provider, 10) || undefined;
  return sendQueued({ providerId: pid });
});

route('POST', '/api/admin/orders/:id/send', async (ctx, p) => {
  requireAdmin(ctx);
  const o = adminOrder(parseInt(p.id, 10));
  if (o.status !== 'queued') throw new AppError('bad_state', 'This order is not waiting for balance');
  await sendQueued({ orderId: o.id });
  const after = adminOrder(o.id);
  return { status: after.status, error: after.error };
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
  const u = get('SELECT email, lang FROM users WHERE id = ?', o.user_id);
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
  const u = get('SELECT email, lang FROM users WHERE id = ?', o.user_id);
  if (u) emails.manualScheduled(adminOrder(o.id), u);
  return { ok: true };
});

// ---------- payment methods ----------
function adminMethod(m) {
  const opts = gatewayOpts(m);
  return {
    gateway: m.gateway || '', keyHint: m.gateway_key ? '••••' + m.gateway_key.slice(-4) : '', keyTest: String(m.gateway_key || '').startsWith('test_'),
    fees: opts.fees || 'customer', payerFee: opts.payerFee !== false,
    id: m.id, name: m.name, details: m.details || '', instructions: m.instructions || '', referenceLabel: m.reference_label || '',
    instructionsAr: m.instructions_ar || '', referenceLabelAr: m.reference_label_ar || '',
    minAmount: m.min_amount, bonusPercent: m.bonus_percent, localCurrency: m.local_currency || '', localRate: m.local_rate,
    enabled: !!m.enabled, sort: m.sort,
  };
}
function methodFields(b, old) {
  const name = str(cleanText(b.name), 60);
  if (name.length < 2) throw new AppError('bad_name', 'Write the method name');
  // Automatic gateways: their key (kept if left empty when editing) and who pays the gateway fees.
  const gateway = old ? old.gateway || null : GATEWAYS[b.gateway] ? b.gateway : null;
  let gatewayKey = null, gatewayOpts = null;
  if (gateway) {
    const typed = String(b.gatewayKey ?? '').trim();
    gatewayKey = typed || (old ? old.gateway_key : null);
    if (!gatewayKey) throw new AppError('bad_key', 'Paste the secret key');
    if (typed && (typed.length > 300 || /\s/.test(typed))) throw new AppError('bad_key', 'This key looks wrong: copy it again');
    gatewayOpts = JSON.stringify(gateway === 'chargily'
      ? { fees: ['customer', 'merchant', 'split'].includes(b.fees) ? b.fees : 'customer' }
      : { payerFee: b.payerFee === undefined ? true : truthy(b.payerFee) });
    if (gateway === 'chargily') {
      if (typed && !/^(test|live)_sk_\S+$/.test(typed)) throw new AppError('bad_chargily_key', 'Paste the secret key (live_sk_… or test_sk_…)');
      b.localCurrency = 'DZD';
      if (!(Number(b.localRate) > 0)) throw new AppError('bad_rate', 'Enter the exchange rate for the local currency');
    } else {
      b.localCurrency = ''; // OxaPay takes the store currency
    }
  }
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
    instructionsAr: String(b.instructionsAr ?? '').replace(/\r\n?/g, '\n').trim().slice(0, 2000) || null,
    referenceLabelAr: str(cleanText(b.referenceLabelAr), 60) || null,
    minAmount, bonus: Math.round(bonus * 100) / 100, localCurrency, localRate,
    enabled: b.enabled === undefined ? 1 : truthy(b.enabled) ? 1 : 0,
    sort: clampInt(b.sort, -1000, 1000, 0),
    gateway, gatewayKey, gatewayOpts,
  };
}

route('GET', '/api/admin/payment-methods', (ctx) => {
  requireAdmin(ctx);
  return { methods: all('SELECT * FROM payment_methods ORDER BY sort, id').map(adminMethod) };
});

route('POST', '/api/admin/payment-methods', (ctx) => {
  requireAdmin(ctx);
  const f = methodFields(ctx.body, null);
  const r = run(`INSERT INTO payment_methods (name, details, instructions, reference_label, instructions_ar, reference_label_ar,
                   min_amount, bonus_percent, local_currency, local_rate, enabled, sort, gateway, gateway_key, gateway_opts, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    f.name, f.details, f.instructions, f.referenceLabel, f.instructionsAr, f.referenceLabelAr,
    f.minAmount, f.bonus, f.localCurrency, f.localRate, f.enabled, f.sort, f.gateway, f.gatewayKey, f.gatewayOpts, now());
  return { method: adminMethod(get('SELECT * FROM payment_methods WHERE id = ?', Number(r.lastInsertRowid))) };
});

route('POST', '/api/admin/payment-methods/:id', (ctx, p) => {
  requireAdmin(ctx);
  const m = get('SELECT * FROM payment_methods WHERE id = ?', parseInt(p.id, 10));
  if (!m) throw new AppError('not_found', 'Method not found', 404);
  const f = methodFields(ctx.body, m);
  run(`UPDATE payment_methods SET name = ?, details = ?, instructions = ?, reference_label = ?, instructions_ar = ?, reference_label_ar = ?,
       min_amount = ?, bonus_percent = ?, local_currency = ?, local_rate = ?, enabled = ?, sort = ?, gateway_key = ?, gateway_opts = ? WHERE id = ?`,
    f.name, f.details, f.instructions, f.referenceLabel, f.instructionsAr, f.referenceLabelAr,
    f.minAmount, f.bonus, f.localCurrency, f.localRate, f.enabled, f.sort, f.gatewayKey, f.gatewayOpts, m.id);
  return { method: adminMethod(get('SELECT * FROM payment_methods WHERE id = ?', m.id)) };
});

route('POST', '/api/admin/payment-methods/:id/delete', (ctx, p) => {
  requireAdmin(ctx);
  const r = run('DELETE FROM payment_methods WHERE id = ?', parseInt(p.id, 10));
  if (!r.changes) throw new AppError('not_found', 'Method not found', 404);
  return { ok: true };
});

// ---------- deposits ----------
// Adds a deposit to the customer's wallet, with its bonus and the referral commission, in one transaction.
// `from`: the statuses it may still have, so the same payment is never added twice. Returns null if already handled.
function creditDeposit(id, from, override = null) {
  return tx(() => {
    const d = get('SELECT * FROM deposits WHERE id = ?', id);
    if (!d || !from.includes(d.status)) return null;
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
}

route('GET', '/api/admin/deposits', (ctx) => {
  requireAdmin(ctx);
  const sp = ctx.url.searchParams;
  const status = String(sp.get('status') || '');
  const page = clampInt(sp.get('page'), 1, 100000, 1);
  const where = status === 'auto' ? 'WHERE d.gateway IS NOT NULL' : status ? 'WHERE d.status = ?' : '';
  const args = status && status !== 'auto' ? [status] : [];
  const total = get(`SELECT COUNT(*) AS n FROM deposits d ${where}`, ...args).n;
  const rows = all(`SELECT d.*, u.email, u.lang AS user_lang, p.created_at AS proof_at, p.size AS proof_size
                    FROM deposits d JOIN users u ON u.id = d.user_id LEFT JOIN deposit_proofs p ON p.deposit_id = d.id ${where}
                    ORDER BY (d.status = 'pending') DESC, d.id DESC LIMIT 50 OFFSET ?`, ...args, (page - 1) * 50);
  return {
    total, page, pages: Math.max(1, Math.ceil(total / 50)),
    deposits: rows.map((d) => ({
      ...publicDeposit(d), email: d.email, lang: langOf(d.user_lang), userId: d.user_id, customerNote: d.note || '', bonusPercent: d.bonus_percent,
      proofSize: d.proof_size || 0, gateway: d.gateway || '', gatewayRef: d.gateway_ref || '', gatewayNote: d.gateway ? d.admin_note || '' : '',
    })),
  };
});

// Ask the gateway about an automatic payment now.
route('POST', '/api/admin/deposits/:id/check', async (ctx, p) => {
  requireAdmin(ctx);
  const d = get('SELECT * FROM deposits WHERE id = ?', parseInt(p.id, 10));
  if (!d) throw new AppError('not_found', 'Deposit not found', 404);
  if (!d.gateway) throw new AppError('bad_state', 'This payment is confirmed by you, not by a gateway');
  if (['waiting', 'expired', 'failed'].includes(d.status)) {
    try { await checkGatewayDeposit(d); } catch (e) { throw new AppError('gateway', `The gateway did not answer: ${e.message}`, 502); }
  }
  return { deposit: publicDeposit(depositById(d.id)) };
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
  const d0 = get('SELECT * FROM deposits WHERE id = ?', id);
  if (!d0) throw new AppError('not_found', 'Deposit not found', 404);
  // Automatic payments are added by themselves; you can still add one by hand (e.g. the customer paid a bit less).
  const result = creditDeposit(id, d0.gateway ? ['waiting', 'expired', 'failed'] : ['pending'], override);
  if (!result) throw new AppError('bad_state', 'This deposit was already handled');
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
  const u = get('SELECT email, lang FROM users WHERE id = ?', d.user_id);
  if (u) emails.depositRejected(u, get('SELECT * FROM deposits WHERE id = ?', d.id));
  return { ok: true };
});

// ---------- support ----------
const lastSupportEmail = new Map();
function adminTicketRow(t) {
  const last = get('SELECT sender, body, created_at FROM ticket_messages WHERE ticket_id = ? ORDER BY id DESC LIMIT 1', t.id);
  return {
    id: t.id, subject: t.subject, status: t.status, unread: t.admin_unread, updated_at: t.updated_at, created_at: t.created_at,
    userId: t.user_id, email: t.email, lang: langOf(t.user_lang),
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
  const rows = all(`SELECT t.*, u.email, u.lang AS user_lang FROM tickets t JOIN users u ON u.id = t.user_id WHERE ${sql}
                    ORDER BY (t.admin_unread > 0) DESC, t.updated_at DESC LIMIT 50 OFFSET ?`, ...args, (page - 1) * 50);
  return { total, page, pages: Math.max(1, Math.ceil(total / 50)), tickets: rows.map(adminTicketRow) };
});

route('GET', '/api/admin/tickets/:id', (ctx, p) => {
  requireAdmin(ctx);
  const t = get('SELECT t.*, u.email, u.lang AS user_lang FROM tickets t JOIN users u ON u.id = t.user_id WHERE t.id = ?', parseInt(p.id, 10));
  if (!t) throw new AppError('not_found', 'Conversation not found', 404);
  if (t.admin_unread) run('UPDATE tickets SET admin_unread = 0 WHERE id = ?', t.id);
  const u = get('SELECT id, email, name, balance, created_at, lang FROM users WHERE id = ?', t.user_id);
  const orders = all('SELECT id, service_name, status, charge, created_at FROM orders WHERE user_id = ? ORDER BY id DESC LIMIT 5', t.user_id);
  return { ticket: { ...adminTicketRow(t), unread: 0 }, messages: messagesOf(t.id), user: u, orders };
});

function adminSend(ticket, body) {
  const t = now();
  tx(() => {
    run(`INSERT INTO ticket_messages (ticket_id, sender, body, created_at) VALUES (?, 'admin', ?, ?)`, ticket.id, body, t);
    run(`UPDATE tickets SET status = 'answered', user_unread = user_unread + 1, admin_unread = 0, updated_at = ? WHERE id = ?`, t, ticket.id);
  });
  const u = get('SELECT email, lang FROM users WHERE id = ?', ticket.user_id);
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
  announcement_ar: (v) => str(v, 300),
  default_margin: (v) => {
    const n = Number(v);
    if (!Number.isFinite(n) || n < 0 || n > 1000) throw new AppError('bad_margin', 'Default margin must be between 0 and 1000%');
    return Math.round(n * 100) / 100;
  },
  auto_enable_new: (v) => truthy(v),
  queue_when_no_funds: (v) => truthy(v),
  auto_send_queue: (v) => truthy(v),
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
  // Google Search Console "HTML tag": the whole <meta …> tag or only its content value.
  google_verification: (v) => {
    const raw = String(v ?? '').trim();
    if (!raw) return '';
    const m = /content\s*=\s*["']([^"']+)["']/i.exec(raw);
    const code = (m ? m[1] : raw).trim();
    if (!/^[A-Za-z0-9_-]{10,100}$/.test(code)) {
      throw new AppError('bad_verification', 'Paste the HTML tag from Search Console, or only the value inside content="…"');
    }
    return code;
  },
};

route('GET', '/api/admin/settings', (ctx) => {
  requireAdmin(ctx);
  const out = {};
  for (const k of Object.keys(SETTING_RULES)) out[k] = settings[k];
  return {
    settings: out,
    info: {
      providers: providers().map((x) => ({ id: x.id, name: x.name, ready: providerReady(x), enabled: !!x.enabled })),
      providerConfigured: providers().some(providerReady),
      telegram: tgStatus(),
      email: { enabled: EMAIL_ENABLED, provider: EMAIL_PROVIDER, from: EMAIL_FROM, hasKey: !!EMAIL_PROVIDER, status: emailStatus },
      google: googleStatus(ctx),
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

// ---------- Google: page titles, blog (both languages) ----------
// fullPath includes /ar/ for Arabic pages.
function seoPageInfo(fullPath, g, m) {
  const o = seoOverrides().get(fullPath);
  const lang = pathLang(fullPath);
  return {
    path: fullPath,
    lang,
    kind: g ? 'category' : 'page',
    name: g ? (lang === 'ar' ? g.nameAr : g.name) : null,
    services: g ? g.items.length : null,
    defaults: pageDefaults(stripLang(fullPath), g, m, lang),
    custom: o && (o.title || o.description || o.h1 || o.intro) ? { title: o.title || '', description: o.description || '', h1: o.h1 || '', intro: o.intro || '' } : null,
    hidden: pageHidden(fullPath, g),
    hiddenDefault: hiddenByDefault(fullPath, g),
  };
}
function adminPost(p, withBody) {
  return {
    id: p.id, slug: p.slug, title: p.title, description: p.description || '', published: !!p.published, lang: p.lang,
    createdAt: p.created_at, updatedAt: p.updated_at, publishedAt: p.published_at || null,
    words: wordCount(p.body), path: langPath('/blog/' + p.slug, p.lang),
    ...(withBody ? { body: p.body } : {}),
  };
}
function seoPagesFor(lang, m) {
  return [
    ...FIXED_PAGES.map((p) => seoPageInfo(langPath(p, lang), null, m)),
    ...m.cats.map((g) => seoPageInfo(langPath(g.path, lang), g, m)),
  ];
}
route('GET', '/api/admin/seo', (ctx) => {
  requireAdmin(ctx);
  const m = site();
  return {
    siteUrl: siteBase(ctx),
    mainUrl: MAIN_URL,
    verification: settings.google_verification || '',
    pages: seoPagesFor('en', m),
    pagesAr: seoPagesFor('ar', m),
    posts: all('SELECT * FROM posts ORDER BY COALESCE(published_at, created_at) DESC, id DESC').map((x) => adminPost(x)),
  };
});
route('POST', '/api/admin/seo/page', (ctx) => {
  requireAdmin(ctx);
  const fullPath = String(ctx.body.path || '');
  const p = stripLang(fullPath);
  const m = site();
  const g = m.cats.find((x) => x.path === p) || null;
  if ((!g && !FIXED_PAGES.includes(p)) || langPath(p, pathLang(fullPath)) !== fullPath) throw new AppError('not_found', 'Page not found', 404);
  const f = {
    title: str(cleanText(ctx.body.title), 120),
    description: str(cleanText(ctx.body.description), 320),
    h1: str(cleanText(ctx.body.h1), 140),
    intro: str(cleanText(ctx.body.intro, true), 3000),
  };
  // Hide from Google: only stored when it differs from the automatic choice. Home pages are always shown.
  const isHome = p === '/';
  const hidden = isHome || !('hidden' in ctx.body) || truthy(ctx.body.hidden) === hiddenByDefault(fullPath, g) ? null : truthy(ctx.body.hidden) ? 1 : 0;
  if (!f.title && !f.description && !f.h1 && !f.intro && hidden === null) {
    run('DELETE FROM seo_pages WHERE path = ?', fullPath);
  } else {
    run(`INSERT INTO seo_pages (path, title, description, h1, intro, hidden, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(path) DO UPDATE SET title = excluded.title, description = excluded.description, h1 = excluded.h1,
                                         intro = excluded.intro, hidden = excluded.hidden, updated_at = excluded.updated_at`,
      fullPath, f.title || null, f.description || null, f.h1 || null, f.intro || null, hidden, now());
  }
  seoCache = null;
  return { page: seoPageInfo(fullPath, g, m) };
});

function postFields(b) {
  const title = str(cleanText(b.title), 140);
  if (title.length < 3) throw new AppError('bad_title', 'Write the article title');
  const slug = slugify(String(b.slug || '').trim() || title).slice(0, 80).replace(/-+$/, '');
  if (!slug) throw new AppError('bad_slug', 'Write the article address in English letters or numbers');
  const body = cleanText(b.body, true).slice(0, 60000);
  return { title, slug, description: str(cleanText(b.description), 320), body, published: truthy(b.published) ? 1 : 0, lang: langOf(b.lang) };
}
// Several articles in one text (a .md file): each starts with its details between two lines of ---
//   ---
//   title: ...
//   slug: english-address
//   description: ...
//   lang: ar
//   ---
//   The article in Markdown...
function parseArticles(text) {
  const src = String(text || '').replace(/\r\n?/g, '\n').replace(/^\uFEFF/, '');
  const re = /^---[ \t]*\n((?:[ \t]*[A-Za-z_]+[ \t]*:[^\n]*\n)+?)---[ \t]*(?:\n|$)/gm;
  const heads = [];
  let m;
  while ((m = re.exec(src))) heads.push({ start: m.index, end: re.lastIndex, meta: m[1] });
  return heads.map((h, i) => {
    const meta = {};
    for (const line of h.meta.split('\n')) {
      const kv = /^\s*([A-Za-z_]+)\s*:\s*(.*)$/.exec(line);
      if (kv) meta[kv[1].toLowerCase()] = kv[2].trim().replace(/^(["'])(.*)\1$/, '$2');
    }
    return { meta, body: src.slice(h.end, i + 1 < heads.length ? heads[i + 1].start : src.length).trim() };
  });
}
route('POST', '/api/admin/posts/import', (ctx) => {
  requireAdmin(ctx);
  const articles = parseArticles(ctx.body.text);
  if (!articles.length) throw new AppError('no_articles', 'No articles found. Each article starts with its title and address between two lines of ---');
  if (articles.length > 60) throw new AppError('too_many', 'Import up to 60 articles at a time');
  const created = [];
  const skipped = [];
  const t = now();
  tx(() => {
    for (const a of articles) {
      const lang = ['ar', 'en'].includes(a.meta.lang) ? a.meta.lang : /[\u0600-\u06FF]/.test(a.meta.title || '') ? 'ar' : 'en';
      const published = a.meta.published !== undefined ? /^(?:yes|true|1|on|نعم)$/i.test(a.meta.published) : truthy(ctx.body.publish);
      let f;
      try {
        f = postFields({ title: a.meta.title, slug: a.meta.slug, description: a.meta.description, body: a.body, published, lang });
      } catch (e) {
        skipped.push({ title: a.meta.title || '', slug: a.meta.slug || '', reason: e.code || 'invalid', message: e.message });
        continue;
      }
      if (f.body.length < 50) {
        skipped.push({ title: f.title, slug: f.slug, reason: 'empty', message: 'The article has no text' });
        continue;
      }
      if (get('SELECT 1 AS x FROM posts WHERE slug = ?', f.slug)) {
        skipped.push({ title: f.title, slug: f.slug, reason: 'exists', message: 'Another article already uses this address' });
        continue;
      }
      run('DELETE FROM redirects WHERE from_path = ?', langPath('/blog/' + f.slug, f.lang));
      const r = run(`INSERT INTO posts (slug, title, description, body, published, lang, created_at, updated_at, published_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, f.slug, f.title, f.description || null, f.body, f.published, f.lang, t, t, f.published ? t : null);
      created.push({ id: Number(r.lastInsertRowid), title: f.title, path: langPath('/blog/' + f.slug, f.lang), published: !!f.published });
    }
  });
  return { created, skipped };
}, { bodyLimit: 2 * 1024 * 1024 });

route('GET', '/api/admin/posts/:id', (ctx, p) => {
  requireAdmin(ctx);
  const post = get('SELECT * FROM posts WHERE id = ?', parseInt(p.id, 10));
  if (!post) throw new AppError('not_found', 'Article not found', 404);
  return { post: adminPost(post, true) };
});
route('POST', '/api/admin/posts', (ctx) => {
  requireAdmin(ctx);
  const f = postFields(ctx.body);
  if (get('SELECT 1 AS x FROM posts WHERE slug = ?', f.slug)) throw new AppError('slug_taken', 'Another article already uses this address');
  const t = now();
  const r = tx(() => {
    run('DELETE FROM redirects WHERE from_path = ?', langPath('/blog/' + f.slug, f.lang)); // the address is in use again
    return run(`INSERT INTO posts (slug, title, description, body, published, lang, created_at, updated_at, published_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, f.slug, f.title, f.description || null, f.body, f.published, f.lang, t, t, f.published ? t : null);
  });
  return { post: adminPost(get('SELECT * FROM posts WHERE id = ?', Number(r.lastInsertRowid)), true) };
});
route('POST', '/api/admin/posts/:id', (ctx, p) => {
  requireAdmin(ctx);
  const post = get('SELECT * FROM posts WHERE id = ?', parseInt(p.id, 10));
  if (!post) throw new AppError('not_found', 'Article not found', 404);
  const f = postFields(ctx.body);
  if (f.slug !== post.slug && get('SELECT 1 AS x FROM posts WHERE slug = ? AND id != ?', f.slug, post.id)) {
    throw new AppError('slug_taken', 'Another article already uses this address');
  }
  const t = now();
  tx(() => {
    run(`UPDATE posts SET slug = ?, title = ?, description = ?, body = ?, published = ?, lang = ?, updated_at = ?,
         published_at = COALESCE(published_at, ?) WHERE id = ?`,
      f.slug, f.title, f.description || null, f.body, f.published, f.lang, t, f.published ? t : null, post.id);
    const from = langPath('/blog/' + post.slug, post.lang);
    const to = langPath('/blog/' + f.slug, f.lang);
    if (from !== to) {
      run('DELETE FROM redirects WHERE from_path = ?', to);
      if (post.published_at) {
        // Google may know the old address: send it on to the new one.
        run('UPDATE redirects SET to_path = ? WHERE to_path = ?', to, from);
        run(`INSERT INTO redirects (from_path, to_path, created_at) VALUES (?, ?, ?)
             ON CONFLICT(from_path) DO UPDATE SET to_path = excluded.to_path`, from, to, t);
      }
    }
  });
  return { post: adminPost(get('SELECT * FROM posts WHERE id = ?', post.id), true) };
});
route('POST', '/api/admin/posts/:id/delete', (ctx, p) => {
  requireAdmin(ctx);
  const post = get('SELECT * FROM posts WHERE id = ?', parseInt(p.id, 10));
  if (!post) throw new AppError('not_found', 'Article not found', 404);
  tx(() => {
    run('DELETE FROM posts WHERE id = ?', post.id);
    run('DELETE FROM redirects WHERE to_path = ?', langPath('/blog/' + post.slug, post.lang));
  });
  return { deleted: true };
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

    if (method === 'GET') {
      // One address for Google: send the Railway address, www. and http:// to PUBLIC_URL.
      // The admin panel and the API keep working on every address.
      if (!/^\/(api|auth|admin)(\/|$)/.test(p) && p !== '/health') {
        const main = mainAddressFor(ctx);
        if (main) return movedTo(ctx, main);
      }
      if (p === '/admin' || p === '/admin/') return sendPage(req, res, 'admin.html');
      if (p === '/health') return sendRaw(req, res, 200, 'ok', { 'Content-Type': 'text/plain' });
      if (p === '/robots.txt') return sendRaw(req, res, 200, robotsTxt(ctx), { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-cache' });
      if (p === '/sitemap.xml') return sendRaw(req, res, 200, sitemapXml(ctx), { 'Content-Type': 'application/xml; charset=utf-8', 'Cache-Control': 'no-cache' });
      if (p === '/favicon.svg') {
        return sendRaw(req, res, 200, FAVICON_SVG, {
          'Content-Type': 'image/svg+xml', 'Cache-Control': 'public, max-age=86400', 'Content-Security-Policy': "default-src 'none'",
        });
      }
      if (p === '/favicon.ico') return movedTo(ctx, '/favicon.svg');
      if (p === '/api/') return movedTo(ctx, '/api');
    }

    let match = null;
    for (const r of routes) {
      if (r.method !== method) continue;
      const m = r.re.exec(p);
      if (m) { match = { handler: r.handler, params: m.groups || {}, bodyLimit: r.bodyLimit, webhook: r.webhook, binary: r.binary }; break; }
    }
    if (!match) {
      if (p.startsWith('/api/') || method !== 'GET') return sendJson(ctx, 404, { error: 'not_found', message: 'Not found' });
      try {
        return servePage(ctx);
      } catch (e) {
        if (e instanceof AppError) throw e;
        console.error('Page failed:', req.url, e);
        return sendRaw(req, res, 500, '<!doctype html><meta charset="utf-8"><title>Error</title><p style="font-family:sans-serif;padding:24px">Something went wrong on our side. Please refresh the page.</p>',
          { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      }
    }

    if (limited('ip:' + ctx.ip, 600, 60)) throw new AppError('rate', 'Too many requests, slow down', 429);

    if (method === 'POST' && match.webhook) {
      ctx.rawBuf = await readBuffer(req, match.bodyLimit);
      try {
        const v = JSON.parse(ctx.rawBuf.toString('utf8'));
        ctx.body = v && typeof v === 'object' && !Array.isArray(v) ? v : {};
      } catch { ctx.body = {}; }
    } else if (method === 'POST' && match.binary) {
      requireAdmin(ctx); // checked before reading a big body
      if (!String(req.headers['content-type'] || '').toLowerCase().startsWith('application/octet-stream')) {
        throw new AppError('bad_request', 'File body required', 415);
      }
      const origin = req.headers.origin;
      if (origin) {
        let originHost = '';
        try { originHost = new URL(origin).host; } catch {}
        if (originHost !== (req.headers['x-forwarded-host'] || req.headers.host)) throw new AppError('forbidden', 'Cross-site request blocked', 403);
      }
      ctx.buf = await readBuffer(req, match.bodyLimit);
    } else if (method === 'POST') {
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
        // Big uploads (payment screenshots, articles): only from signed-in customers or the admin, checked before reading the body.
        if (!sessionFrom(ctx, 'sid') && !adminSignedIn(ctx)) throw new AppError('auth', 'Please log in', 401);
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
// Leftover backup copies from an interrupted download or restore.
for (const f of fs.readdirSync(DATA_DIR)) {
  if (/^(backup|restore-check)-\d+\.db$/.test(f)) fs.unlink(path.join(DATA_DIR, f), () => {});
}
// Just restored a backup: the admin who restored it stays signed in.
{
  const f = DB_FILE + '.restore-admin';
  if (fs.existsSync(f)) {
    try {
      const a = JSON.parse(fs.readFileSync(f, 'utf8'));
      if (a && /^[0-9a-f]{64}$/.test(a.token_hash) && a.expires_at > now()) {
        run('INSERT OR REPLACE INTO sessions (token_hash, user_id, is_admin, expires_at) VALUES (?, NULL, 1, ?)', a.token_hash, a.expires_at);
      }
    } catch {}
    fs.rmSync(f, { force: true });
  }
}

// Orders that were being sent when the server stopped: a human must check them.
const stuck = run(`UPDATE orders SET status = 'review', error = COALESCE(error, 'Server restarted while sending to provider'),
                   updated_at = ? WHERE status = 'submitting'`, now());
if (stuck.changes) {
  console.warn(`${stuck.changes} order(s) moved to review after restart`);
  notify(`⚠️ طلبات تحتاج مراجعتك بعد إعادة تشغيل الخادم: ${stuck.changes}`);
}

setInterval(pollOrders, POLL_SECONDS * 1000);
setInterval(() => syncAll().catch((e) => console.error('Scheduled sync failed:', e.message)), SYNC_HOURS * 3600 * 1000);
setInterval(() => checkAllBalances().catch((e) => console.error('Balance check failed:', e.message)), 10 * 60 * 1000);
setInterval(() => checkWaitingDeposits().catch((e) => console.error('Payment checks failed:', e.message)), Number(env.PAY_POLL_MS) || 60 * 1000);
setInterval(() => {
  run('DELETE FROM sessions WHERE expires_at < ?', now());
  run('DELETE FROM password_resets WHERE expires_at < ?', now());
  const t = Date.now();
  for (const [k, b] of buckets) if (b.reset < t) buckets.delete(k);
}, 3600 * 1000);

setTimeout(() => {
  for (const p of providers().filter((x) => x.enabled && providerReady(x))) {
    const count = get(`SELECT COUNT(*) AS n FROM services WHERE source = 'api' AND provider = ?`, p.id).n;
    const last = Number(p.last_sync || (p.from_env ? settings.last_sync : 0) || 0);
    if (!count || now() - last > SYNC_HOURS * 3600) {
      syncServices(p).catch((e) => console.error(`Startup sync failed (${p.name}):`, e.message));
    }
  }
  checkAllBalances().catch((e) => console.error('Balance check failed:', e.message));
  pollOrders();
}, 3000);

server.listen(PORT, () => {
  console.log(`Store running on port ${PORT}`);
  console.log(`  Database:  ${DB_FILE}`);
  console.log(`  Providers: ${providers().length ? providers().map((x) => `${x.name}${providerReady(x) ? '' : ' (no key)'}${x.enabled ? '' : ' (off)'}`).join(', ') : 'none yet — add one in the admin (Providers) or set PROVIDER_API_URL and PROVIDER_API_KEY'}`);
  console.log(`  Admin:     ${ADMIN_ENABLED ? 'enabled at /admin' : 'DISABLED — set ADMIN_PASSWORD (10+ characters)'}`);
  console.log(`  Telegram:  ${tgReady() ? 'alerts on' : 'alerts off'}`);
  console.log(`  Email:     ${EMAIL_ENABLED ? `on (${EMAIL_PROVIDER})` : EMAIL_PROVIDER ? 'key found but EMAIL_FROM is missing' : 'off'}`);
  console.log(`  Google:    ${googleOn() ? 'sign-in on' : 'off'}`);
  console.log(`  Address:   ${MAIN_URL || 'PUBLIC_URL not set — set it to your domain so Google sees one address'}`);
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
