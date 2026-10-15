// App downloads from both stores, saved a day at a time in app_store_daily (founder 2026-10-15: 'can i get stats of
// people downloading app' → 'build app card'). Google Play: the monthly install reports Play writes to its own
// storage bucket, read with the churpay-analytics service account ("View app information and download bulk reports").
// Apple: App Store Connect's daily sales reports, read with an API key (Sales role). Each store is optional: an
// unset store says what it needs instead of failing.
import zlib from "node:zlib";
import jwt from "jsonwebtoken";
import { db as defaultDb } from "./db.js";

const PLAY_DEVELOPER_ID = () => String(process.env.GOOGLE_PLAY_DEVELOPER_ID || "6209663821264792997").trim();
const PLAY_PACKAGE = () => String(process.env.GOOGLE_PLAY_PACKAGE || "com.churgroup.churpaydemo").trim();
const APPLE_APP_ID = () => String(process.env.APP_STORE_APP_ID || "6759453825").trim();

function decodeBase64Json(raw) {
  try { return JSON.parse(Buffer.from(String(raw || "").trim(), "base64").toString("utf8")); } catch { return null; }
}
// the same churpay-analytics account reads Google Analytics, so its key is reused
export function playServiceAccount(env = process.env) {
  const sa = decodeBase64Json(env.GOOGLE_PLAY_SERVICE_ACCOUNT_BASE64 || env.GOOGLE_ANALYTICS_SERVICE_ACCOUNT_BASE64);
  return sa?.client_email && sa?.private_key ? sa : null;
}
export function appleConfig(env = process.env) {
  const keyId = String(env.APP_STORE_CONNECT_KEY_ID || "").trim();
  const issuerId = String(env.APP_STORE_CONNECT_ISSUER_ID || "").trim();
  const vendor = String(env.APP_STORE_CONNECT_VENDOR_NUMBER || "").trim();
  let key = String(env.APP_STORE_CONNECT_KEY_BASE64 || "").trim();
  if (key) { try { key = Buffer.from(key, "base64").toString("utf8"); } catch { key = ""; } }
  const missing = [!keyId && "key ID", !issuerId && "issuer ID", !key.includes("PRIVATE KEY") && "key file", !vendor && "vendor number"].filter(Boolean);
  return { keyId, issuerId, vendor, key, missing };
}

// ---- Google Play ------------------------------------------------------------------------------------------------
async function googleToken(sa, scope, fetchImpl) {
  const now = Math.floor(Date.now() / 1000);
  const assertion = jwt.sign({ iss: sa.client_email, scope, aud: "https://oauth2.googleapis.com/token", iat: now, exp: now + 3600 }, sa.private_key, { algorithm: "RS256" });
  const res = await fetchImpl("https://oauth2.googleapis.com/token", { method: "POST", headers: { "Content-Type": "application/x-www-form-urlencoded" }, body: new URLSearchParams({ grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer", assertion }) });
  const data = await res.json().catch(() => ({}));
  if (!res.ok || !data.access_token) throw new Error(`Google refused the key: ${data.error_description || data.error || res.status}`);
  return data.access_token;
}

/** Play's report files are UTF-16 CSV with a byte-order mark; a few are plain UTF-8. */
export function decodeReport(buf) {
  if (buf.length >= 2 && buf[0] === 0xff && buf[1] === 0xfe) return buf.subarray(2).toString("utf16le");
  if (buf.length >= 3 && buf[0] === 0xef && buf[1] === 0xbb && buf[2] === 0xbf) return buf.subarray(3).toString("utf8");
  return buf.toString("utf8");
}

function csvRows(text) {
  const rows = []; let row = [], cell = "", quoted = false;
  for (let i = 0; i < text.length; i += 1) {
    const c = text[i];
    if (quoted) {
      if (c === '"' && text[i + 1] === '"') { cell += '"'; i += 1; } else if (c === '"') quoted = false; else cell += c;
    } else if (c === '"') quoted = true;
    else if (c === ",") { row.push(cell); cell = ""; }
    else if (c === "\n" || c === "\r") { if (c === "\r" && text[i + 1] === "\n") i += 1; row.push(cell); if (row.some((v) => v !== "")) rows.push(row); row = []; cell = ""; }
    else cell += c;
  }
  row.push(cell); if (row.some((v) => v !== "")) rows.push(row);
  return rows;
}

/** One month's Play overview report → a row a day. */
export function parsePlayInstalls(text) {
  const [head, ...rows] = csvRows(text);
  if (!head) return [];
  const col = (name) => head.findIndex((h) => h.trim().toLowerCase() === name);
  const at = { day: col("date"), installs: col("daily device installs"), uninstalls: col("daily device uninstalls"), updates: col("daily device upgrades"), active: col("active device installs") };
  if (at.day < 0) return [];
  const n = (r, i) => (i >= 0 ? Number(String(r[i] || "0").replace(/[^\d-]/g, "")) || 0 : 0);
  return rows.filter((r) => /^\d{4}-\d{2}-\d{2}$/.test(String(r[at.day] || "").trim())).map((r) => ({
    day: r[at.day].trim(), downloads: n(r, at.installs), uninstalls: n(r, at.uninstalls), updates: n(r, at.updates), activeDevices: at.active >= 0 ? n(r, at.active) : null,
  }));
}

const monthKey = (d) => `${d.getUTCFullYear()}${String(d.getUTCMonth() + 1).padStart(2, "0")}`;

async function syncPlay({ db, fetchImpl, months }) {
  const sa = playServiceAccount();
  if (!sa) throw new Error("Google Play is not connected: the churpay-analytics key is not on the server.");
  const token = await googleToken(sa, "https://www.googleapis.com/auth/devstorage.read_only", fetchImpl);
  const bucket = `pubsite_prod_${PLAY_DEVELOPER_ID()}`;
  let saved = 0;
  for (let back = months - 1; back >= 0; back -= 1) {
    const d = new Date(); d.setUTCDate(1); d.setUTCMonth(d.getUTCMonth() - back);
    const name = `stats/installs/installs_${PLAY_PACKAGE()}_${monthKey(d)}_overview.csv`;
    const res = await fetchImpl(`https://storage.googleapis.com/storage/v1/b/${bucket}/o/${encodeURIComponent(name)}?alt=media`, { headers: { Authorization: `Bearer ${token}` } });
    if (res.status === 404) continue; // that month has no report (before the app was listed, or not written yet)
    if (!res.ok) {
      const body = await res.json().catch(() => ({}));
      throw new Error(res.status === 403
        ? "Google Play has not given the churpay-analytics account the reports yet (Play Console › Users and permissions › View app information and download bulk reports). It can take up to a day."
        : `Google Play reports: ${body.error?.message || res.status}`);
    }
    for (const r of parsePlayInstalls(decodeReport(Buffer.from(await res.arrayBuffer())))) {
      await db.none(
        `insert into app_store_daily (day, store, downloads, uninstalls, updates, active_devices, fetched_at) values ($1, 'PLAY', $2, $3, $4, $5, now())
         on conflict (day, store) do update set downloads = excluded.downloads, uninstalls = excluded.uninstalls, updates = excluded.updates, active_devices = excluded.active_devices, fetched_at = now()`,
        [r.day, r.downloads, r.uninstalls, r.updates, r.activeDevices]
      );
      saved += 1;
    }
  }
  return saved;
}

// ---- App Store ----------------------------------------------------------------------------------------------------
/** One day's Apple sales summary (tab separated) → downloads, redownloads and updates of our app. */
export function parseAppleSales(text, appId = APPLE_APP_ID()) {
  const lines = String(text || "").split(/\r?\n/).filter(Boolean);
  const head = (lines.shift() || "").split("\t").map((h) => h.trim().toLowerCase());
  const at = { type: head.indexOf("product type identifier"), units: head.indexOf("units"), app: head.indexOf("apple identifier") };
  const out = { downloads: 0, redownloads: 0, updates: 0 };
  if (at.type < 0 || at.units < 0) return out;
  for (const line of lines) {
    const c = line.split("\t");
    if (at.app >= 0 && appId && String(c[at.app] || "").trim() !== appId) continue;
    const type = String(c[at.type] || "").trim().toUpperCase(), units = Math.round(Number(c[at.units]) || 0);
    // 1 / 1F / 1T: a first download; 3…: downloaded again; 7…: an update (Apple's product type identifiers)
    if (/^1[FT]?$/.test(type)) out.downloads += units;
    else if (/^3[FT]?$/.test(type)) out.redownloads += units;
    else if (/^7[FT]?$/.test(type)) out.updates += units;
  }
  return out;
}

function appleToken(cfg) {
  const now = Math.floor(Date.now() / 1000);
  return jwt.sign({ iss: cfg.issuerId, iat: now, exp: now + 15 * 60, aud: "appstoreconnect-v1" }, cfg.key, { algorithm: "ES256", keyid: cfg.keyId, header: { typ: "JWT" } });
}

const ymd = (d) => d.toISOString().slice(0, 10);

async function syncApple({ db, fetchImpl, days }) {
  const cfg = appleConfig();
  if (cfg.missing.length) throw new Error(`App Store is not connected yet: the ${cfg.missing.join(", ")} ${cfg.missing.length === 1 ? "is" : "are"} missing on the server.`);
  // the last three days are read again (Apple adds late downloads); older days only when they are missing
  const have = new Set((await db.any(`select day::text as day from app_store_daily where store = 'APP_STORE' and day >= current_date - $1::int`, [days])).map((r) => r.day));
  const wanted = [];
  for (let back = 1; back <= days; back += 1) {
    const d = new Date(Date.now() - back * 864e5); const key = ymd(d);
    if (back <= 3 || !have.has(key)) wanted.push(key);
  }
  let saved = 0;
  for (const day of wanted.slice(0, 60)) {
    const q = new URLSearchParams({ "filter[frequency]": "DAILY", "filter[reportType]": "SALES", "filter[reportSubType]": "SUMMARY", "filter[vendorNumber]": cfg.vendor, "filter[reportDate]": day, "filter[version]": "1_0" });
    const res = await fetchImpl(`https://api.appstoreconnect.apple.com/v1/salesReports?${q}`, { headers: { Authorization: `Bearer ${appleToken(cfg)}`, Accept: "application/a-gzip" } });
    let counts = { downloads: 0, redownloads: 0, updates: 0 };
    if (res.status === 404) {
      // no sales that day, or the day is not ready yet: only a day Apple has finished is saved as zero
      if (day >= ymd(new Date(Date.now() - 2 * 864e5))) continue;
    } else if (!res.ok) {
      const body = await res.json().catch(() => ({}));
      const msg = body.errors?.[0]?.detail || body.errors?.[0]?.title || res.status;
      throw new Error(res.status === 401 || res.status === 403 ? `App Store Connect refused the key (${msg}). The key needs the Sales role.` : `App Store sales report: ${msg}`);
    } else {
      counts = parseAppleSales(zlib.gunzipSync(Buffer.from(await res.arrayBuffer())).toString("utf8"));
    }
    await db.none(
      `insert into app_store_daily (day, store, downloads, redownloads, updates, fetched_at) values ($1, 'APP_STORE', $2, $3, $4, now())
       on conflict (day, store) do update set downloads = excluded.downloads, redownloads = excluded.redownloads, updates = excluded.updates, fetched_at = now()`,
      [day, counts.downloads, counts.redownloads, counts.updates]
    );
    saved += 1;
  }
  return saved;
}

async function recordSync(db, store, error) {
  await db.none(
    `insert into app_store_sync (store, last_try_at, last_ok_at, last_error) values ($1, now(), case when $2::text is null then now() end, $2)
     on conflict (store) do update set last_try_at = now(), last_ok_at = case when $2::text is null then now() else app_store_sync.last_ok_at end, last_error = $2`,
    [store, error || null]
  );
}

/** Read both stores into app_store_daily. Runs every six hours; the first run fills the last months. */
export async function runAppStoreStats({ db = defaultDb, fetchImpl = fetch, playMonths = null, appleDays = 120 } = {}) {
  const result = {};
  // the first read goes back to the app's first month on Play (March 2026); after that the last two months
  if (!playMonths) playMonths = (await db.oneOrNone(`select 1 from app_store_daily where store = 'PLAY' limit 1`)) ? 2 : 9;
  for (const [store, job] of [["PLAY", () => syncPlay({ db, fetchImpl, months: playMonths })], ["APP_STORE", () => syncApple({ db, fetchImpl, days: appleDays })]]) {
    try { result[store] = { saved: await job() }; await recordSync(db, store, null); }
    catch (err) { result[store] = { error: err?.message || String(err) }; await recordSync(db, store, result[store].error).catch(() => {}); }
  }
  return result;
}
