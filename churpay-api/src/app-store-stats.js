// App downloads from both stores, saved a day at a time in app_store_daily (founder 2026-10-15: 'can i get stats of
// people downloading app' → 'build app card'). Google Play: the monthly install reports Play writes to its own
// storage bucket, read with the churpay-analytics service account ("View app information and download bulk reports").
// Apple: App Store Connect's analytics reports ("App Downloads Standard"), read with an API key. Apple's sales reports
// answered "no sales" for every day although Analytics showed downloads, so the analytics reports are used; the
// founder switched them on 2026-10-15 (a one-time snapshot for the history and an ongoing daily report). Each store is optional: an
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
  const missing = [!keyId && "key ID", !issuerId && "issuer ID", !key.includes("PRIVATE KEY") && "key file"].filter(Boolean);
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
/** An "App Downloads Standard" file (tab separated) → per day: first downloads, redownloads and updates of our app. */
export function parseAppleDownloads(text, appId = APPLE_APP_ID()) {
  const lines = String(text || "").split(/\r?\n/).filter(Boolean);
  const head = (lines.shift() || "").split("\t").map((h) => h.trim().replace(/^"|"$/g, "").toLowerCase());
  const at = { day: head.indexOf("date"), type: head.indexOf("download type"), count: head.indexOf("counts"), app: head.indexOf("app apple identifier") };
  const days = new Map();
  if (at.day < 0 || at.type < 0 || at.count < 0) return days;
  for (const line of lines) {
    const c = line.split("\t").map((v) => v.trim().replace(/^"|"$/g, ""));
    if (at.app >= 0 && appId && c[at.app] && c[at.app] !== appId) continue;
    const day = String(c[at.day] || "").slice(0, 10); if (!/^\d{4}-\d{2}-\d{2}$/.test(day)) continue;
    const type = String(c[at.type] || "").toLowerCase(), n = Math.round(Number(c[at.count]) || 0);
    const d = days.get(day) || { downloads: 0, redownloads: 0, updates: 0 };
    if (type.startsWith("first")) d.downloads += n;
    else if (type.startsWith("redownload")) d.redownloads += n;
    else if (type.includes("update")) d.updates += n;
    days.set(day, d);
  }
  return days;
}

function appleToken(cfg) {
  const now = Math.floor(Date.now() / 1000);
  return jwt.sign({ iss: cfg.issuerId, iat: now, exp: now + 15 * 60, aud: "appstoreconnect-v1" }, cfg.key, { algorithm: "ES256", keyid: cfg.keyId, header: { typ: "JWT" } });
}

async function syncApple({ db, fetchImpl }) {
  const cfg = appleConfig();
  if (cfg.missing.length) throw new Error(`App Store is not connected yet: the ${cfg.missing.join(", ")} ${cfg.missing.length === 1 ? "is" : "are"} missing on the server.`);
  const api = async (path) => {
    const res = await fetchImpl(path.startsWith("http") ? path : `https://api.appstoreconnect.apple.com${path}`, { headers: { Authorization: `Bearer ${appleToken(cfg)}` } });
    const body = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(`App Store Connect: ${body.errors?.[0]?.detail || body.errors?.[0]?.title || res.status}`);
    return body;
  };
  const all = async (path) => { const out = []; let next = path; while (next) { const page = await api(next); out.push(...(page.data || [])); next = page.links?.next || null; } return out; };
  const requests = await all(`/v1/apps/${APPLE_APP_ID()}/analyticsReportRequests`);
  if (!requests.length) throw new Error("App Store analytics reports are not switched on for ChurPay.");
  const seen = new Set((await db.any(`select instance_id from app_store_report_instances`)).map((r) => r.instance_id));
  let saved = 0, instances = 0;
  for (const request of requests) {
    const reports = (await all(`/v1/analyticsReportRequests/${request.id}/reports?filter[category]=COMMERCE`)).filter((r) => /app downloads standard/i.test(r.attributes?.name || ""));
    for (const report of reports) {
      for (const inst of await all(`/v1/analyticsReports/${report.id}/instances?filter[granularity]=DAILY&limit=200`)) {
        instances += 1;
        if (seen.has(inst.id)) continue;
        const days = new Map();
        for (const seg of await all(`/v1/analyticsReportInstances/${inst.id}/segments`)) {
          const res = await fetchImpl(seg.attributes.url);
          if (!res.ok) throw new Error(`App Store report file: ${res.status}`);
          const buf = Buffer.from(await res.arrayBuffer());
          const text = buf[0] === 0x1f && buf[1] === 0x8b ? zlib.gunzipSync(buf).toString("utf8") : buf.toString("utf8");
          for (const [day, d] of parseAppleDownloads(text)) {
            const t = days.get(day) || { downloads: 0, redownloads: 0, updates: 0 };
            t.downloads += d.downloads; t.redownloads += d.redownloads; t.updates += d.updates; days.set(day, t);
          }
        }
        // a day's numbers come whole from one report file: the snapshot and the daily report agree, the newer one stays
        for (const [day, d] of days) {
          await db.none(
            `insert into app_store_daily (day, store, downloads, redownloads, updates, fetched_at) values ($1, 'APP_STORE', $2, $3, $4, now())
             on conflict (day, store) do update set downloads = excluded.downloads, redownloads = excluded.redownloads, updates = excluded.updates, fetched_at = now()`,
            [day, d.downloads, d.redownloads, d.updates]
          );
          saved += 1;
        }
        await db.none(`insert into app_store_report_instances (instance_id, processing_date, days) values ($1, $2, $3) on conflict (instance_id) do nothing`, [inst.id, inst.attributes?.processingDate || null, days.size]);
      }
    }
  }
  if (!instances) throw new Error("Apple is preparing the first reports. They usually arrive within one or two days of switching them on (15 Oct).");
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
export async function runAppStoreStats({ db = defaultDb, fetchImpl = fetch, playMonths = null } = {}) {
  const result = {};
  // the first read goes back to the app's first month on Play (March 2026); after that the last two months
  if (!playMonths) playMonths = (await db.oneOrNone(`select 1 from app_store_daily where store = 'PLAY' limit 1`)) ? 2 : 9;
  for (const [store, job] of [["PLAY", () => syncPlay({ db, fetchImpl, months: playMonths })], ["APP_STORE", () => syncApple({ db, fetchImpl })]]) {
    try { result[store] = { saved: await job() }; await recordSync(db, store, null); }
    catch (err) { result[store] = { error: err?.message || String(err) }; await recordSync(db, store, result[store].error).catch(() => {}); }
  }
  return result;
}
