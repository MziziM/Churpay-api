// Growth › App (founder 2026-10-15: 'can i get stats of people downloading app' → 'build app card'): downloads from
// both stores (saved by app-store-stats.js), the accounts people made in the app, the phones with notifications on,
// and how much of each church is on the app. Demo churches are left out of every number.
import express from "express";
import { appleConfig, playServiceAccount } from "./app-store-stats.js";

const NOT_DEMO_CHURCH = (col) => `(${col} is null or ${col} not in (select id from churches where coalesce(is_demo, false) = true))`;
const PERSON = `m.deleted_at is null and coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')`;
// an account made in the app: the member accepted the app's terms, or signed up with Apple
const APP_ACCOUNT = `(m.terms_accepted_at is not null or m.apple_user_id is not null)`;
const VISITOR = "(case when upper(coalesce(to_jsonb(p)->>'profile_type', '')) = 'MEMBER' then false when upper(coalesce(to_jsonb(p)->>'profile_type', '')) = 'VISITOR' then true else exists (select 1 from jsonb_array_elements_text(coalesce(p.ministry_tags, '[]'::jsonb)) tag(value) where lower(tag.value) = any('{visitor,visitors}'::text[])) end)";

/** Monday of the week a day falls in (YYYY-MM-DD). */
export function weekOf(day) {
  const d = new Date(`${String(day).slice(0, 10)}T00:00:00Z`);
  d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7));
  return d.toISOString().slice(0, 10);
}

/** The last `weeks` weeks, oldest first, with each store's downloads. */
export function weeklyDownloads(rows, weeks = 12, today = new Date()) {
  const start = weekOf(new Date(today.getTime() - (weeks - 1) * 7 * 864e5).toISOString());
  const out = [];
  for (let i = 0; i < weeks; i += 1) {
    const d = new Date(`${start}T00:00:00Z`); d.setUTCDate(d.getUTCDate() + i * 7);
    out.push({ weekStart: d.toISOString().slice(0, 10), play: 0, appStore: 0 });
  }
  const at = new Map(out.map((w) => [w.weekStart, w]));
  for (const r of rows) {
    const w = at.get(weekOf(r.day));
    if (!w) continue;
    if (r.store === "PLAY") w.play += Number(r.downloads) || 0; else w.appStore += Number(r.downloads) || 0;
  }
  return out;
}

export function createAppStatsRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireOwner = requireSuperRole("OWNER");

  router.get("/app-stats", requireOwner, async (req, res, next) => {
    try {
      const [daily, sync, accounts, phones, churches] = await Promise.all([
        db.any(`select day::text as day, store, downloads, redownloads, updates, uninstalls, active_devices as "activeDevices" from app_store_daily where day >= current_date - 400 order by day`).catch(() => []),
        db.any(`select store, last_try_at as "lastTryAt", last_ok_at as "lastOkAt", last_error as "lastError" from app_store_sync`).catch(() => []),
        db.one(
          `select count(*)::int as total,
                  count(*) filter (where m.created_at >= now() - interval '7 days')::int as "new7",
                  count(*) filter (where m.created_at >= now() - interval '30 days')::int as "new30"
             from members m where ${PERSON} and ${APP_ACCOUNT} and ${NOT_DEMO_CHURCH("m.church_id")}`),
        db.any(
          `select lower(coalesce(t.platform, 'other')) as platform, count(distinct t.member_id)::int as people,
                  count(distinct t.member_id) filter (where t.last_seen_at >= now() - interval '30 days')::int as "active30"
             from push_tokens t join members m on m.id = t.member_id
            where t.revoked_at is null and ${PERSON} and ${NOT_DEMO_CHURCH("m.church_id")}
            group by 1 order by 2 desc`),
        db.any(
          `select c.id, c.name, count(m.id)::int as people, count(m.id) filter (where ${APP_ACCOUNT})::int as "onApp"
             from churches c
             join members m on m.church_id = c.id and ${PERSON}
             left join church_member_profiles p on p.member_pk = m.id
            where coalesce(c.is_demo, false) = false and not ${VISITOR}
            group by c.id, c.name
           having count(m.id) filter (where ${APP_ACCOUNT}) > 0
            order by 4 desc, 3 desc limit 25`),
      ]);
      const sum = (store, days, field = "downloads") => {
        const from = new Date(Date.now() - days * 864e5).toISOString().slice(0, 10);
        return daily.filter((r) => r.store === store && r.day >= from).reduce((t, r) => t + (Number(r[field]) || 0), 0);
      };
      const lastPlay = daily.filter((r) => r.store === "PLAY" && r.activeDevices != null).slice(-1)[0] || null;
      const syncOf = (store) => sync.find((s) => s.store === store) || {};
      const apple = appleConfig();
      res.json({
        stores: {
          play: {
            connected: Boolean(playServiceAccount()), ...syncOf("PLAY"),
            last7: sum("PLAY", 7), last30: sum("PLAY", 30), allTime: sum("PLAY", 400),
            uninstalls30: sum("PLAY", 30, "uninstalls"), activeDevices: lastPlay?.activeDevices ?? null, activeOn: lastPlay?.day || null,
            firstDay: daily.find((r) => r.store === "PLAY")?.day || null,
          },
          appStore: {
            connected: apple.missing.length === 0, missing: apple.missing, ...syncOf("APP_STORE"),
            last7: sum("APP_STORE", 7), last30: sum("APP_STORE", 30), allTime: sum("APP_STORE", 400),
            redownloads30: sum("APP_STORE", 30, "redownloads"),
            firstDay: daily.find((r) => r.store === "APP_STORE")?.day || null,
          },
        },
        weekly: weeklyDownloads(daily, 12),
        accounts,
        phones,
        churches,
      });
    } catch (err) {
      next(err);
    }
  });

  return router;
}
