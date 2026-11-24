#!/usr/bin/env node
// READ-ONLY. Why does a service's number not move after a check-in? (Founder 2026-11-24: "the number is not changing
// after check in".) The number on the Services page is the service's attendance record. A check-in brings that record
// in line, but it never lowers it: when the record is already higher than the people checked in (a counted headcount,
// or check-ins that were later merged or removed), one more check-in leaves the number where it was.
//
// For each recent service of a church this prints the number shown, the people checked in (adults, children, online),
// and the difference. It changes nothing.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/service-numbers.mjs --church='Great Commission'"
//   … service-numbers.mjs --church=TGCCOC-00001 --days=30
import { db } from "../../src/db.js";

const arg = (k) => (process.argv.find((a) => a.startsWith(`--${k}=`)) || "").slice(k.length + 3).trim();
const church = arg("church");
const days = Number(arg("days")) || 21;
if (!church) { console.error("Name the church: --church='part of the name' or --church=JOINCODE"); process.exit(2); }
const churches = await db.any(`select id, name, join_code from churches where upper(join_code) = upper($1) or name ilike '%' || $1 || '%' order by name limit 5`, [church]);
if (!churches.length) { console.log("No church matches that."); process.exit(0); }
const day = (d) => new Date(d).toLocaleDateString("en-ZA", { timeZone: "Africa/Johannesburg", weekday: "short", day: "numeric", month: "short" });
for (const c of churches) {
  console.log(`${c.name} (${c.join_code || "-"})`);
  const rows = await db.any(
    `select s.service_name as name, s.service_date as d,
            coalesce(ar.total_attendance, 0)::int as shown, ar.updated_at as "recordAt",
            (select count(*)::int from church_checkins x where x.service_id = s.id) as adults,
            (select count(*)::int from church_checkins x where x.service_id = s.id and x.notes like 'Added late.%') as late,
            (select count(*)::int from church_children_checkins x where x.service_id = s.id) as children,
            (select count(*)::int from church_service_stream_checkins x where x.service_id = s.id
                and not (x.member_pk is not null and exists (select 1 from church_checkins y where y.service_id = x.service_id and y.member_pk = x.member_pk))) as online
       from church_services s left join church_attendance_records ar on ar.service_id = s.id and ar.church_id = s.church_id
      where s.church_id = $1 and s.service_date between current_date - $2::int and current_date
      order by s.service_date desc, s.starts_at desc nulls last limit 30`, [c.id, days]);
  if (!rows.length) { console.log("   no services in that time.\n"); continue; }
  for (const r of rows) {
    const checked = r.adults + r.children + r.online;
    const diff = r.shown - checked;
    console.log(`   ${day(r.d)} · ${r.name} · number shown ${r.shown} · checked in ${checked} (${r.adults} people${r.late ? `, ${r.late} added late` : ""}, ${r.children} children, ${r.online} online)`
      + (diff > 0 ? ` · the number is ${diff} higher than the check-ins, so the next ${diff} check-in${diff === 1 ? "" : "s"} will not move it` : diff < 0 ? ` · the number is ${-diff} lower than the check-ins` : " · in line"));
  }
  console.log("");
}
process.exit(0);
