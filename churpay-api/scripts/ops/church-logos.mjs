#!/usr/bin/env node
// READ-ONLY. Why does a church's logo not show on its documents? (Founder 2026-11-24: "logo not appearing in admin".)
// PDFs (payslips, statements, 18A certificates) can only draw a PNG or JPEG logo; a logo saved as WebP, SVG or GIF,
// or as a link that no longer answers, falls back to the church's initials. The page on screen can show any kind.
// For each church this prints what kind of picture its logo is and its size. It prints no picture and changes nothing.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/church-logos.mjs"
import { db } from "../../src/db.js";

const rows = await db.any(
  `select name, join_code, coalesce(active, true) as active,
          case when logo_url is null or btrim(logo_url) = '' then 'none'
               when logo_url ~* '^data:' then lower(substring(logo_url from '^data:([^;,]+)'))
               when logo_url ~* '^https?://' then 'link'
               else 'other' end as kind,
          case when logo_url ~* '^data:' and logo_url !~* '^data:[^;,]+;base64,' then true else false end as "oddData",
          length(coalesce(logo_url, '')) as chars,
          case when logo_url ~* '^https?://' then substring(logo_url from '^https?://[^/]+') else null end as host
     from churches order by coalesce(active, true) desc, name`);
for (const r of rows) {
  const pdf = r.kind === "image/png" || r.kind === "image/jpeg" || r.kind === "image/jpg";
  const say = r.kind === "none" ? "no logo saved: documents show the church's initials"
    : r.kind === "link" ? `a link (${r.host}): shows on PDFs only if that link answers with a PNG or JPEG`
    : r.kind === "other" ? "saved in a form Churpay does not read: shows nowhere"
    : `${r.kind}, about ${Math.round((r.chars * 0.75) / 1024)} KB${r.oddData ? ", saved in an unusual form" : ""}: ${pdf && !r.oddData ? "shows on screen and on PDFs" : "shows on screen, NOT on PDFs (they need PNG or JPEG)"}`;
  console.log(`${r.active ? "" : "(paused) "}${r.name} (${r.join_code || "-"}): ${say}`);
}
process.exit(0);
