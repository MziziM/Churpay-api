#!/usr/bin/env node
import dotenv from "dotenv";
import pg from "pg";

dotenv.config({ path: "/etc/churpay/churpay-api.env", override: false });
dotenv.config({ path: new URL("../.env", import.meta.url).pathname, override: false });

const TARGET_CHURCH_NAME = process.env.WHATSAPP_OUTBOX_SEED_CHURCH_NAME || "The Great Commission Church of Christ";
const SENDER_NAME = process.env.WHATSAPP_OUTBOX_SENDER_NAME || "ChurPay";

const APPROVED_TEMPLATE_MAPPINGS = [
  ["service_reminder", ["firstName", "churchName", "serviceName"]],
  ["cash_record_reminder", ["firstName", "churchName"]],
  ["sunday_checkin_reminder", ["firstName", "churchName", "serviceName"]],
  ["event_invite", ["firstName", "churchName", "eventName"]],
  ["event_ticket", ["firstName", "churchName", "eventName"]],
  ["visitor_welcome", ["firstName", "churchName"]],
  ["giving_receipt", ["firstName", "churchName", "amount"]],
  ["prayer_reply", ["firstName", "churchName"]],
  ["checkin_confirm", ["firstName", "churchName"]],
  ["pickup_collected", ["firstName", "churchName", "childName", "collectorName", "pickupTime"]],
  ["pickup_collected_notice", ["firstName", "churchName", "childName", "collectorName", "pickupTime"]],
];

function poolConfig() {
  if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL is missing");
  const url = new URL(process.env.DATABASE_URL);
  return {
    host: url.hostname,
    port: url.port ? Number(url.port) : 5432,
    user: decodeURIComponent(url.username || ""),
    password: decodeURIComponent(url.password || ""),
    database: url.pathname.replace(/^\//, ""),
    ssl: { rejectUnauthorized: false },
  };
}

const pool = new pg.Pool(poolConfig());
const client = await pool.connect();

try {
  await client.query("begin");
  const churches = (
    await client.query(
      `
      select id, name
      from churches
      where name = $1
      order by coalesce(active, true) desc, created_at asc
      `,
      [TARGET_CHURCH_NAME]
    )
  ).rows;

  if (!churches.length) throw new Error(`Target church not found: ${TARGET_CHURCH_NAME}`);

  for (const church of churches) {
    await client.query(
      `
      insert into church_whatsapp_settings (
        church_id, enabled, provider, sender_name, fallback_to_in_app, created_at, updated_at
      )
      values ($1, true, 'TWILIO', $2, true, now(), now())
      on conflict (church_id) do update
      set enabled = true,
          provider = excluded.provider,
          sender_name = excluded.sender_name,
          fallback_to_in_app = true,
          updated_at = now()
      `,
      [church.id, SENDER_NAME]
    );

    for (const [templateKey, requiredFields] of APPROVED_TEMPLATE_MAPPINGS) {
      await client.query(
        `
        insert into church_whatsapp_templates (
          church_id,
          template_key,
          provider_template_name,
          locale,
          status,
          active,
          required_fields,
          created_at,
          updated_at
        )
        values ($1, $2, $2, 'en_ZA', 'APPROVED', true, $3::text[], now(), now())
        on conflict (church_id, lower(template_key), lower(locale)) do update
        set provider_template_name = excluded.provider_template_name,
            status = excluded.status,
            active = excluded.active,
            required_fields = excluded.required_fields,
            updated_at = now()
        `,
        [church.id, templateKey, requiredFields]
      );
    }
  }

  await client.query("commit");
  console.log(
    JSON.stringify(
      {
        ok: true,
        churches: churches.map((church) => church.name),
        provider: "TWILIO",
        templates: APPROVED_TEMPLATE_MAPPINGS.length,
      },
      null,
      2
    )
  );
} catch (err) {
  await client.query("rollback");
  console.error(err?.stack || err?.message || err);
  process.exitCode = 1;
} finally {
  client.release();
  await pool.end();
}
