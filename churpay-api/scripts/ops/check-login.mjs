#!/usr/bin/env node
// Why can't this email sign in? Read-only: lists every record on the address, which one sign-in uses, whether it is
// locked after wrong tries, and (if you type a password) which record it matches. Changes nothing, prints no secret.
//
//   ssh -t churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/check-login.mjs demo.member@churpay.com"
//
// The password is asked for on the terminal (hidden), never put on the command line. Press Enter to skip it.
import readline from "node:readline";
import bcrypt from "bcryptjs";
import { db } from "../../src/db.js";

const STAFF = ["admin", "super", "accountant", "finance", "pastor", "kids_team", "connect_group_leader", "comms", "volunteer", "usher", "teacher", "prayer_team_lead", "secretary"];

function askHidden(question) {
  if (!process.stdin.isTTY) return Promise.resolve("");
  return new Promise((resolve) => {
    const rl = readline.createInterface({ input: process.stdin, output: process.stdout, terminal: true });
    rl._writeToOutput = (s) => { if (s.includes(question)) process.stdout.write(s); };
    rl.question(question, (answer) => { rl.close(); process.stdout.write("\n"); resolve(answer); });
  });
}

const email = String(process.argv[2] || "").trim().toLowerCase();
if (!email.includes("@")) { console.error("Usage: check-login.mjs <email>"); process.exit(1); }

const rows = await db.any(
  `select m.id, m.full_name, m.role, m.account_type, m.email_verified, m.deleted_at, m.updated_at, m.password_hash,
          c.name as church
   from members m left join churches c on c.id = m.church_id
   where lower(m.email) = $1
   order by case when lower(coalesce(m.role,'member')) = any($2) then 0 else 1 end, m.id desc`,
  [email, STAFF]
);
const lock = await db.oneOrNone(
  "select failure_count, locked_until, expires_at from auth_identifier_attempts where identifier_key = $1",
  ["email:" + email]
).catch(() => null);

const password = await askHidden("Password to test (Enter to skip): ");
console.log(`\n${rows.length} record(s) on ${email}; sign-in uses the FIRST one:\n`);
for (const [i, r] of rows.entries()) {
  const match = password ? (await bcrypt.compare(password, r.password_hash || "").catch(() => false)) ? "MATCHES" : "no match" : "-";
  console.log(`${i === 0 ? "→" : " "} ${r.full_name} · ${r.church || "no church"} · role ${r.role || "-"} · ${r.account_type || "PERSONAL"}` +
    ` · verified ${r.email_verified ? "yes" : "NO"}${r.deleted_at ? " · DELETED" : ""} · changed ${new Date(r.updated_at).toISOString().slice(0, 16)}` +
    ` · password ${match}`);
}
if (!lock) console.log("\nNot locked.");
else {
  const until = lock.locked_until ? new Date(lock.locked_until) : null;
  console.log(`\nWrong tries: ${lock.failure_count}. ` + (until && until > new Date() ? `LOCKED until ${until.toISOString().slice(11, 16)} UTC (${Math.ceil((until - Date.now()) / 60000)} min).` : "Not locked now."));
}
process.exit(0);
