// Puts a new Twilio auth token into this server's env file (2026-11-04: token rotated after an unexplained test
// WhatsApp). Asks for the token with typing hidden, checks it with Twilio first, backs up the file, never prints it.
// Run on each server, then reload the API so it reads the new token:
//
//   ssh -t churpay-jnb "cd /var/www/churpay/repo/churpay-api && node scripts/ops/set-twilio-token.mjs && pm2 reload churpay-api --update-env"
import { readFileSync, writeFileSync, copyFileSync, accessSync, constants } from "node:fs";

const FILE = process.env.CHURPAY_ENV_FILE || "/etc/churpay/churpay-api.env";
try { accessSync(FILE, constants.R_OK | constants.W_OK); } catch {
  console.error(`Can't write ${FILE} as this user. Run the same command with "sudo node" in place of "node".`);
  process.exit(2);
}
const text = readFileSync(FILE, "utf8");
const sid = (/^TWILIO_ACCOUNT_SID=(.*)$/m.exec(text)?.[1] || "").trim().replace(/^["']|["']$/g, "");
if (!/^AC[0-9a-f]{32}$/.test(sid)) { console.error("No TWILIO_ACCOUNT_SID in the env file."); process.exit(2); }

const ask = (prompt) => new Promise((resolve) => {
  const { stdin, stdout } = process;
  if (!stdin.isTTY) { console.error('Needs a terminal: use ssh -t "…"'); process.exit(2); }
  stdout.write(prompt);
  stdin.setRawMode(true); stdin.resume(); stdin.setEncoding("utf8");
  let value = "";
  stdin.on("data", (ch) => {
    for (const c of ch) {
      if ((c === "\r" || c === "\n") && !value.replace(/\u001b\[20[01]~/g, "").trim()) continue; // a paste can start with a line break: wait for the text
      if (c === "\r" || c === "\n") { stdin.setRawMode(false); stdin.pause(); stdout.write("\n"); return resolve(value.replace(/\u001b\[20[01]~/g, "").trim()); } // a paste can arrive wrapped in ESC[200~ … ESC[201~
      if (c === "\u0003") { stdout.write("\n"); process.exit(1); }
      if (c === "\u007f" || c === "\b") value = value.slice(0, -1); else value += c;
    }
  });
});

const token = await ask("Paste the new Twilio auth token (it won't show) and press Enter: ");
if (!/^[0-9a-f]{32}$/.test(token)) { console.error("That doesn't look like a Twilio auth token (32 letters and numbers). Nothing changed."); process.exit(1); }
const check = await fetch(`https://api.twilio.com/2010-04-01/Accounts/${sid}.json`, {
  headers: { Authorization: `Basic ${Buffer.from(`${sid}:${token}`).toString("base64")}` },
});
if (!check.ok) { console.error(`Twilio did not accept that token (${check.status}). Nothing changed.`); process.exit(1); }

if (new RegExp(`^TWILIO_AUTH_TOKEN=["']?${token}["']?$`, "m").test(text)) { console.log("This server already has that token. Nothing changed."); process.exit(0); }
const backup = `${FILE}.bak-${new Date().toISOString().replace(/[-:]/g, "").slice(0, 13)}-twilio`;
copyFileSync(FILE, backup);
const next = /^TWILIO_AUTH_TOKEN=.*$/m.test(text)
  ? text.replace(/^TWILIO_AUTH_TOKEN=.*$/m, `TWILIO_AUTH_TOKEN=${token}`)
  : `${text.replace(/\n?$/, "\n")}TWILIO_AUTH_TOKEN=${token}\n`;
writeFileSync(FILE, next, { mode: 0o600 });
console.log(`Saved. Twilio accepted the token. Backup of the old file: ${backup}`);
