// Puts the AppGallery app's App ID and App secret into this server's env file, so Huawei phones get push (2026-11-06).
// Asks for the ID, then the secret with typing hidden; checks both with Huawei first; backs up the file; never prints the
// secret. Run on each server, then reload the API:
//
//   ssh -t churpay-jnb "cd /var/www/churpay/repo/churpay-api && node scripts/ops/set-huawei-push.mjs && pm2 reload churpay-api --update-env"
import { readFileSync, writeFileSync, copyFileSync, accessSync, constants } from "node:fs";

const FILE = process.env.CHURPAY_ENV_FILE || "/etc/churpay/churpay-api.env";
try { accessSync(FILE, constants.R_OK | constants.W_OK); } catch {
  console.error(`Can't write ${FILE} as this user. Run the same command with "sudo node" in place of "node".`);
  process.exit(2);
}

const ask = (prompt, hidden) => new Promise((resolve) => {
  const { stdin, stdout } = process;
  if (!stdin.isTTY) { console.error('Needs a terminal: use ssh -t "…"'); process.exit(2); }
  stdout.write(prompt);
  stdin.setRawMode(true); stdin.resume(); stdin.setEncoding("utf8");
  let value = "";
  const onData = (ch) => {
    for (const c of ch) {
      if (c === "\r" || c === "\n") { stdin.removeListener("data", onData); stdin.setRawMode(false); stdin.pause(); stdout.write("\n"); return resolve(value.trim()); }
      if (c === "\u0003") { stdout.write("\n"); process.exit(1); }
      if (c === "\u007f" || c === "\b") { if (value) { value = value.slice(0, -1); if (!hidden) stdout.write("\b \b"); } }
      else { value += c; if (!hidden) stdout.write(c); }
    }
  };
  stdin.on("data", onData);
});

const appId = await ask("AppGallery App ID (numbers, from App information): ", false);
if (!/^\d{6,20}$/.test(appId)) { console.error("That doesn't look like an App ID (only numbers). Nothing changed."); process.exit(1); }
const secret = await ask("App secret (it won't show) and press Enter: ", true);
if (!/^[A-Za-z0-9]{32,128}$/.test(secret)) { console.error("That doesn't look like an App secret (letters and numbers). Nothing changed."); process.exit(1); }

const res = await fetch("https://oauth-login.cloud.huawei.com/oauth2/v3/token", {
  method: "POST", headers: { "Content-Type": "application/x-www-form-urlencoded" },
  body: new URLSearchParams({ grant_type: "client_credentials", client_id: appId, client_secret: secret }),
});
const data = await res.json().catch(() => ({}));
if (!res.ok || !data.access_token) { console.error(`Huawei did not accept that App ID and secret (${data.error_description || data.error || res.status}). Nothing changed.`); process.exit(1); }

const text = readFileSync(FILE, "utf8");
const backup = `${FILE}.bak-${new Date().toISOString().replace(/[-:]/g, "").slice(0, 13)}-huawei`;
copyFileSync(FILE, backup);
const setLine = (body, key, value) => (new RegExp(`^${key}=.*$`, "m").test(body) ? body.replace(new RegExp(`^${key}=.*$`, "m"), `${key}=${value}`) : `${body.replace(/\n?$/, "\n")}${key}=${value}\n`);
writeFileSync(FILE, setLine(setLine(text, "HMS_APP_ID", appId), "HMS_APP_SECRET", secret), { mode: 0o600 });
console.log(`Saved. Huawei accepted them. Backup of the old file: ${backup}`);
