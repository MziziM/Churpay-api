// Puts the AppGallery app's App ID and secret into this server's env file, so Huawei phones get push (2026-11-06).
// The secret is either the App secret (signs in with the App ID) or the Client secret (signs in with the Client ID, given
// as the second number: node scripts/ops/set-huawei-push.mjs <APP_ID> <CLIENT_ID>).
// Asks for the ID, then the secret with typing hidden; checks both with Huawei first; backs up the file; never prints the
// secret. Run on each server, then reload the API:
//
//   ssh -t churpay-jnb "cd /var/www/churpay/repo/churpay-api && node scripts/ops/set-huawei-push.mjs [APP_ID] && pm2 reload churpay-api --update-env"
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
      if ((c === "\r" || c === "\n") && !value.replace(/\u001b\[20[01]~/g, "").trim()) continue; // a paste can start with a line break: wait for the text
      if (c === "\r" || c === "\n") { stdin.removeListener("data", onData); stdin.setRawMode(false); stdin.pause(); stdout.write("\n"); return resolve(value.replace(/\u001b\[20[01]~/g, "").trim()); } // a paste can arrive wrapped in ESC[200~ … ESC[201~
      if (c === "\u0003") { stdout.write("\n"); process.exit(1); }
      if (c === "\u007f" || c === "\b") { if (value) { value = value.slice(0, -1); if (!hidden) stdout.write("\b \b"); } }
      else { value += c; if (!hidden) stdout.write(c); }
    }
  };
  stdin.on("data", onData);
});

// a copy from Huawei's page can bring "App ID:" or spaces along: the number in it is the ID
const typedId = String(process.argv[2] || "").trim() || await ask("AppGallery App ID (numbers, from App information): ", false); // or given in the command
const ids = typedId.match(/\d{6,20}/g) || [];
if (ids.length !== 1) { console.error(typedId ? "That doesn't hold one App ID (a number of 6 to 20 digits). Nothing changed." : "Nothing was typed. Nothing changed."); process.exit(1); }
const appId = ids[0];
if (appId !== typedId) console.log(`Using App ID ${appId}`);
const secret = (await ask("App secret (it won't show) and press Enter: ", true)).replace(/\s+/g, "");
// says what is wrong without ever printing the secret
if (!secret) { console.error("Nothing was pasted for the secret. Copy it again (eye icon first), click in this window, paste with Cmd+V. Nothing changed."); process.exit(1); }
if (/[*•●]/.test(secret)) { console.error("That was the hidden ******** version. Press the eye icon next to App secret so it shows, then copy it. Nothing changed."); process.exit(1); }
if (!/^[A-Za-z0-9]{16,256}$/.test(secret)) { console.error(`That doesn't look like an App secret: ${secret.length} characters, ${/[^A-Za-z0-9]/.test(secret) ? "with characters other than letters and numbers" : "too short"}. Copy only the secret itself. Nothing changed.`); process.exit(1); }

const clientId = String(process.argv[3] || "").replace(/\D/g, "");
const res = await fetch("https://oauth-login.cloud.huawei.com/oauth2/v3/token", {
  method: "POST", headers: { "Content-Type": "application/x-www-form-urlencoded" },
  body: new URLSearchParams({ grant_type: "client_credentials", client_id: clientId || appId, client_secret: secret }),
});
const data = await res.json().catch(() => ({}));
if (!res.ok || !data.access_token) { console.error(`Huawei did not accept that ${clientId ? "Client ID" : "App ID"} and secret (${data.error_description || data.error || res.status}). ${clientId ? "" : "If you copied the Client secret, run it again with the Client ID as a second number. "}Nothing changed.`); process.exit(1); }

const text = readFileSync(FILE, "utf8");
const backup = `${FILE}.bak-${new Date().toISOString().replace(/[-:]/g, "").slice(0, 13)}-huawei`;
copyFileSync(FILE, backup);
const setLine = (body, key, value) => (new RegExp(`^${key}=.*$`, "m").test(body) ? body.replace(new RegExp(`^${key}=.*$`, "m"), `${key}=${value}`) : `${body.replace(/\n?$/, "\n")}${key}=${value}\n`);
let next = setLine(setLine(text, "HMS_APP_ID", appId), "HMS_APP_SECRET", secret);
next = clientId ? setLine(next, "HMS_CLIENT_ID", clientId) : next.replace(/^HMS_CLIENT_ID=.*\n?/m, "");
writeFileSync(FILE, next, { mode: 0o600 });
console.log(`Saved. Huawei accepted them. Backup of the old file: ${backup}`);
