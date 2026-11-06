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
const ARGS = process.argv.slice(2).filter((a) => !a.startsWith("--"));
const FROM_STDIN = process.argv.includes("--stdin"); // pbpaste | ssh churpay-jnb "… set-huawei-push.mjs <APP_ID> --stdin": the copied secret, no typing
const typedId = String(ARGS[0] || "").trim() || await ask("AppGallery App ID (numbers, from App information): ", false); // or given in the command
const ids = typedId.match(/\d{6,20}/g) || [];
if (ids.length !== 1) { console.error(typedId ? "That doesn't hold one App ID (a number of 6 to 20 digits). Nothing changed." : "Nothing was typed. Nothing changed."); process.exit(1); }
const appId = ids[0];
if (appId !== typedId) console.log(`Using App ID ${appId}`);
const readStdin = async () => { let t = ""; for await (const c of process.stdin) t += c; return t; };
const secret = (FROM_STDIN ? await readStdin() : await ask("App secret (it won't show) and press Enter: ", true)).replace(/\s+/g, "");
// says what is wrong without ever printing the secret
if (!secret) { console.error("Nothing was pasted for the secret. Copy it again (eye icon first), click in this window, paste with Cmd+V. Nothing changed."); process.exit(1); }
if (/^\d+$/.test(secret)) { console.error(`What was copied is a number (${secret.length} digits): an ID, not the secret. The secret has letters too, e.g. 8f28…. Copy the Client secret itself. Nothing changed.`); process.exit(1); }
if (/[*•●]/.test(secret)) { console.error("That was the hidden ******** version. Press the eye icon next to App secret so it shows, then copy it. Nothing changed."); process.exit(1); }
// letters and numbers, or the base64 form some Huawei files hold
if (!/^[A-Za-z0-9+/=_-]{16,256}$/.test(secret)) { console.error(`That doesn't look like an App secret: ${secret.length} characters, ${/[^A-Za-z0-9]/.test(secret) ? "with characters other than letters and numbers" : "too short"}. Copy only the secret itself. Nothing changed.`); process.exit(1); }

// Huawei signs in with the App ID + App secret, or the Client ID + Client secret. When the App ID does not match the secret,
// ask for the Client ID right here instead of making the user edit the command.
const signIn = async (id) => {
  const r = await fetch("https://oauth-login.cloud.huawei.com/oauth2/v3/token", {
    method: "POST", headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ grant_type: "client_credentials", client_id: id, client_secret: secret }),
  });
  const d = await r.json().catch(() => ({}));
  return r.ok && d.access_token ? null : (d.error_description || d.error || String(r.status));
};
let clientId = String(ARGS[1] || "").replace(/\D/g, "");
let refused = await signIn(clientId || appId);
if (refused && !clientId && FROM_STDIN) { console.error(`That secret does not go with App ID ${appId} (${refused}). If it is the Client secret, run it again with the Client ID number after ${appId}. Nothing changed.`); process.exit(1); }
if (refused && !clientId) {
  console.log(`That secret does not go with App ID ${appId} (${refused}).`);
  const typed = await ask("If the page shows a Client ID, paste it here (or just press Ctrl+C to stop): ", false);
  clientId = (typed.match(/\d{6,20}/) || [""])[0];
  if (clientId) refused = await signIn(clientId);
}
if (refused) { console.error(`Huawei did not accept that ${clientId ? "Client ID" : "App ID"} and secret (${refused}). Check that the secret was copied after pressing the eye icon. Nothing changed.`); process.exit(1); }

const text = readFileSync(FILE, "utf8");
const backup = `${FILE}.bak-${new Date().toISOString().replace(/[-:]/g, "").slice(0, 13)}-huawei`;
copyFileSync(FILE, backup);
const setLine = (body, key, value) => (new RegExp(`^${key}=.*$`, "m").test(body) ? body.replace(new RegExp(`^${key}=.*$`, "m"), `${key}=${value}`) : `${body.replace(/\n?$/, "\n")}${key}=${value}\n`);
const projectId = (process.argv.find((a) => a.startsWith("--project=")) || "").slice(10).replace(/\D/g, "");
let next = setLine(setLine(text, "HMS_APP_ID", appId), "HMS_APP_SECRET", secret);
next = projectId ? setLine(next, "HMS_PROJECT_ID", projectId) : next.replace(/^HMS_PROJECT_ID=.*\n?/m, "");
next = clientId ? setLine(next, "HMS_CLIENT_ID", clientId) : next.replace(/^HMS_CLIENT_ID=.*\n?/m, "");
writeFileSync(FILE, next, { mode: 0o600 });
console.log(`Saved. Huawei accepted them. Backup of the old file: ${backup}`);
