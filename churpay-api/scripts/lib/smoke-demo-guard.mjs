// Loaded before every `npm run smoke:*` (node --import). Smoke scripts create records ("Smoke Role", "ChurPay Smoke
// Event …") in whatever church their admin or member token belongs to, and on 2026-09-23 65 of them had to be removed
// from The Great Commission Church of Christ. So a smoke run only starts when each church token it will use belongs to
// the shared demo church (churches.is_demo, reported as church.isDemo by GET /api/auth/church/me).
//   SMOKE_ALLOW_REAL_CHURCH=1   run against a real church anyway (you clean up after it)
//   a localhost BASE_URL        not checked: a local database is not a church's real data
import fs from "node:fs";

const normalize = (value) => String(value || "").trim();

// the same sources, in the same order, as each smoke script's readToken()
export function readSmokeToken(envName) {
  const direct = normalize(process.env[envName]);
  if (direct) return direct;
  const lower = envName.toLowerCase().replace(/_token$/, "");
  const files = [normalize(process.env[`${envName}_FILE`]), `/tmp/churpay-${lower}-token`, `/root/.${lower}_token`].filter(Boolean);
  for (const file of files) {
    try {
      const token = normalize(fs.readFileSync(file, "utf8")).split(/\s+/)[0] || "";
      if (token) return token;
    } catch {
      // next source
    }
  }
  return "";
}

export function smokeBaseUrl() {
  return normalize(process.env.BASE_URL || process.env.SMOKE_GUARD_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
}

/** The church a token belongs to: { church, status } (church is null for a platform account with no church). */
export async function churchForToken(token, baseUrl = smokeBaseUrl()) {
  const res = await fetch(`${baseUrl}/api/auth/church/me`, { headers: { authorization: `Bearer ${token}` } });
  if (res.status === 404) return { church: null, status: 404 };
  if (!res.ok) return { church: null, status: res.status };
  const body = await res.json().catch(() => ({}));
  return { church: body?.church || body?.organization || null, status: res.status };
}

/** Throws unless every church token in play belongs to the demo church. */
export async function assertSmokeRunsInDemo({ label = "smoke" } = {}) {
  if (normalize(process.env.SMOKE_ALLOW_REAL_CHURCH) === "1") return;
  const baseUrl = smokeBaseUrl();
  if (/^https?:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/i.test(baseUrl)) return;
  for (const envName of ["ADMIN_TOKEN", "MEMBER_TOKEN"]) {
    const token = readSmokeToken(envName);
    if (!token) continue;
    const { church, status } = await churchForToken(token, baseUrl);
    if (status === 404) continue; // no church on this account: nothing of a church's to touch
    if (!church) throw new Error(`[${label}] could not read the church for ${envName} (HTTP ${status}); refusing to run`);
    if (church.isDemo !== true) {
      throw new Error(
        `[${label}] ${envName} belongs to ${church.name || "a church"} (${church.joinCode || church.id || "?"}), which is not the demo church. ` +
          "Smoke runs create test records; use a demo church token (scripts/create-demo-accounts.mjs), or set SMOKE_ALLOW_REAL_CHURCH=1."
      );
    }
  }
}

/** The demo church's join code, from the admin token (for the public smoke scripts). Empty when there is no token. */
export async function demoJoinCodeFromToken() {
  const token = readSmokeToken("ADMIN_TOKEN") || readSmokeToken("MEMBER_TOKEN");
  if (!token) return "";
  const { church } = await churchForToken(token).catch(() => ({ church: null }));
  return church?.isDemo === true ? normalize(church.joinCode) : "";
}

// as a preload: check before the smoke script itself starts
if (process.argv[1] && /[\\/]smoke-[^\\/]+\.mjs$/.test(process.argv[1])) {
  try {
    await assertSmokeRunsInDemo({ label: process.argv[1].split(/[\\/]/).pop().replace(/\.mjs$/, "") });
  } catch (err) {
    console.error(err?.message || err);
    process.exit(2);
  }
}
