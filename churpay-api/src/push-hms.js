// Push to Huawei phones without Google services (AppGallery build, founder 2026-11-06: "but they need notifications").
// Expo's push service goes through Google (FCM), which those phones don't have, so their tokens come from Huawei Push Kit
// and are sent here through Huawei's own Push API. A Huawei token is stored as "HMS:<token>" in push_tokens, next to the
// Expo ones. Off until HMS_APP_ID and HMS_APP_SECRET (AppGallery Connect › the app › App information) are set.
import "./outbound-connect.js"; // Huawei's push servers are slow to connect from South Africa: give them time
const TOKEN_URL = "https://oauth-login.cloud.huawei.com/oauth2/v3/token";
// project credentials (Client ID + Client secret) send through the project: v2/<project id>; an App secret through v1/<app id>
const sendUrl = (appId) => (String(process.env.HMS_PROJECT_ID || "").trim()
  ? `https://push-api.cloud.huawei.com/v2/${encodeURIComponent(String(process.env.HMS_PROJECT_ID).trim())}/messages:send`
  : `https://push-api.cloud.huawei.com/v1/${encodeURIComponent(appId)}/messages:send`);
export const HMS_PREFIX = "HMS:";
const MAX_TOKENS_PER_SEND = 1000; // Huawei's limit per request

export const isHmsPushToken = (token) => String(token || "").startsWith(HMS_PREFIX) && String(token).length > HMS_PREFIX.length + 20;
/** A raw token from Huawei Push Kit, as the app sends it: letters, digits and a few separators. */
export const isRawHmsToken = (token) => /^[A-Za-z0-9_\-.:+/=]{32,400}$/.test(String(token || ""));
export const hmsConfigured = () => Boolean(String(process.env.HMS_APP_ID || "").trim() && String(process.env.HMS_APP_SECRET || "").trim());

let cached = null; // { token, exp }
async function accessToken(fetchImpl) {
  if (cached && cached.exp > Date.now() + 60000) return cached.token;
  const res = await fetchImpl(TOKEN_URL, {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ grant_type: "client_credentials", client_id: String(process.env.HMS_CLIENT_ID || process.env.HMS_APP_ID).trim(), client_secret: String(process.env.HMS_APP_SECRET).trim() }), // the Client ID when the secret is the Client secret
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok || !data.access_token) throw Object.assign(new Error(`Huawei refused the push sign-in: ${data.error_description || data.error || res.status}`), { retryable: res.status >= 500 });
  cached = { token: data.access_token, exp: Date.now() + Number(data.expires_in || 3600) * 1000 };
  return cached.token;
}

/**
 * Sends one notification to Huawei tokens (stored form, "HMS:…"). Returns { sent, failed, invalidTokens (stored form),
 * retryable, reason }. Huawei answers 80000000 (all sent), 80100000 (some tokens refused, listed as illegal_tokens) or
 * 80300007 (every token is invalid).
 */
export async function sendHmsPushMessages({ tokens, title, body, data = {}, image = null }, { fetchImpl = fetch } = {}) {
  // A poster on the notification (founder 2026-11-26: "push notification should show also the images, android, iphone
  // and hauwei"). Only a plain https address goes to Huawei. If Huawei refuses the message with the picture for any
  // reason other than a bad token, the same message goes again without it: the words must always arrive.
  const picture = /^https:\/\/[^\s"'<>]{4,600}$/.test(String(image || "").trim()) ? String(image).trim() : null;
  const stored = [...new Set((tokens || []).filter(isHmsPushToken))];
  const out = { sent: 0, failed: 0, invalidTokens: [], retryable: false, reason: null };
  if (!stored.length) return { ...out, reason: "NO_HMS_TOKENS" };
  if (!hmsConfigured()) return { ...out, reason: "HMS_NOT_CONFIGURED" };
  const raw = (t) => t.slice(HMS_PREFIX.length);
  for (let i = 0; i < stored.length; i += MAX_TOKENS_PER_SEND) {
    const batch = stored.slice(i, i + MAX_TOKENS_PER_SEND);
    try {
      const auth = await accessToken(fetchImpl);
      const post = async (withPicture) => {
        const r = await fetchImpl(sendUrl(String(process.env.HMS_APP_ID).trim()), {
          method: "POST",
          headers: { Authorization: `Bearer ${auth}`, "Content-Type": "application/json" },
          body: JSON.stringify({
            validate_only: false,
            message: {
              data: JSON.stringify(data || {}),
              notification: { title: String(title || "").slice(0, 120), body: String(body || "").slice(0, 500) },
              android: { urgency: "HIGH", notification: { click_action: { type: 3 }, default_sound: true, importance: "NORMAL", ...(withPicture ? { image: picture } : {}) } },
              token: batch.map(raw),
            },
          }),
        });
        return { res: r, json: await r.json().catch(() => ({})) };
      };
      let { res, json } = await post(!!picture);
      if (picture && !["80000000", "80100000", "80300007"].includes(String(json.code || "")) && res.status !== 401 && res.status < 500) {
        ({ res, json } = await post(false));
      }
      const code = String(json.code || "");
      if (res.status === 401) cached = null; // a stale sign-in: the next send signs in again
      if (code === "80000000") { out.sent += batch.length; continue; }
      if (code === "80100000") {
        let detail = {}; try { detail = JSON.parse(json.msg || "{}"); } catch { /* keep {} */ }
        const illegal = new Set((detail.illegal_tokens || []).map(String));
        const refused = batch.filter((t) => illegal.has(raw(t)));
        out.invalidTokens.push(...refused);
        out.sent += Number(detail.success ?? batch.length - refused.length);
        out.failed += refused.length;
        continue;
      }
      if (code === "80300007") { out.invalidTokens.push(...batch); out.failed += batch.length; continue; }
      out.failed += batch.length;
      out.retryable = out.retryable || res.status >= 500 || res.status === 429 || res.status === 401;
      out.reason = `HMS_${code || res.status}`;
    } catch (err) {
      out.failed += batch.length;
      out.retryable = true;
      out.reason = String(err?.message || err).slice(0, 200);
    }
  }
  return out;
}

export const _resetHmsTokenCacheForTests = () => { cached = null; };
