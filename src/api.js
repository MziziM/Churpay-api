import AsyncStorage from "@react-native-async-storage/async-storage";
import { Platform } from "react-native";
import { API_BASE_URL } from "../config/api";

const TOKEN_KEY = "churpay.auth.token";
const LEGACY_TOKEN_KEY = "authToken";
const BIOMETRIC_ENABLED_KEY = "churpay.auth.biometric.enabled";
const NOTIFICATIONS_ENABLED_KEY = "churpay.notifications.enabled";
const SECURE_TOKEN_KEY = "churpay.auth.token.secure";
let cachedToken = null;
let tokenLoadPromise = null;
const DEFAULT_TIMEOUT = 8000;
const DEFAULT_RATE_LIMIT_WAIT_SECONDS = 15;
const PAYMENT_WRITE_TIMEOUT = 25000;

const DEFAULT_API_BASE = "https://api.churpay.com/api";
const CHURCH_LIFE_READ_TIMEOUT = 15000;
const inFlightGetRequests = new Map();
let rateLimitBlockedUntil = 0;
const DEMO_MODE =
  process.env.NODE_ENV !== "production" &&
  ["1", "true", "yes", "on"].includes(String(process.env.EXPO_PUBLIC_DEMO_MODE || "").trim().toLowerCase());

let biometricModulesPromise = null;
let authFailureHandler = null;
let authFailureSuspended = false;
// Timestamp of the most recent successful login. Auth failures within POST_LOGIN_GRACE_MS
// of a fresh login are silently ignored — a freshly-issued JWT cannot legitimately expire
// that quickly, so any 401 in that window is a transient server/network artefact.
let recentLoginAt = 0;
const POST_LOGIN_GRACE_MS = 8000;

export function suspendAuthFailureHandler() {
  authFailureSuspended = true;
}
export function resumeAuthFailureHandler() {
  authFailureSuspended = false;
}
export function markRecentLogin() {
  recentLoginAt = Date.now();
}
async function loadBiometricModules() {
  if (biometricModulesPromise) return biometricModulesPromise;
  biometricModulesPromise = (async () => {
    try {
      // Both packages are listed in package.json — plain require is safe.
      // The try-catch handles environments where native modules are unavailable at runtime
      // (e.g. simulators without biometric hardware, or restricted Expo Go builds).
      const SecureStore = require("expo-secure-store");
      const LocalAuthentication = require("expo-local-authentication");
      return { SecureStore, LocalAuthentication };
    } catch (_) {
      // Biometric unavailable — app continues without secure storage / face-ID prompt.
      return null;
    }
  })();
  return biometricModulesPromise;
}

function normalizeApiBase(rawBase) {
  let base = String(rawBase || "").trim();
  if (!base) base = DEFAULT_API_BASE;

  base = base.replace(/\/+$/, "");

  // Some older builds/configs used https://api.churpay.com (without /api).
  // The backend mounts most routes under /api, while /auth is also exposed for legacy clients.
  // Normalize here so notifications/funds/transactions don't 404 with HTML.
  if (!/\/api$/i.test(base)) base = `${base}/api`;

  // Avoid accidental /api/api after normalization.
  base = base.replace(/\/api\/api$/i, "/api");

  return base;
}

const NORMALIZED_API_BASE = normalizeApiBase(API_BASE_URL);
if (__DEV__) console.log("[api] base", NORMALIZED_API_BASE, "| configured:", String(process.env.EXPO_PUBLIC_API_BASE_URL || ""), "| __DEV__:", String(__DEV__));

function resolveUrl(path) {
  const base = NORMALIZED_API_BASE;
  const normalized = path.startsWith("/") ? path : `/${path}`;
  return `${base}${normalized}`;
}

async function fetchWithTimeout(url, options = {}, ms = DEFAULT_TIMEOUT) {
  const controller = new AbortController();
  const id = setTimeout(() => controller.abort(), ms);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(id);
  }
}

function parseRetryAfterSeconds(headerValue) {
  const raw = Number.parseInt(String(headerValue || "").trim(), 10);
  if (Number.isFinite(raw) && raw > 0) return raw;
  return DEFAULT_RATE_LIMIT_WAIT_SECONDS;
}

export function getToken() {
  return cachedToken;
}

export function setAuthFailureHandler(handler) {
  authFailureHandler = typeof handler === "function" ? handler : null;
}

export async function getBiometricEnabled() {
  const raw = await AsyncStorage.getItem(BIOMETRIC_ENABLED_KEY);
  return raw === "1";
}

export async function getNotificationsEnabled() {
  const raw = await AsyncStorage.getItem(NOTIFICATIONS_ENABLED_KEY);
  // Default to enabled for first-time installs so push permission can be requested automatically.
  if (raw === null || typeof raw === "undefined") return true;
  return raw === "1";
}

export async function setNotificationsEnabled(enabled) {
  await AsyncStorage.setItem(NOTIFICATIONS_ENABLED_KEY, enabled ? "1" : "0");
  return !!enabled;
}

export async function canUseBiometrics() {
  try {
    const mods = await loadBiometricModules();
    if (!mods) return { ok: false, reason: "Biometric modules not installed" };
    const { LocalAuthentication } = mods;
    const hasHardware = await LocalAuthentication.hasHardwareAsync();
    if (!hasHardware) return { ok: false, reason: "No biometric hardware" };
    const enrolled = await LocalAuthentication.isEnrolledAsync();
    if (!enrolled) return { ok: false, reason: "No biometrics enrolled" };
    return { ok: true };
  } catch (err) {
    return { ok: false, reason: err?.message || "Biometrics unavailable" };
  }
}

async function promptBiometricAuthentication(promptMessage = "Unlock ChurPay") {
  const mods = await loadBiometricModules();
  if (!mods) return { ok: false, reason: "Biometric modules not installed" };
  const { LocalAuthentication } = mods;
  const auth = await LocalAuthentication.authenticateAsync({
    promptMessage,
    cancelLabel: "Cancel",
    disableDeviceFallback: false,
  });
  if (!auth?.success) {
    throw createBiometricAuthenticationError(auth?.error);
  }
  return auth;
}

function createBiometricAuthenticationError(reason = "") {
  const code = String(reason || "biometric_authentication_failed").trim();
  const normalized = code.toLowerCase();
  let message = "Biometric authentication cancelled";
  if (normalized === "lockout") {
    message = "Biometric authentication is locked. Use your device passcode or try again later.";
  } else if (normalized === "not_enrolled") {
    message = "No biometrics are enrolled on this device.";
  } else if (normalized === "not_available") {
    message = "Biometric authentication is not available right now.";
  } else if (normalized === "passcode_not_set") {
    message = "Set a device passcode before using biometric unlock.";
  }
  const error = new Error(message);
  error.code = code || "biometric_authentication_failed";
  error.isBiometricAuthError = true;
  return error;
}

function buildSecureTokenOptions(SecureStore, { requireAuthentication = false, promptMessage = "Unlock ChurPay" } = {}) {
  const options = {};
  if (SecureStore?.WHEN_UNLOCKED_THIS_DEVICE_ONLY) {
    options.keychainAccessible = SecureStore.WHEN_UNLOCKED_THIS_DEVICE_ONLY;
  }
  // iOS: the keychain item itself is Face ID / Touch ID protected (silent to write, prompts on read).
  // Android: an auth-bound Keystore key prompts on EVERY use, including the silent token refresh after an
  // unlock, which showed as a second fingerprint prompt. There the item is Keystore-encrypted without the
  // auth binding and the app shows one biometric prompt itself before reading (see readSecureToken).
  if (requireAuthentication && Platform.OS === "ios") {
    options.requireAuthentication = true;
    options.authenticationPrompt = promptMessage;
  }
  return options;
}

function isBiometricCancellationError(err) {
  const message = String(err?.message || err || "").toLowerCase();
  const code = String(err?.code || err?.error || "").toLowerCase();
  return (
    code.includes("cancel") ||
    code === "user_fallback" ||
    code === "authentication_failed" ||
    code === "invalid_context" ||
    message.includes("cancel") ||
    message.includes("canceled") ||
    message.includes("cancelled") ||
    message.includes("authentication failed") ||
    message.includes("user interaction is not allowed")
  );
}

async function readSecureToken({ authenticate = false, promptMessage = "Unlock ChurPay" } = {}) {
  if (__DEV__) console.log("[secure] read", { authenticate, promptMessage });
  try {
    const mods = await loadBiometricModules();
    if (!mods) return null;
    const { SecureStore } = mods;

    if (authenticate) {
      try {
        if (Platform.OS !== "ios") await promptBiometricAuthentication(promptMessage);
        const protectedOptions = buildSecureTokenOptions(SecureStore, {
          requireAuthentication: true,
          promptMessage,
        });
        if (Platform.OS === "ios") {
          const protectedToken = await SecureStore.getItemAsync(SECURE_TOKEN_KEY, protectedOptions);
          if (protectedToken) return protectedToken;
        } else {
          // Android: the item is Keystore-encrypted without auth binding (see buildSecureTokenOptions).
          // Items saved before 2026-09-13 were bound to an auth-required key and throw on a plain read;
          // read those the old way once (one more system prompt) and re-save them under the new scheme.
          let plainToken = null;
          try {
            plainToken = await SecureStore.getItemAsync(SECURE_TOKEN_KEY, protectedOptions);
          } catch (plainErr) {
            if (__DEV__) console.log("[secure] plain read failed, trying legacy", plainErr?.message || plainErr);
          }
          if (plainToken) return plainToken;
          const legacyToken = await SecureStore.getItemAsync(SECURE_TOKEN_KEY, { requireAuthentication: true, authenticationPrompt: promptMessage }).catch((legacyErr) => {
            if (__DEV__) console.log("[secure] legacy read failed", legacyErr?.message || legacyErr);
            return null;
          });
          if (legacyToken) {
            await SecureStore.deleteItemAsync(SECURE_TOKEN_KEY).catch(() => {});
            await SecureStore.setItemAsync(SECURE_TOKEN_KEY, legacyToken, protectedOptions).catch(() => {});
            return legacyToken;
          }
        }
      } catch (err) {
        if (isBiometricCancellationError(err)) throw createBiometricAuthenticationError(err?.code || err?.message);
        throw err;
      }
      return null;
    }

    const token = await SecureStore.getItemAsync(SECURE_TOKEN_KEY);
    if (token) return token;

    return null;
  } catch (err) {
    if (err?.isBiometricAuthError) throw err;
    // User cancelled biometric prompt or device auth unavailable.
    return null;
  }
}

async function writeSecureToken(token, { requireAuthentication = false, promptMessage = "Unlock ChurPay" } = {}) {
  if (__DEV__) console.log("[secure] write", { requireAuthentication, promptMessage, hasToken: !!token });
  const mods = await loadBiometricModules();
  if (!mods) {
    throw new Error(
      'Biometric modules not installed. Run: "npx expo install expo-secure-store expo-local-authentication"'
    );
  }
  const { SecureStore } = mods;
  const normalizedToken = typeof token === "string" ? token.trim() : String(token || "").trim();

  if (!normalizedToken) {
    await SecureStore.deleteItemAsync(SECURE_TOKEN_KEY).catch(() => {});
    return;
  }

  const options = buildSecureTokenOptions(SecureStore, {
    requireAuthentication,
    promptMessage,
  });
  if (requireAuthentication) {
    await SecureStore.deleteItemAsync(SECURE_TOKEN_KEY).catch(() => {});
  }
  await SecureStore.setItemAsync(SECURE_TOKEN_KEY, normalizedToken, options);
}

async function clearSecureToken() {
  const mods = await loadBiometricModules();
  if (!mods) return;
  const { SecureStore } = mods;
  await SecureStore.deleteItemAsync(SECURE_TOKEN_KEY).catch(() => {});
}

async function readTokenFromStorage() {
  const entries = await AsyncStorage.multiGet([TOKEN_KEY, LEGACY_TOKEN_KEY]);
  const tokenByKey = Object.fromEntries(entries);
  const current = tokenByKey[TOKEN_KEY] || null;
  const legacy = tokenByKey[LEGACY_TOKEN_KEY] || null;

  if (current) return current;
  if (!legacy) return null;

  // Migrate legacy key transparently.
  await AsyncStorage.setItem(TOKEN_KEY, legacy);
  await AsyncStorage.removeItem(LEGACY_TOKEN_KEY);
  return legacy;
}

export async function loadSessionToken({ authenticateBiometric = true } = {}) {
  const biometricEnabled = await getBiometricEnabled().catch(() => false);
  if (biometricEnabled && !authenticateBiometric) {
    cachedToken = null;
    return null;
  }

  const secure = await readSecureToken({
    authenticate: biometricEnabled && authenticateBiometric,
    promptMessage: "Unlock ChurPay",
  });
  if (secure) {
    await AsyncStorage.multiRemove([TOKEN_KEY, LEGACY_TOKEN_KEY]).catch(() => {});
    cachedToken = secure;
    return cachedToken;
  }

  if (biometricEnabled) {
    if (!authenticateBiometric) {
      cachedToken = null;
      return null;
    }

    const legacy = await readTokenFromStorage();
    if (legacy) {
      await promptBiometricAuthentication("Unlock ChurPay");
      await writeSecureToken(legacy, {
        requireAuthentication: true,
        promptMessage: "Unlock ChurPay",
      });
      await AsyncStorage.multiRemove([TOKEN_KEY, LEGACY_TOKEN_KEY]);
      cachedToken = legacy;
      return cachedToken;
    }

    cachedToken = null;
    return null;
  }

  const stored = await readTokenFromStorage();
  if (stored) {
    const secureWriteOk = await writeSecureToken(stored, {
      requireAuthentication: false,
      promptMessage: "Unlock ChurPay",
    })
      .then(() => true)
      .catch(() => false);
    if (secureWriteOk) {
      await AsyncStorage.multiRemove([TOKEN_KEY, LEGACY_TOKEN_KEY]);
    }
  }
  cachedToken = stored || null;
  return cachedToken;
}

async function ensureSessionTokenLoaded() {
  if (cachedToken) return cachedToken;
  if (!tokenLoadPromise) {
    tokenLoadPromise = loadSessionToken().finally(() => {
      tokenLoadPromise = null;
    });
  }
  return tokenLoadPromise;
}

export async function setSessionToken(token) {
  const normalizedToken = typeof token === "string" ? token.trim() : String(token || "").trim();
  cachedToken = normalizedToken || null;
  const biometricEnabled = await getBiometricEnabled().catch(() => false);

  if (!normalizedToken) {
    await AsyncStorage.multiRemove([TOKEN_KEY, LEGACY_TOKEN_KEY]);
    await clearSecureToken();
    return;
  }

  const secureWriteOk = await writeSecureToken(normalizedToken, {
    requireAuthentication: biometricEnabled,
    promptMessage: "Unlock ChurPay",
  })
    .then(() => true)
    .catch(() => false);
  if (secureWriteOk) {
    await AsyncStorage.multiRemove([TOKEN_KEY, LEGACY_TOKEN_KEY]);
  } else {
    if (biometricEnabled) {
      await AsyncStorage.setItem(BIOMETRIC_ENABLED_KEY, "0").catch(() => {});
    }
    await AsyncStorage.setItem(TOKEN_KEY, normalizedToken);
    await AsyncStorage.removeItem(LEGACY_TOKEN_KEY);
  }
}

export async function setBiometricEnabled(enabled) {
  const next = !!enabled;

  if (next) {
    const capability = await canUseBiometrics();
    if (!capability.ok) throw new Error(capability.reason || "Biometrics unavailable");

    const mods = await loadBiometricModules();
    if (!mods) {
      throw new Error(
        'Biometric modules not installed. Run: "npx expo install expo-secure-store expo-local-authentication"'
      );
    }
    // Migrate existing token into OS-protected SecureStore if present.
    const legacy = (await readTokenFromStorage()) || cachedToken;
    if (!legacy) {
      throw new Error("Sign in again before enabling biometric unlock.");
    } else {
      await promptBiometricAuthentication("Enable biometric unlock");
      await writeSecureToken(legacy, {
        requireAuthentication: true,
        promptMessage: "Enable biometric unlock",
      });
      await AsyncStorage.multiRemove([TOKEN_KEY, LEGACY_TOKEN_KEY]);
      cachedToken = String(legacy || "").trim();
    }
    await AsyncStorage.setItem(BIOMETRIC_ENABLED_KEY, "1");
    return true;
  }

  await AsyncStorage.setItem(BIOMETRIC_ENABLED_KEY, "0");
  const tokenToKeep =
    String(cachedToken || "").trim() ||
    (await readSecureToken({
      authenticate: false,
    }));
  if (tokenToKeep) {
    const secureWriteOk = await writeSecureToken(tokenToKeep, {
      requireAuthentication: false,
      promptMessage: "Unlock ChurPay",
    })
      .then(() => true)
      .catch(() => false);
    if (secureWriteOk) {
      await AsyncStorage.multiRemove([TOKEN_KEY, LEGACY_TOKEN_KEY]);
    } else {
      await AsyncStorage.setItem(TOKEN_KEY, tokenToKeep);
      await AsyncStorage.removeItem(LEGACY_TOKEN_KEY);
    }
    cachedToken = tokenToKeep;
  }
  return false;
}

// Sign out on this phone but keep the Face ID / fingerprint-protected copy of the session, so the next unlock opens
// it again (founder 2026-10-12: "biometric always fail" — the away-timeout and Log out deleted the saved session while
// biometric unlock stayed on, so every later fingerprint found nothing). Only when biometric unlock is on; otherwise
// the session is wiped as before. Returns true when a locked copy was kept.
export async function lockSessionForBiometricUnlock() {
  const biometricOn = await getBiometricEnabled().catch(() => false);
  // no fingerprint or Face ID to lock behind: the caller signs out fully (logout() also ends the key on the server)
  if (!biometricOn) return false;
  cachedToken = null;
  await AsyncStorage.multiRemove([TOKEN_KEY, LEGACY_TOKEN_KEY]).catch(() => {});
  return true;
}

export async function disableBiometricUnlockForSharedDevice() {
  const existingToken = String(cachedToken || "").trim();
  await AsyncStorage.setItem(BIOMETRIC_ENABLED_KEY, "0");
  if (existingToken) {
    const secureWriteOk = await writeSecureToken(existingToken, {
      requireAuthentication: false,
      promptMessage: "Unlock ChurPay",
    })
      .then(() => true)
      .catch(() => false);
    if (secureWriteOk) {
      await AsyncStorage.multiRemove([TOKEN_KEY, LEGACY_TOKEN_KEY]);
    } else {
      await AsyncStorage.setItem(TOKEN_KEY, existingToken);
    }
    await AsyncStorage.removeItem(LEGACY_TOKEN_KEY);
  }
  return false;
}

async function request(path, { method = "GET", body, auth = true, timeoutMs = DEFAULT_TIMEOUT, headers: extraHeaders = {}, expectedToken } = {}) {
  const methodUpper = String(method || "GET")
    .trim()
    .toUpperCase();
  const now = Date.now();
  if (now < rateLimitBlockedUntil) {
    const waitSeconds = Math.max(1, Math.ceil((rateLimitBlockedUntil - now) / 1000));
    throw new Error(`Too many requests. Retry in ${waitSeconds}s.`);
  }

  if (expectedToken && expectedToken !== cachedToken) throw new Error("Account changed. Saved work remains with the original account.");
  const headers = { "Content-Type": "application/json", ...extraHeaders };
  if (auth) {
    if (!cachedToken) {
      await ensureSessionTokenLoaded();
    }
    if (cachedToken) {
      headers.Authorization = `Bearer ${cachedToken}`;
    }
  }

  const url = resolveUrl(path);
  const requestKey =
    methodUpper === "GET" ? `${methodUpper}:${auth ? "auth" : "anon"}:${cachedToken || ""}:${url}` : "";
  if (requestKey && inFlightGetRequests.has(requestKey)) {
    return inFlightGetRequests.get(requestKey);
  }

  const requestPromise = (async () => {
    let res;
    try {
      res = await fetchWithTimeout(
        url,
        {
          method: methodUpper,
          headers,
          body: typeof body === "undefined" ? undefined : JSON.stringify(body),
        },
        timeoutMs
      );
    } catch (e) {
      if (e?.name === "AbortError") {
        const err = new Error("Request timed out");
        err.code = "REQUEST_TIMEOUT";
        err.path = path;
        throw err;
      }
      throw e;
    }

    const text = await res.text().catch(() => "");
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch (_) {
      /* best-effort: non-JSON body (HTML error page etc) — json stays null, raw text used for error message */
    }

    if (!res.ok) {
      const ct = String(res.headers?.get?.("content-type") || "");
      const isHtml = ct.includes("text/html") || /^\s*</.test(text || "");
      const urlNoQuery = (() => {
        try {
          const u = new URL(url);
          u.search = "";
          u.hash = "";
          return u.toString();
        } catch (_err) {
          return url;
        }
      })();
      const fallback = isHtml
        ? `HTTP ${res.status}: API returned HTML from ${urlNoQuery} (route missing or wrong API base URL)`
        : `HTTP ${res.status}: ${text}`;
      const err = new Error(json?.error || fallback);
      // Preserve structured error details for UI flows (e.g. email verification required).
      err.status = res.status;
      if (json && typeof json === "object") {
        if (json.code) err.code = json.code;
        if (json.email) err.email = json.email;
        err.data = json;
      }
      if (res.status === 429) {
        const waitSeconds = parseRetryAfterSeconds(res.headers?.get?.("Retry-After"));
        rateLimitBlockedUntil = Date.now() + waitSeconds * 1000;
        err.message = `Too many requests. Retry in ${waitSeconds}s.`;
      }
      if (auth && res.status === 401 && headers.Authorization === `Bearer ${cachedToken}`) {
        const withinLoginGrace = recentLoginAt > 0 && Date.now() - recentLoginAt < POST_LOGIN_GRACE_MS;
        if (!authFailureSuspended && !withinLoginGrace) {
          if (__DEV__) console.warn("[auth] failure handler fired", res.status, path);
          cachedToken = null;
          await AsyncStorage.multiRemove([TOKEN_KEY, LEGACY_TOKEN_KEY]).catch(() => {});
          await clearSecureToken();
          try {
            await authFailureHandler?.({ status: res.status, error: err, path, method: methodUpper });
          } catch (_handlerErr) {
            // Keep auth failure cleanup best-effort.
          }
        } else if (__DEV__) {
          console.warn(
            "[auth] failure suppressed (suspended:",
            authFailureSuspended,
            "grace:",
            withinLoginGrace,
            ")",
            res.status,
            path
          );
        }
      }
      throw err;
    }

    if (rateLimitBlockedUntil && Date.now() >= rateLimitBlockedUntil) {
      rateLimitBlockedUntil = 0;
    }
    return json;
  })();

  if (!requestKey) {
    return requestPromise;
  }

  inFlightGetRequests.set(requestKey, requestPromise);
  try {
    return await requestPromise;
  } finally {
    if (inFlightGetRequests.get(requestKey) === requestPromise) {
      inFlightGetRequests.delete(requestKey);
    }
  }
}


// Public settings for the app (no sign-in). Short timeout: the app must never wait on this.
export async function getAppSettings() {
  return request("/public/app-settings", { auth: false, timeoutMs: 6000 });
}

export async function registerMember(payload) {
  const data = await request("/auth/register", { method: "POST", body: payload, auth: false });
  if (data?.token) await setSessionToken(data.token);
  return data;
}

export async function login(payload) {
  const data = await request("/auth/login", { method: "POST", body: payload, auth: false });
  if (data?.token) await setSessionToken(data.token);
  return data;
}

// Exchange the stored (possibly expired) access token for a fresh one. Biometric unlock
// reads a token that was saved at last login; access tokens live only 12h, so without this
// a returning user's biometric session is dead by the next day. Returns the fresh token,
// or null if there is nothing to refresh / the server rejects it (caller falls back).
/** Biometric unlock at launch: one prompt, read the protected token, swap it for a fresh one.
    Returns null when biometrics are off, there is no saved session, or the person cancels. */
export async function unlockSessionWithBiometrics() {
  const enabled = await getBiometricEnabled().catch(() => false);
  if (!enabled) return null;
  let stored = null;
  try {
    stored = await loadSessionToken({ authenticateBiometric: true });
  } catch (err) {
    if (err?.isBiometricAuthError) return null;
    throw err;
  }
  if (!stored) {
    // Biometric unlock is on but no saved session exists anywhere (an earlier secure write failed or the
    // session was cleared). Turn the flag off so the person is not asked for a fingerprint at every launch
    // for nothing; signing in with the password offers to enable it again.
    await AsyncStorage.setItem(BIOMETRIC_ENABLED_KEY, "0").catch(() => {});
    return null;
  }
  const fresh = await refreshSessionToken().catch(() => null);
  return fresh || stored;
}

export async function refreshSessionToken() {
  if (__DEV__) console.log("[secure] refresh start", { cached: !!cachedToken });
  const current = cachedToken || (await readSecureToken({ authenticate: false }).catch(() => null));
  if (!current) return null;
  const data = await request("/auth/refresh", {
    method: "POST",
    body: { token: current },
    auth: false,
  });
  if (data?.token) {
    await setSessionToken(data.token);
    return data.token;
  }
  return null;
}

export async function authenticateGoogleMember(payload) {
  const data = await request("/auth/google/member", { method: "POST", body: payload, auth: false });
  if (data?.token) await setSessionToken(data.token);
  return data;
}

export async function authenticateAppleMember(payload) {
  const data = await request("/auth/apple/member", { method: "POST", body: payload, auth: false });
  if (data?.token) await setSessionToken(data.token);
  return data;
}

export async function loginMember(payload) {
  const data = await request("/auth/login/member", { method: "POST", body: payload, auth: false });
  if (data?.token) await setSessionToken(data.token);
  return data;
}

export async function loginAdmin(payload) {
  const data = await request("/auth/login/admin", { method: "POST", body: payload, auth: false });
  if (data?.token) await setSessionToken(data.token);
  return data;
}

export async function verifyAdminTwoFactor({ challengeId, code } = {}) {
  const data = await request("/auth/login/admin/verify-2fa", {
    method: "POST",
    body: { challengeId, code },
    auth: false,
  });
  if (data?.token) await setSessionToken(data.token);
  return data;
}

export async function resendAdminTwoFactor({ challengeId } = {}) {
  return request("/auth/login/admin/resend-2fa", {
    method: "POST",
    body: { challengeId },
    auth: false,
  });
}

export async function verifyMemberEmail({ identifier, email, code, token } = {}) {
  const body = {};
  if (identifier) body.identifier = identifier;
  if (email) body.email = email;
  if (code) body.code = code;
  if (token) body.token = token;
  const data = await request("/auth/verify-email", { method: "POST", body, auth: false });
  if (data?.token) await setSessionToken(data.token);
  return data;
}

export async function resendMemberVerification({ identifier, email } = {}) {
  const body = {};
  if (identifier) body.identifier = identifier;
  if (email) body.email = email;
  return request("/auth/resend-verification", { method: "POST", body, auth: false });
}

export function requestPasswordReset({ identifier } = {}) {
  return request("/auth/password-reset/request", { method: "POST", body: { identifier }, auth: false });
}

export function confirmPasswordReset({ identifier, code, token, newPassword, newPasswordConfirm } = {}) {
  const body = { identifier, newPassword, newPasswordConfirm };
  if (code) body.code = code;
  if (token) body.token = token;
  return request("/auth/password-reset/confirm", { method: "POST", body, auth: false });
}

// Signing out ends this sign-in on the server too, not only on this phone (2026-11-27 break test: a key kept
// working after Sign out). The phone is signed out even when the server cannot be reached.
export async function logout() {
  const ending = String(cachedToken || "").trim();
  if (ending) {
    try {
      await request("/auth/logout", { method: "POST", auth: false, timeoutMs: 5000, headers: { Authorization: `Bearer ${ending}` } });
    } catch (_err) {
      // offline or slow: the key is still removed from this phone below
    }
  }
  await setSessionToken(null);
}

export function getProfile() {
  return request("/auth/me");
}

export function updateProfile(body) {
  return request("/auth/profile/me", { method: "PATCH", body });
}

export async function deleteMyAccount() {
  const data = await request("/auth/profile/me", { method: "DELETE", body: {} });
  await setSessionToken(null);
  return data;
}

export async function joinChurch(joinCode) {
  const data = await request("/auth/profile/church", { method: "POST", body: { joinCode } });
  // Server may re-issue a token to keep church_id in sync after switching churches.
  if (data?.token) await setSessionToken(data.token);
  return data;
}

export function getMyChurchProfile() {
  return request("/auth/church/me");
}

export function createMyChurchProfile({ name, joinCode, logoUrl }) {
  const body = { name };
  if (joinCode) body.joinCode = joinCode;
  if (typeof logoUrl !== "undefined") body.logoUrl = logoUrl;
  return request("/auth/church/me", { method: "POST", body });
}

export function updateMyChurchProfile({ name, joinCode, logoUrl }) {
  const body = {};
  if (typeof name !== "undefined") body.name = name;
  if (joinCode) body.joinCode = joinCode;
  if (typeof logoUrl !== "undefined") body.logoUrl = logoUrl;
  return request("/auth/church/me", { method: "PATCH", body });
}

export function lookupJoinCode(joinCode) {
  return request("/auth/churches/join", { method: "POST", body: { joinCode }, auth: false });
}

export function searchChurchesPublic(query, { limit = 10 } = {}) {
  const q = String(query || "").trim();
  const params = new URLSearchParams();
  if (q) params.append("query", q);
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/public/churches/search${qs ? `?${qs}` : ""}`, { auth: false });
}

export function listChurpayProjects({ limit = 30, offset = 0 } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  if (offset) params.append("offset", String(offset));
  const qs = params.toString();
  return request(`/public/projects${qs ? `?${qs}` : ""}`, { auth: false });
}

export function getPublicGiveContext({ joinCode, fundCode, amount } = {}) {
  const code = String(joinCode || "")
    .trim()
    .toUpperCase();
  if (!code) return Promise.reject(new Error("joinCode is required"));
  const params = new URLSearchParams();
  params.append("joinCode", code);
  if (fundCode) params.append("fund", String(fundCode).trim().toLowerCase());
  if (typeof amount !== "undefined" && amount !== null && amount !== "") {
    params.append("amount", String(amount));
  }
  const qs = params.toString();
  return request(`/public/give/context${qs ? `?${qs}` : ""}`, { auth: false });
}

export function listFunds(includeInactive = false) {
  const query = includeInactive ? "?includeInactive=1" : "";
  return request(`/funds${query}`);
}

export function getChurchQr({ fundId, amount } = {}) {
  const params = new URLSearchParams();
  if (fundId) params.append("fundId", fundId);
  if (typeof amount !== "undefined" && amount !== null && amount !== "") {
    params.append("amount", amount);
  }
  const qs = params.toString();
  return request(`/churches/me/qr${qs ? `?${qs}` : ""}`);
}

export function createFund({ name, code, active = true }) {
  return request("/funds", { method: "POST", body: { name, code, active } });
}

export function updateFund({ fundId, name, active }) {
  return request(`/funds/${fundId}`, { method: "PATCH", body: { name, active } });
}

export function getChurchPaystackStatus() {
  return request("/churches/paystack/status");
}

export function getAdminNextPayoutEstimate() {
  return request("/admin/payouts/next-estimate");
}

export function listAdminDeviceAccounts() {
  return request("/admin/device-accounts");
}

export function listChurchPaystackBanks({ country = "south africa" } = {}) {
  const params = new URLSearchParams();
  if (country) params.append("country", String(country));
  const qs = params.toString();
  return request(`/churches/paystack/banks${qs ? `?${qs}` : ""}`);
}

export function resolveChurchPaystackAccount({ accountNumber, bankCode } = {}) {
  return request("/churches/paystack/resolve-account", {
    method: "POST",
    body: { accountNumber, bankCode },
  });
}

export function connectChurchPaystack({ businessName, settlementBank, accountNumber, percentageCharge } = {}) {
  const body = {};
  if (businessName) body.businessName = businessName;
  if (settlementBank) body.settlementBank = settlementBank;
  if (accountNumber) body.accountNumber = accountNumber;
  if (typeof percentageCharge !== "undefined" && percentageCharge !== null && percentageCharge !== "") {
    body.percentageCharge = percentageCharge;
  }
  return request("/churches/paystack/connect", { method: "POST", body });
}

export function disconnectChurchPaystack() {
  return request("/churches/paystack/disconnect", { method: "POST", body: {} });
}

// Where a church is, how to reach it and its next services (the sign-in "This Sunday" card). No sign-in needed.
export function getPublicChurchVisit(churchId) {
  return request(`/public/churches/${encodeURIComponent(String(churchId || ""))}/visit`, { auth: false, timeoutMs: 8000 });
}

export function getPaymentMethods() {
  return request("/payment-methods");
}

// Removes a saved card (revoked, not deleted). Returns { cardsLeft, recurringUsingCard }.
export function removeSavedPaymentMethod(methodId) {
  return request(`/payment-methods/${encodeURIComponent(String(methodId || ""))}`, { method: "DELETE" });
}

export function createPaymentIntent({ fundId, amount, saveCard, useSavedCard, savedPaymentMethodId, anonymous, paymentMethod, idempotencyKey, campusId, coverCardFee } = {}) {
  if (DEMO_MODE) {
    return request("/simulate-payment", { method: "POST", body: { fundId, amount, channel: "mobile_demo", anonymous: !!anonymous } });
  }
  const body = { fundId, amount };
  if (saveCard) body.saveCard = true;
  if (useSavedCard) body.useSavedCard = true;
  if (savedPaymentMethodId) body.savedPaymentMethodId = savedPaymentMethodId;
  if (anonymous) body.anonymous = true;
  if (paymentMethod) body.paymentMethod = paymentMethod;
  if (campusId) body.campusId = campusId;
  // the member adds Paystack's card fee so the church receives the whole gift (founder 2026-10-27)
  if (coverCardFee) body.coverCardFee = true;
  const headers = {};
  const normalizedIdempotencyKey = String(idempotencyKey || "").trim();
  if (normalizedIdempotencyKey) headers["Idempotency-Key"] = normalizedIdempotencyKey;
  return request("/payment-intents", { method: "POST", body, headers, timeoutMs: PAYMENT_WRITE_TIMEOUT });
}

export function getPaymentPricingPreview({ amount, coverCardFee } = {}) {
  const params = new URLSearchParams();
  params.append("amount", String(amount ?? ""));
  if (coverCardFee) params.append("coverCardFee", "1");
  return request(`/payment-intents/pricing-preview?${params.toString()}`);
}

export function createExternalGivingPaymentIntent({ joinCode, fundId, fundCode, amount, channel, anonymous, paymentMethod } = {}) {
  const body = { joinCode, amount };
  if (fundId) body.fundId = fundId;
  if (fundCode) body.fundCode = fundCode;
  if (channel) body.channel = channel;
  if (anonymous) body.anonymous = true;
  if (paymentMethod) body.paymentMethod = paymentMethod;
  return request("/external-giving/payment-intents", { method: "POST", body });
}

export function getExternalGivingPricingPreview({ joinCode, amount } = {}) {
  const params = new URLSearchParams();
  params.append("joinCode", String(joinCode || "").trim().toUpperCase());
  params.append("amount", String(amount ?? ""));
  return request(`/external-giving/pricing-preview?${params.toString()}`);
}

export function createExternalCashGiving({
  joinCode,
  fundId,
  fundCode,
  amount,
  flow,
  serviceDate,
  notes,
  channel,
  anonymous,
} = {}) {
  const body = { joinCode, amount };
  if (fundId) body.fundId = fundId;
  if (fundCode) body.fundCode = fundCode;
  if (flow) body.flow = flow;
  if (serviceDate) body.serviceDate = serviceDate;
  if (notes) body.notes = notes;
  if (channel) body.channel = channel;
  if (anonymous) body.anonymous = true;
  return request("/external-giving/cash-givings", { method: "POST", body });
}

export function createRecurringGiving({ fundId, amount, frequency, billingDate, cycles, notes, useSavedCard, savedPaymentMethodId } = {}) {
  const body = { fundId, amount };
  // the card already saved: charged at once, no Paystack checkout (founder 2026-10-23)
  if (useSavedCard) body.useSavedCard = true;
  if (savedPaymentMethodId) body.savedPaymentMethodId = savedPaymentMethodId;
  if (frequency) body.frequency = frequency;
  if (billingDate) body.billingDate = billingDate;
  if (typeof cycles !== "undefined" && cycles !== null && cycles !== "") body.cycles = cycles;
  if (notes) body.notes = notes;
  return request("/recurring-givings", { method: "POST", body });
}

export function listRecurringGivings({ limit = 50, offset = 0 } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  if (offset) params.append("offset", String(offset));
  const qs = params.toString();
  return request(`/recurring-givings${qs ? `?${qs}` : ""}`);
}

export function cancelRecurringGiving(recurringGivingId) {
  const id = String(recurringGivingId || "").trim();
  if (!id) return Promise.reject(new Error("recurringGivingId is required"));
  return request(`/recurring-givings/${encodeURIComponent(id)}/cancel`, { method: "POST", body: {} });
}

export function getChurchLifeStatus() {
  return request("/church-life/status", { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

/** The running order for a published service (church_service_plans), read by the pastors app. */
// Every serving team with its people: position, the date they started, leader, next review (volunteers.read).
export function getAdminServing() {
  return request("/admin/serving", { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

// Ratings of one volunteer's position, with comments, from leaders, pastors and the office (volunteers.read / .write).
export function getServingRatings(termId) {
  return request(`/admin/serving/terms/${encodeURIComponent(termId)}/ratings`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
export function rateVolunteer(termId, body) {
  return request(`/admin/serving/terms/${encodeURIComponent(termId)}/ratings`, { method: "POST", body });
}
// A team leader's own teams and their people, and rating them (member app, My team).
export function getMyTeams() {
  return request("/church-life/my-teams", { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
export function getMyTeamRatings(termId) {
  return request(`/church-life/my-teams/terms/${encodeURIComponent(termId)}/ratings`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
export function rateMyTeamMember(termId, body) {
  return request(`/church-life/my-teams/terms/${encodeURIComponent(termId)}/ratings`, { method: "POST", body });
}

// The office's view of one service (running order, teams and who is on them). Staff with services.read: the pastors app.
export function getAdminServicePlanning(serviceId) {
  return request(`/admin/planning/services/${encodeURIComponent(serviceId)}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function getChurchLifeServicePlan(serviceId) {
  return request(`/church-life/services/${encodeURIComponent(serviceId)}/plan`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function listChurchLifeServices({ limit = 40, from } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  if (from) params.append("from", String(from));
  const qs = params.toString();
  return request(`/church-life/services${qs ? `?${qs}` : ""}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function createChurchLifeCheckIn({
  clientActionId, sessionToken,
  serviceId,
  method = "TAP",
  location,
  notes,
  visitorName,
  visitorPhone,
  visitorEmail,
  visitorDateOfBirth,
  visitorAddress,
  visitorCameWith,
  visitorHeardAbout,
  visitorNotes,
  householdMemberPks,
} = {}) {
  const body = { serviceId, method };
  if (Array.isArray(householdMemberPks) && householdMemberPks.length) body.householdMemberPks = householdMemberPks;
  if (location) body.location = location;
  if (notes) body.notes = notes;
  if (visitorName) body.visitorName = visitorName;
  if (visitorPhone) body.visitorPhone = visitorPhone;
  if (visitorEmail) body.visitorEmail = visitorEmail;
  if (visitorDateOfBirth) body.visitorDateOfBirth = visitorDateOfBirth;
  if (visitorAddress) body.visitorAddress = visitorAddress;
  if (visitorCameWith) body.visitorCameWith = visitorCameWith;
  if (visitorHeardAbout) body.visitorHeardAbout = visitorHeardAbout;
  if (visitorNotes) body.visitorNotes = visitorNotes;
  return request("/church-life/check-ins", { method: "POST", body: { ...body, clientActionId }, expectedToken: sessionToken });
}

export function createChurchLifeApology({ serviceId, reason, message, attendees, untilDate, clientActionId, sessionToken } = {}) {
  const body = { serviceId };
  if (reason) body.reason = reason;
  if (message) body.message = message;
  if (Array.isArray(attendees) && attendees.length) body.attendees = attendees;
  if (untilDate) body.untilDate = untilDate;
  return request("/church-life/apologies", { method: "POST", body: { ...body, clientActionId }, expectedToken: sessionToken });
}

export function listChurchLifeEvents({ limit = 50, includePastDays = 0 } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  if (includePastDays || includePastDays === 0) params.append("includePastDays", String(includePastDays));
  const qs = params.toString();
  return request(`/church-life/events${qs ? `?${qs}` : ""}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

// A member of another church checks in to a church's online service with their Churpay account (2026-10-14).
export function checkInOnlineVisit({ serviceId, allowContact = false } = {}) {
  const id = String(serviceId || "").trim();
  if (!id) return Promise.reject(new Error("serviceId is required"));
  return request("/church-life/online-visit", { method: "POST", body: { serviceId: id, allowContact: allowContact === true } });
}

// A member of another church checks in at the church they are visiting, in person, by its QR code (2026-10-20).
export function checkInPersonVisit({ serviceId = "", churchId = "", campusId = "", allowContact = false } = {}) {
  const body = { allowContact: allowContact === true };
  if (String(serviceId || "").trim()) body.serviceId = String(serviceId).trim();
  if (String(churchId || "").trim()) body.churchId = String(churchId).trim();
  if (String(campusId || "").trim()) body.campusId = String(campusId).trim();
  if (!body.serviceId && !body.churchId) return Promise.reject(new Error("serviceId or churchId is required"));
  return request("/church-life/visit-checkin", { method: "POST", body });
}

export function createChurchLifeEventTicketCheckout(eventId, { quantity = 1, ticketTypeId = "", promoCode = "" } = {}) {
  const id = String(eventId || "").trim();
  if (!id) return Promise.reject(new Error("eventId is required"));
  const body = { quantity: Math.max(1, Number.parseInt(String(quantity || "1"), 10) || 1) };
  if (ticketTypeId) body.ticketTypeId = String(ticketTypeId);
  if (String(promoCode || "").trim()) body.promoCode = String(promoCode).trim();
  return request(`/church-life/events/${encodeURIComponent(id)}/ticket-checkout`, {
    method: "POST",
    body,
  });
}

export function listChurchLifeGroups({ limit = 40, includeInactive = false } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  if (includeInactive) params.append("includeInactive", "1");
  const qs = params.toString();
  return request(`/church-life/groups${qs ? `?${qs}` : ""}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function listChurchLifeGroupMeetings(groupId, { status, limit = 40, includePastDays = 120 } = {}) {
  const id = String(groupId || "").trim();
  if (!id) return Promise.reject(new Error("groupId is required"));
  const params = new URLSearchParams();
  if (status) params.append("status", String(status));
  if (limit) params.append("limit", String(limit));
  if (includePastDays || includePastDays === 0) params.append("includePastDays", String(includePastDays));
  const qs = params.toString();
  return request(`/church-life/groups/${encodeURIComponent(id)}/meetings${qs ? `?${qs}` : ""}`, {
    timeoutMs: CHURCH_LIFE_READ_TIMEOUT,
  });
}

export function listChurchLifeVolunteerTerms({
  status,
  limit = 80,
  includeHistory = false,
  dueWithinDays,
  campusId,
} = {}) {
  const params = new URLSearchParams();
  if (status) params.append("status", String(status));
  if (limit) params.append("limit", String(limit));
  if (includeHistory) params.append("includeHistory", "1");
  if (dueWithinDays || dueWithinDays === 0) params.append("dueWithinDays", String(dueWithinDays));
  if (campusId) params.append("campusId", String(campusId));
  const qs = params.toString();
  return request(`/church-life/volunteer-terms${qs ? `?${qs}` : ""}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function acceptChurchLifeVolunteerTerm(termId, { note } = {}) {
  const id = String(termId || "").trim();
  if (!id) return Promise.reject(new Error("termId is required"));
  const body = {};
  if (typeof note !== "undefined" && note !== null && String(note).trim()) {
    body.note = String(note).trim();
  }
  return request(`/church-life/volunteer-terms/${encodeURIComponent(id)}/accept`, {
    method: "POST",
    ...(Object.keys(body).length ? { body } : {}),
  });
}

export function declineChurchLifeVolunteerTerm(termId, { note } = {}) {
  const id = String(termId || "").trim();
  if (!id) return Promise.reject(new Error("termId is required"));
  const body = {};
  if (typeof note !== "undefined" && note !== null && String(note).trim()) {
    body.note = String(note).trim();
  }
  return request(`/church-life/volunteer-terms/${encodeURIComponent(id)}/decline`, {
    method: "POST",
    ...(Object.keys(body).length ? { body } : {}),
  });
}

export function listChurchLifeVolunteerSchedules({
  status,
  assignmentStatus,
  fromDate,
  toDate,
  includePastDays = 14,
  limit = 80,
  campusId,
} = {}) {
  const params = new URLSearchParams();
  if (status) params.append("status", String(status));
  if (assignmentStatus) params.append("assignmentStatus", String(assignmentStatus));
  if (fromDate) params.append("fromDate", String(fromDate));
  if (toDate) params.append("toDate", String(toDate));
  if (includePastDays || includePastDays === 0) params.append("includePastDays", String(includePastDays));
  if (limit) params.append("limit", String(limit));
  if (campusId) params.append("campusId", String(campusId));
  const qs = params.toString();
  return request(`/church-life/volunteer-schedules${qs ? `?${qs}` : ""}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function respondChurchLifeVolunteerSchedule(scheduleId, status, reason) {
  return request(`/church-life/volunteer-schedules/${encodeURIComponent(scheduleId)}/respond`, {
    method: "PATCH", body: { status, reason: reason || undefined },
  });
}

export function registerChurchLifeEvent(eventId, { ticketPaymentIntentId } = {}) {
  const id = String(eventId || "").trim();
  if (!id) return Promise.reject(new Error("eventId is required"));
  const body = {};
  const ticketIntentId = String(ticketPaymentIntentId || "").trim();
  if (ticketIntentId) body.ticketPaymentIntentId = ticketIntentId;
  return request(`/church-life/events/${encodeURIComponent(id)}/register`, {
    method: "POST",
    ...(Object.keys(body).length ? { body } : {}),
  });
}

export function getChurchLifeEventTicket(eventId) {
  const id = String(eventId || "").trim();
  if (!id) return Promise.reject(new Error("eventId is required"));
  return request(`/church-life/events/${encodeURIComponent(id)}/ticket`);
}

export function resolveChurchLifeEventTicket(ticketOrUrl) {
  const raw = String(ticketOrUrl || "").trim();
  if (!raw) return Promise.reject(new Error("ticket is required"));
  const params = new URLSearchParams();
  params.append("ticket", raw);
  return request(`/church-life/events/ticket?${params.toString()}`);
}

export function checkInChurchLifeEvent(eventId) {
  const id = String(eventId || "").trim();
  if (!id) return Promise.reject(new Error("eventId is required"));
  return request(`/church-life/events/${encodeURIComponent(id)}/check-in`, { method: "POST", body: {} });
}

export function cancelChurchLifeEventRegistration(eventId) {
  const id = String(eventId || "").trim();
  if (!id) return Promise.reject(new Error("eventId is required"));
  return request(`/church-life/events/${encodeURIComponent(id)}/cancel`, { method: "POST" });
}

export async function createChurchLifePrayerRequest({ category, visibility, subject, message, clientActionId, sessionToken } = {}) {
  const actionId = clientActionId || `${Date.now()}-${Math.random().toString(36).slice(2)}`;
  const body = { message, clientActionId: actionId };
  if (category) body.category = category;
  if (visibility) body.visibility = visibility;
  if (subject) body.subject = subject;
  try { return await request("/church-life/prayer-requests", { method: "POST", body, expectedToken: sessionToken }); }
  catch (err) { err.clientActionId = actionId; throw err; }
}

export function listChurchLifePrayerRequests({ limit = 40 } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/church-life/prayer-requests${qs ? `?${qs}` : ""}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function closePrayerRequest(requestId) {
  return request(`/church-life/prayer/${encodeURIComponent(requestId)}/close`, { method: "POST" });
}

export function listChurchLifeFamilyRelationships({ includeInactive = false, limit = 120 } = {}) {
  const params = new URLSearchParams();
  if (includeInactive) params.append("includeInactive", "1");
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/church-life/family/relationships${qs ? `?${qs}` : ""}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function listChurchLifeFamilyCandidates({ search, limit = 30, allowEmpty = false, relationshipType = "" } = {}) {
  const query = String(search || "").trim();
  if (!query && !allowEmpty) return Promise.reject(new Error("search is required"));
  const params = new URLSearchParams();
  if (query) params.append("search", query);
  if (allowEmpty) params.append("allowEmpty", "1");
  if (relationshipType) params.append("relationshipType", String(relationshipType).trim().toUpperCase());
  if (limit) params.append("limit", String(limit));
  return request(`/church-life/family/candidates?${params.toString()}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function createChurchLifeFamilyRelationship({
  relatedMemberPk,
  relatedMemberRef,
  relationshipType,
  notes,
} = {}) {
  const body = {};
  if (relatedMemberPk) body.relatedMemberPk = relatedMemberPk;
  if (relatedMemberRef) body.relatedMemberRef = relatedMemberRef;
  if (relationshipType) body.relationshipType = relationshipType;
  if (notes) body.notes = notes;
  return request("/church-life/family/relationships", { method: "POST", body });
}

export function deleteChurchLifeFamilyRelationship(relationshipId) {
  const id = String(relationshipId || "").trim();
  if (!id) return Promise.reject(new Error("relationshipId is required"));
  return request(`/church-life/family/relationships/${encodeURIComponent(id)}`, { method: "DELETE" });
}

/* ---------- household (2026-09-13): one record per home, confirmed by the people in it ---------- */
export function getMyHousehold() {
  return request("/church-life/household", { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
export function createMyHousehold({ name, addressLine1, addressLine2, suburb, city, province, postalCode } = {}) {
  return request("/church-life/household", { method: "POST", body: { name, addressLine1, addressLine2, suburb, city, province, postalCode } });
}
export function updateMyHouseholdAddress({ addressLine1, addressLine2, suburb, city, province, postalCode } = {}) {
  return request("/church-life/household/address", { method: "PATCH", body: { addressLine1, addressLine2, suburb, city, province, postalCode } });
}
export function inviteToMyHousehold({ phone, memberPk, role, name } = {}) {
  return request("/church-life/household/members", { method: "POST", body: { phone, memberPk, role, name } });
}
/** Tell your church about a family that needs help. They do not have to be members. */
export function raiseHelpRequest(body = {}) {
  return request("/church-life/help-requests", { method: "POST", body });
}
/** What I reported, and what I have been asked to go and do. Never anyone else's. */
export function listMyHelpRequests() {
  return request("/church-life/help-requests", { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
/** The church's open needs, for pastors and admins (staff only; a member gets 403). */
export function listChurchHelpRequests() {
  return request("/admin/church-life/help-requests?open=1", { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
/** A pastor takes a need ("I'll go") or closes it ("Helped"). */
export function updateChurchHelpRequest(id, body = {}) {
  return request(`/admin/church-life/help-requests/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

/** Purchase (founder 2026-10-27): ministry leaders ask to buy, pastors give their yes, the asker confirms it arrived. */
export function getPurchase() {
  return request("/admin/purchase", { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
export function askToBuy(body = {}) {
  return request("/admin/purchase/requests", { method: "POST", body });
}
export function decidePurchase(id, body = {}) {
  return request(`/admin/purchase/requests/${encodeURIComponent(id)}/decide`, { method: "POST", body });
}
export function receivePurchase(id, body = {}) {
  return request(`/admin/purchase/requests/${encodeURIComponent(id)}/receive`, { method: "POST", body });
}

/** What is on at church this year: activities, services and events the church made visible to members. */
// Pastors' diaries. Staff (pastors, secretary) read and edit /admin/church-life/pastor-diary; members read the
// public engagements only from /church-life/pastor-diary.
export function getPastorDiary({ from, to, pastor } = {}) {
  const params = new URLSearchParams();
  if (from) params.append("from", String(from));
  if (to) params.append("to", String(to));
  if (pastor) params.append("pastor", String(pastor));
  const qs = params.toString();
  return request(`/admin/church-life/pastor-diary${qs ? `?${qs}` : ""}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function createPastorEngagement(body) {
  return request("/admin/church-life/pastor-diary", { method: "POST", body });
}

export function updatePastorEngagement(id, body) {
  return request(`/admin/church-life/pastor-diary/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

export function deletePastorEngagement(id) {
  return request(`/admin/church-life/pastor-diary/${encodeURIComponent(id)}`, { method: "DELETE" });
}

export function getPublicPastorDiary({ from, to } = {}) {
  const params = new URLSearchParams();
  if (from) params.append("from", String(from));
  if (to) params.append("to", String(to));
  const qs = params.toString();
  return request(`/church-life/pastor-diary${qs ? `?${qs}` : ""}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function getChurchCalendar(year) {
  const y = Number(year) || new Date().getFullYear();
  return request(`/church-life/calendar?year=${encodeURIComponent(y)}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
/** Answer "I'm coming" or "I can't make it" for one service. Answering again replaces the earlier answer. */
export function rsvpToService(serviceId, { response = "COMING", guests = 0, note = "", source = "APP" } = {}) {
  const id = String(serviceId || "").trim();
  if (!id) return Promise.reject(new Error("A service is required."));
  return request(`/church-life/services/${encodeURIComponent(id)}/rsvp`, {
    method: "POST",
    body: { response, guests, note, source },
  });
}

// Find someone in your church by name to add to your household. Returns name and suburb only.
export function searchHouseholdPeople(query, { limit = 10 } = {}) {
  const q = String(query || "").trim();
  if (q.length < 2) return Promise.resolve({ ok: true, people: [] });
  const params = new URLSearchParams({ q });
  if (limit) params.append("limit", String(limit));
  return request(`/church-life/household/search?${params.toString()}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
export function confirmHousehold(householdId, { decline = false } = {}) {
  return request("/church-life/household/confirm", { method: "POST", body: { householdId, decline } });
}
export function cancelHouseholdInvite(inviteId) {
  return request(`/church-life/household/invites/${encodeURIComponent(inviteId)}`, { method: "DELETE" });
}
export function removeFromMyHousehold(memberPk) {
  return request(`/church-life/household/members/${encodeURIComponent(memberPk)}`, { method: "DELETE" });
}

export function listChurchLifeHouseholdChildren({ includeInactive = false, limit = 120 } = {}) {
  const params = new URLSearchParams();
  if (includeInactive) params.append("includeInactive", "1");
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/church-life/household/children${qs ? `?${qs}` : ""}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function listChurchLifeHouseholdMemberCandidates({
  search,
  limit = 30,
  allowEmpty = false,
  includeAll = false,
  preferChildren = false,
  childrenOnly = false,
  parentMemberPk = "",
} = {}) {
  const query = String(search || "").trim();
  if (!query && !allowEmpty) return Promise.reject(new Error("search is required"));
  const params = new URLSearchParams();
  if (query) params.append("search", query);
  if (allowEmpty) params.append("allowEmpty", "1");
  if (includeAll) params.append("includeAll", "1");
  if (preferChildren) params.append("preferChildren", "1");
  if (childrenOnly) params.append("childrenOnly", "1");
  if (parentMemberPk) params.append("parentMemberPk", String(parentMemberPk).trim());
  if (limit) params.append("limit", String(limit));
  return request(`/church-life/household/member-candidates?${params.toString()}`, {
    timeoutMs: CHURCH_LIFE_READ_TIMEOUT,
  });
}

export function createChurchLifeHouseholdChild({
  childMemberPk,
  childMemberRef,
  childName,
  dateOfBirth,
  gender,
  relationship,
  schoolGrade,
  notes,
  active,
  shareAddress = true,
  overwriteAddress = false,
} = {}) {
  const body = {};
  if (childMemberPk) body.childMemberPk = childMemberPk;
  if (childMemberRef) body.childMemberRef = childMemberRef;
  if (childName) body.childName = childName;
  if (dateOfBirth) body.dateOfBirth = dateOfBirth;
  if (gender) body.gender = gender;
  if (relationship) body.relationship = relationship;
  if (schoolGrade) body.schoolGrade = schoolGrade;
  if (notes) body.notes = notes;
  if (typeof active !== "undefined") body.active = !!active;
  body.shareAddress = shareAddress !== false;
  body.overwriteAddress = overwriteAddress === true;
  return request("/church-life/household/children", { method: "POST", body });
}

export function updateChurchLifeHouseholdChild(
  childId,
  {
    childMemberPk,
    childMemberRef,
    childName,
    dateOfBirth,
    gender,
    relationship,
    schoolGrade,
    notes,
    active,
    shareAddress,
    overwriteAddress,
    overwriteEmergencyContact,
  } = {}
) {
  const id = String(childId || "").trim();
  if (!id) return Promise.reject(new Error("childId is required"));
  const body = {};
  if (typeof childMemberPk !== "undefined") body.childMemberPk = childMemberPk;
  if (typeof childMemberRef !== "undefined") body.childMemberRef = childMemberRef;
  if (typeof childName !== "undefined") body.childName = childName;
  if (typeof dateOfBirth !== "undefined") body.dateOfBirth = dateOfBirth;
  if (typeof gender !== "undefined") body.gender = gender;
  if (typeof relationship !== "undefined") body.relationship = relationship;
  if (typeof schoolGrade !== "undefined") body.schoolGrade = schoolGrade;
  if (typeof notes !== "undefined") body.notes = notes;
  if (typeof active !== "undefined") body.active = !!active;
  if (typeof shareAddress !== "undefined") body.shareAddress = shareAddress !== false;
  if (typeof overwriteAddress !== "undefined") body.overwriteAddress = overwriteAddress === true;
  if (typeof overwriteEmergencyContact !== "undefined")
    body.overwriteEmergencyContact = overwriteEmergencyContact === true;
  return request(`/church-life/household/children/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

export function deleteChurchLifeHouseholdChild(childId) {
  const id = String(childId || "").trim();
  if (!id) return Promise.reject(new Error("childId is required"));
  return request(`/church-life/household/children/${encodeURIComponent(id)}`, { method: "DELETE" });
}

export function listChurchLifeChildrenCheckIns({ serviceId, status = "open", limit = 120 } = {}) {
  const params = new URLSearchParams();
  if (serviceId) params.append("serviceId", String(serviceId));
  if (status) params.append("status", String(status));
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/church-life/children-check-ins${qs ? `?${qs}` : ""}`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function createChurchLifeChildCheckIn({
  serviceId,
  householdChildId,
  childName,
  checkInMethod = "PARENT",
  checkInNotes,
  pickupToken,
} = {}) {
  const body = { serviceId, checkInMethod };
  if (householdChildId) body.householdChildId = householdChildId;
  if (childName) body.childName = childName;
  if (checkInNotes) body.checkInNotes = checkInNotes;
  if (pickupToken) body.pickupToken = pickupToken;
  return request("/church-life/children-check-ins", { method: "POST", body });
}

export function getMyActiveChildrenCheckins() {
  return request("/me/children-checkins/active", { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}

export function pickupChurchLifeChildCheckIn(checkInId, { checkoutMethod = "PARENT", checkoutNotes } = {}) {
  const id = String(checkInId || "").trim();
  if (!id) return Promise.reject(new Error("checkInId is required"));
  const body = { checkoutMethod };
  if (checkoutNotes) body.checkoutNotes = checkoutNotes;
  return request(`/church-life/children-check-ins/${encodeURIComponent(id)}/pickup`, { method: "POST", body });
}

export function listAdminChurchLifeServices({ limit = 120, activeOnly = false } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  if (activeOnly) params.append("activeOnly", "1");
  const qs = params.toString();
  return request(`/admin/church-life/services${qs ? `?${qs}` : ""}`);
}

export function getAdminChurchLifeServiceCheckInLink(serviceId) {
  const id = String(serviceId || "").trim();
  if (!id) return Promise.reject(new Error("serviceId is required"));
  return request(`/admin/church-life/services/${encodeURIComponent(id)}/check-in-link`);
}

export function getAdminOperationsOverview({ campusId } = {}) {
  const params = new URLSearchParams();
  if (campusId) params.append("campusId", String(campusId));
  const qs = params.toString();
  return request(`/admin/operations/overview${qs ? `?${qs}` : ""}`);
}

export function getPastorOverview() {
  return request("/pastor/overview");
}

export function getPastorFinanceOverview() {
  return request("/pastor/finance/overview");
}

export function listAdminExpenses({ limit = 20, offset = 0, search } = {}) {
  const params = new URLSearchParams();
  params.append("limit", String(limit));
  params.append("offset", String(offset));
  if (search) params.append("search", search);
  return request(`/admin/expenses?${params.toString()}`);
}

export function createAdminExpense({ amount, category, payee, description, expenseDate, reference, notes } = {}) {
  return request("/admin/expenses", {
    method: "POST",
    body: { amount, category, payee, description, expenseDate, reference, notes },
  });
}

export function getAdminOperationsInsights({ weeks = 12, serviceLimit = 20, campusId } = {}) {
  const params = new URLSearchParams();
  if (weeks) params.append("weeks", String(weeks));
  if (serviceLimit) params.append("serviceLimit", String(serviceLimit));
  if (campusId) params.append("campusId", String(campusId));
  const qs = params.toString();
  return request(`/admin/operations/insights${qs ? `?${qs}` : ""}`);
}

export function getAdminOperationsAttendance({ limit = 24, campusId } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  if (campusId) params.append("campusId", String(campusId));
  const qs = params.toString();
  return request(`/admin/operations/attendance${qs ? `?${qs}` : ""}`);
}

export function createAdminChurchLifeService({
  serviceName,
  serviceDate,
  startsAt,
  endsAt,
  location,
  notes,
  published = true,
  campusId,
} = {}) {
  const payload = {
    serviceName: String(serviceName || "").trim(),
    serviceDate: String(serviceDate || "").trim(),
    published: published !== false,
  };
  if (startsAt) payload.startsAt = String(startsAt).trim();
  if (endsAt) payload.endsAt = String(endsAt).trim();
  if (location) payload.location = String(location).trim();
  if (notes) payload.notes = String(notes).trim();
  if (campusId) payload.campusId = String(campusId).trim();
  return request("/admin/church-life/services", { method: "POST", body: payload });
}

export function listAdminChurchLifeFollowups({ status, type, assignedMemberId, search, campusId, limit = 120 } = {}) {
  const params = new URLSearchParams();
  if (status) params.append("status", String(status));
  if (type) params.append("type", String(type));
  if (assignedMemberId) params.append("assignedMemberId", String(assignedMemberId));
  if (search) params.append("search", String(search));
  if (campusId) params.append("campusId", String(campusId));
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/admin/church-life/followups${qs ? `?${qs}` : ""}`);
}

export function updateAdminChurchLifeFollowup(followupId, body = {}) {
  const id = String(followupId || "").trim();
  if (!id) return Promise.reject(new Error("followupId is required"));
  return request(`/admin/church-life/followups/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

export function listAdminChurchLifePrayerRequests({
  status,
  category,
  visibility,
  assignedTeam,
  assignedToUserId,
  campusId,
  limit = 80,
} = {}) {
  const params = new URLSearchParams();
  if (status) params.append("status", String(status));
  if (category) params.append("category", String(category));
  if (visibility) params.append("visibility", String(visibility));
  if (assignedTeam) params.append("assignedTeam", String(assignedTeam));
  if (assignedToUserId) params.append("assignedToUserId", String(assignedToUserId));
  if (campusId) params.append("campusId", String(campusId));
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/admin/church-life/prayer-requests${qs ? `?${qs}` : ""}`);
}

export function updateAdminChurchLifePrayerRequest(requestId, body = {}) {
  const id = String(requestId || "").trim();
  if (!id) return Promise.reject(new Error("requestId is required"));
  return request(`/admin/church-life/prayer-requests/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

export function replyAdminChurchLifePrayerRequest(requestId, body = {}) {
  const id = String(requestId || "").trim();
  if (!id) return Promise.reject(new Error("requestId is required"));
  return request(`/admin/church-life/prayer-requests/${encodeURIComponent(id)}/reply`, { method: "POST", body });
}

export function listAdminChurchLifeApologies({ serviceId, limit = 120 } = {}) {
  const params = new URLSearchParams();
  if (serviceId) params.append("serviceId", String(serviceId));
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/admin/church-life/apologies${qs ? `?${qs}` : ""}`);
}

export function acknowledgeAdminChurchLifeApology(apologyId, body = {}) {
  const id = String(apologyId || "").trim();
  if (!id) return Promise.reject(new Error("apologyId is required"));
  return request(`/admin/church-life/apologies/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

export function listAdminChurchLifeBroadcasts({ status, limit = 80, offset = 0 } = {}) {
  const params = new URLSearchParams();
  if (status) params.append("status", String(status));
  if (limit) params.append("limit", String(limit));
  if (offset) params.append("offset", String(offset));
  const qs = params.toString();
  return request(`/admin/church-life/broadcasts${qs ? `?${qs}` : ""}`);
}

export function listAdminChurchLifeBroadcastSegments() {
  return request("/admin/church-life/broadcast-segments");
}

export function listAdminChurchLifeBroadcastAudiences({ limit = 80, offset = 0 } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  if (offset) params.append("offset", String(offset));
  const qs = params.toString();
  return request(`/admin/church-life/broadcast-audiences${qs ? `?${qs}` : ""}`);
}

export function listAdminChurchLifeBroadcastTemplates({ limit = 80, offset = 0 } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  if (offset) params.append("offset", String(offset));
  const qs = params.toString();
  return request(`/admin/church-life/broadcast-templates${qs ? `?${qs}` : ""}`);
}

export function createAdminChurchLifeBroadcast({
  title,
  body,
  segmentKey,
  segmentTag,
  templateId,
  audienceId,
  data,
} = {}) {
  const payload = {};
  if (title) payload.title = String(title).trim().slice(0, 140);
  if (body) payload.body = String(body).trim().slice(0, 2000);
  if (segmentKey) payload.segmentKey = String(segmentKey).trim().toUpperCase();
  if (segmentTag) payload.segmentTag = String(segmentTag).trim().slice(0, 120);
  if (templateId) payload.templateId = String(templateId).trim();
  if (audienceId) payload.audienceId = String(audienceId).trim();
  if (data && typeof data === "object" && !Array.isArray(data)) payload.data = data;
  return request("/admin/church-life/broadcasts", { method: "POST", body: payload });
}

export function getAdminChurchLifeVolunteerTermAttention({ days = 30, campusId } = {}) {
  const params = new URLSearchParams();
  if (days) params.append("days", String(days));
  if (campusId) params.append("campusId", String(campusId));
  const qs = params.toString();
  return request(`/admin/church-life/volunteer-terms/attention${qs ? `?${qs}` : ""}`);
}

/** Who is on one roster (a team on a service), with their role and whether they confirmed. */
export function listAdminScheduleAssignments(scheduleId) {
  return request(`/admin/church-life/schedules/${encodeURIComponent(scheduleId)}/assignments`, { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
export function listAdminChurchLifeSchedules({ status, ministryId, fromDate, toDate, campusId, limit = 120 } = {}) {
  const params = new URLSearchParams();
  if (status) params.append("status", String(status));
  if (ministryId) params.append("ministryId", String(ministryId));
  if (fromDate) params.append("fromDate", String(fromDate));
  if (toDate) params.append("toDate", String(toDate));
  if (campusId) params.append("campusId", String(campusId));
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/admin/church-life/schedules${qs ? `?${qs}` : ""}`);
}

export function createAdminChurchLifeUsherCheckIn({
  serviceId,
  memberRef,
  checkInSubject,
  visitorName,
  visitorPhone,
  visitorEmail,
  visitorDateOfBirth,
  visitorAddress,
  visitorCameWith,
  visitorHeardAbout,
  visitorAppInvite,
  notes,
  givingCapture,
  checkInMethod,
} = {}) {
  const body = { serviceId };
  if (memberRef) body.memberRef = memberRef;
  if (checkInSubject) body.checkInSubject = checkInSubject;
  if (visitorName) body.visitorName = visitorName;
  if (visitorPhone) body.visitorPhone = visitorPhone;
  if (visitorEmail) body.visitorEmail = visitorEmail;
  if (visitorDateOfBirth) body.visitorDateOfBirth = visitorDateOfBirth;
  if (visitorAddress) body.visitorAddress = visitorAddress;
  if (visitorCameWith) body.visitorCameWith = visitorCameWith;
  if (visitorHeardAbout) body.visitorHeardAbout = visitorHeardAbout;
  if (visitorAppInvite) {
    body.visitorAppInvite = true;
    body.visitorWhatsappConsent = true;
  }
  if (notes) body.notes = notes;
  if (givingCapture && typeof givingCapture === "object") body.givingCapture = givingCapture;
  if (checkInMethod) body.checkInMethod = String(checkInMethod).trim().toUpperCase();
  return request("/admin/church-life/check-ins/usher", { method: "POST", body });
}

export function registerAdminChurchLifeMember({
  fullName,
  phone,
  email,
  dateOfBirth,
  addressLine1,
  suburb,
  city,
  province,
  postalCode,
  country,
  whatsappNumber,
  alternatePhone,
  occupation,
  emergencyContactName,
  emergencyContactPhone,
  emergencyContactRelation,
  baptismStatus,
  newConvert,
  decisionDate,
  serviceId,
  personType,
  cameWith,
  visitorAppInvite,
  visitorKeepInTouch,
  visitorConsentText,
} = {}) {
  const body = {
    fullName,
    phone,
    email,
    dateOfBirth,
    addressLine1,
    suburb,
    city,
    province,
    postalCode,
    country,
    whatsappNumber,
    alternatePhone,
    occupation,
    emergencyContactName,
    emergencyContactPhone,
    emergencyContactRelation,
    baptismStatus,
    newConvert: newConvert === true,
    decisionDate,
    serviceId,
    personType: personType || undefined,
    cameWith: cameWith || undefined,
    visitorAppInvite: visitorAppInvite === true ? true : undefined,
    // the visitor's own yes to WhatsApp from the church, and the words they saw (founder 2026-10-19)
    visitorKeepInTouch: typeof visitorKeepInTouch === "boolean" ? visitorKeepInTouch : undefined,
    visitorConsentText: visitorConsentText ? String(visitorConsentText).slice(0, 400) : undefined,
  };
  return request("/admin/church-life/check-ins/register-member", { method: "POST", body });
}

export function getChurchLifeDoorEnvelopes({ serviceId } = {}) {
  const id = String(serviceId || "").trim();
  if (!id) return Promise.reject(new Error("serviceId is required"));
  return request(`/admin/church-life/door-envelopes?serviceId=${encodeURIComponent(id)}`);
}

export function listChurchLifeCashCounters({ search, limit = 80 } = {}) {
  const params = new URLSearchParams();
  if (search) params.append("search", String(search).trim());
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/church-life/cash-counts/counters${qs ? `?${qs}` : ""}`);
}

/** Members' envelopes waiting for this service (app records and door envelopes), for the counters to tick off. */
export function listCashCountEnvelopes({ serviceId } = {}) {
  const id = String(serviceId || "").trim();
  if (!id) return Promise.reject(new Error("serviceId is required"));
  return request(`/church-life/cash-counts/envelopes?serviceId=${encodeURIComponent(id)}`);
}

export function createChurchLifeCashCount({
  serviceId,
  entries,
  envelopeIds,
  recorderMemberId,
  recorderPin,
  witnessMemberId,
  witnessPin,
  deviceLabel,
} = {}) {
  return request("/church-life/cash-counts", {
    method: "POST",
    body: { serviceId, entries, envelopeIds: Array.isArray(envelopeIds) ? envelopeIds : [], recorderMemberId, recorderPin, witnessMemberId, witnessPin, deviceLabel },
  });
}

export function confirmAdminChurchLifeCashCount(cashCountId) {
  const id = String(cashCountId || "").trim();
  if (!id) return Promise.reject(new Error("cashCountId is required"));
  return request(`/admin/church-life/cash-counts/${encodeURIComponent(id)}/confirm`, { method: "POST", body: {} });
}

export function listAdminChurchLifeCashCounts({ status = "PENDING", limit = 50 } = {}) {
  const params = new URLSearchParams();
  if (status) params.append("status", String(status).trim().toUpperCase());
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/admin/church-life/cash-counts${qs ? `?${qs}` : ""}`);
}

export function listAdminChurchLifeLiveCheckIns({ serviceId, limit = 120 } = {}) {
  const params = new URLSearchParams();
  if (serviceId) params.append("serviceId", String(serviceId));
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/admin/church-life/check-ins/live${qs ? `?${qs}` : ""}`);
}

export function searchAdminChurchLifeCheckInMembers({ search, limit = 12 } = {}) {
  const params = new URLSearchParams();
  const q = String(search || "").trim();
  if (q) params.append("search", q);
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/admin/church-life/check-ins/members${qs ? `?${qs}` : ""}`);
}

export function listAdminChurchLifeEvents({
  status = "PUBLISHED",
  timeScope = "UPCOMING",
  limit = 80,
  includePastDays,
  campusId,
} = {}) {
  const params = new URLSearchParams();
  if (status) params.append("status", String(status));
  if (timeScope) params.append("timeScope", String(timeScope));
  if (limit) params.append("limit", String(limit));
  if (includePastDays || includePastDays === 0) params.append("includePastDays", String(includePastDays));
  if (campusId) params.append("campusId", String(campusId));
  const qs = params.toString();
  return request(`/admin/church-life/events${qs ? `?${qs}` : ""}`);
}

export function checkInAdminChurchLifeEvent(
  eventId,
  { ticketToken, ticketUrl, ticketValue, registrationId, registrationKind } = {}
) {
  const id = String(eventId || "").trim();
  if (!id) return Promise.reject(new Error("eventId is required"));
  const body = {};
  if (ticketToken) body.ticketToken = ticketToken;
  if (ticketUrl) body.ticketUrl = ticketUrl;
  if (ticketValue) body.ticketValue = ticketValue;
  if (registrationId) body.registrationId = registrationId;
  if (registrationKind) body.registrationKind = registrationKind;
  return request(`/admin/church-life/events/${encodeURIComponent(id)}/check-in`, { method: "POST", body });
}

export function getAdminChurchLifeChildrenHousehold({ parentRef, includeAll = false, limit = 80, source } = {}) {
  const ref = String(parentRef || "").trim();
  const params = new URLSearchParams();
  if (ref) params.append("parentRef", ref);
  if (!ref || includeAll) params.append("includeAll", "1");
  if (limit) params.append("limit", String(limit));
  if (source) params.append("source", String(source));
  const qs = params.toString();
  const primaryPath = `/admin/church-life/children-household${qs ? `?${qs}` : ""}`;
  const legacyPath = `/admin/church-life/household/children${qs ? `?${qs}` : ""}`;
  return request(primaryPath).catch((err) => {
    const status = Number(err?.status || 0);
    if (status === 404 || status === 405) {
      return request(legacyPath);
    }
    throw err;
  });
}

// First-time decision after the altar call: tags an existing person as a new convert and opens their follow-up.
export function recordChurchLifeNewConvertDecision({ memberPk, serviceId, decisionDate } = {}) {
  const body = { memberPk: String(memberPk || "").trim() };
  if (serviceId) body.serviceId = String(serviceId).trim();
  if (decisionDate) body.decisionDate = String(decisionDate).trim();
  return request("/admin/church-life/new-converts/decision", { method: "POST", body });
}

export function createAdminChurchLifeChildCheckIn({
  serviceId,
  householdChildId,
  householdChildIds,
  childName,
  parentName,
  parentPhone,
  parentEmail,
  pickupToken,
  checkInMethod = "TEACHER",
  checkInNotes,
  droppedOffByMemberPk,
  cameAlone,
} = {}) {
  const body = { serviceId, checkInMethod };
  // the child walked in without an adult today: the teacher may let them go home after the service
  if (cameAlone === true) body.cameAlone = true;
  if (droppedOffByMemberPk) body.droppedOffByMemberPk = String(droppedOffByMemberPk).trim();
  if (householdChildId) body.householdChildId = householdChildId;
  if (Array.isArray(householdChildIds) && householdChildIds.length) body.householdChildIds = householdChildIds;
  if (childName) body.childName = childName;
  if (parentName) body.parentName = parentName;
  if (parentPhone) body.parentPhone = parentPhone;
  if (parentEmail) body.parentEmail = parentEmail;
  if (pickupToken) body.pickupToken = String(pickupToken).trim().toUpperCase();
  if (checkInNotes) body.checkInNotes = checkInNotes;
  return request("/admin/church-life/children-check-ins", { method: "POST", body });
}

export function listAdminChurchLifeChildrenCheckIns({ serviceId, status = "open", limit = 150 } = {}) {
  const params = new URLSearchParams();
  if (serviceId) params.append("serviceId", String(serviceId));
  if (status) params.append("status", String(status));
  if (limit) params.append("limit", String(limit));
  const qs = params.toString();
  return request(`/admin/church-life/children-check-ins${qs ? `?${qs}` : ""}`);
}

export function pickupAdminChurchLifeChildCheckIn(checkInId, { checkoutMethod, checkoutNotes, collectorMemberPk, pickupToken, guardianConfirmed } = {}) {
  const id = String(checkInId || "").trim();
  if (!id) return Promise.reject(new Error("checkInId is required"));
  const body = {};
  if (checkoutMethod) body.checkoutMethod = checkoutMethod;
  if (collectorMemberPk) body.collectorMemberPk = String(collectorMemberPk).trim();
  if (checkoutNotes) body.checkoutNotes = checkoutNotes;
  // visiting child: the code the guardian brought and the desk's confirmation of who they are
  if (pickupToken) body.pickupToken = String(pickupToken).trim().toUpperCase();
  if (guardianConfirmed === true) body.guardianConfirmed = true;
  return request(`/admin/church-life/children-check-ins/${encodeURIComponent(id)}/pickup`, { method: "POST", body });
}

// Children who come alone (founder 2026-11-20): saved with no parent, found by name at the desk
export function listAdminChildrenAlone({ q, serviceId, hereOnly } = {}) {
  const params = new URLSearchParams();
  if (q) params.append("q", String(q).trim());
  if (serviceId) params.append("serviceId", String(serviceId));
  if (hereOnly) params.append("hereOnly", "1");
  const qs = params.toString();
  return request(`/admin/church-life/children-alone${qs ? `?${qs}` : ""}`);
}

export function createAdminChildAlone({ childName, age, homeArea, adultName, adultPhone, another } = {}) {
  const body = { childName: String(childName || "").trim() };
  if (String(age ?? "").trim()) body.age = String(age).trim();
  if (String(homeArea || "").trim()) body.homeArea = String(homeArea).trim();
  if (String(adultName || "").trim()) body.adultName = String(adultName).trim();
  if (String(adultPhone || "").trim()) body.adultPhone = String(adultPhone).trim();
  if (another === true) body.another = true;
  return request("/admin/church-life/children-alone", { method: "POST", body });
}

// Kids wristbands (2026-10-28): is this church's desk on bands, and the band the desk just put on a checked-in child
export function getAdminChurchLifeKidBands() {
  return request("/admin/church-life/kid-bands");
}

export function attachAdminChurchLifeChildBand(checkInId, code) {
  const id = String(checkInId || "").trim();
  if (!id) return Promise.reject(new Error("checkInId is required"));
  return request(`/admin/church-life/children-check-ins/${encodeURIComponent(id)}/band`, { method: "POST", body: { code: String(code || "").trim() } });
}

export function verifyAdminChurchLifeChildPickupToken(token) {
  const input = token && typeof token === "object" ? token : { token };
  const value = String(input.token || "").trim();
  if (!value) return Promise.reject(new Error("Pickup code is required"));
  const body = { token: value };
  const collectorMemberPk = String(input.collectorMemberPk || input.collector || "").trim();
  if (collectorMemberPk) body.collectorMemberPk = collectorMemberPk;
  const qrPayload = String(input.qrPayload || "").trim();
  if (qrPayload) body.qrPayload = qrPayload;
  if (input.verifyOnly === true) body.verifyOnly = true;
  return request("/admin/church-life/children-check-ins/verify-pickup", {
    method: "POST",
    body,
  });
}

export function createGivingLink({
  fundId,
  amountType = "FIXED",
  amountFixed,
  message,
  expiresInHours = 48,
  maxUses = 1,
} = {}) {
  const body = {
    fundId,
    amountType,
    expiresInHours,
    maxUses,
  };
  if (typeof amountFixed !== "undefined" && amountFixed !== null) body.amountFixed = amountFixed;
  if (message) body.message = message;
  return request("/giving-links", { method: "POST", body });
}

export function createCashGiving({ fundId, amount, flow, serviceDate, notes, anonymous } = {}) {
  const body = { fundId, amount };
  if (flow) body.flow = flow; // "prepared" | "recorded"
  if (serviceDate) body.serviceDate = serviceDate; // YYYY-MM-DD
  if (notes) body.notes = notes;
  if (anonymous) body.anonymous = true;
  return request("/cash-givings", { method: "POST", body });
}

export function listAdminCashGivings({ limit = 50, offset = 0, fundId, status, includeVerified = false } = {}) {
  const params = new URLSearchParams();
  params.append("limit", String(limit));
  params.append("offset", String(offset));
  if (fundId) params.append("fundId", String(fundId));
  if (status) params.append("status", String(status));
  if (includeVerified) params.append("includeVerified", "true");
  return request(`/admin/cash-givings?${params.toString()}`);
}

export function confirmAdminCashGiving(paymentIntentId) {
  const id = String(paymentIntentId || "").trim();
  if (!id) return Promise.reject(new Error("paymentIntentId is required"));
  return request(`/admin/cash-givings/${encodeURIComponent(id)}/confirm`, { method: "POST", body: {} });
}

export function rejectAdminCashGiving(paymentIntentId, note) {
  const id = String(paymentIntentId || "").trim();
  const n = String(note || "").trim();
  if (!id) return Promise.reject(new Error("paymentIntentId is required"));
  if (!n) return Promise.reject(new Error("note is required"));
  return request(`/admin/cash-givings/${encodeURIComponent(id)}/reject`, { method: "POST", body: { note: n } });
}

// provider "hms": a Huawei Push Kit token from the AppGallery build (2026-11-06); otherwise an Expo token
export function registerPushToken({ token, platform, deviceId, provider } = {}) {
  return request("/push-tokens/register", { method: "POST", body: { token, platform, deviceId, ...(provider === "hms" ? { provider } : {}) } });
}

export function unregisterPushToken({ token, deviceId, provider } = {}) {
  return request("/push-tokens/unregister", { method: "POST", body: { token, deviceId, ...(provider === "hms" ? { provider } : {}) } });
}

export async function getMyPushTokens() {
  try {
    return await request("/push-tokens/me");
  } catch (err) {
    if (Number(err?.status) === 404) {
      return {
        ok: false,
        unavailable: true,
        tokens: [],
        meta: { activeTokenCount: 0 },
        error: err?.message || "Push tokens endpoint unavailable",
      };
    }
    throw err;
  }
}

export async function getUnreadNotificationCount() {
  try {
    return await request("/notifications/unread-count");
  } catch (err) {
    // Older backend deployments may not expose notifications yet.
    if (Number(err?.status) === 404) return { count: 0, unavailable: true };
    throw err;
  }
}

export async function listNotifications({ limit = 50, offset = 0, unread = false } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  if (offset) params.append("offset", String(offset));
  if (unread) params.append("unread", "1");
  const qs = params.toString();
  try {
    return await request(`/notifications${qs ? `?${qs}` : ""}`);
  } catch (err) {
    // Older backend deployments may not expose notifications yet.
    if (Number(err?.status) === 404) {
      return { notifications: [], meta: { limit, offset, count: 0, returned: 0 }, unavailable: true };
    }
    throw err;
  }
}

export async function markNotificationRead(notificationId) {
  try {
    return await request(`/notifications/${notificationId}/read`, { method: "POST", body: {} });
  } catch (err) {
    if (Number(err?.status) === 404) return { ok: true, unavailable: true };
    throw err;
  }
}

export async function markAllNotificationsRead() {
  try {
    return await request("/notifications/read-all", { method: "POST", body: {} });
  } catch (err) {
    if (Number(err?.status) === 404) return { ok: true, unavailable: true };
    throw err;
  }
}

export async function getWhatsAppConsent() {
  try {
    return await request("/notifications/whatsapp-consent");
  } catch (err) {
    const status = Number(err?.status || 0);
    if (status === 404 || status === 503) {
      return { ok: false, unavailable: true, error: err?.message || "WhatsApp consent is unavailable." };
    }
    throw err;
  }
}

export async function updateWhatsAppConsent({
  whatsappOptIn,
  consentContact,
  consentData,
  consentSource = "member_app",
} = {}) {
  try {
    return await request("/notifications/whatsapp-consent", {
      method: "PUT",
      body: {
        whatsappOptIn,
        consentContact,
        consentData,
        consentSource,
      },
    });
  } catch (err) {
    const status = Number(err?.status || 0);
    if (status === 404 || status === 503) {
      return { ok: false, unavailable: true, error: err?.message || "WhatsApp consent is unavailable." };
    }
    throw err;
  }
}

export function getPaymentIntent(paymentIntentId) {
  return request(`/payment-intents/${paymentIntentId}`);
}

export function listTransactions({ limit = 50, offset = 0, fundId, channel, from, to } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", limit);
  if (offset) params.append("offset", offset);
  if (fundId) params.append("fundId", fundId);
  if (channel) params.append("channel", channel);
  if (from) params.append("from", from);
  if (to) params.append("to", to);
  const qs = params.toString();
  return request(`/churches/me/transactions${qs ? `?${qs}` : ""}`);
}

export function getAdminDashboardTotals() {
  return request("/admin/dashboard/totals");
}

export function getAdminDigitalGrowthReport({ weeks = 12 } = {}) {
  const params = new URLSearchParams();
  if (weeks) params.append("weeks", String(weeks));
  const qs = params.toString();
  return request(`/admin/reports/digital-growth${qs ? `?${qs}` : ""}`);
}

export function listAdminDonors({ limit = 50, offset = 0, search, source } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", String(limit));
  if (offset) params.append("offset", String(offset));
  if (search) params.append("search", String(search));
  if (source) params.append("source", String(source));
  const qs = params.toString();
  return request(`/admin/donors${qs ? `?${qs}` : ""}`);
}

export function getAdminRecentTransactions({ limit = 20, offset = 0, fundId, channel, from, to } = {}) {
  const params = new URLSearchParams();
  if (limit) params.append("limit", limit);
  if (offset) params.append("offset", offset);
  if (fundId) params.append("fundId", fundId);
  if (channel) params.append("channel", channel);
  if (from) params.append("from", from);
  if (to) params.append("to", to);
  const qs = params.toString();
  return request(`/admin/dashboard/transactions/recent${qs ? `?${qs}` : ""}`);
}

export async function exportAdminTransactionsCsv({ limit = 5000, fundId, channel, from, to } = {}) {
  if (!cachedToken) {
    await ensureSessionTokenLoaded();
  }
  if (!cachedToken) throw new Error("Unauthorized");

  const params = new URLSearchParams();
  if (limit) params.append("limit", limit);
  if (fundId) params.append("fundId", fundId);
  if (channel) params.append("channel", channel);
  if (from) params.append("from", from);
  if (to) params.append("to", to);
  const qs = params.toString();
  const url = resolveUrl(`/admin/dashboard/transactions/export${qs ? `?${qs}` : ""}`);

  const res = await fetchWithTimeout(
    url,
    {
      method: "GET",
      headers: { Authorization: `Bearer ${cachedToken}` },
    },
    DEFAULT_TIMEOUT
  );

  const text = await res.text().catch(() => "");
  if (!res.ok) {
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch (_) {
      /* best-effort: non-JSON body — json stays null, raw text used for error message */
    }
    throw new Error(json?.error || `HTTP ${res.status}: ${text}`);
  }

  return text;
}

export function revokeSessions() { return request("/auth/sessions/revoke", { method: "POST" }); }

// Testimonies: yours, and the coming services with whether each is already taken (one testimony per service).
// The member's own pledges with what has come in (every plan, 2026-10-01).
// A member makes their own pledge (2026-10-02): fund, amount, optional date to finish by.
export function makePledge({ fundId, amount, targetDate }) {
  return request("/church-life/pledges", { method: "POST", body: { fundId, amount, targetDate: targetDate || null } });
}
export function getMyPledges() {
  return request("/church-life/pledges", { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
export function getMyTestimonies() {
  return request("/church-life/testimonies", { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
export function submitTestimony(body) {
  return request("/church-life/testimonies", { method: "POST", body });
}
// the member's own voice recording: the address and the sign-in header, for the screen to download and play
export function testimonyAudioUrl(id) {
  return resolveUrl(`/church-life/testimonies/${encodeURIComponent(id)}/audio`);
}
export function sessionAuthHeaders() {
  return cachedToken ? { Authorization: `Bearer ${cachedToken}` } : {};
}
// The church's side (pastors app): every testimony, the services with free/taken, approve (optionally to another
// service) or decline with a reason.
export function listAdminTestimonies() {
  return request("/admin/church-life/testimonies", { timeoutMs: CHURCH_LIFE_READ_TIMEOUT });
}
export function approveTestimony(id, body = {}) {
  return request(`/admin/church-life/testimonies/${encodeURIComponent(id)}/approve`, { method: "POST", body });
}
export function declineTestimony(id, body = {}) {
  return request(`/admin/church-life/testimonies/${encodeURIComponent(id)}/decline`, { method: "POST", body });
}
export function withdrawTestimony(id) {
  return request(`/church-life/testimonies/${encodeURIComponent(id)}/withdraw`, { method: "POST", body: {} });
}
export function getServingSchedule(){return request('/church-life/serving');}
export function getServingAvailability(){return request('/church-life/availability');}
export function saveServingAvailability(body){return request('/church-life/availability',{method:'POST',body});}
export function deleteServingAvailability(id){return request(`/church-life/availability/${encodeURIComponent(id)}`,{method:'DELETE'});}
export function respondToServingAssignment(id,body){return request(`/church-life/serving/${encodeURIComponent(id)}/respond`,{method:'POST',body});}
export function requestServingReplacement(id,body){return request(`/church-life/serving/${encodeURIComponent(id)}/replacement`,{method:'POST',body});}

export function getChildSafety(id){return request(`/church-life/household-children/${encodeURIComponent(id)}/safety`);}
export function saveChildSafety(id,body){return request(`/church-life/household-children/${encodeURIComponent(id)}/safety`,{method:'PUT',body});}

export function listGroupWorkspaces(){return request('/church-life/group-workspace');}
export function getGroupWorkspace(id,offset=0){return request(`/church-life/group-workspace/${encodeURIComponent(id)}?offset=${offset}`);}
export function joinGroupWorkspace(id,body){return request(`/church-life/group-workspace/${encodeURIComponent(id)}/join`,{method:'POST',body});}
export function leaveGroupWorkspace(id){return request(`/church-life/group-workspace/${encodeURIComponent(id)}/leave`,{method:'POST'});}
export function postGroupMessage(id,body){return request(`/church-life/group-workspace/${encodeURIComponent(id)}/posts`,{method:'POST',body});}
export function removeGroupMessage(id,postId){return request(`/church-life/group-workspace/${encodeURIComponent(id)}/posts/${encodeURIComponent(postId)}`,{method:'DELETE'});}
export function reviewGroupJoin(id,requestId,approve){return request(`/church-life/group-workspace/${encodeURIComponent(id)}/requests/${encodeURIComponent(requestId)}`,{method:'POST',body:{approve}});}
export function setGroupDiscovery(id,body){return request(`/church-life/group-workspace/${encodeURIComponent(id)}`,{method:'PATCH',body});}

export function cancelServingReplacement(id) { return request(`/church-life/serving/${encodeURIComponent(id)}/replacement`, {method:'DELETE'}); }

export function getEventHousehold(eventId) {
  return request(`/church-life/events/${encodeURIComponent(eventId)}/household`);
}
export function createEventHousehold(eventId, body) {
  return request(`/church-life/events/${encodeURIComponent(eventId)}/household`, {method:"POST",body});
}
export function updateEventHousehold(eventId, bookingId, action, body) {
  if (!['cancel','review'].includes(action)) throw new Error('Unsupported household action.');
  return request(`/church-life/events/${encodeURIComponent(eventId)}/household/${encodeURIComponent(bookingId)}/${action}`, {method:"POST",body});
}
export function listEventHouseholdBookings(offset=0) {
  return request(`/church-life/event-household-bookings?offset=${offset}`);
}
export function listMemberEventRefunds(offset=0) {
  return request(`/church-life/event-refund-requests?offset=${offset}`);
}

// A Churpay member visiting another church (2026-09-24). The pass QR carries a 15-minute token, never an id a kiosk
// could look anyone up with; the "is this you?" ask is answered here, on the member's own phone.
export function getChurpayPass() {
  return request("/members/me/churpay-pass");
}

export function answerVisitingRequest(requestId, answer) {
  return request(`/members/me/visiting-requests/${encodeURIComponent(String(requestId || ""))}/answer`, {
    method: "POST",
    body: { answer: answer === "YES" ? "YES" : "NO" },
  });
}

export function setVisitingRequestContact(requestId, allowContact) {
  return request(`/members/me/visiting-requests/${encodeURIComponent(String(requestId || ""))}/contact`, {
    method: "POST",
    body: { allowContact: allowContact === true },
  });
}

export function resolveChurpayPass(passToken) {
  return request("/admin/church-life/check-ins/pass/resolve", { method: "POST", body: { passToken } });
}

export function checkInWithChurpayPass({ serviceId, passToken, allowContact = false }) {
  return request("/admin/church-life/check-ins/pass", {
    method: "POST",
    body: { serviceId, passToken, allowContact: allowContact === true },
  });
}

export function askVisitingMember({ serviceId, phone }) {
  return request("/admin/church-life/check-ins/visiting-ask", { method: "POST", body: { serviceId, phone } });
}

export function resendVisitingAsk(requestId) {
  return request(`/admin/church-life/check-ins/visiting-ask/${encodeURIComponent(String(requestId || ""))}/resend`, { method: "POST" });
}

export function getVisitingAsk(requestId) {
  return request(`/admin/church-life/check-ins/visiting-ask/${encodeURIComponent(String(requestId || ""))}`);
}

// The church's branches and the member's home branch, for "Giving at" on the Give screen. Empty when the church has
// fewer than two branches.
export function getMyChurchBranches() {
  return request("/churches/me/branches");
}
