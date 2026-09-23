// Login-screen preferences: the member's shortcut tiles, the last sign-in method, and the
// last church seen (so the login screen can show its logo and Sunday times before sign-in).
import AsyncStorage from "@react-native-async-storage/async-storage";

const KEY_SHORTCUTS = "churpay.login.shortcuts";
const KEY_LAST_METHOD = "churpay.login.lastMethod";
const KEY_LAST_CHURCH = "churpay.login.lastChurch";

// Everything a member can do from the app, so they can pin what they actually use rather than choose from
// a short list we picked for them. Church Life tools carry the key Church Life itself uses (`openAction`).
export const SHORTCUT_OPTIONS = [
  { key: "give", label: "Give", icon: "ob-coins" },
  { key: "scan", label: "Scan", icon: "ob-qr" },
  { key: "checkin", label: "Check in", icon: "ob-qr" },
  { key: "apologies", label: "Can't attend", icon: "ob-cal" },
  { key: "prayer", label: "Prayer", icon: "ob-pray" },
  { key: "children", label: "Kids check-in", icon: "ob-child" },
  { key: "family", label: "My family", icon: "ob-house" },
  { key: "calendar", label: "What's on", icon: "ob-cal" },
  { key: "events", label: "Events", icon: "ob-tent" },
  { key: "volunteer", label: "Volunteer", icon: "ob-shirt" },
  { key: "help", label: "Someone needs help", icon: "ob-plate" },
  { key: "projects", label: "Projects", icon: "ob-roof" },
];
export const DEFAULT_SHORTCUTS = ["give", "scan", "apologies", "checkin", "prayer"];
// Login plus eight fills three rows of three on a phone and sits comfortably on a tablet.
export const MAX_SHORTCUTS = 8;

const safeParse = (raw, fallback) => {
  try {
    const value = JSON.parse(raw);
    return value == null ? fallback : value;
  } catch (_err) {
    return fallback;
  }
};

export async function getShortcuts() {
  const raw = await AsyncStorage.getItem(KEY_SHORTCUTS);
  const list = safeParse(raw, null);
  if (!Array.isArray(list) || !list.length) return DEFAULT_SHORTCUTS.slice();
  const valid = list.filter((k) => SHORTCUT_OPTIONS.some((o) => o.key === k));
  return valid.length ? valid.slice(0, MAX_SHORTCUTS) : DEFAULT_SHORTCUTS.slice();
}
export async function setShortcuts(list) {
  const valid = (list || []).filter((k) => SHORTCUT_OPTIONS.some((o) => o.key === k)).slice(0, MAX_SHORTCUTS);
  await AsyncStorage.setItem(KEY_SHORTCUTS, JSON.stringify(valid.length ? valid : DEFAULT_SHORTCUTS));
  return valid;
}

// method: "apple" | "google" | "email" | "phone" | "username"; hint is shown on the Login tile.
export async function recordLastLogin(method, identifier = "") {
  const id = String(identifier || "").trim();
  let hint = "";
  if (method === "apple") hint = "Apple";
  else if (method === "google") hint = "Google";
  else if (method === "phone" || /^\+?\d[\d\s]{6,}$/.test(id)) {
    const digits = id.replace(/\D/g, "");
    hint = digits.length >= 4 ? `${digits.slice(0, 3)} ••• ${digits.slice(-4)}` : "Phone";
    method = "phone";
  } else if (id.includes("@")) { hint = id; method = "email"; }
  else if (id) { hint = id; method = "username"; }
  await AsyncStorage.setItem(KEY_LAST_METHOD, JSON.stringify({ method, hint, at: Date.now() }));
}
export async function getLastLogin() {
  return safeParse(await AsyncStorage.getItem(KEY_LAST_METHOD), null);
}

// church: { id, name, logoUrl, town, serviceSchedule: [{ dayOfWeek, startTime, serviceName }] }
export async function rememberChurch(church) {
  if (!church || !church.name) return;
  const slim = {
    id: church.id || null,
    joinCode: church.joinCode ? String(church.joinCode).toUpperCase() : "",
    name: church.name,
    logoUrl: church.logoUrl || church.churchLogoUrl || "",
    town: church.city || church.town || church.address?.city || "",
    serviceSchedule: Array.isArray(church.serviceSchedule) ? church.serviceSchedule.slice(0, 6) : [],
    illustrationPalette: church.illustrationPalette || "soweto-sunset",
  };
  await AsyncStorage.setItem(KEY_LAST_CHURCH, JSON.stringify(slim));
}
export async function getRememberedChurch() {
  return safeParse(await AsyncStorage.getItem(KEY_LAST_CHURCH), null);
}
