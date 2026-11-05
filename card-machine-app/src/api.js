// Churpay API for the card machine. The machine signs in once as the church's card-machine login (username + PIN
// the office created); ushers then sign in on it with their own counter PIN.
import { Platform } from "react-native";

export const API_BASE = String(process.env.EXPO_PUBLIC_API_BASE_URL || "https://api.churpay.com/api").replace(/\/+$/, "");
const TOKEN_KEY = "churpay.cardmachine.token";

async function store() {
  if (Platform.OS === "web") {
    return {
      get: async () => {
        try {
          return window.localStorage.getItem(TOKEN_KEY);
        } catch (_e) {
          return null;
        }
      },
      set: async (v) => {
        try {
          if (v) window.localStorage.setItem(TOKEN_KEY, v);
          else window.localStorage.removeItem(TOKEN_KEY);
        } catch (_e) {
          // private window: stay signed in for this visit only
        }
      },
    };
  }
  const SecureStore = require("expo-secure-store");
  return {
    get: () => SecureStore.getItemAsync(TOKEN_KEY),
    set: (v) => (v ? SecureStore.setItemAsync(TOKEN_KEY, v) : SecureStore.deleteItemAsync(TOKEN_KEY)),
  };
}

let token = null;

export async function loadToken() {
  token = await (await store()).get();
  return token;
}

export async function saveToken(next) {
  token = next || null;
  await (await store()).set(token);
}

export class ApiError extends Error {
  constructor(message, status, code) {
    super(message);
    this.status = status;
    this.code = code || null;
  }
}

export async function api(path, { method = "GET", body } = {}) {
  let res;
  try {
    res = await fetch(`${API_BASE}${path}`, {
      method,
      headers: {
        Accept: "application/json",
        ...(body ? { "Content-Type": "application/json" } : {}),
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
      },
      body: body ? JSON.stringify(body) : undefined,
    });
  } catch (_err) {
    throw new ApiError("No connection. Check the machine's signal and try again.", 0, "OFFLINE");
  }
  let data = {};
  try {
    data = await res.json();
  } catch (_err) {
    data = {};
  }
  if (!res.ok) throw new ApiError(data.error || "Something went wrong. Try again.", res.status, data.code);
  return data;
}

export async function linkMachine(username, pin) {
  const data = await api("/auth/login", { method: "POST", body: { identifier: username.trim(), password: pin.trim() } });
  const next = data.token || data.accessToken;
  if (!next) throw new ApiError("That login did not work.", 400);
  await saveToken(next);
  return data;
}
