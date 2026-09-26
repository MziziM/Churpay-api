// App crashes reach the owner the way portal errors do: POST /api/public/client-errors → app_error_events → an email
// and the owner portal's Alerts (churpay-api/src/error-tracking.js). A crash that closes the app may not get its
// report out in time, so it is also kept and sent on the next launch. Nothing here may ever throw.
import AsyncStorage from "@react-native-async-storage/async-storage";
import { Platform } from "react-native";
import Constants from "expo-constants";
import * as Updates from "expo-updates";
import { API_BASE_URL } from "../../config/api";

const PENDING_KEY = "churpay.pendingCrashReport";
const ENDPOINT = `${String(API_BASE_URL).replace(/\/+$/, "").replace(/\/api$/i, "")}/api/public/client-errors`;
let sent = 0;
let installed = false;

function where() {
  const version = Constants.expoConfig?.version || Constants.nativeAppVersion || "";
  const update = Updates.updateId ? `update ${String(Updates.updateId).slice(0, 8)}` : "built-in code";
  return [Platform.OS, version, update].filter(Boolean).join(" · ");
}

function reportBody(kind, error, extraStack = "") {
  return {
    source: "app",
    kind,
    message: String(error?.message || error || "").slice(0, 500),
    stack: `${String(error?.stack || "")}${extraStack ? `\n${extraStack}` : ""}`.slice(0, 3000),
    page: where(),
  };
}

function post(body) {
  if (sent >= 5 || !body?.message) return Promise.resolve(false);
  sent += 1;
  return fetch(ENDPOINT, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) })
    .then(() => true)
    .catch(() => false);
}

/** A screen that broke (the error boundary caught it) or any other error worth hearing about. */
export function reportAppError(kind, error, extraStack = "") {
  if (__DEV__) return;
  try {
    post(reportBody(kind, error, extraStack));
  } catch {
    /* never */
  }
}

export function installCrashReporting() {
  if (__DEV__ || installed) return;
  installed = true;
  AsyncStorage.getItem(PENDING_KEY)
    .then((raw) => {
      if (!raw) return;
      AsyncStorage.removeItem(PENDING_KEY).catch(() => {});
      try {
        post(JSON.parse(raw));
      } catch {
        /* a damaged note is dropped */
      }
    })
    .catch(() => {});
  const handlers = global.ErrorUtils;
  if (!handlers?.setGlobalHandler) return;
  const previous = handlers.getGlobalHandler?.();
  handlers.setGlobalHandler((error, isFatal) => {
    try {
      const body = reportBody(isFatal ? "crash" : "error", error);
      if (isFatal) {
        AsyncStorage.setItem(PENDING_KEY, JSON.stringify(body))
          .then(() => post(body))
          .then((ok) => (ok ? AsyncStorage.removeItem(PENDING_KEY) : null))
          .catch(() => {});
      } else {
        post(body);
      }
    } catch {
      /* never */
    }
    previous?.(error, isFatal);
  });
}
