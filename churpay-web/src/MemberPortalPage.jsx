import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Link, useLocation } from "react-router-dom";

const SESSION_STORAGE_KEY = "churpay.member.session.v1";
const NOTIFICATIONS_ENABLED_STORAGE_KEY = "churpay.member.notifications.enabled.v1";
const PLATFORM_FEE_FIXED = 2.5;
const PLATFORM_FEE_PCT = 0.015;
const API_REQUEST_TIMEOUT_MS = 20000;
const MAX_GIFT_AMOUNT = 1_000_000;
const QUICK_AMOUNTS = [50, 100, 200, 500];
const DEFAULT_FREQUENCY = "monthly";
const DEFAULT_CYCLES = "0";
const DEFAULT_MAX_LINK_HOURS = "48";
const DEFAULT_MAX_LINK_USES = "1";
const MEMBER_WORDMARK_SRC = "/assets/churpay-logo.png?v=20260509finalpng1";
const GOOGLE_GSI_CLIENT_ID = String(import.meta.env.VITE_GOOGLE_CLIENT_ID || "").trim();
const DEMO_MODE =
  !import.meta.env.PROD &&
  ["1", "true", "yes", "on"].includes(String(import.meta.env.VITE_DEMO_MODE || "").trim().toLowerCase());
const GOOGLE_GSI_SCRIPT_SRC = "https://accounts.google.com/gsi/client";
const GOOGLE_MEMBER_AUTH_ENDPOINT = "/api/auth/google/member";
const CHURCH_LIFE_ACCESS_REQUIRED_CODE = "CHURPAY_GROWTH_ACTIVE_REQUIRED";
const CHURCH_LIFE_SENSITIVE_CATEGORIES = new Set(["HEALTH", "MENTAL_HEALTH", "ADDICTION", "GRIEF", "FINANCIAL"]);
const CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS = 2500;

const FREQUENCY_OPTIONS = [
  { value: "weekly", label: "Weekly" },
  { value: "biweekly", label: "Every 2 weeks" },
  { value: "monthly", label: "Monthly" },
  { value: "quarterly", label: "Quarterly" },
  { value: "annually", label: "Yearly" },
];

const CHURCH_LIFE_ACTIONS = [
  { value: "checkin", label: "Check In" },
  { value: "prayer", label: "Prayer Request" },
  { value: "events", label: "Events" },
  { value: "apologies", label: "Apologies" },
];

const MEMBER_APP_PRIMARY_TABS = [
  { key: "give", label: "Give" },
  { key: "churchLife", label: "Church Life" },
  { key: "alerts", label: "Alerts" },
  { key: "history", label: "History" },
  { key: "profile", label: "Profile" },
];

const MEMBER_APP_ALLOWED_TABS = new Set([
  "give",
  "confirm",
  "alerts",
  "history",
  "recurring",
  "churchLife",
  "profile",
]);

const CHURCH_LIFE_PRAYER_CATEGORIES = [
  { value: "GENERAL", label: "General" },
  { value: "HEALTH", label: "Health" },
  { value: "FAMILY", label: "Family" },
  { value: "FINANCIAL", label: "Financial" },
  { value: "GRIEF", label: "Grief" },
  { value: "MENTAL_HEALTH", label: "Mental health" },
  { value: "ADDICTION", label: "Addiction" },
  { value: "THANKSGIVING", label: "Thanksgiving" },
  { value: "OTHER", label: "Other" },
];

const CHURCH_LIFE_PRAYER_VISIBILITY_OPTIONS = [
  { value: "RESTRICTED", label: "Restricted (recommended)" },
  { value: "TEAM_ONLY", label: "Prayer team only" },
  { value: "CHURCH", label: "Visible to church team" },
];

const CHURCH_LIFE_CHECKIN_METHOD_OPTIONS = [
  { value: "TAP", label: "Tap check-in" },
  { value: "QR", label: "QR check-in" },
];

let googleIdentityScriptPromise = null;

function loadGoogleIdentityScript() {
  if (typeof window === "undefined") return Promise.resolve(null);
  if (window.google?.accounts?.id) return Promise.resolve(window.google);
  if (googleIdentityScriptPromise) return googleIdentityScriptPromise;

  googleIdentityScriptPromise = new Promise((resolve, reject) => {
    const existing = document.querySelector(`script[src="${GOOGLE_GSI_SCRIPT_SRC}"]`);
    if (existing) {
      existing.addEventListener("load", () => resolve(window.google), { once: true });
      existing.addEventListener("error", () => reject(new Error("Could not load Google Sign-In script.")), { once: true });
      return;
    }

    const script = document.createElement("script");
    script.src = GOOGLE_GSI_SCRIPT_SRC;
    script.async = true;
    script.defer = true;
    script.onload = () => resolve(window.google);
    script.onerror = () => reject(new Error("Could not load Google Sign-In script."));
    document.head.appendChild(script);
  }).catch((err) => {
    googleIdentityScriptPromise = null;
    throw err;
  });

  return googleIdentityScriptPromise;
}

const CHURCH_LIFE_APOLOGY_REASONS = ["Sick", "Travel", "Family commitment", "Work", "Transport", "Other"];

function parseJsonSafe(raw) {
  if (!raw) return null;
  try {
    return JSON.parse(raw);
  } catch (_err) {
    return null;
  }
}

function normalizeProfileOrganizationAliases(value) {
  if (!value || typeof value !== "object") return value || null;
  const organizationId =
    value.organizationId || value.organization_id || value.churchId || value.church_id || null;
  const churchId = value.churchId || value.church_id || organizationId || null;
  const organizationName = value.organizationName || value.organization_name || value.churchName || value.church_name || null;
  const churchName = value.churchName || value.church_name || organizationName || null;
  return {
    ...value,
    churchId,
    church_id: value.church_id || churchId || null,
    organizationId: organizationId || null,
    organization_id: value.organization_id || organizationId || null,
    churchName,
    church_name: value.church_name || churchName || null,
    organizationName: organizationName || null,
    organization_name: value.organization_name || organizationName || null,
  };
}

function looksLikeHtml(raw) {
  const text = String(raw || "").trim().toLowerCase();
  return text.startsWith("<!doctype html") || text.startsWith("<html") || text.startsWith("<head") || text.startsWith("<body");
}

function readStoredSession() {
  if (typeof window === "undefined") return { token: "", profile: null };
  try {
    const raw = window.localStorage.getItem(SESSION_STORAGE_KEY);
    const parsed = parseJsonSafe(raw);
    const token = typeof parsed?.token === "string" ? parsed.token.trim() : "";
    if (!token) return { token: "", profile: null };
    return { token, profile: null };
  } catch (_err) {
    return { token: "", profile: null };
  }
}

function writeStoredSession(session) {
  if (typeof window === "undefined") return;
  try {
    const token = typeof session?.token === "string" ? session.token.trim() : "";
    if (!token) {
      window.localStorage.removeItem(SESSION_STORAGE_KEY);
      return;
    }
    window.localStorage.setItem(SESSION_STORAGE_KEY, JSON.stringify({ token }));
  } catch (_err) {
    // Best-effort only.
  }
}

function money(amount) {
  const value = Number(amount || 0);
  if (!Number.isFinite(value)) return "R 0.00";
  return new Intl.NumberFormat("en-ZA", {
    style: "currency",
    currency: "ZAR",
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  }).format(value);
}

function roundCurrency(value) {
  return Number((Math.round(Number(value || 0) * 100) / 100).toFixed(2));
}

function estimateCheckoutPricing(amount) {
  const donationAmount = roundCurrency(amount);
  const churpayFee = roundCurrency(PLATFORM_FEE_FIXED + donationAmount * PLATFORM_FEE_PCT);
  const totalCharged = roundCurrency(donationAmount + churpayFee);
  return { donationAmount, churpayFee, totalCharged };
}

function estimateCashPricing(amount) {
  const donationAmount = roundCurrency(amount);
  return {
    donationAmount,
    churpayFee: 0,
    totalCharged: donationAmount,
  };
}

function normalizeCurrencyInput(raw) {
  let next = String(raw || "");
  next = next.replace(/[^0-9.,]/g, "").replace(/,/g, ".");
  const parts = next.split(".");
  if (parts.length > 2) next = `${parts[0]}.${parts.slice(1).join("")}`;
  return next;
}

function hasCurrencyPrecision(value) {
  const normalized = normalizeCurrencyInput(value).trim();
  if (!normalized) return false;
  return /^\d+(?:\.\d{0,2})?$/.test(normalized);
}

function formatDateTime(value) {
  const d = new Date(value);
  if (!Number.isFinite(d.getTime())) return "-";
  return d.toLocaleString();
}

function formatDateOnly(value) {
  const d = new Date(value);
  if (!Number.isFinite(d.getTime())) return "-";
  return d.toLocaleDateString();
}

function todayIsoDate() {
  return new Date().toISOString().slice(0, 10);
}

function normalizeBirthDateInput(value) {
  const raw = String(value || "").trim();
  if (!raw) return "";
  if (/^\d{4}-\d{2}-\d{2}$/.test(raw)) return raw;
  if (/^\d{2}[-/]\d{2}[-/]\d{4}$/.test(raw)) {
    const [d, m, y] = raw.split(/[-/]/);
    const normalized = `${y}-${m}-${d}`;
    const date = new Date(`${normalized}T00:00:00.000Z`);
    if (!Number.isFinite(date.getTime())) return "";
    if (date.toISOString().slice(0, 10) !== normalized) return "";
    return normalized;
  }
  return "";
}

function readStoredNotificationsEnabled() {
  if (typeof window === "undefined") return true;
  try {
    const raw = String(window.localStorage.getItem(NOTIFICATIONS_ENABLED_STORAGE_KEY) || "").trim();
    if (!raw) return true;
    return raw === "1";
  } catch (_err) {
    return true;
  }
}

function writeStoredNotificationsEnabled(enabled) {
  if (typeof window === "undefined") return;
  try {
    window.localStorage.setItem(NOTIFICATIONS_ENABLED_STORAGE_KEY, enabled ? "1" : "0");
  } catch (_err) {
    // Best-effort only.
  }
}

function nextSundayIso() {
  const now = new Date();
  const day = now.getUTCDay();
  const daysUntilSunday = (7 - day) % 7 || 7;
  const next = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
  next.setUTCDate(next.getUTCDate() + daysUntilSunday);
  return next.toISOString().slice(0, 10);
}

function firstNameFromFullName(raw) {
  const normalized = String(raw || "").trim();
  if (!normalized) return "";
  return normalized.split(/\s+/)[0] || "";
}

function normalizeMemberPortalTab(value) {
  const key = String(value || "").trim();
  if (!key) return "";
  return MEMBER_APP_ALLOWED_TABS.has(key) ? key : "";
}

function resolveMemberPrimaryTab(value) {
  const tab = normalizeMemberPortalTab(value);
  if (!tab) return "give";
  if (tab === "confirm" || tab === "recurring") return "give";
  return tab;
}

function recurringFrequencyLabel(value) {
  const key = String(value || "").trim().toLowerCase();
  if (key === "1" || key === "weekly") return "Weekly";
  if (key === "2" || key === "biweekly") return "Every 2 weeks";
  if (key === "3" || key === "monthly") return "Monthly";
  if (key === "4" || key === "quarterly") return "Quarterly";
  if (key === "5" || key === "biannually" || key === "semiannually") return "Every 6 months";
  if (key === "6" || key === "annually" || key === "yearly") return "Yearly";
  return "Recurring";
}

function churchLifePrayerCategoryLabel(value) {
  const key = String(value || "").trim().toUpperCase();
  if (!key) return "General";
  const found = CHURCH_LIFE_PRAYER_CATEGORIES.find((item) => item.value === key);
  return found?.label || key.replaceAll("_", " ");
}

function churchLifePrayerStatusLabel(value) {
  const key = String(value || "").trim().toUpperCase();
  if (!key) return "Submitted";
  if (key === "NEW") return "New";
  if (key === "ASSIGNED") return "Assigned";
  if (key === "IN_PROGRESS") return "In progress";
  if (key === "CLOSED") return "Closed";
  return key.replaceAll("_", " ");
}

function churchLifeVisibilityLabel(value) {
  const key = String(value || "").trim().toUpperCase();
  if (!key) return "Restricted";
  if (key === "RESTRICTED") return "Restricted";
  if (key === "TEAM_ONLY") return "Team only";
  if (key === "CHURCH") return "Church";
  return key.replaceAll("_", " ");
}

function churchLifeMethodLabel(value) {
  const key = String(value || "").trim().toUpperCase();
  if (key === "QR") return "QR";
  if (key === "USHER") return "Usher";
  return "Tap";
}

function parseDateSafe(value) {
  const date = new Date(value);
  return Number.isFinite(date.getTime()) ? date : null;
}

function resolveChurchLifeEventStartAt(event) {
  const startsAt = parseDateSafe(event?.startsAt);
  if (startsAt) return startsAt;
  const dateOnly =
    String(event?.eventDate || event?.startDate || "")
      .trim()
      .slice(0, 10) || "";
  if (!dateOnly) return null;
  return parseDateSafe(`${dateOnly}T00:00:00`);
}

function resolveChurchLifeEventEndAt(event) {
  const endsAt = parseDateSafe(event?.endsAt);
  if (endsAt) return endsAt;

  const dateOnly =
    String(event?.eventDate || event?.startDate || "")
      .trim()
      .slice(0, 10) || "";
  if (dateOnly) {
    return parseDateSafe(`${dateOnly}T23:59:59`);
  }

  return resolveChurchLifeEventStartAt(event);
}

function isChurchLifeEventPast(event, now = new Date()) {
  const endAt = resolveChurchLifeEventEndAt(event);
  if (!endAt) return false;
  return endAt.getTime() < now.getTime();
}

function isRecurringStatusActive(status) {
  const normalized = String(status || "").toUpperCase();
  return normalized === "ACTIVE" || normalized === "PENDING_SETUP";
}

function isAuthError(err) {
  const status = Number(err?.status || 0);
  if (status === 401) return true;

  const code = String(err?.code || err?.payload?.code || "").trim().toUpperCase();
  const text = `${String(err?.message || "")} ${String(err?.payload?.error || "")}`.toLowerCase();
  if (status === 403) {
    if (code === "AUTH_REQUIRED" || code === "TOKEN_INVALID" || code === "FORBIDDEN") return true;
    return text.includes("missing token") || text.includes("invalid token") || text.includes("jwt");
  }

  return text.includes("missing token");
}

async function apiRequest({ apiBase, path, method = "GET", token = "", body = null, signal }) {
  const headers = {};
  if (token) headers.Authorization = `Bearer ${token}`;
  if (body !== null) headers["Content-Type"] = "application/json";

  const controller = new AbortController();
  let callerAbortHandler = null;
  const timeout = setTimeout(() => controller.abort(), API_REQUEST_TIMEOUT_MS);
  if (signal) {
    if (signal.aborted) controller.abort();
    else {
      callerAbortHandler = () => controller.abort();
      signal.addEventListener("abort", callerAbortHandler, { once: true });
    }
  }

  let res;
  try {
    res = await fetch(`${apiBase}${path}`, {
      method,
      headers,
      body: body !== null ? JSON.stringify(body) : undefined,
      cache: "no-store",
      signal: controller.signal,
    });
  } catch (err) {
    if (err?.name === "AbortError") {
      throw new Error(signal?.aborted ? "Request cancelled." : "Network is slow — please try again.");
    }
    throw err;
  } finally {
    clearTimeout(timeout);
    if (signal && callerAbortHandler) signal.removeEventListener("abort", callerAbortHandler);
  }

  const raw = await res.text();
  const json = parseJsonSafe(raw);

  if (!res.ok) {
    const message = json?.error || (looksLikeHtml(raw) ? `Unexpected HTML response (HTTP ${res.status})` : `Request failed (HTTP ${res.status})`);
    const err = new Error(message);
    err.status = res.status;
    err.code = json?.code || "";
    err.payload = json;
    throw err;
  }

  return json || {};
}

async function copyToClipboard(text) {
  const value = String(text || "").trim();
  if (!value || typeof navigator === "undefined" || !navigator.clipboard) return false;
  try {
    await navigator.clipboard.writeText(value);
    return true;
  } catch (_err) {
    return false;
  }
}

function SectionHeader({ title, subtitle, action }) {
  return (
    <div className="member-portal__section-head">
      <div>
        <h3>{title}</h3>
        {subtitle ? <p>{subtitle}</p> : null}
      </div>
      {action}
    </div>
  );
}

function ErrorCallout({ message }) {
  if (!message) return null;
  return (
    <div className="member-error-callout" role="alert" aria-live="assertive">
      <strong>Please check this</strong>
      <p>{message}</p>
    </div>
  );
}

export default function MemberPortalPage({ apiBase }) {
  const location = useLocation();
  const [session, setSession] = useState(() => readStoredSession());
  const [activeTab, setActiveTab] = useState(() => {
    if (typeof window === "undefined") return "give";
    const params = new URLSearchParams(window.location.search || "");
    return normalizeMemberPortalTab(params.get("tab")) || "give";
  });
  const [authMode, setAuthMode] = useState("login");

  const [loginForm, setLoginForm] = useState({ identifier: "", password: "" });
  const [loggingIn, setLoggingIn] = useState(false);
  const [loginError, setLoginError] = useState("");
  const [registerForm, setRegisterForm] = useState({
    fullName: "",
    birthDate: "",
    phone: "",
    email: "",
    confirmEmail: "",
    password: "",
    joinCode: "",
    addressLine1: "",
    addressLine2: "",
    emergencyContactName: "",
    emergencyContactPhone: "",
    emergencyContactRelation: "",
    acceptTerms: false,
    acceptCookies: false,
  });
  const [registerLoading, setRegisterLoading] = useState(false);
  const [registerError, setRegisterError] = useState("");
  const [registerInfo, setRegisterInfo] = useState("");
  const [churchSearchQuery, setChurchSearchQuery] = useState("");
  const [churchSearchResults, setChurchSearchResults] = useState([]);
  const [churchSearchLoading, setChurchSearchLoading] = useState(false);
  const [churchSearchError, setChurchSearchError] = useState("");
  const [selectedRegisterChurch, setSelectedRegisterChurch] = useState(null);
  const [pendingVerification, setPendingVerification] = useState(null);
  const [verifyCode, setVerifyCode] = useState("");
  const [verifyLoading, setVerifyLoading] = useState(false);
  const [verifyError, setVerifyError] = useState("");
  const [verifyInfo, setVerifyInfo] = useState("");
  const [googleAuthReady, setGoogleAuthReady] = useState(false);
  const [googleAuthLoading, setGoogleAuthLoading] = useState(false);
  const [googleAuthPendingMode, setGoogleAuthPendingMode] = useState("");
  const [googleAuthError, setGoogleAuthError] = useState("");

  const [profile, setProfile] = useState(() => session.profile || null);
  const [churchProfile, setChurchProfile] = useState(null);
  const [churchLoading, setChurchLoading] = useState(false);
  const [churchError, setChurchError] = useState("");

  const [funds, setFunds] = useState([]);
  const [fundsLoading, setFundsLoading] = useState(false);
  const [fundsError, setFundsError] = useState("");
  const [selectedFundId, setSelectedFundId] = useState("");

  const [transactions, setTransactions] = useState([]);
  const [transactionsMeta, setTransactionsMeta] = useState(null);
  const [transactionsLoading, setTransactionsLoading] = useState(false);
  const [transactionsError, setTransactionsError] = useState("");

  const [recurringRows, setRecurringRows] = useState([]);
  const [recurringLoading, setRecurringLoading] = useState(false);
  const [recurringError, setRecurringError] = useState("");

  const [notificationsEnabled, setNotificationsEnabled] = useState(() => readStoredNotificationsEnabled());
  const [notificationsRows, setNotificationsRows] = useState([]);
  const [notificationsLoading, setNotificationsLoading] = useState(false);
  const [notificationsError, setNotificationsError] = useState("");
  const [notificationsUnavailable, setNotificationsUnavailable] = useState(false);
  const [unreadNotificationCount, setUnreadNotificationCount] = useState(0);

  const [profileForm, setProfileForm] = useState({
    fullName: "",
    phone: "",
    email: "",
    dateOfBirth: "",
    password: "",
    whatsappOptIn: false,
  });
  const [profileSaving, setProfileSaving] = useState(false);
  const [profileMessage, setProfileMessage] = useState({ type: "", text: "" });

  const [joinCode, setJoinCode] = useState("");
  const [joiningChurch, setJoiningChurch] = useState(false);
  const [joinMessage, setJoinMessage] = useState({ type: "", text: "" });

  const [amountInput, setAmountInput] = useState("");
  const [titheIncome, setTitheIncome] = useState("");
  const [saveCard, setSaveCard] = useState(false);
  const [giveError, setGiveError] = useState("");
  const [giveMessage, setGiveMessage] = useState({ type: "", text: "" });

  const [serviceDate, setServiceDate] = useState(nextSundayIso());
  const [notes, setNotes] = useState("");

  const [recurringFrequency, setRecurringFrequency] = useState(DEFAULT_FREQUENCY);
  const [recurringCycles, setRecurringCycles] = useState(DEFAULT_CYCLES);
  const [recurringBillingDate, setRecurringBillingDate] = useState(todayIsoDate());

  const [churchLifeStatus, setChurchLifeStatus] = useState({
    loading: false,
    active: false,
    reason: "",
    memberId: "",
    subscription: null,
    message: "",
  });
  const [churchLifeAction, setChurchLifeAction] = useState("checkin");
  const [churchLifeServices, setChurchLifeServices] = useState([]);
  const [churchLifeEvents, setChurchLifeEvents] = useState([]);
  const [churchLifePrayerRows, setChurchLifePrayerRows] = useState([]);
  const [churchLifeLoading, setChurchLifeLoading] = useState(false);
  const [churchLifeError, setChurchLifeError] = useState("");
  const [churchLifeServiceId, setChurchLifeServiceId] = useState("");
  const [churchLifeCheckInMethod, setChurchLifeCheckInMethod] = useState("TAP");
  const [churchLifeCheckInBusy, setChurchLifeCheckInBusy] = useState(false);
  const [churchLifeApologyBusy, setChurchLifeApologyBusy] = useState(false);
  const [churchLifePrayerBusy, setChurchLifePrayerBusy] = useState(false);
  const [churchLifeFeedback, setChurchLifeFeedback] = useState({ type: "", text: "" });
  const churchLifeRecentCheckInSubmissionsRef = useRef(new Map());
  const [churchLifeApologyForm, setChurchLifeApologyForm] = useState({ reason: "", message: "" });
  const [churchLifePrayerForm, setChurchLifePrayerForm] = useState({
    category: "GENERAL",
    visibility: "RESTRICTED",
    subject: "",
    message: "",
  });

  const [paymentSubmitting, setPaymentSubmitting] = useState(false);
  const [recurringSubmitting, setRecurringSubmitting] = useState(false);
  const [cashSubmitting, setCashSubmitting] = useState(false);
  const [givingLinkSubmitting, setGivingLinkSubmitting] = useState(false);

  const [givingLinkMessage, setGivingLinkMessage] = useState("");
  const [givingLinkOpenAmount, setGivingLinkOpenAmount] = useState(false);
  const [givingLinkHours, setGivingLinkHours] = useState(DEFAULT_MAX_LINK_HOURS);
  const [givingLinkMaxUses, setGivingLinkMaxUses] = useState(DEFAULT_MAX_LINK_USES);
  const [givingLinkUrl, setGivingLinkUrl] = useState("");

  const [latestCheckoutUrl, setLatestCheckoutUrl] = useState("");

  const registerFormRef = useRef(registerForm);
  const googleAuthIntentRef = useRef("login");
  const googleLoginButtonRef = useRef(null);
  const googleRegisterButtonRef = useRef(null);
  const googleCredentialHandlerRef = useRef(null);

  const token = String(session.token || "").trim();
  const isAuthed = Boolean(token);
  const googleAuthConfigured = GOOGLE_GSI_CLIENT_ID.length > 0;
  const googleLoginBusy = googleAuthLoading && googleAuthPendingMode === "login";
  const googleRegisterBusy = googleAuthLoading && googleAuthPendingMode === "register";

  const selectedFund = useMemo(
    () => funds.find((fund) => String(fund?.id || "") === String(selectedFundId || "")) || null,
    [funds, selectedFundId]
  );
  const selectedChurchLifeService = useMemo(
    () => churchLifeServices.find((service) => String(service?.id || "") === String(churchLifeServiceId || "")) || null,
    [churchLifeServices, churchLifeServiceId]
  );
  const churchLifeUpcomingServices = useMemo(() => {
    const now = new Date();
    return churchLifeServices.filter((service) => {
      const target = new Date(service?.startsAt || `${service?.serviceDate || ""}T00:00:00Z`);
      return Number.isFinite(target.getTime()) && target >= now;
    });
  }, [churchLifeServices]);
  const churchLifeRecentServices = useMemo(
    () =>
      churchLifeServices
        .slice()
        .sort((a, b) => {
          const aTime = new Date(a?.startsAt || `${a?.serviceDate || ""}T00:00:00Z`).getTime();
          const bTime = new Date(b?.startsAt || `${b?.serviceDate || ""}T00:00:00Z`).getTime();
          return bTime - aTime;
        })
        .slice(0, 4),
    [churchLifeServices]
  );
  const churchLifeUpcomingEvents = useMemo(() => {
    const now = new Date();
    return churchLifeEvents
      .filter((event) => !isChurchLifeEventPast(event, now))
      .slice()
      .sort((a, b) => {
        const aTime = resolveChurchLifeEventStartAt(a)?.getTime() || 0;
        const bTime = resolveChurchLifeEventStartAt(b)?.getTime() || 0;
        return aTime - bTime;
      });
  }, [churchLifeEvents]);
  const churchLifeIsLocked = !churchLifeStatus.active;

  const amountInputNormalized = normalizeCurrencyInput(amountInput).trim();
  const amount = Number.parseFloat(String(amountInputNormalized || ""));
  const hasValidAmount =
    Number.isFinite(amount) &&
    amount > 0 &&
    amount <= MAX_GIFT_AMOUNT &&
    hasCurrencyPrecision(amountInputNormalized);
  const submitAmount = hasValidAmount ? roundCurrency(amount) : 0;

  const checkoutPricing = useMemo(() => estimateCheckoutPricing(submitAmount), [submitAmount]);
  const cashPricing = useMemo(() => estimateCashPricing(submitAmount), [submitAmount]);
  const amountValidationMessage = useMemo(() => {
    if (!amountInputNormalized) return "Enter an amount";
    if (!Number.isFinite(amount) || amount <= 0) return "Enter a valid amount";
    if (!hasCurrencyPrecision(amountInputNormalized)) return "Use no more than 2 decimal places";
    if (amount > MAX_GIFT_AMOUNT) return "Maximum gift amount is R 1,000,000";
    return "";
  }, [amount, amountInputNormalized]);

  const titheAmount = useMemo(() => {
    const income = Number.parseFloat(String(titheIncome || ""));
    if (!Number.isFinite(income) || income <= 0) return 0;
    return roundCurrency(income * 0.1);
  }, [titheIncome]);

  useEffect(() => {
    writeStoredSession(session);
  }, [session]);

  useEffect(() => {
    writeStoredNotificationsEnabled(notificationsEnabled);
  }, [notificationsEnabled]);

  useEffect(() => {
    registerFormRef.current = registerForm;
  }, [registerForm]);

  useEffect(() => {
    googleAuthIntentRef.current = authMode === "register" ? "register" : "login";
  }, [authMode]);

  useEffect(() => {
    if (isAuthed || pendingVerification) return;
    const params = new URLSearchParams(location.search || "");
    const requestedMode = String(params.get("mode") || "").trim().toLowerCase();
    if (requestedMode === "register") {
      setAuthMode("register");
    } else if (requestedMode === "login") {
      setAuthMode("login");
    }
  }, [location.search, isAuthed, pendingVerification]);

  useEffect(() => {
    if (!isAuthed) return;
    const params = new URLSearchParams(location.search || "");
    const requestedTab = normalizeMemberPortalTab(params.get("tab"));
    if (!requestedTab || requestedTab === activeTab) return;
    setActiveTab(requestedTab);
  }, [location.search, isAuthed, activeTab]);

  useEffect(() => {
    const params = new URLSearchParams(location.search || "");
    const routeJoinCode = String(params.get("joinCode") || params.get("join_code") || params.get("churchCode") || "")
      .trim()
      .toUpperCase();
    if (!routeJoinCode) return;
    setRegisterForm((prev) => {
      if (String(prev.joinCode || "").trim().toUpperCase()) return prev;
      return { ...prev, joinCode: routeJoinCode };
    });
  }, [location.search]);

  useEffect(() => {
    if (authMode !== "register") {
      setChurchSearchResults([]);
      setChurchSearchLoading(false);
      setChurchSearchError("");
      return;
    }

    const query = String(churchSearchQuery || "").trim();
    if (query.length < 2) {
      setChurchSearchResults([]);
      setChurchSearchLoading(false);
      setChurchSearchError("");
      return;
    }

    const controller = new AbortController();
    const timer = setTimeout(async () => {
      setChurchSearchLoading(true);
      setChurchSearchError("");
      try {
        const json = await apiRequest({
          apiBase,
          path: `/api/public/churches/search?query=${encodeURIComponent(query)}&limit=8`,
          signal: controller.signal,
        });
        const rows = Array.isArray(json?.churches) ? json.churches : [];
        setChurchSearchResults(rows);
      } catch (err) {
        if (controller.signal.aborted) return;
        setChurchSearchResults([]);
        setChurchSearchError(err?.message || "Could not search churches right now.");
      } finally {
        if (!controller.signal.aborted) setChurchSearchLoading(false);
      }
    }, 250);

    return () => {
      clearTimeout(timer);
      controller.abort();
    };
  }, [authMode, apiBase, churchSearchQuery]);

  const buildGoogleRegisterPayload = useCallback(() => {
    const form = registerFormRef.current || {};
    const fullName = String(form.fullName || "").trim();
    const dateOfBirth = normalizeBirthDateInput(form.birthDate);
    const phone = String(form.phone || "").trim();
    const joinCode = String(form.joinCode || "").trim().toUpperCase();
    const addressLine1 = String(form.addressLine1 || "").trim();
    const addressLine2 = String(form.addressLine2 || "").trim();
    const emergencyContactName = String(form.emergencyContactName || "").trim();
    const emergencyContactPhone = String(form.emergencyContactPhone || "").trim();
    const emergencyContactRelation = String(form.emergencyContactRelation || "").trim();
    const acceptTerms = !!form.acceptTerms;
    const acceptCookies = !!form.acceptCookies;

    if (!fullName) {
      setRegisterError("Full name is required");
      return null;
    }
    if (!dateOfBirth) {
      setRegisterError("Date of birth is required (YYYY-MM-DD or DD-MM-YYYY)");
      return null;
    }
    if (!phone) {
      setRegisterError("Phone number is required");
      return null;
    }
    if (!joinCode) {
      setRegisterError("Select your church or enter a join code");
      return null;
    }
    if (!addressLine1) {
      setRegisterError("Home address is required");
      return null;
    }
    if (!emergencyContactName) {
      setRegisterError("Emergency contact name is required");
      return null;
    }
    if (!emergencyContactPhone) {
      setRegisterError("Emergency contact phone is required");
      return null;
    }
    if (!acceptTerms) {
      setRegisterError("Please accept Terms and Conditions");
      return null;
    }
    if (!acceptCookies) {
      setRegisterError("Please accept the Privacy and cookie consent");
      return null;
    }

    return {
      fullName,
      dateOfBirth,
      phone,
      joinCode,
      addressLine1,
      addressLine2: addressLine2 || undefined,
      emergencyContactName,
      emergencyContactPhone,
      emergencyContactRelation: emergencyContactRelation || undefined,
      acceptTerms: true,
      acceptCookies: true,
    };
  }, []);

  const handleGoogleCredential = useCallback(
    async (googleResponse) => {
      const idToken = String(googleResponse?.credential || "").trim();
      const mode = googleAuthIntentRef.current === "register" ? "register" : "login";

      if (!idToken) {
        const message = "Google sign-in failed. Missing credential token.";
        setGoogleAuthError(message);
        if (mode === "register") setRegisterError(message);
        else setLoginError(message);
        return;
      }

      setGoogleAuthLoading(true);
      setGoogleAuthPendingMode(mode);
      setGoogleAuthError("");
      if (mode === "register") {
        setRegisterError("");
        setRegisterInfo("");
      } else {
        setLoginError("");
      }

      try {
        let body = { mode, idToken };
        if (mode === "register") {
          const registerPayload = buildGoogleRegisterPayload();
          if (!registerPayload) return;
          body = { ...registerPayload, mode, idToken };
        }

        const json = await apiRequest({
          apiBase,
          path: GOOGLE_MEMBER_AUTH_ENDPOINT,
          method: "POST",
          body,
        });

        const nextToken = String(json?.token || "").trim();
        const nextProfile = normalizeProfileOrganizationAliases(json?.profile || json?.member || null);
        if (!nextToken) throw new Error("Google sign-in succeeded but no token was returned.");

        setSession({ token: nextToken, profile: nextProfile });
        setProfile(nextProfile);
        setPendingVerification(null);
        setVerifyCode("");
        setVerifyError("");
        setVerifyInfo("");
        setLoginForm({ identifier: "", password: "" });
        setActiveTab("give");

        if (mode === "register") {
          setAuthMode("login");
          setRegisterInfo("Account created successfully with Google.");
          setRegisterForm({
            fullName: "",
            birthDate: "",
            phone: "",
            email: "",
            confirmEmail: "",
            password: "",
            joinCode: "",
            addressLine1: "",
            addressLine2: "",
            emergencyContactName: "",
            emergencyContactPhone: "",
            emergencyContactRelation: "",
            acceptTerms: false,
            acceptCookies: false,
          });
          setChurchSearchQuery("");
          setChurchSearchResults([]);
          setChurchSearchError("");
          setSelectedRegisterChurch(null);
        }
      } catch (err) {
        const message = err?.message || "Google sign-in failed";
        setGoogleAuthError(message);
        if (mode === "register") setRegisterError(message);
        else setLoginError(message);
      } finally {
        setGoogleAuthLoading(false);
        setGoogleAuthPendingMode("");
      }
    },
    [apiBase, buildGoogleRegisterPayload]
  );

  useEffect(() => {
    if (isAuthed || pendingVerification) return;
    if (!googleAuthConfigured) {
      setGoogleAuthReady(false);
      setGoogleAuthError("");
      return;
    }

    let cancelled = false;
    setGoogleAuthReady(false);
    setGoogleAuthError("");

    loadGoogleIdentityScript()
      .then((google) => {
        if (cancelled) return;
        if (!google?.accounts?.id) {
          throw new Error("Google Sign-In is unavailable in this browser.");
        }

        googleCredentialHandlerRef.current = (response) => {
          handleGoogleCredential(response);
        };

        google.accounts.id.initialize({
          client_id: GOOGLE_GSI_CLIENT_ID,
          callback: (response) => {
            if (typeof googleCredentialHandlerRef.current === "function") {
              googleCredentialHandlerRef.current(response);
            }
          },
          ux_mode: "popup",
          auto_select: false,
          cancel_on_tap_outside: true,
          itp_support: true,
          context: authMode === "register" ? "signup" : "signin",
        });

        const renderGoogleButton = (node, mode) => {
          if (!node) return;
          node.innerHTML = "";
          const width = Math.max(220, Math.min(360, Math.round(node.clientWidth || 320)));
          google.accounts.id.renderButton(node, {
            theme: "outline",
            size: "large",
            shape: "pill",
            logo_alignment: "left",
            width,
            text: mode === "register" ? "signup_with" : "continue_with",
            click_listener: () => {
              googleAuthIntentRef.current = mode;
              setGoogleAuthError("");
            },
          });
        };

        renderGoogleButton(googleLoginButtonRef.current, "login");
        renderGoogleButton(googleRegisterButtonRef.current, "register");
        setGoogleAuthReady(true);
      })
      .catch((err) => {
        if (cancelled) return;
        setGoogleAuthReady(false);
        setGoogleAuthError(err?.message || "Google Sign-In is currently unavailable.");
      });

    return () => {
      cancelled = true;
      googleCredentialHandlerRef.current = null;
    };
  }, [authMode, googleAuthConfigured, handleGoogleCredential, isAuthed, pendingVerification]);

  useEffect(() => {
    if (!profile) {
      setProfileForm({ fullName: "", phone: "", email: "", dateOfBirth: "", password: "", whatsappOptIn: false });
      return;
    }

    setProfileForm({
      fullName: String(profile.fullName || ""),
      phone: String(profile.phone || ""),
      email: String(profile.email || ""),
      dateOfBirth: normalizeBirthDateInput(profile.dateOfBirth) || String(profile.dateOfBirth || ""),
      password: "",
      whatsappOptIn: profile.whatsappOptIn === true,
    });
  }, [profile]);

  useEffect(() => {
    if (!funds.length) {
      setSelectedFundId("");
      return;
    }

    const exists = funds.some((fund) => String(fund?.id || "") === String(selectedFundId || ""));
    if (!exists) {
      const firstFundId = String(funds[0]?.id || "");
      setSelectedFundId(firstFundId);
    }
  }, [funds, selectedFundId]);

  useEffect(() => {
    if (!churchLifeServices.length) {
      setChurchLifeServiceId("");
      return;
    }
    const exists = churchLifeServices.some((row) => String(row?.id || "") === String(churchLifeServiceId || ""));
    if (!exists) {
      setChurchLifeServiceId(String(churchLifeServices[0]?.id || ""));
    }
  }, [churchLifeServices, churchLifeServiceId]);

  useEffect(() => {
    const category = String(churchLifePrayerForm.category || "").trim().toUpperCase();
    if (CHURCH_LIFE_SENSITIVE_CATEGORIES.has(category) && churchLifePrayerForm.visibility !== "RESTRICTED") {
      setChurchLifePrayerForm((prev) => ({ ...prev, visibility: "RESTRICTED" }));
    }
  }, [churchLifePrayerForm.category, churchLifePrayerForm.visibility]);

  const resetGivingState = useCallback(() => {
    setGiveError("");
    setGiveMessage({ type: "", text: "" });
    setSaveCard(false);
    setNotes("");
    setServiceDate(nextSundayIso());
    setRecurringFrequency(DEFAULT_FREQUENCY);
    setRecurringCycles(DEFAULT_CYCLES);
    setRecurringBillingDate(todayIsoDate());
    setGivingLinkMessage("");
    setGivingLinkOpenAmount(false);
    setGivingLinkHours(DEFAULT_MAX_LINK_HOURS);
    setGivingLinkMaxUses(DEFAULT_MAX_LINK_USES);
    setGivingLinkUrl("");
    setLatestCheckoutUrl("");
  }, []);

  const resetChurchLifeState = useCallback(() => {
    setChurchLifeStatus({
      loading: false,
      active: false,
      reason: "",
      memberId: "",
      subscription: null,
      message: "",
    });
    setChurchLifeAction("checkin");
    setChurchLifeServices([]);
    setChurchLifeEvents([]);
    setChurchLifePrayerRows([]);
    setChurchLifeLoading(false);
    setChurchLifeError("");
    setChurchLifeServiceId("");
    setChurchLifeCheckInMethod("TAP");
    setChurchLifeCheckInBusy(false);
    setChurchLifeApologyBusy(false);
    setChurchLifePrayerBusy(false);
    setChurchLifeFeedback({ type: "", text: "" });
    setChurchLifeApologyForm({ reason: "", message: "" });
    setChurchLifePrayerForm({
      category: "GENERAL",
      visibility: "RESTRICTED",
      subject: "",
      message: "",
    });
  }, []);

  const handleAuthFailure = useCallback((message = "Your session expired. Please sign in again.") => {
    setSession({ token: "", profile: null });
    setProfile(null);
    setChurchProfile(null);
    setFunds([]);
    setSelectedFundId("");
    setTransactions([]);
    setRecurringRows([]);
    setNotificationsRows([]);
    setUnreadNotificationCount(0);
    setNotificationsError("");
    setNotificationsUnavailable(false);
    resetGivingState();
    resetChurchLifeState();
    setLoginError(message);
    setActiveTab("give");
  }, [resetGivingState, resetChurchLifeState]);

  const callAuthedApi = useCallback(
    async (path, options = {}) => {
      try {
        return await apiRequest({ apiBase, path, token, ...options });
      } catch (err) {
        if (isAuthError(err)) handleAuthFailure();
        throw err;
      }
    },
    [apiBase, token, handleAuthFailure]
  );

  const refreshProfile = useCallback(async () => {
    if (!token) return null;
    const json = await callAuthedApi("/api/auth/profile/me");
    const nextProfile = normalizeProfileOrganizationAliases(json?.profile || json?.member || null);
    setProfile(nextProfile);
    setSession((prev) => ({ ...prev, profile: nextProfile }));
    return nextProfile;
  }, [token, callAuthedApi]);

  const refreshChurch = useCallback(async () => {
    if (!token) return null;
    setChurchLoading(true);
    setChurchError("");
    try {
      const json = await apiRequest({ apiBase, path: "/api/auth/church/me", token });
      setChurchProfile(json?.church || null);
      return json?.church || null;
    } catch (err) {
      if (isAuthError(err)) {
        handleAuthFailure();
        return null;
      }
      if (Number(err?.status) === 404) {
        setChurchProfile(null);
        setChurchError("");
        return null;
      }
      setChurchError(err?.message || "Could not load church details");
      return null;
    } finally {
      setChurchLoading(false);
    }
  }, [token, apiBase, handleAuthFailure]);

  const refreshFunds = useCallback(async () => {
    if (!token) return [];
    setFundsLoading(true);
    setFundsError("");
    try {
      const json = await callAuthedApi("/api/funds");
      const rows = Array.isArray(json?.funds) ? json.funds : [];
      setFunds(rows);
      return rows;
    } catch (err) {
      setFundsError(err?.message || "We could not load giving right now. Please try again.");
      return [];
    } finally {
      setFundsLoading(false);
    }
  }, [token, callAuthedApi]);

  const refreshTransactions = useCallback(async () => {
    if (!token) return [];
    setTransactionsLoading(true);
    setTransactionsError("");
    try {
      const json = await callAuthedApi("/api/churches/me/transactions?limit=50&offset=0");
      const rows = Array.isArray(json?.transactions) ? json.transactions : [];
      setTransactions(rows);
      setTransactionsMeta(json?.meta || null);
      return rows;
    } catch (err) {
      setTransactionsError(err?.message || "Could not load transaction history");
      return [];
    } finally {
      setTransactionsLoading(false);
    }
  }, [token, callAuthedApi]);

  const refreshRecurring = useCallback(async () => {
    if (!token) return [];
    setRecurringLoading(true);
    setRecurringError("");
    try {
      const json = await callAuthedApi("/api/recurring-givings?limit=50&offset=0");
      const rows = Array.isArray(json?.recurringGivings) ? json.recurringGivings : [];
      setRecurringRows(rows);
      return rows;
    } catch (err) {
      setRecurringError(err?.message || "Could not load recurring plans");
      return [];
    } finally {
      setRecurringLoading(false);
    }
  }, [token, callAuthedApi]);

  const refreshNotifications = useCallback(async () => {
    if (!token) return [];
    if (!notificationsEnabled) {
      setNotificationsRows([]);
      setUnreadNotificationCount(0);
      setNotificationsError("");
      setNotificationsUnavailable(false);
      return [];
    }

    setNotificationsLoading(true);
    setNotificationsError("");

    try {
      const [countJson, listJson] = await Promise.all([
        callAuthedApi("/api/notifications/unread-count").catch((err) => {
          if (Number(err?.status) === 404) return { unavailable: true, count: 0 };
          throw err;
        }),
        callAuthedApi("/api/notifications?limit=50&offset=0").catch((err) => {
          if (Number(err?.status) === 404) return { unavailable: true, notifications: [] };
          throw err;
        }),
      ]);

      const rows = Array.isArray(listJson?.notifications) ? listJson.notifications : [];
      setNotificationsRows(rows);
      setUnreadNotificationCount(Number(countJson?.count || 0));
      setNotificationsUnavailable(Boolean(countJson?.unavailable || listJson?.unavailable));
      return rows;
    } catch (err) {
      setNotificationsError(err?.message || "Could not load alerts");
      return [];
    } finally {
      setNotificationsLoading(false);
    }
  }, [token, notificationsEnabled, callAuthedApi]);

  const applyChurchLifeAccessError = useCallback((err) => {
    const status = Number(err?.status || 0);
    const code = String(err?.code || err?.payload?.code || "").trim();
    if (status !== 403 && code !== CHURCH_LIFE_ACCESS_REQUIRED_CODE) return false;

    const subscription = err?.payload?.subscription && typeof err.payload.subscription === "object" ? err.payload.subscription : null;
    const reason = String(err?.payload?.reason || "subscription_inactive").trim() || "subscription_inactive";
    setChurchLifeStatus((prev) => ({
      ...prev,
      loading: false,
      active: false,
      reason,
      subscription: subscription || prev.subscription || null,
      message: String(err?.message || "").trim() || prev.message,
    }));
    setChurchLifeError(String(err?.message || "").trim() || "Church Life is locked until ChurPay Growth is ACTIVE.");
    return true;
  }, []);

  const refreshChurchLifeStatus = useCallback(async () => {
    if (!token) {
      resetChurchLifeState();
      return null;
    }

    setChurchLifeStatus((prev) => ({ ...prev, loading: true, message: "" }));
    try {
      const json = await callAuthedApi("/api/church-life/status");
      const active = !!json?.active;
      const nextStatus = {
        loading: false,
        active,
        reason: String(json?.reason || "").trim(),
        memberId: String(json?.memberId || "").trim(),
        subscription: json?.subscription && typeof json.subscription === "object" ? json.subscription : null,
        message: "",
      };
      setChurchLifeStatus(nextStatus);
      if (!active) {
        setChurchLifeServices([]);
        setChurchLifeEvents([]);
        setChurchLifePrayerRows([]);
      }
      return nextStatus;
    } catch (err) {
      if (applyChurchLifeAccessError(err)) return null;
      setChurchLifeStatus((prev) => ({ ...prev, loading: false }));
      setChurchLifeError(err?.message || "Could not load Church Life status.");
      return null;
    }
  }, [token, callAuthedApi, resetChurchLifeState, applyChurchLifeAccessError]);

  const refreshChurchLifeBundle = useCallback(
    async (force = false) => {
      if (!token) return;
      if (!force && !churchLifeStatus.active) return;

      setChurchLifeLoading(true);
      setChurchLifeError("");
      try {
        const [servicesJson, eventsJson, prayersJson] = await Promise.all([
          callAuthedApi("/api/church-life/services?limit=80"),
          callAuthedApi("/api/church-life/events?limit=50"),
          callAuthedApi("/api/church-life/prayer-requests?limit=40"),
        ]);

        const services = Array.isArray(servicesJson?.services) ? servicesJson.services : [];
        const events = Array.isArray(eventsJson?.events) ? eventsJson.events : [];
        const prayers = Array.isArray(prayersJson?.prayerRequests) ? prayersJson.prayerRequests : [];

        setChurchLifeServices(services);
        setChurchLifeEvents(events);
        setChurchLifePrayerRows(prayers);
      } catch (err) {
        if (!applyChurchLifeAccessError(err)) {
          setChurchLifeError(err?.message || "Could not load Church Life.");
        }
      } finally {
        setChurchLifeLoading(false);
      }
    },
    [token, churchLifeStatus.active, callAuthedApi, applyChurchLifeAccessError]
  );

  useEffect(() => {
    if (!isAuthed) return;
    refreshProfile().catch(() => null);
    refreshChurch().catch(() => null);
    refreshFunds().catch(() => null);
    refreshTransactions().catch(() => null);
    refreshRecurring().catch(() => null);
    refreshNotifications().catch(() => null);
    (async () => {
      const status = await refreshChurchLifeStatus();
      if (status?.active) await refreshChurchLifeBundle(true);
    })().catch(() => null);
  }, [
    isAuthed,
    refreshProfile,
    refreshChurch,
    refreshFunds,
    refreshTransactions,
    refreshRecurring,
    refreshNotifications,
    refreshChurchLifeStatus,
    refreshChurchLifeBundle,
  ]);

  useEffect(() => {
    if (!isAuthed || activeTab !== "churchLife") return;
    refreshChurchLifeStatus()
      .then((status) => {
        if (status?.active) return refreshChurchLifeBundle(true);
        return null;
      })
      .catch(() => null);
  }, [isAuthed, activeTab, refreshChurchLifeStatus, refreshChurchLifeBundle]);

  async function handleLoginSubmit(event) {
    event.preventDefault();
    const identifier = String(loginForm.identifier || "").trim();
    const password = String(loginForm.password || "");

    if (!identifier || !password) {
      setLoginError("Phone/email and password are required");
      return;
    }

    setLoggingIn(true);
    setLoginError("");
    setGoogleAuthError("");

    try {
      const json = await apiRequest({
        apiBase,
        path: "/api/auth/login/member",
        method: "POST",
        body: { identifier, password },
      });

      const nextToken = String(json?.token || "").trim();
      const nextProfile = normalizeProfileOrganizationAliases(json?.profile || json?.member || null);
      if (!nextToken) throw new Error("Login succeeded but no token was returned");

      setSession({ token: nextToken, profile: nextProfile });
      setProfile(nextProfile);
      setLoginForm({ identifier: "", password: "" });
      setActiveTab("give");
    } catch (err) {
      setLoginError(err?.message || "Login failed");
    } finally {
      setLoggingIn(false);
    }
  }

  async function handleRegisterSubmit(event) {
    event.preventDefault();

    const fullName = String(registerForm.fullName || "").trim();
    const phone = String(registerForm.phone || "").trim();
    const email = String(registerForm.email || "").trim().toLowerCase();
    const confirmEmail = String(registerForm.confirmEmail || "").trim().toLowerCase();
    const password = String(registerForm.password || "");
    const joinCode = String(registerForm.joinCode || "").trim().toUpperCase();
    const dateOfBirth = normalizeBirthDateInput(registerForm.birthDate);
    const addressLine1 = String(registerForm.addressLine1 || "").trim();
    const addressLine2 = String(registerForm.addressLine2 || "").trim();
    const emergencyContactName = String(registerForm.emergencyContactName || "").trim();
    const emergencyContactPhone = String(registerForm.emergencyContactPhone || "").trim();
    const emergencyContactRelation = String(registerForm.emergencyContactRelation || "").trim();

    if (!fullName) return setRegisterError("Full name is required");
    if (!dateOfBirth) return setRegisterError("Date of birth is required (YYYY-MM-DD or DD-MM-YYYY)");
    if (!phone) return setRegisterError("Phone number is required");
    if (!email) return setRegisterError("Email is required");
    if (email !== confirmEmail) return setRegisterError("Email addresses do not match");
    if (!password) return setRegisterError("Password is required");
    if (!joinCode) return setRegisterError("Select your church or enter a join code");
    if (!addressLine1) return setRegisterError("Home address is required");
    if (!emergencyContactName) return setRegisterError("Emergency contact name is required");
    if (!emergencyContactPhone) return setRegisterError("Emergency contact phone is required");
    if (!registerForm.acceptTerms) return setRegisterError("Please accept Terms and Conditions");
    if (!registerForm.acceptCookies) return setRegisterError("Please accept the Privacy and cookie consent");

    setRegisterLoading(true);
    setRegisterError("");
    setRegisterInfo("");
    setGoogleAuthError("");

    try {
      const json = await apiRequest({
        apiBase,
        path: "/api/auth/register",
        method: "POST",
        body: {
          fullName,
          dateOfBirth,
          phone,
          email,
          emailConfirm: confirmEmail,
          password,
          joinCode,
          addressLine1,
          addressLine2: addressLine2 || undefined,
          emergencyContactName,
          emergencyContactPhone,
          emergencyContactRelation: emergencyContactRelation || undefined,
          acceptTerms: true,
          acceptCookies: true,
        },
      });

      const nextToken = String(json?.token || "").trim();
      const nextProfile = normalizeProfileOrganizationAliases(json?.profile || json?.member || null);

      if (json?.verificationRequired && !nextToken) {
        setPendingVerification({
          identifier: phone || email,
          email,
          joinCode,
        });
        setVerifyCode("");
        setVerifyError("");
        setVerifyInfo("We sent a 6-digit verification code to your email.");
        return;
      }

      if (!nextToken) throw new Error("Registration succeeded but no token was returned.");

      setSession({ token: nextToken, profile: nextProfile });
      setProfile(nextProfile);
      setAuthMode("login");
      setRegisterInfo("Account created successfully.");
      setRegisterForm({
        fullName: "",
        birthDate: "",
        phone: "",
        email: "",
        confirmEmail: "",
        password: "",
        joinCode: "",
        addressLine1: "",
        addressLine2: "",
        emergencyContactName: "",
        emergencyContactPhone: "",
        emergencyContactRelation: "",
        acceptTerms: false,
        acceptCookies: false,
      });
      setChurchSearchQuery("");
      setChurchSearchResults([]);
      setChurchSearchError("");
      setSelectedRegisterChurch(null);
      setActiveTab("give");
    } catch (err) {
      setRegisterError(err?.message || "Registration failed");
    } finally {
      setRegisterLoading(false);
    }
  }

  async function handleVerifySubmit(event) {
    event.preventDefault();
    const code = String(verifyCode || "").replace(/\s+/g, "");
    const identifier = String(pendingVerification?.identifier || "").trim();
    const email = String(pendingVerification?.email || "").trim();
    const joinCode = String(pendingVerification?.joinCode || "").trim().toUpperCase();

    if (!code) return setVerifyError("Enter the 6-digit code from your email.");
    if (!identifier && !email) return setVerifyError("Missing verification context. Please register again.");

    setVerifyLoading(true);
    setVerifyError("");
    setVerifyInfo("");

    try {
      const json = await apiRequest({
        apiBase,
        path: "/api/auth/verify-email",
        method: "POST",
        body: {
          identifier: identifier || undefined,
          email: email || undefined,
          code,
        },
      });

      const nextToken = String(json?.token || "").trim();
      const nextProfile = normalizeProfileOrganizationAliases(json?.profile || json?.member || null);
      if (!nextToken) throw new Error("Verification succeeded but no token was returned.");

      setSession({ token: nextToken, profile: nextProfile });
      setProfile(nextProfile);

      if (joinCode) {
        try {
          const joinJson = await apiRequest({
            apiBase,
            path: "/api/auth/profile/church",
            method: "POST",
            token: nextToken,
            body: { joinCode },
          });
          const refreshedToken = String(joinJson?.token || "").trim();
          const refreshedProfile = normalizeProfileOrganizationAliases(joinJson?.profile || joinJson?.member || nextProfile);
          if (refreshedToken) setSession({ token: refreshedToken, profile: refreshedProfile });
          else setSession((prev) => ({ ...prev, profile: refreshedProfile }));
          setProfile(refreshedProfile);
        } catch (_err) {
          // Keep verified session even if church join fails; user can retry in profile.
        }
      }

      setPendingVerification(null);
      setVerifyCode("");
      setAuthMode("login");
      setActiveTab("give");
    } catch (err) {
      setVerifyError(err?.message || "Verification failed");
    } finally {
      setVerifyLoading(false);
    }
  }

  async function handleVerifyResend() {
    const identifier = String(pendingVerification?.identifier || "").trim();
    const email = String(pendingVerification?.email || "").trim();
    if (!identifier && !email) {
      setVerifyError("Missing verification context. Please register again.");
      return;
    }

    setVerifyLoading(true);
    setVerifyError("");
    setVerifyInfo("");

    try {
      const json = await apiRequest({
        apiBase,
        path: "/api/auth/resend-verification",
        method: "POST",
        body: {
          identifier: identifier || undefined,
          email: email || undefined,
        },
      });
      const expiresAt = String(json?.data?.expiresAt || json?.expiresAt || "").trim();
      setVerifyInfo(expiresAt ? `Verification code sent. Expires at ${expiresAt}.` : "Verification code sent.");
    } catch (err) {
      setVerifyError(err?.message || "Could not resend code");
    } finally {
      setVerifyLoading(false);
    }
  }

  function handleLogout() {
    setSession({ token: "", profile: null });
    setProfile(null);
    setChurchProfile(null);
    setFunds([]);
    setSelectedFundId("");
    setTransactions([]);
    setRecurringRows([]);
    setNotificationsRows([]);
    setUnreadNotificationCount(0);
    setNotificationsError("");
    setNotificationsUnavailable(false);
    setLoginError("");
    setRegisterError("");
    setRegisterInfo("");
    setPendingVerification(null);
    setVerifyCode("");
    setVerifyError("");
    setVerifyInfo("");
    setAuthMode("login");
    resetGivingState();
    resetChurchLifeState();
    setActiveTab("give");
  }

  async function handleProfileSave(event) {
    event.preventDefault();
    if (!token) return;

    const rawDateOfBirth = String(profileForm.dateOfBirth || "").trim();
    const normalizedDateOfBirth = rawDateOfBirth ? normalizeBirthDateInput(rawDateOfBirth) : "";
    if (rawDateOfBirth && !normalizedDateOfBirth) {
      setProfileMessage({ type: "error", text: "Date of birth must be YYYY-MM-DD (or DD-MM-YYYY)." });
      return;
    }

    const payload = {
      fullName: String(profileForm.fullName || "").trim(),
      phone: String(profileForm.phone || "").trim(),
      email: String(profileForm.email || "").trim(),
      whatsappOptIn: profileForm.whatsappOptIn === true,
    };

    if (payload.whatsappOptIn) payload.consentContact = true;

    payload.dateOfBirth = normalizedDateOfBirth || null;

    if (String(profileForm.password || "").trim()) {
      payload.password = String(profileForm.password || "").trim();
    }

    setProfileSaving(true);
    setProfileMessage({ type: "", text: "" });

    try {
      const json = await callAuthedApi("/api/auth/profile/me", {
        method: "PATCH",
        body: payload,
      });

      const nextProfile = normalizeProfileOrganizationAliases(json?.profile || json?.member || null);
      setProfile(nextProfile);
      setSession((prev) => ({ ...prev, profile: nextProfile }));
      setProfileForm((prev) => ({ ...prev, password: "" }));
      setProfileMessage({ type: "success", text: "Profile updated." });
    } catch (err) {
      setProfileMessage({ type: "error", text: err?.message || "Could not update profile" });
    } finally {
      setProfileSaving(false);
    }
  }

  async function handleJoinChurch(event) {
    event.preventDefault();
    if (!token) return;

    const normalizedJoinCode = String(joinCode || "").trim();
    if (!normalizedJoinCode) {
      setJoinMessage({ type: "error", text: "Join code is required" });
      return;
    }

    setJoiningChurch(true);
    setJoinMessage({ type: "", text: "" });

    try {
      const json = await callAuthedApi("/api/auth/profile/church", {
        method: "POST",
        body: { joinCode: normalizedJoinCode },
      });

      const nextToken = String(json?.token || "").trim();
      const nextProfile = normalizeProfileOrganizationAliases(json?.profile || json?.member || null);

      if (nextToken) {
        setSession({ token: nextToken, profile: nextProfile });
      } else if (nextProfile) {
        setSession((prev) => ({ ...prev, profile: nextProfile }));
      }

      setProfile(normalizeProfileOrganizationAliases(nextProfile || profile));
      setJoinCode("");
      setJoinMessage({ type: "success", text: "Church linked successfully." });
      resetGivingState();
      refreshChurch().catch(() => null);
      refreshFunds().catch(() => null);
      refreshTransactions().catch(() => null);
      refreshRecurring().catch(() => null);
      refreshNotifications().catch(() => null);
      refreshChurchLifeStatus()
        .then((status) => {
          if (status?.active) return refreshChurchLifeBundle(true);
          return null;
        })
        .catch(() => null);
    } catch (err) {
      setJoinMessage({ type: "error", text: err?.message || "Could not join church" });
    } finally {
      setJoiningChurch(false);
    }
  }

  function applyQuickAmount(value) {
    setAmountInput(String(value));
    setGiveError("");
  }

  function applyTitheAmount() {
    if (!titheAmount) return;
    setAmountInput(String(titheAmount));
    setGiveError("");
  }

  function openConfirm() {
    if (!selectedFundId) {
      setGiveError("Choose a fund");
      return;
    }
    if (!hasValidAmount) {
      setGiveError(amountValidationMessage || "Enter a valid amount");
      return;
    }
    setGiveError("");
    setGiveMessage({ type: "", text: "" });
    setActiveTab("confirm");
  }

  async function openCheckoutUrl(url) {
    const link = String(url || "").trim();
    if (!link) throw new Error("Checkout link missing");
    setLatestCheckoutUrl(link);
    window.location.assign(link);
  }

  async function createPaystackIntent({ useSavedCard }) {
    if (!selectedFundId || !hasValidAmount) {
      setGiveError(!selectedFundId ? "Choose a fund first" : amountValidationMessage || "Enter a valid amount");
      return;
    }

    setPaymentSubmitting(true);
    setGiveError("");

    try {
      if (DEMO_MODE) {
        const json = await callAuthedApi("/api/simulate-payment", {
          method: "POST",
          body: {
            fundId: selectedFundId,
            amount: submitAmount,
            channel: "web_demo",
          },
        });
        setGiveMessage({
          type: "success",
          text: `Demo gift complete. Receipt ${json?.receipt?.reference || json?.paymentIntentId || "created"}.`,
        });
        setLatestCheckoutUrl("");
        setActiveTab("history");
        await Promise.all([refreshTransactions(), refreshFunds()]);
        return;
      }

      const json = await callAuthedApi("/api/payment-intents", {
        method: "POST",
        body: {
          fundId: selectedFundId,
          amount: submitAmount,
          saveCard: !useSavedCard && saveCard,
          useSavedCard: !!useSavedCard,
        },
      });

      await openCheckoutUrl(json?.checkoutUrl || json?.paymentUrl);
    } catch (err) {
      setGiveError(err?.message || "Could not start payment");
    } finally {
      setPaymentSubmitting(false);
    }
  }

  async function createRecurringPlan() {
    if (!selectedFundId || !hasValidAmount) {
      setGiveError(!selectedFundId ? "Choose a fund first" : amountValidationMessage || "Enter a valid amount");
      return;
    }

    const cyclesValue = Number.parseInt(String(recurringCycles || "").trim(), 10);
    if (!Number.isInteger(cyclesValue) || cyclesValue < 0) {
      setGiveError("Cycles must be 0 or a positive number");
      return;
    }

    if (!/^\d{4}-\d{2}-\d{2}$/.test(String(recurringBillingDate || "").trim())) {
      setGiveError("Billing date must be YYYY-MM-DD");
      return;
    }

    setRecurringSubmitting(true);
    setGiveError("");

    try {
      const json = await callAuthedApi("/api/recurring-givings", {
        method: "POST",
        body: {
          fundId: selectedFundId,
          amount: submitAmount,
          frequency: recurringFrequency,
          billingDate: recurringBillingDate,
          cycles: cyclesValue,
          notes: String(notes || "").trim() || undefined,
        },
      });

      const checkoutUrl = json?.data?.checkoutUrl || json?.checkoutUrl;
      await openCheckoutUrl(checkoutUrl);
    } catch (err) {
      setGiveError(err?.message || "Could not start recurring setup");
    } finally {
      setRecurringSubmitting(false);
    }
  }

  async function createCashRecord(flow) {
    if (!selectedFundId || !hasValidAmount) {
      setGiveError(!selectedFundId ? "Choose a fund first" : amountValidationMessage || "Enter a valid amount");
      return;
    }

    setCashSubmitting(true);
    setGiveError("");

    try {
      const json = await callAuthedApi("/api/cash-givings", {
        method: "POST",
        body: {
          fundId: selectedFundId,
          amount: submitAmount,
          flow,
          serviceDate,
          notes: String(notes || "").trim() || undefined,
        },
      });

      const reference = String(json?.reference || "").trim();
      setGiveMessage({
        type: "success",
        text: reference
          ? `Cash ${flow === "prepared" ? "prepared" : "recorded"}. Ref: ${reference}`
          : `Cash ${flow === "prepared" ? "prepared" : "recorded"} successfully.`,
      });
      setActiveTab("give");
      refreshTransactions().catch(() => null);
    } catch (err) {
      setGiveError(err?.message || "Could not save cash giving");
    } finally {
      setCashSubmitting(false);
    }
  }

  async function createGivingLink() {
    if (!selectedFundId) {
      setGiveError("Choose a fund first");
      return;
    }

    if (!givingLinkOpenAmount && !hasValidAmount) {
      setGiveError(amountValidationMessage || "Enter an amount or enable open amount for giving link");
      return;
    }

    const hours = Number.parseInt(String(givingLinkHours || "").trim(), 10);
    const maxUses = Number.parseInt(String(givingLinkMaxUses || "").trim(), 10);

    setGivingLinkSubmitting(true);
    setGiveError("");

    try {
      const json = await callAuthedApi("/api/giving-links", {
        method: "POST",
        body: {
          fundId: selectedFundId,
          amountType: givingLinkOpenAmount ? "OPEN" : "FIXED",
          amountFixed: givingLinkOpenAmount ? undefined : submitAmount,
          message: String(givingLinkMessage || "").trim() || undefined,
          expiresInHours: Number.isInteger(hours) && hours > 0 ? hours : undefined,
          maxUses: Number.isInteger(maxUses) && maxUses > 0 ? maxUses : undefined,
        },
      });

      const shareUrl = String(json?.data?.shareUrl || "").trim();
      setGivingLinkUrl(shareUrl);
      const copied = await copyToClipboard(shareUrl);
      setGiveMessage({
        type: "success",
        text: copied ? "Giving link created and copied." : "Giving link created.",
      });
    } catch (err) {
      setGiveError(err?.message || "Could not create giving link");
    } finally {
      setGivingLinkSubmitting(false);
    }
  }

  async function cancelRecurring(rowId) {
    const recurringId = String(rowId || "").trim();
    if (!recurringId) return;

    const confirmed = window.confirm("Cancel recurring plan? Future automatic charges will stop.");
    if (!confirmed) return;

    try {
      setRecurringError("");
      await callAuthedApi(`/api/recurring-givings/${encodeURIComponent(recurringId)}/cancel`, { method: "POST" });
      refreshRecurring().catch(() => null);
    } catch (err) {
      setRecurringError(err?.message || "Could not cancel recurring plan");
    }
  }

  function handleNotificationsPreferenceChange(nextValue) {
    const enabled = !!nextValue;
    setNotificationsEnabled(enabled);
    if (!enabled) {
      setUnreadNotificationCount(0);
      setNotificationsRows([]);
      setNotificationsError("");
      return;
    }
    refreshNotifications().catch(() => null);
  }

  async function markAllAlertsRead() {
    if (!notificationsEnabled || !unreadNotificationCount) return;
    try {
      setNotificationsError("");
      await callAuthedApi("/api/notifications/read-all", { method: "POST", body: {} });
      setNotificationsRows((prev) =>
        prev.map((row) => (row?.readAt ? row : { ...row, readAt: new Date().toISOString() }))
      );
      setUnreadNotificationCount(0);
    } catch (err) {
      setNotificationsError(err?.message || "Could not mark all alerts as read");
    }
  }

  async function openAlert(row) {
    const id = String(row?.id || "").trim();
    const isUnread = !row?.readAt;
    try {
      setNotificationsError("");
      if (id && isUnread) {
        await callAuthedApi(`/api/notifications/${encodeURIComponent(id)}/read`, { method: "POST", body: {} });
        setNotificationsRows((prev) =>
          prev.map((item) => (String(item?.id || "") === id ? { ...item, readAt: new Date().toISOString() } : item))
        );
        setUnreadNotificationCount((count) => Math.max(0, Number(count || 0) - 1));
      }
    } catch (err) {
      setNotificationsError(err?.message || "Could not open alert");
    }

    const title = String(row?.title || row?.type || "Alert").trim();
    const body = String(row?.body || row?.message || row?.text || "").trim();
    window.alert(body ? `${title}\n\n${body}` : title);
  }

  async function submitChurchLifeCheckIn() {
    if (!churchLifeServiceId) {
      setChurchLifeFeedback({ type: "error", text: "Choose a service first." });
      return;
    }

    const throttleKey = `${String(churchLifeServiceId)}:${String(churchLifeCheckInMethod || "TAP").toUpperCase()}`;
    const now = Date.now();
    const previous = Number(churchLifeRecentCheckInSubmissionsRef.current.get(throttleKey) || 0);
    if (previous && now - previous < CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS) {
      setChurchLifeFeedback({ type: "error", text: "Check-in already submitted. Please wait a moment before retrying." });
      return;
    }
    churchLifeRecentCheckInSubmissionsRef.current.set(throttleKey, now);

    setChurchLifeCheckInBusy(true);
    setChurchLifeFeedback({ type: "", text: "" });
    try {
      const result = await callAuthedApi("/api/church-life/check-ins", {
        method: "POST",
        body: {
          serviceId: churchLifeServiceId,
          method: churchLifeCheckInMethod,
        },
      });
      const feedbackText =
        result?.idempotent === true
          ? "You were already checked in. Existing check-in was reused."
          : "Checked in successfully.";
      setChurchLifeFeedback({ type: "success", text: feedbackText });
      await refreshChurchLifeBundle(true);
    } catch (err) {
      churchLifeRecentCheckInSubmissionsRef.current.delete(throttleKey);
      if (!applyChurchLifeAccessError(err)) {
        setChurchLifeFeedback({ type: "error", text: err?.message || "Could not check in." });
      }
    } finally {
      const cutoff = now - CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS * 6;
      for (const [key, timestamp] of churchLifeRecentCheckInSubmissionsRef.current.entries()) {
        if (Number(timestamp || 0) < cutoff) {
          churchLifeRecentCheckInSubmissionsRef.current.delete(key);
        }
      }
      setChurchLifeCheckInBusy(false);
    }
  }

  async function submitChurchLifeApology(event) {
    event.preventDefault();
    if (!churchLifeServiceId) {
      setChurchLifeFeedback({ type: "error", text: "Choose a service first." });
      return;
    }

    const reason = String(churchLifeApologyForm.reason || "").trim();
    const message = String(churchLifeApologyForm.message || "").trim();
    if (!reason && !message) {
      setChurchLifeFeedback({ type: "error", text: "Add a reason or message for your apology." });
      return;
    }

    setChurchLifeApologyBusy(true);
    setChurchLifeFeedback({ type: "", text: "" });
    try {
      await callAuthedApi("/api/church-life/apologies", {
        method: "POST",
        body: { serviceId: churchLifeServiceId, reason, message },
      });
      setChurchLifeApologyForm({ reason: "", message: "" });
      setChurchLifeFeedback({ type: "success", text: "Apology sent to church admins." });
      await refreshChurchLifeBundle(true);
    } catch (err) {
      if (!applyChurchLifeAccessError(err)) {
        setChurchLifeFeedback({ type: "error", text: err?.message || "Could not submit apology." });
      }
    } finally {
      setChurchLifeApologyBusy(false);
    }
  }

  async function submitChurchLifePrayer(event) {
    event.preventDefault();

    const category = String(churchLifePrayerForm.category || "GENERAL").trim().toUpperCase();
    const visibility = CHURCH_LIFE_SENSITIVE_CATEGORIES.has(category)
      ? "RESTRICTED"
      : String(churchLifePrayerForm.visibility || "RESTRICTED").trim().toUpperCase();
    const subject = String(churchLifePrayerForm.subject || "").trim();
    const message = String(churchLifePrayerForm.message || "").trim();

    if (!message) {
      setChurchLifeFeedback({ type: "error", text: "Prayer message is required." });
      return;
    }

    setChurchLifePrayerBusy(true);
    setChurchLifeFeedback({ type: "", text: "" });
    try {
      await callAuthedApi("/api/church-life/prayer-requests", {
        method: "POST",
        body: {
          category,
          visibility,
          subject: subject || undefined,
          message,
        },
      });
      setChurchLifePrayerForm((prev) => ({ ...prev, subject: "", message: "" }));
      setChurchLifeFeedback({ type: "success", text: "Prayer request sent to the Church Life prayer inbox." });
      await refreshChurchLifeBundle(true);
    } catch (err) {
      if (!applyChurchLifeAccessError(err)) {
        setChurchLifeFeedback({ type: "error", text: err?.message || "Could not submit prayer request." });
      }
    } finally {
      setChurchLifePrayerBusy(false);
    }
  }

  const isBusy = paymentSubmitting || recurringSubmitting || cashSubmitting || givingLinkSubmitting;
  const churchLifeBusy = churchLifeCheckInBusy || churchLifeApologyBusy || churchLifePrayerBusy || churchLifeLoading;

  const churchLifeLockedMessage = useMemo(() => {
    if (churchLifeStatus.active) return "";
    const status = String(churchLifeStatus?.subscription?.status || "").trim().toUpperCase();
    const trialEndsAt = churchLifeStatus?.subscription?.trialEndsAt;
    if (status === "PENDING" && trialEndsAt) {
      return `ChurPay Growth trial is active until ${formatDateTime(trialEndsAt)}. Complete subscription setup to keep Church Life unlocked.`;
    }
    return "Church Life needs an ACTIVE ChurPay Growth subscription. Giving stays available while this is locked.";
  }, [churchLifeStatus.active, churchLifeStatus?.subscription?.status, churchLifeStatus?.subscription?.trialEndsAt]);

  const welcomeTitle = useMemo(() => {
    const firstName = firstNameFromFullName(profile?.fullName);
    return firstName ? `Welcome Back ${firstName}` : "Welcome Back";
  }, [profile?.fullName]);
  const memberPrimaryTab = useMemo(() => resolveMemberPrimaryTab(activeTab), [activeTab]);

  if (!isAuthed) {
    return (
      <section className="section page member-portal member-auth">
        <div className="member-auth-shell">
          <div className="member-portal__brand member-portal__brand--auth">
            <img src={MEMBER_WORDMARK_SRC} alt="Churpay" />
          </div>

          <article className="card member-auth-hero">
            <p className="member-portal__badge">Member Access</p>
            <h1>{pendingVerification ? "Verify your email" : "Welcome back"}</h1>
            <p className="lead">
              {pendingVerification
                ? "Enter the 6-digit code sent to your email to finish setup."
                : authMode === "register"
                  ? "Create your member account and start giving in seconds."
                  : "Sign in with your phone or email to continue."}
            </p>
            {!pendingVerification ? (
              <ul className="member-auth-benefits">
                <li>Give fast with card, cash and recurring plans.</li>
                <li>Access Church Life check-ins, events and prayer.</li>
                <li>Keep your giving history in one place.</li>
              </ul>
            ) : null}
          </article>

          {pendingVerification ? (
            <form className="card member-portal__login member-auth-card" onSubmit={handleVerifySubmit}>
              <label>
                Verification code
                <input
                  type="text"
                  inputMode="numeric"
                  value={verifyCode}
                  onChange={(event) => setVerifyCode(String(event.target.value || "").replace(/[^0-9]/g, "").slice(0, 6))}
                  placeholder="6-digit code"
                  required
                />
              </label>
              <div className="member-auth-actions">
                <button type="submit" className="btn btn-primary member-auth-primary-cta" disabled={verifyLoading}>
                  {verifyLoading ? "Verifying..." : "Verify email"}
                </button>
                <button type="button" className="btn btn-ghost" onClick={handleVerifyResend} disabled={verifyLoading}>
                  {verifyLoading ? "Resending..." : "Resend code"}
                </button>
                <button
                  type="button"
                  className="btn btn-ghost"
                  onClick={() => {
                    setPendingVerification(null);
                    setVerifyCode("");
                    setVerifyError("");
                    setVerifyInfo("");
                    setAuthMode("login");
                  }}
                >
                  Back to sign in
                </button>
              </div>
              {verifyInfo ? <p className="form-status success">{verifyInfo}</p> : null}
              {verifyError ? <p className="form-status error">{verifyError}</p> : null}
            </form>
          ) : (
            <form className="card member-portal__login member-auth-card" onSubmit={authMode === "register" ? handleRegisterSubmit : handleLoginSubmit}>
              {authMode === "login" ? (
                <>
                  <p className="member-auth-form-title">Member sign in</p>
                  <label>
                    Phone or email
                    <input
                      type="text"
                      autoComplete="username"
                      value={loginForm.identifier}
                      onChange={(event) => setLoginForm((prev) => ({ ...prev, identifier: event.target.value }))}
                      placeholder="0712345678 or you@example.com"
                      required
                    />
                  </label>
                  <label>
                    Password
                    <input
                      type="password"
                      autoComplete="current-password"
                      value={loginForm.password}
                      onChange={(event) => setLoginForm((prev) => ({ ...prev, password: event.target.value }))}
                      required
                    />
                  </label>
                  <p className="form-hint"><Link to="/members">Forgot password?</Link></p>
                  {googleAuthConfigured ? (
                    <>
                      <div className="member-auth-divider" role="presentation">
                        <span>or</span>
                      </div>
                      <div className="member-google-auth">
                        <div
                          ref={googleLoginButtonRef}
                          className={`member-google-auth__button${googleAuthReady ? "" : " is-loading"}`}
                          aria-label="Continue with Google"
                        />
                        {!googleAuthReady && !googleAuthError ? <p className="form-hint">Loading Google sign-in…</p> : null}
                        {googleLoginBusy ? <p className="form-hint">Signing in with Google…</p> : null}
                      </div>
                    </>
                  ) : null}
                  <button type="submit" className="btn btn-primary member-auth-primary-cta" disabled={loggingIn}>
                    {loggingIn ? "Signing in..." : "Sign In"}
                  </button>
                  <button
                    type="button"
                    className="btn btn-ghost member-auth-secondary-cta"
                    onClick={() => {
                      setAuthMode("register");
                      setLoginError("");
                      setRegisterError("");
                      setRegisterInfo("");
                      setChurchSearchQuery("");
                      setChurchSearchResults([]);
                      setChurchSearchError("");
                      setSelectedRegisterChurch(null);
                    }}
                  >
                    Create an account
                  </button>
                  {loginError ? <p className="form-status error">{loginError}</p> : null}
                  {!loginError && googleAuthError ? <p className="form-status error">{googleAuthError}</p> : null}
                </>
              ) : (
                <>
                  <p className="member-auth-form-title">Create account</p>
                  <label>
                    Full name
                    <input
                      type="text"
                      value={registerForm.fullName}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, fullName: event.target.value }))}
                      placeholder="e.g. Thandi Dlamini"
                      required
                    />
                  </label>
                  <label>
                    Date of birth
                    <input
                      type="date"
                      value={registerForm.birthDate}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, birthDate: event.target.value }))}
                      max={todayIsoDate()}
                      required
                    />
                  </label>
                  <label>
                    Mobile number
                    <input
                      type="tel"
                      inputMode="tel"
                      value={registerForm.phone}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, phone: event.target.value }))}
                      placeholder="e.g. 0712345678"
                      required
                    />
                  </label>
                  <label>
                    Email
                    <input
                      type="email"
                      value={registerForm.email}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, email: event.target.value }))}
                      placeholder="you@example.com"
                      required
                    />
                  </label>
                  <label>
                    Confirm email
                    <input
                      type="email"
                      value={registerForm.confirmEmail}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, confirmEmail: event.target.value }))}
                      placeholder="re-enter your email"
                      required
                    />
                  </label>
                  <label>
                    Password
                    <input
                      type="password"
                      autoComplete="new-password"
                      value={registerForm.password}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, password: event.target.value }))}
                      placeholder="Create password"
                      required
                    />
                  </label>
                  <label>
                    Find your church
                    <input
                      type="text"
                      value={churchSearchQuery}
                      onChange={(event) => {
                        const nextValue = String(event.target.value || "");
                        setChurchSearchQuery(nextValue);
                        setChurchSearchError("");
                        setSelectedRegisterChurch(null);
                      }}
                      placeholder="Type church name"
                    />
                  </label>
                  {churchSearchLoading ? <p className="form-status">Searching churches...</p> : null}
                  {churchSearchError ? <p className="form-status error">{churchSearchError}</p> : null}
                  {String(churchSearchQuery || "").trim().length >= 2 && !churchSearchLoading && !churchSearchError && churchSearchResults.length === 0 ? (
                    <p className="form-status">No churches found. Enter your join code manually.</p>
                  ) : null}
                  {churchSearchResults.length > 0 ? (
                    <div className="member-church-search-results" role="listbox" aria-label="Church search results">
                      {churchSearchResults.map((church) => {
                        const churchId = String(church?.id || "").trim();
                        const churchName = String(church?.name || "").trim();
                        const churchJoinCode = String(church?.joinCode || "").trim().toUpperCase();
                        if (!churchId || !churchName || !churchJoinCode) return null;
                        return (
                          <button
                            key={churchId}
                            type="button"
                            className="member-church-search-option"
                            onClick={() => {
                              setSelectedRegisterChurch({ id: churchId, name: churchName, joinCode: churchJoinCode });
                              setChurchSearchQuery(churchName);
                              setChurchSearchResults([]);
                              setRegisterForm((prev) => ({ ...prev, joinCode: churchJoinCode }));
                            }}
                          >
                            <span className="member-church-search-option__name">{churchName}</span>
                            <span className="member-church-search-option__code">{churchJoinCode}</span>
                          </button>
                        );
                      })}
                    </div>
                  ) : null}
                  {selectedRegisterChurch?.name && selectedRegisterChurch?.joinCode ? (
                    <p className="form-status success">
                      Selected: {selectedRegisterChurch.name} ({selectedRegisterChurch.joinCode})
                    </p>
                  ) : null}
                  <label>
                    Join code
                    <input
                      type="text"
                      value={registerForm.joinCode}
                      onChange={(event) => {
                        const nextJoinCode = String(event.target.value || "").toUpperCase();
                        setRegisterForm((prev) => ({ ...prev, joinCode: nextJoinCode }));
                        if (selectedRegisterChurch && String(selectedRegisterChurch.joinCode || "").toUpperCase() !== nextJoinCode) {
                          setSelectedRegisterChurch(null);
                        }
                      }}
                      placeholder="e.g. GCCOC-1234"
                      required
                    />
                  </label>
                  <label>
                    Home address
                    <input
                      type="text"
                      value={registerForm.addressLine1}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, addressLine1: event.target.value }))}
                      placeholder="Street address"
                      required
                    />
                  </label>
                  <label>
                    Address line 2 (optional)
                    <input
                      type="text"
                      value={registerForm.addressLine2}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, addressLine2: event.target.value }))}
                      placeholder="Apartment, unit, suburb"
                    />
                  </label>
                  <label>
                    Emergency contact name
                    <input
                      type="text"
                      value={registerForm.emergencyContactName}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, emergencyContactName: event.target.value }))}
                      placeholder="e.g. Parent / spouse name"
                      required
                    />
                  </label>
                  <label>
                    Emergency contact phone
                    <input
                      type="tel"
                      inputMode="tel"
                      value={registerForm.emergencyContactPhone}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, emergencyContactPhone: event.target.value }))}
                      placeholder="e.g. 0712345678"
                      required
                    />
                  </label>
                  <label>
                    Emergency contact relation (optional)
                    <input
                      type="text"
                      value={registerForm.emergencyContactRelation}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, emergencyContactRelation: event.target.value }))}
                      placeholder="e.g. Mother, Father, Spouse"
                    />
                  </label>
                  <label className="member-checkbox">
                    <input
                      type="checkbox"
                      checked={registerForm.acceptTerms}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, acceptTerms: event.target.checked }))}
                    />
                    <span>I agree to <a href="/legal/terms" target="_blank" rel="noreferrer">Terms</a></span>
                  </label>
                  <label className="member-checkbox">
                    <input
                      type="checkbox"
                      checked={registerForm.acceptCookies}
                      onChange={(event) => setRegisterForm((prev) => ({ ...prev, acceptCookies: event.target.checked }))}
                    />
                    <span>I agree to <a href="/legal/privacy" target="_blank" rel="noreferrer">Privacy and cookies</a></span>
                  </label>
                  {googleAuthConfigured ? (
                    <>
                      <div className="member-auth-divider" role="presentation">
                        <span>or</span>
                      </div>
                      <div className="member-google-auth">
                        <div
                          ref={googleRegisterButtonRef}
                          className={`member-google-auth__button${googleAuthReady ? "" : " is-loading"}`}
                          aria-label="Sign up with Google"
                        />
                        {!googleAuthReady && !googleAuthError ? <p className="form-hint">Loading Google sign-up…</p> : null}
                        {googleRegisterBusy ? <p className="form-hint">Creating account with Google…</p> : null}
                      </div>
                    </>
                  ) : null}
                  <button type="submit" className="btn btn-primary member-auth-primary-cta" disabled={registerLoading}>
                    {registerLoading ? "Creating..." : "Create account"}
                  </button>
                  <button
                    type="button"
                    className="btn btn-ghost member-auth-secondary-cta"
                    onClick={() => {
                      setAuthMode("login");
                      setLoginError("");
                      setRegisterError("");
                      setRegisterInfo("");
                      setChurchSearchQuery("");
                      setChurchSearchResults([]);
                      setChurchSearchError("");
                      setSelectedRegisterChurch(null);
                    }}
                  >
                    I already have an account
                  </button>
                  {registerInfo ? <p className="form-status success">{registerInfo}</p> : null}
                  {registerError ? <p className="form-status error">{registerError}</p> : null}
                  {!registerError && googleAuthError ? <p className="form-status error">{googleAuthError}</p> : null}
                </>
              )}
            </form>
          )}

          <div className="member-auth-footer">
            <p className="member-auth__meta">Secure access to giving, history, and church updates.</p>
            <div className="member-portal__actions member-auth__actions">
              <a href="https://api.churpay.com/admin/" className="btn btn-ghost">Admin login</a>
            </div>
          </div>
        </div>
      </section>
    );
  }

  return (
    <section className="section page member-portal member-native">
      <div className="member-portal__brand">
        <img src={MEMBER_WORDMARK_SRC} alt="Churpay" />
      </div>
      <div className="member-portal__top card">
        <div>
          <p className="member-portal__badge">Member Giving</p>
          <h1>{welcomeTitle}</h1>
          <p className="lead">
            {activeTab === "give"
              ? "Choose a fund and set your amount."
              : activeTab === "churchLife"
                ? "Church Life tools for attendance, prayer, events and apologies."
                : activeTab === "recurring"
                  ? "Manage recurring giving plans."
                : "Manage your giving and account."}
          </p>
          {profile?.churchName ? <p className="member-portal__church-pill">{profile.churchName}</p> : null}
        </div>
      </div>

      <nav className="member-portal__tabs member-portal__tabs--clean" aria-label="Member menu">
        {MEMBER_APP_PRIMARY_TABS.map((tab) => {
          const label = tab.key === "alerts" && unreadNotificationCount > 0 ? `Alerts (${unreadNotificationCount})` : tab.label;
          return (
            <button
              key={tab.key}
              type="button"
              className={memberPrimaryTab === tab.key ? "is-active" : ""}
              onClick={() => setActiveTab(tab.key)}
              aria-current={memberPrimaryTab === tab.key ? "page" : undefined}
            >
              {label}
            </button>
          );
        })}
      </nav>

      {activeTab === "give" ? (
        <article className="card member-portal__panel">
          <SectionHeader
            title="Choose fund"
            subtitle="Select where this donation should go."
            action={(
              <button type="button" className="btn btn-ghost" onClick={() => setActiveTab("recurring")}>
                Recurring plans
              </button>
            )}
          />

          <article className="member-home-card">
            {fundsLoading ? <p className="form-hint">Loading funds…</p> : null}
            {!fundsLoading && !funds.length ? <p className="form-hint">No funds yet. Ask your admin to create at least one fund.</p> : null}
            <div className="member-fund-grid">
              {funds.map((fund) => {
                const isSelected = String(fund?.id || "") === String(selectedFundId || "");
                return (
                  <button
                    type="button"
                    key={fund.id}
                    className={`member-fund-chip${isSelected ? " is-selected" : ""}`}
                    onClick={() => setSelectedFundId(String(fund.id || ""))}
                  >
                    <span className="member-fund-chip__icon">R</span>
                    <span className="member-fund-chip__content">
                      <strong>{fund.name}</strong>
                      <span>{String(fund.code || "").toUpperCase()}</span>
                    </span>
                  </button>
                );
              })}
            </div>
            {fundsError ? <p className="form-status error">{fundsError}</p> : null}
          </article>

          <article className="member-home-card">
            <h4>Amount</h4>
            <p className="form-hint">Enter an amount or use a quick amount.</p>
            <label>
              Donation amount
              <input
                type="text"
                inputMode="decimal"
                value={amountInput}
                onChange={(event) => setAmountInput(normalizeCurrencyInput(event.target.value))}
                placeholder="R 200.00"
              />
            </label>
            <div className="member-quick-amounts">
              {QUICK_AMOUNTS.map((value) => (
                <button
                  type="button"
                  key={value}
                  className={`member-quick-amount${Number(amountInput) === value ? " is-selected" : ""}`}
                  onClick={() => applyQuickAmount(value)}
                >
                  R{value}
                </button>
              ))}
            </div>
            <div className="member-tithe-box">
              <h5>Tithe calculator</h5>
              <label>
                Income amount
                <input
                  type="text"
                  inputMode="decimal"
                  value={titheIncome}
                  onChange={(event) => setTitheIncome(normalizeCurrencyInput(event.target.value))}
                  placeholder="R 5000.00"
                />
              </label>
              <p>Suggested tithe (10%): <strong>{money(titheAmount)}</strong></p>
              <button type="button" className="btn btn-ghost" onClick={applyTitheAmount} disabled={!titheAmount}>Use amount</button>
            </div>
          </article>

          <ErrorCallout message={giveError} />
          {giveMessage.text ? <p className={`form-status ${giveMessage.type}`}>{giveMessage.text}</p> : null}

          <div className="member-bottom-bar">
            <button type="button" className="btn btn-primary member-continue-btn" onClick={openConfirm}>Continue</button>
          </div>
        </article>
      ) : null}

      {activeTab === "confirm" ? (
        <article className="card member-portal__panel">
          <SectionHeader title="Confirm payment" subtitle="Review your giving details before redirecting to Paystack." />

          <article className="member-home-card">
            <div className="member-confirm-row"><span>Fund</span><strong>{selectedFund?.name || "-"}</strong></div>
            <div className="member-confirm-row"><span>Donation</span><strong>{money(checkoutPricing.donationAmount)}</strong></div>
            <div className="member-confirm-row"><span>Churpay fee</span><strong>{money(checkoutPricing.churpayFee)}</strong></div>
            <div className="member-confirm-row total"><span>Total today</span><strong>{money(checkoutPricing.totalCharged)}</strong></div>
            <p className="form-hint">You will be redirected securely to Paystack to complete payment.</p>

            {profile?.email ? (
              <label className="member-checkbox">
                <input
                  type="checkbox"
                  checked={saveCard}
                  onChange={(event) => setSaveCard(!!event.target.checked)}
                  disabled={isBusy}
                />
                <span>Save card for next time</span>
              </label>
            ) : (
              <p className="form-hint">Add an email in Profile to enable saved card checkouts.</p>
            )}
          </article>

          <article className="member-home-card">
            <h4>Recurring setup</h4>
            <p className="form-hint">Set this amount to repeat automatically via Paystack card authorization.</p>
            <div className="member-frequency-grid">
              {FREQUENCY_OPTIONS.map((option) => (
                <button
                  key={option.value}
                  type="button"
                  className={`member-frequency-chip${recurringFrequency === option.value ? " is-selected" : ""}`}
                  onClick={() => setRecurringFrequency(option.value)}
                >
                  {option.label}
                </button>
              ))}
            </div>
            <label>
              Start billing date (YYYY-MM-DD)
              <input type="text" value={recurringBillingDate} onChange={(event) => setRecurringBillingDate(event.target.value)} />
            </label>
            <label>
              Cycles (0 = ongoing)
              <input
                type="text"
                inputMode="numeric"
                value={recurringCycles}
                onChange={(event) => setRecurringCycles(String(event.target.value || "").replace(/[^0-9]/g, ""))}
              />
            </label>
          </article>

          <article className="member-home-card">
            <h4>Cash giving (no in-app payment)</h4>
            <label>
              Service date (YYYY-MM-DD)
              <input type="text" value={serviceDate} onChange={(event) => setServiceDate(event.target.value)} />
            </label>
            <label>
              Notes (optional)
              <input type="text" value={notes} onChange={(event) => setNotes(event.target.value)} placeholder="e.g. Sunday service giving" />
            </label>
            <div className="member-confirm-row"><span>Cash amount</span><strong>{money(cashPricing.donationAmount)}</strong></div>
            <div className="member-confirm-row"><span>Churpay record fee</span><strong>{money(cashPricing.churpayFee)}</strong></div>
            <div className="member-confirm-row total"><span>Total (cash)</span><strong>{money(cashPricing.totalCharged)}</strong></div>
            <p className="form-hint">Prepared cash records are church ledger entries for reconciliation after counting. ChurPay does not handle physical cash.</p>
          </article>

          <ErrorCallout message={giveError} />
          {giveMessage.text ? <p className={`form-status ${giveMessage.type}`}>{giveMessage.text}</p> : null}

          <div className="member-bottom-sheet">
            <div className="member-portal__actions member-confirm-actions">
            {profile?.hasSavedCard ? (
              <button type="button" className="btn btn-primary" onClick={() => createPaystackIntent({ useSavedCard: true })} disabled={isBusy}>
                {paymentSubmitting ? "Opening saved card..." : "Pay with saved card"}
              </button>
            ) : null}
            <button type="button" className="btn btn-primary" onClick={() => createPaystackIntent({ useSavedCard: false })} disabled={isBusy}>
              {paymentSubmitting ? "Opening Paystack..." : saveCard ? "Pay with Paystack (save card)" : "Pay with Paystack"}
            </button>
            <button type="button" className="btn btn-ghost" onClick={createRecurringPlan} disabled={isBusy}>
              {recurringSubmitting ? "Opening recurring setup..." : "Set up recurring with Paystack"}
            </button>
            <button type="button" className="btn btn-ghost" onClick={createGivingLink} disabled={isBusy}>
              {givingLinkSubmitting ? "Creating link..." : "Share a giving link (someone else pays)"}
            </button>
            <button type="button" className="btn btn-ghost" onClick={() => createCashRecord("recorded")} disabled={isBusy}>
              {cashSubmitting ? "Saving cash record..." : "Record as Cash (now)"}
            </button>
            <button type="button" className="btn btn-ghost" onClick={() => createCashRecord("prepared")} disabled={isBusy}>
              {cashSubmitting ? "Saving..." : "Prepare Cash (for service)"}
            </button>
            <button type="button" className="btn btn-ghost" onClick={() => setActiveTab("give")} disabled={isBusy}>Back</button>
            </div>
          </div>
          {latestCheckoutUrl ? (
            <a className="member-inline-link" href={latestCheckoutUrl} target="_blank" rel="noreferrer">Open checkout again</a>
          ) : null}
          {givingLinkUrl ? (
            <a className="member-inline-link" href={givingLinkUrl} target="_blank" rel="noreferrer">{givingLinkUrl}</a>
          ) : null}
        </article>
      ) : null}

      {activeTab === "alerts" ? (
        <article className="card member-portal__panel">
          <SectionHeader
            title="Alerts"
            subtitle="Giving and account activity updates."
            action={(
              <div className="member-portal__actions">
                <button type="button" className="btn btn-ghost" onClick={() => refreshNotifications().catch(() => null)}>
                  Reload
                </button>
                <button
                  type="button"
                  className="btn btn-ghost"
                  onClick={markAllAlertsRead}
                  disabled={!notificationsEnabled || !unreadNotificationCount}
                >
                  {unreadNotificationCount ? `Mark all read (${unreadNotificationCount})` : "Mark all read"}
                </button>
              </div>
            )}
          />

          {!notificationsEnabled ? (
            <article className="member-home-card">
              <h4>Alerts are disabled</h4>
              <p className="form-hint">Enable alerts in Profile to see updates here.</p>
              <div className="member-portal__actions">
                <button type="button" className="btn btn-ghost" onClick={() => setActiveTab("profile")}>
                  Open profile settings
                </button>
              </div>
            </article>
          ) : null}

          {notificationsEnabled && notificationsUnavailable ? (
            <p className="form-hint">Alerts are not available yet on this server version.</p>
          ) : null}
          {notificationsEnabled && notificationsLoading ? <p className="form-hint">Loading alerts…</p> : null}
          {notificationsEnabled && notificationsError ? <p className="form-status error">{notificationsError}</p> : null}
          {notificationsEnabled && !notificationsLoading && !notificationsRows.length ? (
            <p className="form-hint">No alerts yet.</p>
          ) : null}

          {notificationsEnabled ? (
            <div className="member-portal__list">
              {notificationsRows.map((row) => {
                const read = Boolean(row?.readAt);
                const title = String(row?.title || row?.type || "Notification");
                const message = String(row?.message || row?.body || row?.text || "").trim();
                const when = row?.createdAt || row?.timestamp || row?.sentAt || null;
                return (
                  <article
                    key={row?.id || `${title}-${when || "x"}`}
                    className={`member-portal__item${read ? "" : " member-portal__item--unread"}`}
                    role="button"
                    tabIndex={0}
                    onClick={() => openAlert(row)}
                    onKeyDown={(event) => {
                      if (event.key === "Enter" || event.key === " ") {
                        event.preventDefault();
                        openAlert(row);
                      }
                    }}
                  >
                    <header>
                      <strong>{title}</strong>
                      <span>{read ? "Read" : "NEW"}</span>
                    </header>
                    {message ? <p className="member-portal__ref">{message}</p> : null}
                    <div className="member-portal__item-grid">
                      <p><span>When</span><strong>{when ? formatDateTime(when) : "-"}</strong></p>
                    </div>
                  </article>
                );
              })}
            </div>
          ) : null}
        </article>
      ) : null}

      {activeTab === "history" ? (
        <article className="card member-portal__panel">
          <SectionHeader
            title="Your giving history"
            subtitle="Paystack payments and church-recorded cash ledger entries for receipts and church records."
            action={(
              <button type="button" className="btn btn-ghost" onClick={() => refreshTransactions().catch(() => null)}>
                Reload
              </button>
            )}
          />
          {transactionsLoading ? <p className="form-hint">Loading history…</p> : null}
          {giveMessage.text && giveMessage.type === "success" ? <p className="form-status success">{giveMessage.text}</p> : null}
          {transactionsError ? <p className="form-status error">{transactionsError}</p> : null}
          {!transactionsLoading && !transactions.length ? <p className="form-hint">No records yet.</p> : null}

          <div className="member-portal__list">
            {transactions.map((row) => {
              const status = String(row.status || "").toUpperCase();
              const provider = String(row.provider || "").toLowerCase();
              const isCash = provider === "cash";
              const badge = isCash
                ? status === "PREPARED"
                  ? "Cash (Prepared)"
                  : status === "CONFIRMED"
                    ? "Cash (Confirmed)"
                    : status === "REJECTED"
                      ? "Cash (Rejected)"
                      : "Cash (Recorded)"
                : "Paystack";

              return (
                <article key={row.id || row.reference} className="member-portal__item">
                  <header>
                    <strong>{row.fundName || row.fundCode || "Fund"}</strong>
                    <span>{badge}</span>
                  </header>
                  <div className="member-portal__item-grid">
                    <p><span>Status</span><strong>{status || "UNKNOWN"}</strong></p>
                    <p><span>Amount</span><strong>{money(row.amount)}</strong></p>
                    <p><span>Date</span><strong>{formatDateOnly(row.serviceDate || row.createdAt)}</strong></p>
                    <p><span>Reference</span><strong>{row.reference || "-"}</strong></p>
                  </div>
                </article>
              );
            })}
          </div>
        </article>
      ) : null}

      {activeTab === "recurring" ? (
        <article className="card member-portal__panel">
          <SectionHeader
            title="Recurring plans"
            subtitle="Manage automatic Paystack donations."
            action={(
              <button type="button" className="btn btn-ghost" onClick={() => refreshRecurring().catch(() => null)}>
                Reload
              </button>
            )}
          />

          {recurringLoading ? <p className="form-hint">Loading recurring plans…</p> : null}
          {recurringError ? <p className="form-status error">{recurringError}</p> : null}
          {!recurringLoading && !recurringRows.length ? <p className="form-hint">No recurring plans yet. Create one from Give &gt; Confirm payment.</p> : null}

          <div className="member-portal__list">
            {recurringRows.map((row) => {
              const status = String(row?.status || "").toUpperCase();
              const cycles = Number(row?.cycles || 0);
              const cyclesCompleted = Number(row?.cyclesCompleted || 0);
              const canCancel = status === "ACTIVE" || status === "PENDING_SETUP" || status === "PAUSED";
              const nextChargeDate = row?.nextBillingDate || row?.billingDate;
              const cycleLabel = cycles > 0 ? `${cyclesCompleted}/${cycles} cycles` : `${cyclesCompleted} cycles`;

              return (
                <article key={row.id} className="member-portal__item">
                  <header>
                    <strong>{row?.fundName || row?.fundCode || "Fund"}</strong>
                    <span>{status || "UNKNOWN"}</span>
                  </header>
                  <div className="member-portal__item-grid">
                    <p><span>Frequency</span><strong>{recurringFrequencyLabel(row?.frequency)}</strong></p>
                    <p><span>Next charge</span><strong>{nextChargeDate ? String(nextChargeDate).slice(0, 10) : "-"}</strong></p>
                    <p><span>Donation</span><strong>{money(row?.donationAmount || 0)}</strong></p>
                    <p><span>Total charged</span><strong>{money(row?.grossAmount || 0)}</strong></p>
                  </div>
                  <p className="member-portal__ref">{cycleLabel}</p>
                  {row?.notes ? <p className="member-portal__ref">{row.notes}</p> : null}
                  {canCancel ? (
                    <button type="button" className="btn btn-ghost" onClick={() => cancelRecurring(row.id)}>
                      Cancel plan
                    </button>
                  ) : null}
                </article>
              );
            })}
          </div>
        </article>
      ) : null}

      {activeTab === "churchLife" ? (
        <article className="card member-portal__panel">
          <SectionHeader
            title="Church Life"
            subtitle="One place for check-ins, prayer, events and apologies."
            action={(
              <button
                type="button"
                className="btn btn-ghost"
                onClick={() => {
                  refreshChurchLifeStatus()
                    .then((status) => {
                      if (status?.active) return refreshChurchLifeBundle(true);
                      return null;
                    })
                    .catch(() => null);
                }}
              >
                Reload
              </button>
            )}
          />

          <article className="member-home-card church-life-status-card">
            <div className="church-life-status-row">
              <p className="church-life-status-label">ChurPay Growth status</p>
              <span className={`church-life-status-pill${churchLifeStatus.active ? " is-active" : " is-locked"}`}>
                {churchLifeStatus.active ? "ACTIVE" : String(churchLifeStatus.subscription?.status || "LOCKED").toUpperCase()}
              </span>
            </div>
            <p className="member-home-meta">
              Member ID: <strong>{churchLifeStatus.memberId || "Will be assigned when subscription is ACTIVE"}</strong>
            </p>
            {!churchLifeStatus.active ? <p className="form-hint">{churchLifeLockedMessage}</p> : null}
            {churchLifeStatus.subscription?.trialEndsAt ? (
              <p className="form-hint">Trial ends: {formatDateTime(churchLifeStatus.subscription.trialEndsAt)}</p>
            ) : null}
          </article>

          <div className="church-life-action-grid" role="tablist" aria-label="Church Life actions">
            {CHURCH_LIFE_ACTIONS.map((action) => (
              <button
                key={action.value}
                type="button"
                className={`btn ${churchLifeAction === action.value ? "btn-primary" : "btn-ghost"}`}
                onClick={() => setChurchLifeAction(action.value)}
                disabled={churchLifeIsLocked}
                aria-selected={churchLifeAction === action.value}
                role="tab"
              >
                {action.label}
              </button>
            ))}
          </div>

          {churchLifeLoading || churchLifeStatus.loading ? <p className="form-hint">Loading Church Life…</p> : null}
          {churchLifeError ? <p className="form-status error">{churchLifeError}</p> : null}
          {churchLifeFeedback.text ? <p className={`form-status ${churchLifeFeedback.type}`}>{churchLifeFeedback.text}</p> : null}

          {churchLifeAction === "checkin" ? (
            <article className="member-home-card">
              <h4>Check In</h4>
              <p className="form-hint">Select a service and check in with tap or QR.</p>

              {!churchLifeServices.length ? <p className="form-hint">No published services available right now.</p> : null}
              {churchLifeUpcomingServices.length ? (
                <p className="member-home-meta">Upcoming services: {churchLifeUpcomingServices.length}</p>
              ) : null}

              <label>
                Service
                <select
                  value={churchLifeServiceId}
                  onChange={(event) => setChurchLifeServiceId(event.target.value)}
                  disabled={churchLifeIsLocked || !churchLifeServices.length}
                >
                  <option value="">Choose service</option>
                  {churchLifeServices.map((service) => (
                    <option key={service.id} value={service.id}>
                      {service.serviceName} - {formatDateOnly(service.serviceDate)}
                    </option>
                  ))}
                </select>
              </label>

              <div className="church-life-chip-row">
                {CHURCH_LIFE_CHECKIN_METHOD_OPTIONS.map((item) => (
                  <button
                    type="button"
                    key={item.value}
                    className={`member-frequency-chip${churchLifeCheckInMethod === item.value ? " is-selected" : ""}`}
                    onClick={() => setChurchLifeCheckInMethod(item.value)}
                    disabled={churchLifeIsLocked}
                  >
                    {item.label}
                  </button>
                ))}
              </div>

              <button
                type="button"
                className="btn btn-primary"
                onClick={submitChurchLifeCheckIn}
                disabled={churchLifeIsLocked || churchLifeBusy || !churchLifeServiceId}
              >
                {churchLifeCheckInBusy ? "Checking in..." : "Check in now"}
              </button>

              {!!churchLifeRecentServices.filter((service) => service?.memberStatus?.checkedInAt).length ? (
                <div className="member-portal__list">
                  {churchLifeRecentServices
                    .filter((service) => service?.memberStatus?.checkedInAt)
                    .map((service) => (
                      <article key={service.id} className="member-portal__item">
                        <header>
                          <strong>{service.serviceName}</strong>
                          <span>{churchLifeMethodLabel(service?.memberStatus?.checkInMethod)}</span>
                        </header>
                        <div className="member-portal__item-grid">
                          <p><span>Service date</span><strong>{formatDateOnly(service.serviceDate)}</strong></p>
                          <p><span>Checked in</span><strong>{formatDateTime(service.memberStatus.checkedInAt)}</strong></p>
                        </div>
                      </article>
                    ))}
                </div>
              ) : null}
            </article>
          ) : null}

          {churchLifeAction === "apologies" ? (
            <article className="member-home-card">
              <h4>Apologies</h4>
              <p className="form-hint">Can’t attend a service? Send an apology to your church team.</p>

              <form className="member-portal__login" onSubmit={submitChurchLifeApology}>
                <label>
                  Service
                  <select
                    value={churchLifeServiceId}
                    onChange={(event) => setChurchLifeServiceId(event.target.value)}
                    disabled={churchLifeIsLocked || !churchLifeServices.length}
                  >
                    <option value="">Choose service</option>
                    {churchLifeServices.map((service) => (
                      <option key={service.id} value={service.id}>
                        {service.serviceName} - {formatDateOnly(service.serviceDate)}
                      </option>
                    ))}
                  </select>
                </label>
                <label>
                  Reason (optional)
                  <select
                    value={churchLifeApologyForm.reason}
                    onChange={(event) => setChurchLifeApologyForm((prev) => ({ ...prev, reason: event.target.value }))}
                    disabled={churchLifeIsLocked}
                  >
                    <option value="">Select reason</option>
                    {CHURCH_LIFE_APOLOGY_REASONS.map((reason) => (
                      <option key={reason} value={reason}>
                        {reason}
                      </option>
                    ))}
                  </select>
                </label>
                <label>
                  Message (optional)
                  <textarea
                    rows={3}
                    value={churchLifeApologyForm.message}
                    onChange={(event) => setChurchLifeApologyForm((prev) => ({ ...prev, message: event.target.value }))}
                    placeholder="Add context for church admins"
                    disabled={churchLifeIsLocked}
                  />
                </label>
                <button type="submit" className="btn btn-primary" disabled={churchLifeIsLocked || churchLifeApologyBusy}>
                  {churchLifeApologyBusy ? "Sending..." : "Send apology"}
                </button>
              </form>

              {!!churchLifeServices.filter((service) => service?.memberStatus?.apologyId).length ? (
                <div className="member-portal__list">
                  {churchLifeServices
                    .filter((service) => service?.memberStatus?.apologyId)
                    .slice(0, 6)
                    .map((service) => (
                      <article key={`apology-${service.id}`} className="member-portal__item">
                        <header>
                          <strong>{service.serviceName}</strong>
                          <span>{String(service?.memberStatus?.apologyStatus || "SUBMITTED").replaceAll("_", " ")}</span>
                        </header>
                        <div className="member-portal__item-grid">
                          <p><span>Service date</span><strong>{formatDateOnly(service.serviceDate)}</strong></p>
                          <p><span>Submitted</span><strong>{formatDateTime(service?.memberStatus?.apologyCreatedAt)}</strong></p>
                        </div>
                      </article>
                    ))}
                </div>
              ) : null}
            </article>
          ) : null}

          {churchLifeAction === "prayer" ? (
            <article className="member-home-card">
              <h4>Prayer Request</h4>
              <p className="form-hint">POPIA-friendly by default: sensitive categories are sent as Restricted.</p>

              <form className="member-portal__login" onSubmit={submitChurchLifePrayer}>
                <label>
                  Category
                  <select
                    value={churchLifePrayerForm.category}
                    onChange={(event) => setChurchLifePrayerForm((prev) => ({ ...prev, category: event.target.value }))}
                    disabled={churchLifeIsLocked}
                  >
                    {CHURCH_LIFE_PRAYER_CATEGORIES.map((category) => (
                      <option key={category.value} value={category.value}>
                        {category.label}
                      </option>
                    ))}
                  </select>
                </label>
                <label>
                  Visibility
                  <select
                    value={churchLifePrayerForm.visibility}
                    onChange={(event) => setChurchLifePrayerForm((prev) => ({ ...prev, visibility: event.target.value }))}
                    disabled={churchLifeIsLocked || CHURCH_LIFE_SENSITIVE_CATEGORIES.has(String(churchLifePrayerForm.category || "").toUpperCase())}
                  >
                    {CHURCH_LIFE_PRAYER_VISIBILITY_OPTIONS.map((option) => (
                      <option key={option.value} value={option.value}>
                        {option.label}
                      </option>
                    ))}
                  </select>
                </label>
                <label>
                  Subject (optional)
                  <input
                    type="text"
                    value={churchLifePrayerForm.subject}
                    onChange={(event) => setChurchLifePrayerForm((prev) => ({ ...prev, subject: event.target.value }))}
                    placeholder="Short heading"
                    disabled={churchLifeIsLocked}
                  />
                </label>
                <label>
                  Message
                  <textarea
                    rows={4}
                    value={churchLifePrayerForm.message}
                    onChange={(event) => setChurchLifePrayerForm((prev) => ({ ...prev, message: event.target.value }))}
                    placeholder="Share your prayer request"
                    disabled={churchLifeIsLocked}
                  />
                </label>
                <button type="submit" className="btn btn-primary" disabled={churchLifeIsLocked || churchLifePrayerBusy}>
                  {churchLifePrayerBusy ? "Sending..." : "Submit prayer request"}
                </button>
              </form>

              {churchLifePrayerRows.length ? (
                <div className="member-portal__list">
                  {churchLifePrayerRows.slice(0, 6).map((row) => (
                    <article key={row.id} className="member-portal__item">
                      <header>
                        <strong>{row.subject || churchLifePrayerCategoryLabel(row.category)}</strong>
                        <span>{churchLifePrayerStatusLabel(row.status)}</span>
                      </header>
                      <p className="member-portal__ref">{row.message}</p>
                      <div className="member-portal__item-grid">
                        <p><span>Category</span><strong>{churchLifePrayerCategoryLabel(row.category)}</strong></p>
                        <p><span>Visibility</span><strong>{churchLifeVisibilityLabel(row.visibility)}</strong></p>
                        <p><span>Submitted</span><strong>{formatDateTime(row.createdAt)}</strong></p>
                        <p><span>Assigned</span><strong>{row.assignedMemberName || row.assignedRole || "-"}</strong></p>
                      </div>
                    </article>
                  ))}
                </div>
              ) : (
                <p className="form-hint">No prayer requests yet.</p>
              )}
            </article>
          ) : null}

          {churchLifeAction === "events" ? (
            <article className="member-home-card">
              <h4>Events</h4>
              <p className="form-hint">Upcoming published church events appear here for members.</p>

              {churchLifeUpcomingEvents.length ? (
                <div className="member-portal__list church-life-events-list">
                  {churchLifeUpcomingEvents.map((event) => (
                    <article key={event.id} className="member-portal__item church-life-event-item">
                      <header>
                        <strong>{event.title}</strong>
                        <span>{formatDateOnly(event.startsAt)}</span>
                      </header>
                      {event.posterUrl || event.posterDataUrl ? (
                        <img
                          src={event.posterUrl || event.posterDataUrl}
                          alt={`${event.title} poster`}
                          className="church-life-event-poster"
                          loading="lazy"
                        />
                      ) : null}
                      {event.description ? <p className="member-portal__ref">{event.description}</p> : null}
                      <div className="member-portal__item-grid">
                        <p><span>Starts</span><strong>{formatDateTime(event.startsAt)}</strong></p>
                        <p><span>Ends</span><strong>{event.endsAt ? formatDateTime(event.endsAt) : "-"}</strong></p>
                        <p><span>Venue</span><strong>{event.venue || "-"}</strong></p>
                        <p><span>Status</span><strong>{String(event.status || "PUBLISHED").replaceAll("_", " ")}</strong></p>
                      </div>
                    </article>
                  ))}
                </div>
              ) : (
                <p className="form-hint">No upcoming events right now.</p>
              )}
            </article>
          ) : null}
        </article>
      ) : null}

      {activeTab === "profile" ? (
        <article className="card member-portal__panel">
          <SectionHeader title="Your profile" subtitle="Manage your details and church." />

          <form className="member-portal__profile-form" onSubmit={handleProfileSave}>
            <label>
              Full name
              <input
                type="text"
                value={profileForm.fullName}
                onChange={(event) => setProfileForm((prev) => ({ ...prev, fullName: event.target.value }))}
                required
              />
            </label>
            <label>
              Mobile number
              <input
                type="text"
                value={profileForm.phone}
                onChange={(event) => setProfileForm((prev) => ({ ...prev, phone: event.target.value }))}
              />
            </label>
            <label>
              Email
              <input
                type="email"
                value={profileForm.email}
                onChange={(event) => setProfileForm((prev) => ({ ...prev, email: event.target.value }))}
                required
              />
            </label>
            <label>
              Date of birth
              <input
                type="text"
                value={profileForm.dateOfBirth}
                onChange={(event) => setProfileForm((prev) => ({ ...prev, dateOfBirth: event.target.value }))}
                placeholder="YYYY-MM-DD (or DD-MM-YYYY)"
              />
            </label>
            <label>
              New password (optional)
              <input
                type="password"
                autoComplete="new-password"
                value={profileForm.password}
                onChange={(event) => setProfileForm((prev) => ({ ...prev, password: event.target.value }))}
              />
            </label>
            <label className="member-checkbox member-portal__full-row">
              <input
                type="checkbox"
                checked={profileForm.whatsappOptIn === true}
                onChange={(event) =>
                  setProfileForm((prev) => ({ ...prev, whatsappOptIn: event.target.checked }))
                }
              />
              <span>Send me church service and giving reminders on WhatsApp</span>
            </label>
            <p className="form-hint member-portal__full-row">
              By enabling this, you agree to receive WhatsApp notifications from your church through ChurPay. You can
              turn them off here at any time.
            </p>
            <div className="member-portal__actions member-portal__full-row">
              <button type="submit" className="btn btn-primary" disabled={profileSaving}>
                {profileSaving ? "Saving..." : "Save changes"}
              </button>
            </div>
          </form>

          {profileMessage.text ? <p className={`form-status ${profileMessage.type}`}>{profileMessage.text}</p> : null}

          <article className="member-home-card">
            <h4>Notifications</h4>
            <label className="member-checkbox">
              <input
                type="checkbox"
                checked={notificationsEnabled}
                onChange={(event) => handleNotificationsPreferenceChange(event.target.checked)}
              />
              <span>Alerts & push notifications</span>
            </label>
            <p className="member-home-meta">
              {notificationsEnabled
                ? "Alerts enabled. You will see giving and account activity updates."
                : "Alerts disabled. You can enable them anytime."}
            </p>
          </article>

          <form className="member-portal__join-form" onSubmit={handleJoinChurch}>
            <h4>{(profile?.organizationId || profile?.churchId) ? "Switch church" : "Join church"}</h4>
            <label>
              Join code
              <input
                type="text"
                value={joinCode}
                onChange={(event) => setJoinCode(event.target.value.toUpperCase())}
                placeholder="E.g. GCCC07"
              />
            </label>
            <div className="member-portal__actions">
              <button type="submit" className="btn btn-ghost" disabled={joiningChurch}>
                {joiningChurch ? "Saving..." : (profile?.organizationId || profile?.churchId) ? "Switch church" : "Join church"}
              </button>
            </div>
          </form>
          {joinMessage.text ? <p className={`form-status ${joinMessage.type}`}>{joinMessage.text}</p> : null}

          <article className="member-home-card">
            <h4>Church</h4>
            <p>{profile?.churchName || "Not joined"}</p>
            {churchProfile?.joinCode ? <p className="member-home-meta">Join code: {churchProfile.joinCode}</p> : null}
          </article>

          <div className="member-portal__actions">
            <button type="button" className="btn btn-ghost" onClick={handleLogout}>
              Log out
            </button>
          </div>
        </article>
      ) : null}

      <nav className="member-mobile-tabbar" aria-label="Member app tabs">
        {MEMBER_APP_PRIMARY_TABS.map((tab) => (
          <button
            type="button"
            key={tab.key}
            className={`member-mobile-tabbar__item${memberPrimaryTab === tab.key ? " is-active" : ""}`}
            onClick={() => setActiveTab(tab.key)}
            aria-current={memberPrimaryTab === tab.key ? "page" : undefined}
          >
            <span>{tab.label}</span>
          </button>
        ))}
      </nav>
    </section>
  );
}
