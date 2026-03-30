import React, { useCallback, useContext, useEffect, useMemo, useRef, useState } from "react";
import { View, Text, StyleSheet, ActivityIndicator, Linking, Image, Pressable, Alert, ScrollView, RefreshControl, Share, Modal, useWindowDimensions, AppState, Switch, Platform, TextInput } from "react-native";
import { NavigationContainer, DefaultTheme } from "@react-navigation/native";
import { SafeAreaProvider } from "react-native-safe-area-context";
import * as AuthSession from "expo-auth-session";
import * as WebBrowser from "expo-web-browser";
import Constants from "expo-constants";
import QRCode from "react-native-qrcode-svg";
import Svg, { Circle, Line, Polyline, Text as SvgText } from "react-native-svg";
import { createNativeStackNavigator } from "@react-navigation/native-stack";
import AsyncStorage from "@react-native-async-storage/async-storage";
import * as Clipboard from "expo-clipboard";
import * as Updates from "expo-updates";
import { Screen } from "./src/components/ui/Screen";
import { Card } from "./src/components/ui/Card";
import { PrimaryButton } from "./src/components/ui/PrimaryButton";
import { TextField } from "./src/components/ui/TextField";
import { BrandHeader } from "./src/components/ui/BrandHeader";
import { BrandLogo } from "./src/components/ui/BrandLogo";
import { LinkButton } from "./src/components/ui/LinkButton";
import { useTheme } from "./src/components/ui/theme";
import { withTimeout, safe } from "./src/utils/boot";
import {
  getToken,
  loadSessionToken,
  setSessionToken,
  registerMember,
  login,
  loginAdmin,
  authenticateGoogleMember,
  verifyAdminTwoFactor,
  joinChurch,
  searchChurchesPublic,
  getProfile,
  updateProfile,
  getPublicGiveContext,
  listFunds,
  listTransactions,
  createPaymentIntent,
  createExternalGivingPaymentIntent,
  createExternalCashGiving,
  createRecurringGiving,
  listRecurringGivings,
  cancelRecurringGiving,
  getChurchLifeStatus,
  listChurchLifeServices,
  createChurchLifeCheckIn,
  createChurchLifeApology,
  listChurchLifeEvents,
  createChurchLifeEventTicketCheckout,
  listChurchLifeGroups,
  listChurchLifeGroupMeetings,
  listChurchLifeVolunteerTerms,
  acceptChurchLifeVolunteerTerm,
  listChurchLifeVolunteerSchedules,
  registerChurchLifeEvent,
  getChurchLifeEventTicket,
  resolveChurchLifeEventTicket,
  checkInChurchLifeEvent,
  cancelChurchLifeEventRegistration,
  createChurchLifePrayerRequest,
  listChurchLifePrayerRequests,
  listChurchLifeFamilyRelationships,
  listChurchLifeFamilyCandidates,
  createChurchLifeFamilyRelationship,
  deleteChurchLifeFamilyRelationship,
  listChurchLifeHouseholdChildren,
  listChurchLifeHouseholdMemberCandidates,
  createChurchLifeHouseholdChild,
  updateChurchLifeHouseholdChild,
  deleteChurchLifeHouseholdChild,
  listChurchLifeChildrenCheckIns,
  pickupChurchLifeChildCheckIn,
  listAdminChurchLifeServices,
  getAdminOperationsOverview,
  getAdminOperationsInsights,
  getPastorOverview,
  listAdminChurchLifeFollowups,
  listAdminChurchLifePrayerRequests,
  listAdminChurchLifeBroadcasts,
  listAdminChurchLifeBroadcastSegments,
  createAdminChurchLifeBroadcast,
  getAdminChurchLifeVolunteerTermAttention,
  listAdminChurchLifeSchedules,
  createAdminChurchLifeUsherCheckIn,
  registerAdminChurchLifeMember,
  listAdminChurchLifeLiveCheckIns,
  listAdminChurchLifeEvents,
  checkInAdminChurchLifeEvent,
  getAdminChurchLifeChildrenHousehold,
  createAdminChurchLifeChildCheckIn,
  listAdminChurchLifeChildrenCheckIns,
  pickupAdminChurchLifeChildCheckIn,
  createGivingLink,
  createCashGiving,
  getPaymentIntent,
  createFund,
  updateFund as apiUpdateFund,
  getMyChurchProfile,
  createMyChurchProfile,
  updateMyChurchProfile,
  getAdminDashboardTotals,
  getAdminRecentTransactions,
  exportAdminTransactionsCsv,
  getChurchQr,
  logout as apiLogout,
  canUseBiometrics,
  getBiometricEnabled,
  setBiometricEnabled,
  verifyMemberEmail,
  resendMemberVerification,
  requestPasswordReset,
  confirmPasswordReset,
  registerPushToken,
  unregisterPushToken,
  getMyPushTokens,
  listNotifications,
  getUnreadNotificationCount,
  markNotificationRead,
  markAllNotificationsRead,
  getWhatsAppConsent,
  updateWhatsAppConsent,
  getNotificationsEnabled,
  setNotificationsEnabled as apiSetNotificationsEnabled,
  confirmAdminCashGiving,
  rejectAdminCashGiving,
} from "./src/api";

const Stack = createNativeStackNavigator();
const AuthContext = React.createContext(null);
const loadExpoCameraModule = () => {
  try {
    return require("expo-camera");
  } catch (_err) {
    return null;
  }
};
const expoCameraModule = loadExpoCameraModule();
const ExpoCameraView = expoCameraModule?.CameraView || expoCameraModule?.Camera || expoCameraModule?.default || null;
const requestExpoCameraPermissionsAsync =
  expoCameraModule?.requestCameraPermissionsAsync ||
  expoCameraModule?.Camera?.requestCameraPermissionsAsync ||
  expoCameraModule?.default?.requestCameraPermissionsAsync;
const getExpoCameraPermissionsAsync =
  expoCameraModule?.getCameraPermissionsAsync ||
  expoCameraModule?.Camera?.getCameraPermissionsAsync ||
  expoCameraModule?.default?.getCameraPermissionsAsync;
const EXPO_CAMERA_FACING_BACK = expoCameraModule?.CameraType?.back || expoCameraModule?.Type?.back || "back";
WebBrowser.maybeCompleteAuthSession();

const GOOGLE_OPENID_DISCOVERY = {
  authorizationEndpoint: "https://accounts.google.com/o/oauth2/v2/auth",
  tokenEndpoint: "https://oauth2.googleapis.com/token",
  revocationEndpoint: "https://oauth2.googleapis.com/revoke",
};
const GOOGLE_WEB_CLIENT_ID_FALLBACK = "99229433507-632fugul4he1a7ughn9gaj0glmm7v7id.apps.googleusercontent.com";

const getGoogleAuthClientIds = () => {
  const extra = Constants?.expoConfig?.extra || Constants?.manifest?.extra || {};
  const googleAuth = extra?.googleAuth || {};
  return {
    iosClientId: String(googleAuth?.iosClientId || "").trim(),
    androidClientId: String(googleAuth?.androidClientId || "").trim(),
    webClientId: String(googleAuth?.webClientId || extra?.googleWebClientId || GOOGLE_WEB_CLIENT_ID_FALLBACK).trim(),
  };
};

const googleNativeSchemeFromClientId = (clientId) => {
  const normalized = String(clientId || "").trim().replace(/\.apps\.googleusercontent\.com$/i, "");
  if (!normalized) return "";
  return `com.googleusercontent.apps.${normalized}`;
};

const isExpoGoRuntime = () => {
  const ownership = String(Constants?.appOwnership || "").toLowerCase();
  const executionEnvironment = String(Constants?.executionEnvironment || "").toLowerCase();
  return ownership === "expo" || executionEnvironment === "storeclient";
};

const hasExpoStyleRedirectRuntime = () => {
  try {
    const defaultRedirect = String(AuthSession.makeRedirectUri() || "").trim().toLowerCase();
    if (!defaultRedirect) return false;
    return defaultRedirect.startsWith("exp://") || defaultRedirect.includes("u.expo.dev");
  } catch (_err) {
    return false;
  }
};

const getGoogleProxyProjectName = () => {
  const owner = String(Constants?.expoConfig?.owner || Constants?.manifest?.owner || "").trim();
  const slug = String(Constants?.expoConfig?.slug || Constants?.manifest?.slug || "").trim();
  if (!owner || !slug) return "";
  return `@${owner}/${slug}`;
};

const getGoogleExpoProxyRedirectUri = (projectName) => {
  const normalized = String(projectName || "").trim();
  if (!normalized) return "";
  return `https://auth.expo.io/${normalized}`;
};

const getGoogleExpoProxyStartUrl = ({ projectName, authUrl, returnUrl }) => {
  const normalizedProject = String(projectName || "").trim();
  const normalizedAuthUrl = String(authUrl || "").trim();
  const normalizedReturnUrl = String(returnUrl || "").trim();
  if (!normalizedProject || !normalizedAuthUrl || !normalizedReturnUrl) return "";
  const qs = new URLSearchParams({
    authUrl: normalizedAuthUrl,
    returnUrl: normalizedReturnUrl,
  });
  return `https://auth.expo.io/${normalizedProject}/start?${qs.toString()}`;
};

const resolveGoogleAuthRuntimeConfig = () => {
  const ids = getGoogleAuthClientIds();
  const usingExpoGo = isExpoGoRuntime();
  const usingExpoStyleRedirect = hasExpoStyleRedirectRuntime();
  const proxyProjectName = getGoogleProxyProjectName();
  const proxyRedirectUri = getGoogleExpoProxyRedirectUri(proxyProjectName);

  if (usingExpoGo) {
    if (!ids.webClientId) {
      return {
        enabled: false,
        setupMessage:
          "Google sign-in in Expo Go requires extra.googleAuth.webClientId in app.json.",
      };
    }
    if (!proxyRedirectUri) {
      return {
        enabled: false,
        setupMessage:
          "Google sign-in in Expo Go requires Expo owner/slug in app config so proxy redirect URI can be generated.",
      };
    }
    return {
      enabled: true,
      clientId: ids.webClientId,
      useProxy: true,
      redirectUri: proxyRedirectUri,
      proxyRedirectUri,
    };
  }

  if (Platform.OS === "ios") {
    // Prefer Expo proxy on native so OAuth callback is stable across OTA/runtime changes.
    // Falls back to native redirect only when proxy config is unavailable.
    if (ids.webClientId && proxyRedirectUri) {
      return {
        enabled: true,
        clientId: ids.webClientId,
        useProxy: true,
        redirectUri: proxyRedirectUri,
        proxyRedirectUri,
      };
    }
    if (!ids.iosClientId) {
      return {
        enabled: false,
        setupMessage:
          "Google sign-in is not configured for iOS. Add extra.googleAuth.iosClientId (or webClientId + proxy redirect) in app.json.",
      };
    }
    const nativeScheme = googleNativeSchemeFromClientId(ids.iosClientId);
    return {
      enabled: true,
      clientId: ids.iosClientId,
      useProxy: false,
      redirectUri: AuthSession.makeRedirectUri({
        native: `${nativeScheme}:/oauthredirect`,
      }),
    };
  }

  if (Platform.OS === "android") {
    // Prefer Expo proxy on native so OAuth callback is stable across OTA/runtime changes.
    // Falls back to native redirect only when proxy config is unavailable.
    if (ids.webClientId && proxyRedirectUri) {
      return {
        enabled: true,
        clientId: ids.webClientId,
        useProxy: true,
        redirectUri: proxyRedirectUri,
        proxyRedirectUri,
      };
    }
    if (!ids.androidClientId) {
      return {
        enabled: false,
        setupMessage:
          "Google sign-in is not configured for Android. Add extra.googleAuth.androidClientId (or webClientId + proxy redirect) in app.json.",
      };
    }
    const nativeScheme = googleNativeSchemeFromClientId(ids.androidClientId);
    return {
      enabled: true,
      clientId: ids.androidClientId,
      useProxy: false,
      redirectUri: AuthSession.makeRedirectUri({
        native: `${nativeScheme}:/oauthredirect`,
      }),
    };
  }

  if (usingExpoStyleRedirect) {
    if (!ids.webClientId || !proxyRedirectUri) {
      return {
        enabled: false,
        setupMessage:
          "Google sign-in could not resolve redirect configuration for this runtime. Ensure Expo owner/slug and web client ID are set.",
      };
    }
    return {
      enabled: true,
      clientId: ids.webClientId,
      useProxy: true,
      redirectUri: proxyRedirectUri,
      proxyRedirectUri,
    };
  }

  if (!ids.webClientId) {
    return {
      enabled: false,
      setupMessage: "Google sign-in is not configured for web. Add extra.googleAuth.webClientId in app.json.",
    };
  }

  return {
    enabled: true,
    clientId: ids.webClientId,
    useProxy: false,
    redirectUri: AuthSession.makeRedirectUri({
      path: "oauth/google",
    }),
  };
};

const GOOGLE_AUTH_ENABLED = resolveGoogleAuthRuntimeConfig().enabled;

async function requestGoogleIdentityToken() {
  const config = resolveGoogleAuthRuntimeConfig();
  if (!config.enabled || !config.clientId) {
    throw new Error(config.setupMessage || "Google sign-in is not configured for this app build.");
  }

  const request = new AuthSession.AuthRequest({
    clientId: config.clientId,
    redirectUri: config.redirectUri,
    scopes: ["openid", "profile", "email"],
    responseType: AuthSession.ResponseType.IdToken,
    usePKCE: false,
    extraParams: {
      nonce: `churpay-${Date.now()}`,
      prompt: "select_account",
    },
  });

  let result = null;
  if (config.useProxy) {
    const authUrl = await request.makeAuthUrlAsync(GOOGLE_OPENID_DISCOVERY);
    const projectName = getGoogleProxyProjectName();
    const returnUrl = AuthSession.makeRedirectUri({
      path: "oauth/google",
      scheme: "churpaydemo",
    });
    const startUrl = getGoogleExpoProxyStartUrl({
      projectName,
      authUrl,
      returnUrl,
    });
    if (!startUrl) {
      throw new Error(
        "Google sign-in proxy is not configured. Ensure Expo owner/slug and redirect settings are correct."
      );
    }
    const browserResult = await WebBrowser.openAuthSessionAsync(startUrl, returnUrl, {
      showInRecents: true,
    });
    if (browserResult?.type !== "success") {
      result = { type: browserResult?.type || "dismiss" };
    } else {
      result = request.parseReturnUrl(browserResult.url);
    }
  } else {
    result = await request.promptAsync(GOOGLE_OPENID_DISCOVERY, {
      showInRecents: true,
    });
  }

  if (result?.type !== "success") {
    if (result?.type === "cancel" || result?.type === "dismiss") {
      throw new Error("Google sign-in cancelled");
    }
    const oauthError = String(result?.params?.error || result?.errorCode || "").trim();
    const oauthDescription = String(result?.params?.error_description || "").trim();
    if (oauthError === "invalid_request") {
      if (config.useProxy) {
        const expectedRedirect = String(config.proxyRedirectUri || config.redirectUri || "").trim();
        throw new Error(
          `Google OAuth redirect is not authorized. Add ${expectedRedirect} to Authorized redirect URIs on Google web client ${config.clientId}.`
        );
      }
      throw new Error("Google sign-in request is invalid for this app build. Confirm platform OAuth client IDs and rebuild.");
    }
    throw new Error(oauthDescription || "Google sign-in failed. Please try again.");
  }

  const idToken = String(result?.params?.id_token || "").trim();
  if (!idToken) {
    throw new Error("Google sign-in did not return a credential.");
  }
  return idToken;
}

const money = (n) => `R ${Number(n || 0).toFixed(2)}`;
const PLATFORM_FEE_FIXED = 2.5;
const PLATFORM_FEE_PCT = 0.0075;
const PROFILE_CACHE_KEY = "churpay.profile.cache.v1";
const GOOGLE_SIGNUP_COMPLETION_PENDING_KEY = "churpay.google_signup.completion_pending.v1";
const CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS = 2500;
const PASTOR_CENTER_DATA_STALE_MS = 120000;
const KIOSK_PIN_STORAGE_PREFIX = "churpay.kiosk.pin.v1";
const KIOSK_PIN_LENGTH = 4;
const KIOSK_IDLE_LOCK_MS = 15 * 60 * 1000;
const NOTIFICATION_PERMISSION_PROMPTED_KEY = "churpay.notifications.prompted.v1";
const ANDROID_NOTIFICATION_CHANNEL_PRIMARY_ID = "churpay-alerts-v3";
const ANDROID_NOTIFICATION_CHANNEL_FALLBACK_ID = "default";
const ANDROID_NOTIFICATION_CHANNEL_IDS = [
  ANDROID_NOTIFICATION_CHANNEL_FALLBACK_ID,
  ANDROID_NOTIFICATION_CHANNEL_PRIMARY_ID,
];
const EXPO_PROJECT_ID_FALLBACK = "e25fac1d-73b0-46c9-af0c-4c2b654f55fe";
const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const PASTOR_BROADCAST_SEGMENT_FALLBACK = [
  { key: "ALL_MEMBERS", label: "All members", requiresTag: false },
  { key: "FIRST_TIME_VISITORS", label: "First-time visitors (30d)", requiresTag: false },
  { key: "MISSED_3_WEEKS", label: "Missed 3 weeks", requiresTag: false },
  { key: "AT_RISK_PREDICTED_HIGH", label: "At-risk predicted", requiresTag: false },
  { key: "NEW_MEMBERS_30D", label: "New members (30d)", requiresTag: false },
  { key: "CHILDREN", label: "Children", requiresTag: false },
  { key: "YOUTH", label: "Youth", requiresTag: false },
  { key: "ADULTS", label: "Adults", requiresTag: false },
  { key: "SENIORS", label: "Seniors", requiresTag: false },
  { key: "WOMEN", label: "Women", requiresTag: false },
  { key: "TAG", label: "Custom tag", requiresTag: true },
];
const normalizePastorBroadcastSegments = (segments) => {
  const rows = Array.isArray(segments) ? segments : [];
  const normalized = rows
    .map((row) => {
      const key = String(row?.key || "").trim().toUpperCase();
      if (!key) return null;
      return {
        key,
        label: String(row?.label || key).trim() || key,
        requiresTag: row?.requiresTag === true || key === "TAG",
      };
    })
    .filter(Boolean);
  return normalized.length ? normalized : PASTOR_BROADCAST_SEGMENT_FALLBACK;
};
const APP_EVENT_DEEP_LINK_HOSTS = new Set(["api.churpay.com", "churpay.com", "www.churpay.com"]);
const extractEventTicketTokenFromValue = (value) => {
  const raw = String(value || "").trim();
  if (!raw) return "";
  const looksLikeAbsoluteUrl = /^[a-z][a-z0-9+.-]*:\/\//i.test(raw);
  const looksLikeRelativeUrl = raw.startsWith("/") || raw.startsWith("?");
  if (looksLikeAbsoluteUrl) {
    try {
      const parsed = new URL(raw);
      const fromQuery = String(parsed.searchParams.get("ticket") || "").trim();
      if (fromQuery) return fromQuery;
      return raw;
    } catch (_err) {
      // Ignore parse errors.
    }
  }
  if (looksLikeRelativeUrl) {
    try {
      const parsedRelative = new URL(raw, "https://api.churpay.com");
      const fromRelative = String(parsedRelative.searchParams.get("ticket") || "").trim();
      if (fromRelative) return fromRelative;
      return raw;
    } catch (_err) {
      // Ignore parse errors.
    }
  }
  if (!/\s/.test(raw)) return raw;
  try {
    const parsed = new URL(raw);
    const fromQuery = String(parsed.searchParams.get("ticket") || "").trim();
    if (fromQuery) return fromQuery;
  } catch (_err) {
    // Ignore parse errors.
  }
  try {
    const parsedRelative = new URL(raw, "https://api.churpay.com");
    const fromRelative = String(parsedRelative.searchParams.get("ticket") || "").trim();
    if (fromRelative) return fromRelative;
  } catch (_err) {
    // Ignore parse errors.
  }
  return raw;
};
const normalizeStaffRole = (role) => {
  const key = String(role || "")
    .trim()
    .toLowerCase();
  return key === "accountant" ? "finance" : key;
};
const isAdminRole = (role) => {
  const key = normalizeStaffRole(role);
  return key === "admin" || key === "super";
};
const hasPrivilegedChurchAccessRole = (role) => {
  const key = normalizeStaffRole(role);
  return key === "admin" || key === "super" || key === "finance" || key === "pastor";
};
const shouldPreservePrivilegedSessionProfile = (authProfile, refreshedProfile) =>
  hasPrivilegedChurchAccessRole(authProfile?.role) && !hasPrivilegedChurchAccessRole(refreshedProfile?.role);
const isPastorLeadershipRole = (role) => {
  const key = normalizeStaffRole(role);
  return key === "admin" || key === "super" || key === "pastor";
};
const normalizeAccountType = (value) => {
  const key = String(value || "")
    .trim()
    .toUpperCase();
  if (!key) return "";
  if (key === "DEVICE" || key === "PERSONAL") return key;
  return "";
};
const normalizeDeviceMode = (value) => {
  const key = String(value || "")
    .trim()
    .toUpperCase();
  if (!key) return "";
  if (["DOOR", "KIDS", "VISITOR"].includes(key)) return key;
  return "";
};
const isKioskMode = (profile) => {
  if (!profile) return false;
  if (profile?.capabilities?.kioskMode) return true;
  return normalizeAccountType(profile?.accountType || profile?.account_type) === "DEVICE";
};
const isCameraPermissionGranted = (permission) =>
  permission?.granted === true || String(permission?.status || "").trim().toLowerCase() === "granted";
const kioskPinStorageKeyForProfile = (profile) => {
  const profileId = String(profile?.id || "").trim();
  if (!profileId) return "";
  return `${KIOSK_PIN_STORAGE_PREFIX}:${profileId}`;
};
const hashKioskPin = (pin) => {
  let hash = 2166136261;
  const value = String(pin || "");
  for (let i = 0; i < value.length; i += 1) {
    hash ^= value.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return String(hash >>> 0);
};
const maskKioskIdentity = (label, index, fallback = "Member") => {
  const safeIndex = Number.isFinite(Number(index)) ? Number(index) + 1 : 1;
  const prefix = String(fallback || "Member").trim() || "Member";
  const normalized = String(label || "").trim();
  if (!normalized) return `${prefix} #${safeIndex}`;
  return `${prefix} #${safeIndex}`;
};
const hasPastorDashboardAccess = (profile) => {
  if (!profile) return false;
  if (profile?.capabilities?.pastorDashboardRead) return true;
  return normalizeStaffRole(profile?.role) === "pastor";
};
const normalizeProfileOrganizationAliases = (value) => {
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
};
const isStaffRole = (role, profile) => {
  const key = normalizeStaffRole(role);
  if (!key) return false;
  if (["volunteer", "usher", "teacher"].includes(key)) return isKioskMode(profile);
  return ["admin", "super", "finance", "pastor"].includes(key);
};
const isStaffMemberCheckInRole = (role, profile) => {
  const key = normalizeStaffRole(role);
  if (!key) return false;
  if (["volunteer", "usher"].includes(key)) return isKioskMode(profile);
  return ["admin", "super", "pastor"].includes(key);
};
const isStaffChildrenCheckInRole = (role, profile) => {
  const key = normalizeStaffRole(role);
  if (!key) return false;
  if (["usher", "teacher"].includes(key)) return isKioskMode(profile);
  return ["admin", "super", "pastor"].includes(key);
};
const CHURCH_LIFE_ROLE_LABELS = {
  admin: "Admin",
  super: "Super Admin",
  pastor: "Pastor",
  finance: "Finance",
  volunteer: "Volunteer",
  usher: "Usher",
  teacher: "Teacher",
  prayer_team_lead: "Prayer Team Lead",
  prayer_team: "Prayer Team",
  care_team: "Care Team",
  pastoral: "Pastoral Team",
};
const CHURCH_LIFE_HIDDEN_ROLE_KEYS = new Set(["member"]);
const normalizeChurchLifeRoleToken = (role) =>
  String(role || "")
    .trim()
    .toLowerCase()
    .replace(/[\s-]+/g, "_");
const toChurchLifeRoleLabel = (role) => {
  const key = normalizeChurchLifeRoleToken(role);
  if (!key) return "";
  if (CHURCH_LIFE_ROLE_LABELS[key]) return CHURCH_LIFE_ROLE_LABELS[key];
  return key
    .split("_")
    .filter(Boolean)
    .map((part) => part.slice(0, 1).toUpperCase() + part.slice(1))
    .join(" ");
};
const normalizeChurchLifeRoleList = (value) => {
  if (!value) return [];
  if (Array.isArray(value)) {
    return value
      .flatMap((item) => {
        if (!item) return [];
        if (typeof item === "string") return item;
        if (typeof item === "object") return item.role || item.name || item.code || "";
        return "";
      })
      .map((item) => String(item || "").trim())
      .filter(Boolean);
  }
  return String(value || "")
    .split(/[\n\r,;|]+/g)
    .map((item) => String(item || "").trim())
    .filter(Boolean);
};
const collectChurchLifeRoles = (row) => {
  const raw = [
    ...normalizeChurchLifeRoleList(row?.memberRoles),
    ...normalizeChurchLifeRoleList(row?.roles),
    ...normalizeChurchLifeRoleList(row?.role),
    ...normalizeChurchLifeRoleList(row?.memberRole),
  ];
  const seen = new Set();
  const labels = [];
  for (const role of raw) {
    const key = normalizeChurchLifeRoleToken(role);
    if (!key || CHURCH_LIFE_HIDDEN_ROLE_KEYS.has(key) || seen.has(key)) continue;
    const label = toChurchLifeRoleLabel(key);
    if (!label) continue;
    seen.add(key);
    labels.push(label);
  }
  return labels;
};
const formatChurchLifeMemberLabel = (row, fallback = "Member") => {
  const base =
    String(row?.memberName || row?.fullName || row?.displayName || row?.memberId || fallback || "Member").trim() || "Member";
  const roleLabels = collectChurchLifeRoles(row);
  return roleLabels.length ? `${base} (${roleLabels.join(", ")})` : base;
};
const hasChurchMembership = (profile) => !!(profile?.organizationId || profile?.churchId);
const resolveMemberHomeRoute = (profile) => (hasChurchMembership(profile) ? "ChurchLife" : "JoinChurch");
const resolveStaffHomeRoute = (profile) => {
  if (!hasChurchMembership(profile)) return isAdminRole(profile?.role) ? "AdminChurch" : "JoinChurch";
  const key = normalizeStaffRole(profile?.role);
  if (key === "pastor") return "PastorCenter";
  if (["volunteer", "usher", "teacher"].includes(key)) {
    return isKioskMode(profile) ? "AdminCheckIns" : resolveMemberHomeRoute(profile);
  }
  if (key !== "admin" && key !== "super") return "AdminCheckIns";
  return "AdminFunds";
};
const formatDateInput = (date) => new Date(date.getTime() - date.getTimezoneOffset() * 60000).toISOString().slice(0, 10);
const roundCurrency = (value) => Number((Math.round(Number(value || 0) * 100) / 100).toFixed(2));
const estimateCheckoutPricing = (amount) => {
  const donationAmount = roundCurrency(amount);
  const churpayFee = roundCurrency(PLATFORM_FEE_FIXED + donationAmount * PLATFORM_FEE_PCT);
  const totalCharged = roundCurrency(donationAmount + churpayFee);
  return { donationAmount, churpayFee, totalCharged };
};
const estimateCashPricing = (amount) => {
  // Cash records are FREE for now (fee = 0). Backend has a feature flag for later.
  const donationAmount = roundCurrency(amount);
  const churpayFee = 0;
  const totalCharged = donationAmount;
  return { donationAmount, churpayFee, totalCharged };
};
const normalizeCurrencyInput = (raw) => {
  let next = String(raw || "");
  next = next.replace(/[^0-9.,]/g, "").replace(/,/g, ".");
  const parts = next.split(".");
  if (parts.length > 2) next = `${parts[0]}.${parts.slice(1).join("")}`;
  return next;
};
const normalizeBirthDateInput = (raw) => {
  const value = String(raw || "").trim();
  if (!value) return null;

  let year = "";
  let month = "";
  let day = "";
  if (/^\d{4}-\d{2}-\d{2}$/.test(value)) {
    const [y, m, d] = value.split("-");
    year = y;
    month = m;
    day = d;
  } else if (/^\d{2}[-/]\d{2}[-/]\d{4}$/.test(value)) {
    const [d, m, y] = value.split(/[-/]/);
    year = y;
    month = m;
    day = d;
  } else {
    return null;
  }

  const y = Number.parseInt(year, 10);
  const m = Number.parseInt(month, 10);
  const d = Number.parseInt(day, 10);
  if (!Number.isInteger(y) || !Number.isInteger(m) || !Number.isInteger(d)) return null;
  if (y < 1900 || m < 1 || m > 12 || d < 1 || d > 31) return null;

  const parsed = new Date(Date.UTC(y, m - 1, d));
  if (parsed.getUTCFullYear() !== y || parsed.getUTCMonth() !== m - 1 || parsed.getUTCDate() !== d) return null;

  const today = new Date();
  const todayUtc = new Date(Date.UTC(today.getUTCFullYear(), today.getUTCMonth(), today.getUTCDate()));
  if (parsed > todayUtc) return null;

  return `${String(y).padStart(4, "0")}-${String(m).padStart(2, "0")}-${String(d).padStart(2, "0")}`;
};
const firstNameFromFullName = (raw) => {
  const normalized = String(raw || "").trim();
  if (!normalized) return "";
  return normalized.split(/\s+/)[0] || "";
};
const splitNameParts = (raw) => {
  const normalized = String(raw || "").trim();
  if (!normalized) return { firstName: "", lastName: "" };
  const tokens = normalized.split(/\s+/).filter(Boolean);
  if (!tokens.length) return { firstName: "", lastName: "" };
  if (tokens.length === 1) return { firstName: tokens[0], lastName: "" };
  return {
    firstName: tokens[0],
    lastName: tokens.slice(1).join(" "),
  };
};
const combineNameParts = (firstName, lastName) => {
  const first = String(firstName || "").trim();
  const last = String(lastName || "").trim();
  return [first, last].filter(Boolean).join(" ").trim();
};
const BAPTISM_STATUS_OPTIONS = [
  { value: "YES", label: "Yes" },
  { value: "NO", label: "Not yet" },
  { value: "UNKNOWN", label: "Not sure" },
];
const PROFILE_WORKSPACE_OPTIONS = [
  { value: "details", label: "Member details" },
  { value: "communications", label: "Alerts & consent" },
  { value: "security", label: "Security & app" },
];
const PROFILE_WORKSPACE_HELPERS = {
  details: "Personal, address, contact and church-life details live here.",
  communications: "Push alerts, WhatsApp consent and privacy settings live here.",
  security: "Biometric unlock, church access and build info live here.",
};
const normalizeBaptismStatus = (value, fallback = "UNKNOWN") => {
  const normalizedFallback = ["YES", "NO", "UNKNOWN"].includes(String(fallback || "").trim().toUpperCase())
    ? String(fallback || "").trim().toUpperCase()
    : "UNKNOWN";
  const key = String(value || "")
    .trim()
    .toUpperCase()
    .replace(/\s+/g, "");
  if (!key) return normalizedFallback;
  if (["YES", "Y", "TRUE", "1", "BAPTISED", "BAPTIZED"].includes(key)) return "YES";
  if (["NO", "N", "FALSE", "0", "NOTBAPTISED", "NOTBAPTIZED"].includes(key)) return "NO";
  if (["UNKNOWN", "UNK", "PENDING", "NA", "N/A"].includes(key)) return "UNKNOWN";
  return normalizedFallback;
};
const GOOGLE_SIGNUP_REQUIRED_PROFILE_KEYS = [
  "phone",
  "dateOfBirth",
  "addressLine1",
  "suburb",
  "city",
  "province",
  "postalCode",
  "country",
  "occupation",
  "emergencyContactName",
  "emergencyContactPhone",
  "emergencyContactRelation",
  "legalConsent",
];
const GOOGLE_SIGNUP_REQUIRED_PROFILE_LABELS = {
  phone: "Mobile number",
  dateOfBirth: "Date of birth",
  addressLine1: "Address line 1",
  suburb: "Suburb",
  city: "City",
  province: "Province",
  postalCode: "Postal code",
  country: "Country",
  occupation: "Occupation",
  emergencyContactName: "Emergency contact name",
  emergencyContactPhone: "Emergency contact phone",
  emergencyContactRelation: "Emergency contact relationship",
  legalConsent: "Terms and Privacy consent",
};
const getMissingRequiredProfileKeys = (profile) => {
  const current = profile || {};
  const missing = [];
  const hasValue = (value) => String(value || "").trim().length > 0;
  for (const key of GOOGLE_SIGNUP_REQUIRED_PROFILE_KEYS) {
    if (key === "legalConsent") {
      if (current?.legalAcceptanceRequired === true) missing.push(key);
      continue;
    }
    if (key === "dateOfBirth") {
      if (!normalizeBirthDateInput(current?.dateOfBirth || "")) missing.push(key);
      continue;
    }
    if (!hasValue(current?.[key])) missing.push(key);
  }
  return missing;
};
const formatPersonName = (value) => {
  const text = String(value || "")
    .trim()
    .replace(/\s+/g, " ");
  if (!text) return "";
  const formatToken = (token) => {
    const piece = String(token || "").trim();
    if (!piece) return "";
    return `${piece.charAt(0).toUpperCase()}${piece.slice(1).toLowerCase()}`;
  };
  return text
    .split(" ")
    .map((word) =>
      word
        .split("-")
        .map((segment) => segment.split("'").map((token) => formatToken(token)).join("'"))
        .join("-")
    )
    .join(" ");
};
const formatParentDisplayName = (row, fallback = "No parent linked") => {
  const values = [];
  const pushValue = (value) => {
    const token = formatPersonName(value);
    if (!token) return;
    values.push(token);
  };
  if (Array.isArray(row?.parentMemberNames)) {
    row.parentMemberNames.forEach((value) => pushValue(value));
  }
  pushValue(row?.parentMemberName);
  pushValue(row?.parentName);
  const seen = new Set();
  const uniqueValues = values.filter((value) => {
    const key = value.toLowerCase();
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
  if (uniqueValues.length) return uniqueValues.join(" & ");
  const parentRef = String(row?.parentMemberId || "").trim();
  if (parentRef) return parentRef;
  return fallback;
};
const KIDS_ROSTER_CHILD_TAG_KEYS = new Set([
  "child",
  "children",
  "childrenschurch",
  "children'schurch",
  "childrens church",
  "children's church",
  "kid",
  "kids",
  "kidschurch",
  "kids church",
  "juniorchurch",
  "junior church",
]);
const KIDS_ROSTER_YOUTH_TAG_KEYS = new Set([
  "youth",
  "youthchurch",
  "youth church",
  "teen",
  "teens",
  "teenager",
  "teenagers",
  "youngadult",
  "young adult",
  "youngadults",
  "young adults",
]);
const normalizeKidsRosterToken = (value) =>
  String(value || "")
    .trim()
    .toLowerCase()
    .replace(/\s+/g, " ");
const normalizeKidsRosterKey = (value) =>
  normalizeKidsRosterToken(value)
    .replace(/['’]/g, "")
    .replace(/[^a-z0-9]+/g, "");
const normalizeKidsRosterEmail = (value) => normalizeKidsRosterToken(value);
const normalizeKidsRosterPhone = (value) =>
  String(value || "")
    .replace(/[^0-9+]/g, "")
    .trim();
const normalizeKidsRosterTags = (value) => {
  const rawValues = Array.isArray(value)
    ? value
    : String(value || "")
        .split(/[;,]/)
        .map((token) => token.trim())
        .filter(Boolean);
  const seen = new Set();
  return rawValues
    .map((token) => normalizeKidsRosterKey(token))
    .filter((token) => {
      if (!token || seen.has(token)) return false;
      seen.add(token);
      return true;
    });
};
const resolveKidsRosterSource = (row) => {
  const explicit = String(row?.source || "")
    .trim()
    .toUpperCase();
  if (explicit === "HOUSEHOLD" || explicit === "WALK_IN") return explicit;
  const selectionKey = String(row?.selectionKey || row?.id || "")
    .trim()
    .toLowerCase();
  if (selectionKey.startsWith("walkin:") || selectionKey.startsWith("recent:")) return "WALK_IN";
  const hasLinkedRefs = [row?.parentMemberPk, row?.childMemberPk, row?.parentMemberId, row?.childMemberId].some(
    (value) => String(value || "").trim().length > 0
  );
  return hasLinkedRefs ? "HOUSEHOLD" : "WALK_IN";
};
const buildKidsRosterSignature = (row) => {
  const childToken = normalizeKidsRosterToken(row?.childName || row?.childMemberName || row?.childMemberId || "");
  if (!childToken) return "";
  const parentToken =
    normalizeKidsRosterPhone(row?.parentPhone) ||
    normalizeKidsRosterEmail(row?.parentEmail) ||
    normalizeKidsRosterToken(row?.parentMemberId || row?.parentMemberPk || row?.parentMemberName || row?.parentName || "");
  if (!parentToken) return "";
  return `${childToken}|${parentToken}`;
};
const isChildrenChurchRosterProfile = (row) => {
  if (resolveKidsRosterSource(row) !== "HOUSEHOLD") return false;
  const ageGroup = String(row?.childAgeGroup || row?.ageGroup || "")
    .trim()
    .toUpperCase();
  const relationship = String(row?.relationship || row?.householdRole || "")
    .trim()
    .toUpperCase();
  const profileType = String(row?.profileType || "")
    .trim()
    .toUpperCase();
  const tags = normalizeKidsRosterTags(row?.ministryTags);
  const hasChildrenTag = tags.some((tag) => KIDS_ROSTER_CHILD_TAG_KEYS.has(tag));
  const hasYouthTag = tags.some((tag) => KIDS_ROSTER_YOUTH_TAG_KEYS.has(tag));
  const directChildRelationship = !relationship || relationship === "CHILD" || relationship === "STEP_CHILD";
  if (ageGroup === "ADULT" || ageGroup === "SENIOR") return false;
  if (hasYouthTag && !hasChildrenTag) return false;
  if (ageGroup === "YOUTH" && profileType !== "CHILD" && !hasChildrenTag) return false;
  if (!directChildRelationship && profileType !== "CHILD" && !hasChildrenTag) return false;
  return true;
};
const RECURRING_FREQUENCY_OPTIONS = [
  { code: "weekly", label: "Weekly" },
  { code: "biweekly", label: "2 weeks" },
  { code: "monthly", label: "Monthly" },
  { code: "quarterly", label: "Quarterly" },
  { code: "annually", label: "Yearly" },
];
const recurringFrequencyLabel = (value) => {
  const key = String(value || "").trim().toLowerCase();
  if (key === "1" || key === "weekly") return "Weekly";
  if (key === "2" || key === "biweekly") return "Every 2 weeks";
  if (key === "3" || key === "monthly") return "Monthly";
  if (key === "4" || key === "quarterly") return "Quarterly";
  if (key === "5" || key === "biannually" || key === "semiannually") return "Every 6 months";
  if (key === "6" || key === "annually" || key === "yearly") return "Yearly";
  return "Recurring";
};
const isRecurringStatusActive = (status) => {
  const normalized = String(status || "").toUpperCase();
  return normalized === "ACTIVE" || normalized === "PENDING_SETUP";
};
const CHURCH_LIFE_ACTIONS = [
  { key: "checkin", label: "Check In" },
  { key: "children", label: "Children Pickup" },
  { key: "family", label: "Family Tree" },
  { key: "household", label: "Household" },
  { key: "prayer", label: "Prayer Request" },
  { key: "events", label: "Events" },
  { key: "groups", label: "Groups" },
  { key: "volunteer", label: "Volunteer" },
  { key: "apologies", label: "Apologies" },
];
const CHURCH_LIFE_MEMBER_ACTIONS = new Set(["checkin", "events", "prayer", "groups", "volunteer", "apologies", "family"]);
const CHURCH_LIFE_KIOSK_ACTIONS = Object.freeze({
  DOOR: new Set(["checkin", "events", "apologies"]),
  KIDS: new Set(["children"]),
  VISITOR: new Set(["events", "prayer"]),
});
const CHURCH_LIFE_ACTION_LABELS = Object.freeze(
  CHURCH_LIFE_ACTIONS.reduce((acc, item) => {
    acc[String(item?.key || "").trim().toLowerCase()] = String(item?.label || "").trim() || String(item?.key || "");
    return acc;
  }, {})
);
const CHURCH_LIFE_VOLUNTEER_MANAGED_ACTIONS = new Set(["checkin", "children", "prayer", "volunteer", "apologies"]);
const CHURCH_LIFE_VOLUNTEER_DEFAULT_APP_SECTIONS = ["volunteer", "checkin", "apologies", "prayer", "children"];
const CHURCH_LIFE_APOLOGY_REASONS = ["Travel", "Sick", "Work", "Family", "Other"];
const CHURCH_LIFE_PRAYER_CATEGORIES = [
  "GENERAL",
  "HEALTH",
  "FAMILY",
  "FINANCIAL",
  "GRIEF",
  "MENTAL_HEALTH",
  "ADDICTION",
  "THANKSGIVING",
  "OTHER",
];
const CHURCH_LIFE_PRAYER_URGENT_CATEGORIES = new Set(["MENTAL_HEALTH", "ADDICTION", "GRIEF", "HEALTH"]);
const CHURCH_LIFE_PRAYER_VISIBILITIES = ["RESTRICTED", "TEAM_ONLY", "CHURCH"];
const CHURCH_FAMILY_RELATIONSHIP_OPTIONS = [
  { value: "SPOUSE", label: "Spouse" },
  { value: "PARENT", label: "Parent" },
  { value: "CHILD", label: "Child" },
  { value: "SIBLING", label: "Sibling" },
  { value: "MOTHER", label: "Mother" },
  { value: "FATHER", label: "Father" },
  { value: "GUARDIAN", label: "Guardian" },
  { value: "OTHER", label: "Other" },
];
const volunteerAppSectionLabel = (value) => {
  const key = String(value || "")
    .trim()
    .toLowerCase();
  return CHURCH_LIFE_ACTION_LABELS[key] || formatTokenLabel(key || "volunteer");
};
const volunteerAlertScopeLabel = (value) => {
  const key = String(value || "")
    .trim()
    .toUpperCase();
  if (key === "MINISTRY_ONLY") return "Ministry-wide";
  return "Assigned only";
};
const CHURCH_FAMILY_RELATIONSHIP_LANES = [
  { key: "spouse", label: "Spouse", icon: "❤️", types: new Set(["SPOUSE"]) },
  { key: "parents", label: "Parents", icon: "🧓", types: new Set(["MOTHER", "FATHER", "PARENT", "STEP_PARENT", "GUARDIAN"]) },
  { key: "children", label: "Children", icon: "🧒", types: new Set(["CHILD", "STEP_CHILD"]) },
  { key: "siblings", label: "Siblings", icon: "👫", types: new Set(["SIBLING", "BROTHER", "SISTER"]) },
  {
    key: "extended",
    label: "Extended Family",
    icon: "🌳",
    types: new Set(["GRANDPARENT", "GRANDCHILD", "AUNT_UNCLE", "NIECE_NEPHEW", "COUSIN", "IN_LAW", "OTHER"]),
  },
];
const formatDateTimeLabel = (value) => {
  if (!value) return "-";
  const dt = new Date(value);
  if (Number.isNaN(dt.getTime())) return "-";
  return dt.toLocaleString();
};
const formatDateLabel = (value) => {
  if (!value) return "-";
  const dt = new Date(value);
  if (Number.isNaN(dt.getTime())) return "-";
  return dt.toLocaleDateString();
};
const formatServiceLabel = (service) => {
  if (!service) return "Service";
  const name = String(service.serviceName || "Service").trim() || "Service";
  const date = formatDateLabel(service.serviceDate || service.startsAt || null);
  return `${name} (${date})`;
};
const churchLifeAccessMessage = (status) => {
  const subscription = status?.subscription || null;
  const trialEndsAt = subscription?.currentPeriodEnd || null;
  const hasTrial = typeof subscription?.note === "string" && subscription.note.toLowerCase().includes("trial");
  if (status?.active) return "";
  if (hasTrial && trialEndsAt) {
    return `ChurPay Growth trial runs until ${formatDateTimeLabel(trialEndsAt)}.`;
  }
  return "ChurPay Growth must be ACTIVE for Church Life tools.";
};
const isIsoDate = (raw) => /^\d{4}-\d{2}-\d{2}$/.test(String(raw || "").trim());
const formatBirthDateForInput = (raw) => {
  const normalized = normalizeBirthDateInput(raw);
  if (!normalized) return "";
  const [y, m, d] = normalized.split("-");
  return `${d}-${m}-${y}`;
};
const pickContactLabel = (name, phone, email, fallback = "-") => name || phone || email || fallback;
const resolveTransactionPersona = (txn) => {
  const paymentSource = String(txn?.paymentSource || "DIRECT_APP").toUpperCase();
  const payerType = String(txn?.payerType || "member").toLowerCase();
  const payerLabel = pickContactLabel(txn?.memberName, txn?.memberPhone, txn?.memberEmail, "Unknown payer");
  const beneficiaryLabel = pickContactLabel(txn?.onBehalfOfMemberName, txn?.onBehalfOfMemberPhone, txn?.onBehalfOfMemberEmail, "Member");
  const onBehalf = paymentSource === "SHARE_LINK" || payerType === "on_behalf";
  const visitor = !onBehalf && payerType === "visitor";
  return {
    onBehalf,
    visitor,
    payerLabel,
    beneficiaryLabel,
    tag: onBehalf ? "Paid on behalf" : visitor ? "Visitor payment" : "Member payment",
  };
};

let notificationModulesPromise = null;
async function loadNotificationModules() {
  if (notificationModulesPromise) return notificationModulesPromise;
  notificationModulesPromise = (async () => {
    try {
      const notificationsModule = await import("expo-notifications");
      const Notifications = notificationsModule?.default || notificationsModule;
      let Constants = null;
      try {
        const constantsModule = await import("expo-constants");
        Constants = constantsModule?.default || constantsModule;
      } catch (_err) {
        // Optional. We'll register a push token without projectId if this isn't present.
      }
      return { Notifications, Constants };
    } catch (_) {
      return null;
    }
  })();
  return notificationModulesPromise;
}

async function readNotificationPermissionPrompted() {
  try {
    const raw = await AsyncStorage.getItem(NOTIFICATION_PERMISSION_PROMPTED_KEY);
    return raw === "1";
  } catch (_err) {
    return false;
  }
}

async function writeNotificationPermissionPrompted(value) {
  try {
    await AsyncStorage.setItem(NOTIFICATION_PERMISSION_PROMPTED_KEY, value ? "1" : "0");
  } catch (_err) {
    // Best-effort cache only.
  }
}

function normalizeNotificationPermissionStatus(permission) {
  const raw =
    permission?.status ??
    permission?.ios?.status ??
    permission?.android?.status ??
    "";
  return String(raw || "")
    .trim()
    .toLowerCase();
}

function isNotificationPermissionGranted(permission) {
  if (permission?.granted === true) return true;
  const status = normalizeNotificationPermissionStatus(permission);
  return status === "granted" || status === "authorized" || status === "provisional" || status === "ephemeral";
}

function isAndroidRuntimeNotificationPermissionRequired() {
  if (Platform.OS !== "android") return false;
  const version = Number(Platform.Version || 0);
  if (!Number.isFinite(version) || version <= 0) return false;
  return version >= 33;
}

function resolveNotificationDeviceId(Constants) {
  return (
    String(Constants?.installationId || Constants?.sessionId || Constants?.deviceId || "")
      .trim() || undefined
  );
}

async function ensureAndroidNotificationChannel(Notifications) {
  if (Platform.OS !== "android" || !Notifications?.setNotificationChannelAsync) return;
  try {
    const importance = Notifications?.AndroidImportance?.MAX ?? 4;
    for (const channelId of dedupeNonEmptyStrings(ANDROID_NOTIFICATION_CHANNEL_IDS)) {
      await Notifications.setNotificationChannelAsync(channelId, {
        name: channelId === ANDROID_NOTIFICATION_CHANNEL_FALLBACK_ID ? "Default" : "ChurPay Alerts",
        importance,
        vibrationPattern: [0, 250, 250, 250],
        lightColor: "#0ea5a3",
        lockscreenVisibility: Notifications?.AndroidNotificationVisibility?.PUBLIC,
        showBadge: true,
      });
    }
  } catch (_err) {
    // Non-fatal on older Expo SDK/platform combinations.
  }
}

async function openNotificationSystemSettings() {
  try {
    await Linking.openSettings();
    return true;
  } catch (_err) {
    return false;
  }
}

function dedupeNonEmptyStrings(values = []) {
  const out = [];
  const seen = new Set();
  for (const value of values) {
    const token = String(value || "").trim();
    if (!token || seen.has(token)) continue;
    seen.add(token);
    out.push(token);
  }
  return out;
}

function resolveExpoProjectIdCandidates(Constants) {
  const expoConfigProjectId =
    Constants?.expoConfig?.extra?.eas?.projectId || Constants?.expoConfig?.extra?.expoClient?.projectId || "";
  const easConfigProjectId = Constants?.easConfig?.projectId || "";
  return dedupeNonEmptyStrings([expoConfigProjectId, easConfigProjectId, EXPO_PROJECT_ID_FALLBACK]);
}

async function requestExpoPushToken(Notifications, Constants) {
  if (!Notifications?.getExpoPushTokenAsync) return "";
  const projectIds = resolveExpoProjectIdCandidates(Constants);
  let lastError = null;

  for (const projectId of projectIds) {
    try {
      const withProjectId = await Notifications.getExpoPushTokenAsync({ projectId });
      const token = String(withProjectId?.data || "").trim();
      if (token) return token;
    } catch (err) {
      lastError = err;
    }
  }

  try {
    const fallback = await Notifications.getExpoPushTokenAsync({});
    return String(fallback?.data || "").trim();
  } catch (err) {
    lastError = err;
  }

  if (lastError) throw lastError;
  return "";
}

function describePushRegistrationError(err) {
  const message = String(err?.message || err || "").trim();
  if (!message) return "Could not register this device for push notifications.";
  if (/firebaseapp is not initialized|firebase/i.test(message)) {
    return "Push is not fully configured in this app build. Install the latest app build and try again.";
  }
  if (/network|timed out|timeout/i.test(message)) {
    return "Network issue while registering push. We will retry automatically.";
  }
  if (/permission/i.test(message)) {
    return "Notification permission is required for push alerts.";
  }
  return message;
}

function nextSundayIso() {
  const now = new Date();
  const day = now.getUTCDay(); // 0=Sun..6=Sat
  const daysUntilSunday = (7 - day) % 7 || 7;
  const next = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
  next.setUTCDate(next.getUTCDate() + daysUntilSunday);
  return next.toISOString().slice(0, 10);
}

const Body = ({ children, muted }) => {
  const { palette, typography } = useTheme();
  return <Text style={[styles.bodyText, { color: muted ? palette.muted : palette.text, fontSize: typography.body }]}>{children}</Text>;
};

const ErrorBanner = ({ message }) => {
  const { palette, spacing, typography } = useTheme();
  if (!message) return null;
  return (
    <Card
      style={{
        borderColor: palette.danger,
        backgroundColor: palette.focus,
        gap: spacing.xs,
      }}
    >
      <Text style={{ color: palette.danger, fontWeight: "700", fontSize: typography.small }}>Something went wrong</Text>
      <Text style={{ color: palette.danger, fontSize: typography.small }}>{message}</Text>
    </Card>
  );
};

const EmptyStateCard = ({ icon = "✨", title, subtitle, actionLabel, onAction }) => {
  const { palette, spacing, typography, radius } = useTheme();
  return (
    <Card
      style={{
        alignItems: "center",
        gap: spacing.sm,
        paddingVertical: spacing.xl,
        borderRadius: radius.lg,
      }}
    >
      <Text style={{ fontSize: 32 }}>{icon}</Text>
      <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "800", textAlign: "center", lineHeight: 30 }}>{title}</Text>
      {subtitle ? (
        <Text
          style={{
            color: palette.muted,
            textAlign: "center",
            fontSize: typography.body,
            lineHeight: 24,
            maxWidth: 420,
          }}
        >
          {subtitle}
        </Text>
      ) : null}
      {actionLabel && onAction ? <PrimaryButton label={actionLabel} variant="secondary" onPress={onAction} style={{ minWidth: 170 }} /> : null}
    </Card>
  );
};

const LoadingCards = ({ count = 3 }) => {
  const { palette, spacing } = useTheme();
  return (
    <View style={{ gap: spacing.sm }}>
      {Array.from({ length: count }).map((_, index) => (
        <View
          key={index}
          style={{
            height: 92,
            borderRadius: 18,
            borderWidth: 1,
            borderColor: palette.border,
            backgroundColor: palette.focus,
          }}
        />
      ))}
    </View>
  );
};

const SectionTitle = ({ title, subtitle, churchName, align = "left" }) => {
  const { palette, spacing, typography } = useTheme();
  return (
    <View style={{ gap: spacing.xs }}>
      <Text style={[styles.title, { color: palette.text, fontSize: typography.h1, textAlign: align }]}>{title}</Text>
      {subtitle ? (
        <Text style={[styles.subtitle, { color: palette.muted, fontSize: typography.body, textAlign: align }]}>{subtitle}</Text>
      ) : null}
      {churchName ? (
        <Text style={{ color: palette.primary, fontSize: typography.small, textAlign: align, fontWeight: "700" }}>{churchName}</Text>
      ) : null}
    </View>
  );
};

const TopHeroHeader = ({ title, subtitle, churchName, badge, tone = "member", actions = [] }) => {
  const { palette, spacing, typography, radius, scheme } = useTheme();
  const { width: viewportWidth } = useWindowDimensions();
  const compact = viewportWidth < 380;
  const isAdmin = tone === "admin";

  const backgroundColor = isAdmin ? (scheme === "dark" ? "#0A2E5F" : "#EAF2FF") : palette.focus;
  const borderColor = isAdmin ? (scheme === "dark" ? "#1A4C89" : "#C8D8F5") : palette.border;
  const badgeBackground = isAdmin ? (scheme === "dark" ? "#0E4A8A" : "#D6E5FF") : palette.card;
  const badgeColor = isAdmin ? (scheme === "dark" ? "#B8DBFF" : "#13407A") : palette.primary;

  return (
    <Card
      padding={compact ? spacing.md : spacing.lg}
      style={{
        gap: spacing.md,
        backgroundColor,
        borderColor,
        overflow: "hidden",
      }}
    >
      <View
        pointerEvents="none"
        style={{
          position: "absolute",
          right: -28,
          top: -24,
          width: 128,
          height: 128,
          borderRadius: 999,
          backgroundColor: scheme === "dark" ? "rgba(255,255,255,0.08)" : "rgba(14,165,163,0.16)",
        }}
      />
      <View
        pointerEvents="none"
        style={{
          position: "absolute",
          right: 18,
          bottom: -34,
          width: 96,
          height: 96,
          borderRadius: 999,
          backgroundColor: scheme === "dark" ? "rgba(14,165,163,0.2)" : "rgba(31,43,79,0.1)",
        }}
      />

      <View style={{ gap: spacing.xs }}>
        {badge ? (
          <View
            style={{
              alignSelf: "flex-start",
              paddingVertical: 4,
              paddingHorizontal: spacing.md,
              borderRadius: radius.pill,
              backgroundColor: badgeBackground,
              borderWidth: 1,
              borderColor,
            }}
          >
            <Text style={{ color: badgeColor, fontSize: typography.small, fontWeight: "800", letterSpacing: 0.25 }}>{badge}</Text>
          </View>
        ) : null}
        <Text style={{ color: palette.text, fontSize: compact ? typography.h2 : typography.h1, fontWeight: "800" }}>{title}</Text>
        {subtitle ? <Text style={{ color: palette.muted, fontSize: typography.body, lineHeight: 24 }}>{subtitle}</Text> : null}
      </View>

      {churchName ? (
        <View
          style={{
            alignSelf: "flex-start",
            paddingVertical: 6,
            paddingHorizontal: spacing.md,
            borderRadius: radius.pill,
            borderWidth: 1,
            borderColor,
            backgroundColor: scheme === "dark" ? "rgba(255,255,255,0.06)" : "rgba(255,255,255,0.78)",
          }}
        >
          <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "800" }}>{churchName}</Text>
        </View>
      ) : null}

      {actions.length ? (
        <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.xs, paddingBottom: 2 }}>
          {actions.map((action) => (
            <Pressable
              key={action.label}
              onPress={action.onPress}
              style={({ pressed }) => ({
                minHeight: 40,
                paddingVertical: 8,
                paddingHorizontal: spacing.md,
                borderRadius: radius.pill,
                borderWidth: 1,
                borderColor: action.highlight ? palette.primary : borderColor,
                backgroundColor: action.highlight ? palette.primary : palette.card,
                opacity: pressed ? 0.88 : 1,
                justifyContent: "center",
              })}
            >
              <Text
                style={{
                  color: action.highlight ? palette.onPrimary : palette.text,
                  fontWeight: "700",
                  fontSize: typography.small,
                }}
              >
                {action.label}
              </Text>
            </Pressable>
          ))}
        </ScrollView>
      ) : null}
    </Card>
  );
};

const StatusChip = ({ label, active = true }) => {
  const { palette, spacing, typography } = useTheme();
  return (
    <View
      style={{
        paddingVertical: spacing.xs,
        paddingHorizontal: spacing.md,
        borderRadius: 999,
        backgroundColor: active ? palette.focus : palette.card,
        borderWidth: 1,
        borderColor: active ? palette.primary : palette.border,
      }}
    >
      <Text style={{ color: active ? palette.primary : palette.muted, fontSize: typography.small, fontWeight: "700" }}>{label}</Text>
    </View>
  );
};

const FundCard = ({ fund, selected, onPress }) => {
  const { palette, spacing, typography, radius } = useTheme();
  return (
    <Pressable onPress={onPress} style={({ pressed }) => ({ opacity: pressed ? 0.9 : 1 })}>
      <Card
        padding={spacing.lg}
        style={{
          borderColor: selected ? palette.primary : palette.border,
          borderWidth: 1,
          backgroundColor: selected ? palette.focus : palette.card,
          gap: spacing.sm,
          shadowOpacity: selected ? 0.18 : 0.1,
          elevation: selected ? 8 : 5,
        }}
      >
        <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.md }}>
          <View
            style={{
              width: 42,
              height: 42,
              borderRadius: 21,
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: palette.focus,
              borderWidth: 1,
              borderColor: palette.border,
            }}
          >
            <Text style={{ color: palette.primary, fontWeight: "800" }}>R</Text>
          </View>
          <View style={{ flex: 1 }}>
            <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>{fund.name}</Text>
            <View style={{ marginTop: spacing.xs, alignSelf: "flex-start", paddingHorizontal: spacing.sm, paddingVertical: 4, borderRadius: radius.pill, backgroundColor: palette.card, borderWidth: 1, borderColor: palette.border }}>
              <Text style={{ color: palette.muted, fontSize: typography.small, fontWeight: "700" }}>{String(fund.code || "").toUpperCase()}</Text>
            </View>
          </View>
          {selected ? <StatusChip label="Selected" active /> : null}
        </View>
      </Card>
    </Pressable>
  );
};

const QuickAmountChip = ({ label, active, onPress }) => {
  const { spacing, palette } = useTheme();
  return (
    <Pressable
      onPress={onPress}
      style={{
        minWidth: 74,
        alignItems: "center",
        paddingVertical: spacing.xs,
        paddingHorizontal: spacing.md,
        borderRadius: 999,
        borderWidth: 1,
        borderColor: active ? palette.primary : palette.border,
        backgroundColor: active ? palette.primary : palette.card,
        shadowColor: "#000",
        shadowOpacity: active ? 0.14 : 0.05,
        shadowRadius: active ? 8 : 4,
        shadowOffset: { width: 0, height: 2 },
        elevation: active ? 4 : 1,
      }}
    >
      <Text style={{ color: active ? palette.onPrimary : palette.text, fontWeight: "700" }}>{label}</Text>
    </Pressable>
  );
};

const ChoicePillRow = ({ options = [], value, onChange, mapLabel = (option) => option.label || option.value || String(option) }) => {
  const { spacing, palette, radius, typography } = useTheme();
  return (
    <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.xs }}>
      {options.map((option) => {
        const rawValue = typeof option === "string" ? option : option?.value;
        const selected = String(value || "") === String(rawValue || "");
        return (
          <Pressable
            key={String(rawValue)}
            onPress={() => onChange(rawValue)}
            style={({ pressed }) => ({
              paddingVertical: spacing.xs,
              paddingHorizontal: spacing.md,
              borderRadius: radius.pill,
              borderWidth: 1,
              borderColor: selected ? palette.primary : palette.border,
              backgroundColor: selected ? palette.primary : palette.card,
              opacity: pressed ? 0.88 : 1,
            })}
          >
            <Text style={{ color: selected ? palette.onPrimary : palette.text, fontWeight: "700", fontSize: typography.small }}>
              {mapLabel(option)}
            </Text>
          </Pressable>
        );
      })}
    </View>
  );
};

const AdminTabBar = ({ navigation, activeTab }) => {
  const { palette, spacing, typography, radius } = useTheme();
  const { profile } = useContext(AuthContext);
  const role = normalizeStaffRole(profile?.role);
  const allTabs = [
    { key: "funds", label: "Funds", screen: "AdminFunds" },
    { key: "checkins", label: "Check-ins", screen: "AdminCheckIns" },
    { key: "qr", label: "QR", screen: "AdminQr" },
    { key: "transactions", label: "Transactions", screen: "AdminTransactions" },
    { key: "profile", label: "Profile", screen: "Profile" },
  ];
  const tabs = role === "admin" || role === "super"
    ? allTabs
    : allTabs.filter((tab) => tab.key === "checkins" || tab.key === "profile");

  return (
    <Card
      padding={spacing.sm}
      style={{
        backgroundColor: palette.focus,
        borderRadius: radius.lg,
      }}
    >
      <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.xs }}>
        {tabs.map((tab) => {
          const active = activeTab === tab.key;
          return (
            <Pressable
              key={tab.key}
              onPress={() => {
                if (!active) navigation.replace(tab.screen);
              }}
              style={({ pressed }) => ({
                minHeight: 40,
                paddingVertical: spacing.xs,
                paddingHorizontal: spacing.md,
                borderRadius: radius.pill,
                borderWidth: 1,
                borderColor: active ? palette.primary : palette.border,
                backgroundColor: active ? palette.primary : palette.card,
                flexDirection: "row",
                alignItems: "center",
                gap: spacing.xs,
                opacity: pressed ? 0.88 : 1,
              })}
            >
              <View
                style={{
                  width: 7,
                  height: 7,
                  borderRadius: 999,
                  backgroundColor: active ? palette.onPrimary : palette.border,
                }}
              />
              <Text style={{ color: active ? palette.onPrimary : palette.text, fontWeight: "700", fontSize: typography.small }}>
                {tab.label}
              </Text>
            </Pressable>
          );
        })}
      </ScrollView>
    </Card>
  );
};

const MemberTabBar = ({ navigation, activeTab, profile }) => {
  const { palette, spacing, typography, radius } = useTheme();
  const showPastorTab = hasPastorDashboardAccess(profile);
  const tabs = [
    { key: "ChurchLife", label: "Home" },
    { key: "Give", label: "Giving" },
    ...(showPastorTab ? [{ key: "PastorCenter", label: "Pastor" }] : []),
    { key: "Profile", label: "Profile" },
  ];

  return (
    <View
      style={{
        flexDirection: "row",
        gap: spacing.xs,
        padding: spacing.xs,
        borderRadius: radius.lg,
        borderWidth: 1,
        borderColor: palette.border,
        backgroundColor: palette.card,
      }}
    >
      {tabs.map((tab) => {
        const active = tab.key === activeTab;
        return (
          <Pressable
            key={tab.key}
            onPress={() => {
              if (!active) navigation.navigate(tab.key);
            }}
            style={({ pressed }) => ({
              flex: 1,
              alignItems: "center",
              paddingVertical: spacing.sm,
              borderRadius: radius.md,
              backgroundColor: active ? palette.primary : palette.card,
              opacity: pressed ? 0.88 : 1,
            })}
          >
            <Text
              style={{
                color: active ? palette.onPrimary : palette.text,
                fontWeight: "700",
                fontSize: typography.small,
              }}
            >
              {tab.label}
            </Text>
          </Pressable>
        );
      })}
    </View>
  );
};

function BootScreen() {
  const { palette } = useTheme();
  return (
    <View style={{ flex: 1, alignItems: "center", justifyContent: "center", gap: 16 }}>
      <BrandLogo width={196} height={98} />
      <Text style={{ color: palette.muted, fontSize: 16, fontWeight: "600" }}>Home, giving, and church life in one place.</Text>
      <ActivityIndicator color={palette.primary} />
    </View>
  );
}

function AuthProvider({ children }) {
  const [token, setTokenState] = useState(null);
  const [profile, setProfileState] = useState(null);
  const [booting, setBooting] = useState(true);
  const [notificationsEnabled, setNotificationsEnabledState] = useState(false);
  const [notificationsSettingsLoading, setNotificationsSettingsLoading] = useState(true);
  const [pushRegistrationTick, setPushRegistrationTick] = useState(0);
  const pushTokenRef = useRef(null);
  const pushDeviceIdRef = useRef(null);
  const pushRegistrationRetryRef = useRef(null);
  const [pushRegistrationStatus, setPushRegistrationStatus] = useState("idle");
  const [pushRegistrationMessage, setPushRegistrationMessage] = useState("");
  const [pushActiveTokenCount, setPushActiveTokenCount] = useState(0);
  const [pushLastSeenAt, setPushLastSeenAt] = useState(null);
  const [pushDiagnosticsLoading, setPushDiagnosticsLoading] = useState(false);

  const loadCachedProfile = useCallback(async () => {
    try {
      const raw = await AsyncStorage.getItem(PROFILE_CACHE_KEY);
      if (!raw) return null;
      const parsed = JSON.parse(raw);
      return parsed && typeof parsed === "object" ? normalizeProfileOrganizationAliases(parsed) : null;
    } catch (_err) {
      return null;
    }
  }, []);

  const setProfile = useCallback((nextProfile) => {
    setProfileState((prevProfile) => {
      const resolved = typeof nextProfile === "function" ? nextProfile(prevProfile) : nextProfile;
      return normalizeProfileOrganizationAliases(resolved);
    });
  }, []);

  const saveCachedProfile = useCallback(async (nextProfile) => {
    try {
      if (!nextProfile) {
        await AsyncStorage.removeItem(PROFILE_CACHE_KEY);
        return;
      }
      const normalized = normalizeProfileOrganizationAliases(nextProfile);
      await AsyncStorage.setItem(PROFILE_CACHE_KEY, JSON.stringify(normalized));
    } catch (_err) {
      // Non-fatal. Profile cache is best-effort.
    }
  }, []);

  useEffect(() => {
    const hardStop = setTimeout(() => setBooting(false), 7000);
    return () => clearTimeout(hardStop);
  }, []);

  useEffect(() => {
    let cancelled = false;
    const loadingGuard = setTimeout(() => {
      if (!cancelled) {
        // Fail-open on loading state so the Profile toggle never gets stuck disabled.
        setNotificationsSettingsLoading(false);
      }
    }, 2000);

    (async () => {
      try {
        const enabled = await getNotificationsEnabled();
        if (!cancelled) setNotificationsEnabledState(!!enabled);
      } catch (_err) {
        if (!cancelled) setNotificationsEnabledState(false);
      } finally {
        if (!cancelled) setNotificationsSettingsLoading(false);
        clearTimeout(loadingGuard);
      }
    })();
    return () => {
      cancelled = true;
      clearTimeout(loadingGuard);
    };
  }, []);

  const applyPushTokenSnapshot = useCallback((snapshot) => {
    const countCandidate = Number(snapshot?.meta?.activeTokenCount ?? snapshot?.activeTokenCount ?? 0);
    const activeCount = Number.isFinite(countCandidate) && countCandidate >= 0 ? countCandidate : 0;
    const tokens = Array.isArray(snapshot?.tokens) ? snapshot.tokens : [];
    const newestLastSeen = tokens[0]?.lastSeenAt || snapshot?.lastSeenAt || null;
    setPushActiveTokenCount(activeCount);
    setPushLastSeenAt(newestLastSeen || null);
    return activeCount;
  }, []);

  const refreshPushTokenState = useCallback(async () => {
    if (!token) {
      setPushActiveTokenCount(0);
      setPushLastSeenAt(null);
      return { ok: false, reason: "not_authenticated" };
    }
    setPushDiagnosticsLoading(true);
    try {
      const snapshot = await getMyPushTokens();
      const activeCount = applyPushTokenSnapshot(snapshot);
      if (notificationsEnabled && activeCount > 0) {
        setPushRegistrationStatus("registered");
        setPushRegistrationMessage("");
      }
      return snapshot;
    } catch (err) {
      setPushRegistrationStatus("error");
      setPushRegistrationMessage(describePushRegistrationError(err));
      throw err;
    } finally {
      setPushDiagnosticsLoading(false);
    }
  }, [applyPushTokenSnapshot, notificationsEnabled, token]);

  const refreshProfile = useCallback(async () => {
    // token state can lag immediately after setSession(); rely on cached token too.
    if (!token && !getToken()) return null;
    const res = await getProfile();
    const next = normalizeProfileOrganizationAliases(res?.member || res?.profile || res || null);
    if (next) {
      setProfile(next);
      await saveCachedProfile(next);
    }
    return next;
  }, [saveCachedProfile, token]);

  useEffect(() => {
    let cancelled = false;

    (async () => {
      try {
        console.log("[boot] start");
        await withTimeout(
          (async () => {
            const stored = await safe(loadSessionToken());
            console.log("[boot] token loaded", !!stored);
            if (stored) {
              setTokenState(stored);

              // Load a cached profile immediately for offline/slow-network boots.
              const cached = await loadCachedProfile();
              if (cached && !cancelled) setProfile(cached);

              try {
                const profileRes = await withTimeout(getProfile(), 4000);
                const next = normalizeProfileOrganizationAliases(profileRes?.member || profileRes?.profile || profileRes || null);
                if (next && !cancelled) {
                  setProfile(next);
                  await saveCachedProfile(next);
                }
              } catch (err) {
                const status = Number(err?.status || 0);
                // Clear only when token is truly invalid/expired.
                if (status === 401 || status === 403) {
                  await setSessionToken(null);
                  await saveCachedProfile(null);
                  if (!cancelled) {
                    setTokenState(null);
                    setProfile(null);
                  }
                }
              }
            }
          })(),
          4000
        );
      } catch (err) {
        console.log("[boot] non-fatal", err?.message || err);
      } finally {
        if (!cancelled) {
          console.log("[boot] done");
          setBooting(false);
        }
      }
    })();

    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    const subscription = AppState.addEventListener("change", (state) => {
      if (state === "active") setPushRegistrationTick((value) => value + 1);
    });
    return () => {
      subscription?.remove?.();
    };
  }, []);

  useEffect(() => {
    if (!token || notificationsSettingsLoading || !notificationsEnabled) return undefined;
    const interval = setInterval(() => {
      setPushRegistrationTick((value) => value + 1);
    }, 2 * 60 * 1000);
    return () => clearInterval(interval);
  }, [token, notificationsEnabled, notificationsSettingsLoading]);

  useEffect(() => {
    let cancelled = false;

    (async () => {
      if (pushRegistrationRetryRef.current) {
        clearTimeout(pushRegistrationRetryRef.current);
        pushRegistrationRetryRef.current = null;
      }
      if (!token || notificationsSettingsLoading) return;
      setPushRegistrationMessage("");
      if (!notificationsEnabled) {
        setPushRegistrationStatus("disabled");
        const existingToken = pushTokenRef.current;
        const existingDeviceId = pushDeviceIdRef.current;
        pushTokenRef.current = null;
        pushDeviceIdRef.current = null;
        if (existingToken || existingDeviceId) {
          await safe(
            unregisterPushToken({
              token: existingToken || undefined,
              deviceId: existingDeviceId || undefined,
            })
          );
        }
        setPushActiveTokenCount(0);
        setPushLastSeenAt(null);
        return;
      }

      setPushRegistrationStatus("checking");
      const mods = await loadNotificationModules();
      if (!mods) {
        console.log("[push] expo-notifications not installed; skipping push registration");
        setPushRegistrationStatus("unsupported");
        setPushRegistrationMessage("This build does not include push notification support.");
        return;
      }

      const { Notifications, Constants } = mods;
      await ensureAndroidNotificationChannel(Notifications);

      // Foreground behavior: show alerts. Keep this lightweight and non-blocking.
      try {
        Notifications.setNotificationHandler({
          handleNotification: async () => ({
            shouldShowAlert: true,
            shouldPlaySound: true,
            shouldSetBadge: false,
          }),
        });
      } catch (_err) {}

      try {
        let permissionState = await Notifications.getPermissionsAsync();
        let granted = isNotificationPermissionGranted(permissionState);
        const runtimePermissionRequired = isAndroidRuntimeNotificationPermissionRequired();
        let notificationsBlockedAtOs = false;
        const canAskAgain = permissionState?.canAskAgain !== false;
        if (!granted) {
          const prompted = await readNotificationPermissionPrompted();
          const status = normalizeNotificationPermissionStatus(permissionState);
          if (canAskAgain && (!prompted || status === "undetermined")) {
            await writeNotificationPermissionPrompted(true);
            permissionState = await Notifications.requestPermissionsAsync();
            granted = isNotificationPermissionGranted(permissionState);
          }
        }
        if (!granted && runtimePermissionRequired) {
          notificationsBlockedAtOs = true;
          setPushRegistrationStatus("blocked");
          setPushRegistrationMessage("Enable notifications in device settings to receive push alerts.");
        }
        if (!granted && Platform.OS === "android" && !runtimePermissionRequired) {
          console.log("[push] continuing registration on Android without runtime notification permission requirement");
        }

        setPushRegistrationStatus("registering");
        const expoPushToken = await requestExpoPushToken(Notifications, Constants);
        if (!expoPushToken) {
          setPushRegistrationStatus("error");
          setPushRegistrationMessage("Push token could not be created on this device.");
          return;
        }

        if (cancelled) return;
        pushTokenRef.current = expoPushToken;
        const deviceId = resolveNotificationDeviceId(Constants);
        pushDeviceIdRef.current = deviceId || null;

        const registerSnapshot = await registerPushToken({ token: expoPushToken, platform: Platform.OS, deviceId });
        applyPushTokenSnapshot(registerSnapshot);
        if (notificationsBlockedAtOs) {
          setPushRegistrationStatus("blocked");
          setPushRegistrationMessage("Notifications are blocked in device settings. Turn them on to receive phone alerts.");
        } else {
          setPushRegistrationStatus("registered");
          setPushRegistrationMessage("");
        }
        console.log("[push] register ok", { platform: Platform.OS, hasToken: true, hasDeviceId: !!deviceId });
      } catch (err) {
        const normalizedError = describePushRegistrationError(err);
        console.log("[push] registration failed", normalizedError);
        if (!cancelled) {
          setPushRegistrationStatus("error");
          setPushRegistrationMessage(normalizedError);
        }
        if (!cancelled) {
          pushRegistrationRetryRef.current = setTimeout(() => {
            setPushRegistrationTick((value) => value + 1);
          }, 15 * 1000);
        }
      }
    })();

    return () => {
      cancelled = true;
      if (pushRegistrationRetryRef.current) {
        clearTimeout(pushRegistrationRetryRef.current);
        pushRegistrationRetryRef.current = null;
      }
    };
  }, [token, notificationsEnabled, notificationsSettingsLoading, pushRegistrationTick, applyPushTokenSnapshot]);

  useEffect(() => {
    if (token) return;
    setPushRegistrationStatus("idle");
    setPushRegistrationMessage("");
    setPushActiveTokenCount(0);
    setPushLastSeenAt(null);
  }, [token]);

  useEffect(() => {
    if (!token || notificationsSettingsLoading || !notificationsEnabled) return;
    void safe(refreshPushTokenState());
  }, [notificationsEnabled, notificationsSettingsLoading, refreshPushTokenState, token]);

  const setSession = useCallback(
    async (data) => {
      if (data?.token) {
        await setSessionToken(data.token);
        setTokenState(data.token);
        // Optimistic profile from auth response, then hydrate from /auth/me so churchName is present.
        const authProfile = normalizeProfileOrganizationAliases(data?.member || data?.profile || null);
        if (data?.member) {
          const memberProfile = normalizeProfileOrganizationAliases(data.member);
          setProfile(memberProfile);
          await saveCachedProfile(memberProfile);
        } else if (data?.profile) {
          const authProfile = normalizeProfileOrganizationAliases(data.profile);
          setProfile(authProfile);
          await saveCachedProfile(authProfile);
        }

        // Non-blocking "best effort" refresh; keep app usable even if offline.
        const fresh = await safe(getProfile());
        const refreshedProfile = normalizeProfileOrganizationAliases(fresh?.member || fresh?.profile || fresh || null);
        const next = shouldPreservePrivilegedSessionProfile(authProfile, refreshedProfile) ? authProfile : refreshedProfile;
        if (next) {
          setProfile(next);
          await saveCachedProfile(next);
        }
      } else {
        await setSessionToken(null);
        await saveCachedProfile(null);
        setTokenState(null);
        setProfile(null);
      }
    },
    [refreshProfile, saveCachedProfile]
  );

  const logout = useCallback(async () => {
    const pushToken = pushTokenRef.current;
    const pushDeviceId = pushDeviceIdRef.current;
    pushTokenRef.current = null;
    pushDeviceIdRef.current = null;
    if (pushToken || pushDeviceId) {
      await safe(unregisterPushToken({ token: pushToken || undefined, deviceId: pushDeviceId || undefined }));
    }
    await apiLogout();
    await setSessionToken(null);
    await saveCachedProfile(null);
    setTokenState(null);
    setProfile(null);
  }, [saveCachedProfile]);

  const updateNotificationsEnabled = useCallback(async (enabled) => {
    const next = !!enabled;

    if (next) {
      const mods = await loadNotificationModules();
      if (!mods?.Notifications) {
        console.log("[push] expo-notifications not installed; cannot enable notifications");
        await apiSetNotificationsEnabled(true);
        setNotificationsEnabledState(true);
        setPushRegistrationStatus("unsupported");
        setPushRegistrationMessage("Push notifications are unavailable in this app runtime. Install the latest app build and try again.");
        return true;
      }

      const { Notifications, Constants } = mods;
      await ensureAndroidNotificationChannel(Notifications);
      await apiSetNotificationsEnabled(true);
      setNotificationsEnabledState(true);

      let permissionState = await Notifications.getPermissionsAsync();
      const runtimePermissionRequired = isAndroidRuntimeNotificationPermissionRequired();
      let notificationsBlockedAtOs = false;
      if (!isNotificationPermissionGranted(permissionState)) {
        await writeNotificationPermissionPrompted(true);
        permissionState = await Notifications.requestPermissionsAsync().catch(() => permissionState);
      }
      if (!isNotificationPermissionGranted(permissionState) && runtimePermissionRequired) {
        // Keep the app-level switch enabled so we can auto-retry registration when the user
        // enables OS notifications from device settings.
        setPushRegistrationStatus("blocked");
        setPushRegistrationMessage("Enable notifications in device settings to receive push alerts.");
        setPushRegistrationTick((value) => value + 1);
        notificationsBlockedAtOs = true;

        const canAskAgain = permissionState?.canAskAgain !== false;
        Alert.alert(
          "Allow notifications",
          canAskAgain
            ? "ChurPay still needs notification permission. Allow notifications when prompted, or open settings."
            : "Notifications are blocked for ChurPay on this device. Open settings, enable notifications, then return to the app.",
          [
            { text: "Not now", style: "cancel" },
            {
              text: "Open settings",
              onPress: () => {
                void openNotificationSystemSettings();
              },
            },
          ]
        );
      }
      if (!isNotificationPermissionGranted(permissionState) && Platform.OS === "android" && !runtimePermissionRequired) {
        console.log("[push] enabling notifications on Android without runtime permission requirement");
      }

      let tokenRegistered = false;
      try {
        const expoPushToken = await requestExpoPushToken(Notifications, Constants);
        if (expoPushToken) {
          const deviceId = resolveNotificationDeviceId(Constants);
          const registerSnapshot = await registerPushToken({ token: expoPushToken, platform: Platform.OS, deviceId });
          applyPushTokenSnapshot(registerSnapshot);
          pushTokenRef.current = expoPushToken;
          pushDeviceIdRef.current = deviceId || null;
          if (notificationsBlockedAtOs) {
            setPushRegistrationStatus("blocked");
            setPushRegistrationMessage("Notifications are blocked in device settings. Turn them on to receive phone alerts.");
          } else {
            setPushRegistrationStatus("registered");
            setPushRegistrationMessage("");
          }
          tokenRegistered = true;
        }
      } catch (err) {
        const normalizedError = describePushRegistrationError(err);
        console.log("[push] token registration pending", normalizedError);
        setPushRegistrationStatus("error");
        setPushRegistrationMessage(normalizedError);
      }

      if (!tokenRegistered) {
        // Keep notifications enabled and retry registration in the background.
        setPushRegistrationTick((value) => value + 1);
      } else {
        await safe(refreshPushTokenState());
      }
      return true;
    }

    await apiSetNotificationsEnabled(next);
    setNotificationsEnabledState(next);
    setPushRegistrationStatus("disabled");
    setPushRegistrationMessage("");
    setPushActiveTokenCount(0);
    setPushLastSeenAt(null);

    if (!next) {
      const pushToken = pushTokenRef.current;
      const pushDeviceId = pushDeviceIdRef.current;
      pushTokenRef.current = null;
      pushDeviceIdRef.current = null;
      if (pushToken || pushDeviceId) {
        await safe(unregisterPushToken({ token: pushToken || undefined, deviceId: pushDeviceId || undefined }));
      }
    } else {
      setPushRegistrationTick((value) => value + 1);
    }
    return next;
  }, [applyPushTokenSnapshot, refreshPushTokenState]);

  const retryPushRegistration = useCallback(() => {
    if (!token) return;
    setPushRegistrationMessage("");
    setPushRegistrationStatus("checking");
    setPushRegistrationTick((value) => value + 1);
  }, [token]);

  const value = useMemo(
    () => ({
      token,
      profile,
      setSession,
      setProfile,
      refreshProfile,
      logout,
      booting,
      notificationsEnabled,
      notificationsSettingsLoading,
      updateNotificationsEnabled,
      retryPushRegistration,
      refreshPushTokenState,
      pushRegistrationStatus,
      pushRegistrationMessage,
      pushActiveTokenCount,
      pushLastSeenAt,
      pushDiagnosticsLoading,
    }),
    [
      token,
      profile,
      setSession,
      refreshProfile,
      logout,
      booting,
      notificationsEnabled,
      notificationsSettingsLoading,
      updateNotificationsEnabled,
      retryPushRegistration,
      refreshPushTokenState,
      pushRegistrationStatus,
      pushRegistrationMessage,
      pushActiveTokenCount,
      pushLastSeenAt,
      pushDiagnosticsLoading,
    ]
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

function WelcomeScreen({ navigation }) {
  const { spacing, palette } = useTheme();
  const { width: viewportWidth } = useWindowDimensions();
  const { token, profile } = useContext(AuthContext);
  const heroLogoWidth = Math.min(500, Math.max(320, viewportWidth * 0.9));
  const heroLogoHeight = heroLogoWidth / 2;

  const continueFlow = () => {
    if (token && isStaffRole(profile?.role, profile)) {
      return navigation.replace(resolveStaffHomeRoute(profile));
    }
    if (token && hasChurchMembership(profile)) return navigation.replace(resolveMemberHomeRoute(profile));
    if (token) return navigation.replace("JoinChurch");
    return navigation.navigate("Login");
  };

  return (
    <Screen
      disableScroll
      contentContainerStyle={{
        flexGrow: 1,
        justifyContent: "center",
        gap: spacing.lg,
      }}
      footer={
        <View>
          <PrimaryButton label="Continue" onPress={continueFlow} />
        </View>
      }
    >
      <View style={styles.hero}>
        <BrandLogo width={heroLogoWidth} height={heroLogoHeight} style={styles.heroLogo} />
        <Text style={[styles.heroTagline, { color: palette.muted }]}>Home, giving, and church life in one place.</Text>
      </View>
    </Screen>
  );
}

function LoginScreen({ navigation, route }) {
  const { spacing, palette, typography } = useTheme();
  const { setSession } = useContext(AuthContext);
  const [identifier, setIdentifier] = useState("");
  const [password, setPassword] = useState("");
  const [loading, setLoading] = useState(false);
  const [googleLoading, setGoogleLoading] = useState(false);
  const [biometricReady, setBiometricReady] = useState(false);
  const [biometricUnlocking, setBiometricUnlocking] = useState(false);
  const [error, setError] = useState("");
  const [adminTwoFactor, setAdminTwoFactor] = useState(null);
  const [adminOtp, setAdminOtp] = useState("");
  const [adminOtpLoading, setAdminOtpLoading] = useState(false);
  const [adminOtpError, setAdminOtpError] = useState("");

  useEffect(() => {
    const nextIdentifier = String(route?.params?.identifier || "").trim();
    if (nextIdentifier) setIdentifier(nextIdentifier);
  }, [route?.params?.identifier]);

  useEffect(() => {
    const notice = String(route?.params?.googleNotice || "").trim();
    if (!notice) return;
    setError(notice);
  }, [route?.params?.googleNotice]);

  const completeSignIn = useCallback(
    async (
      data,
      {
        enforceProfileCompletion = false,
        completionSource = null,
        respectPendingCompletionMarker = true,
      } = {}
    ) => {
      const nextMember = normalizeProfileOrganizationAliases(data?.member || data?.profile || null);
      let shouldEnforceCompletion = !!enforceProfileCompletion;
      if (!shouldEnforceCompletion && respectPendingCompletionMarker) {
        try {
          const marker = String((await AsyncStorage.getItem(GOOGLE_SIGNUP_COMPLETION_PENDING_KEY)) || "").trim();
          const currentMemberId = String(nextMember?.id || "").trim();
          shouldEnforceCompletion =
            !!marker && (marker === "pending" || !currentMemberId || marker === currentMemberId);
        } catch (_err) {
          shouldEnforceCompletion = false;
        }
      }

      await setSession(data);
      if (isStaffRole(nextMember?.role, nextMember)) {
        navigation.replace(resolveStaffHomeRoute(nextMember));
        return;
      }

      const hasChurch = !!(nextMember?.organizationId || nextMember?.churchId);
      if (!hasChurch) {
        navigation.replace("JoinChurch", {
          mode: "join",
          ...(shouldEnforceCompletion
            ? {
                requireProfileCompletion: true,
                profileCompletionSource: completionSource || "google_signin",
              }
            : {}),
        });
        return;
      }

      if (shouldEnforceCompletion) {
        const missingRequired = getMissingRequiredProfileKeys(nextMember);
        if (missingRequired.length) {
          navigation.replace("Profile", {
            requireCompletion: true,
            completionSource: completionSource || "google_signin",
            missingKeys: missingRequired,
          });
          return;
        }
      }

      navigation.replace(resolveMemberHomeRoute(nextMember));
    },
    [navigation, setSession]
  );

  const refreshBiometricAvailability = useCallback(async () => {
    const enabled = await getBiometricEnabled().catch(() => false);
    if (!enabled) {
      setBiometricReady(false);
      return;
    }
    const capability = await canUseBiometrics();
    setBiometricReady(!!capability?.ok);
  }, []);

  useEffect(() => {
    let cancelled = false;
    (async () => {
      try {
        const enabled = await getBiometricEnabled().catch(() => false);
        if (!enabled) {
          if (!cancelled) setBiometricReady(false);
          return;
        }
        const capability = await canUseBiometrics();
        if (!cancelled) setBiometricReady(!!capability?.ok);
      } catch (_err) {
        if (!cancelled) setBiometricReady(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    const unsubscribe = navigation.addListener("focus", () => {
      void refreshBiometricAvailability();
    });
    return unsubscribe;
  }, [navigation, refreshBiometricAvailability]);

  const onSubmit = async () => {
    try {
      setLoading(true);
      setError("");
      let data = null;
      try {
        data = await loginAdmin({ identifier, password });
      } catch (adminErr) {
        const shouldFallbackToMemberLogin =
          Number(adminErr?.status || 0) === 403 &&
          /admin login required/i.test(String(adminErr?.message || adminErr?.data?.error || ""));
        if (!shouldFallbackToMemberLogin) throw adminErr;
        data = await login({ identifier, password });
      }

      if (data?.requiresTwoFactor && data?.twoFactor?.challengeId) {
        setAdminTwoFactor(data.twoFactor);
        setAdminOtp("");
        setAdminOtpError("");
        return;
      }

      await completeSignIn(data);
    } catch (e) {
      if (e?.code === "EMAIL_VERIFICATION_REQUIRED") {
        navigation.replace("VerifyEmail", {
          identifier,
          email: e?.email || e?.data?.email,
          joinCode: null,
        });
        return;
      }
      setError(e?.message || "Login failed");
    } finally {
      setLoading(false);
    }
  };

  const onGoogleSubmit = async () => {
    try {
      setGoogleLoading(true);
      setError("");
      const idToken = await requestGoogleIdentityToken();
      const data = await authenticateGoogleMember({ mode: "login", idToken });
      await AsyncStorage.removeItem(GOOGLE_SIGNUP_COMPLETION_PENDING_KEY).catch(() => {});
      await completeSignIn(data, {
        enforceProfileCompletion: false,
        completionSource: "google_signin",
        respectPendingCompletionMarker: false,
      });
    } catch (e) {
      const message = e?.message || "Google sign-in failed";
      if (String(message).toLowerCase().includes("cancelled")) return;
      if (String(e?.code || "").toUpperCase() === "ACCOUNT_NOT_FOUND") {
        navigation.navigate("Register", {
          googleBootstrap: true,
          email: e?.email || e?.data?.email || "",
        });
        setError("No account found for this Google email. Use Sign up with Google first.");
        return;
      }
      setError(message);
    } finally {
      setGoogleLoading(false);
    }
  };

  const onBiometricUnlock = async () => {
    try {
      setBiometricUnlocking(true);
      setError("");
      const token = await loadSessionToken();
      if (!token) {
        throw new Error("No saved biometric session found. Sign in once with password, then enable biometric unlock in Profile.");
      }
      const me = await getProfile();
      const member = normalizeProfileOrganizationAliases(me?.member || me?.profile || me || null);
      await completeSignIn({ token, member });
    } catch (e) {
      setError(e?.message || "Biometric unlock failed");
    } finally {
      setBiometricUnlocking(false);
    }
  };

  const onForgotPassword = () => {
    navigation.navigate("PasswordReset", { identifier });
  };

  const closeAdminOtp = () => {
    setAdminTwoFactor(null);
    setAdminOtp("");
    setAdminOtpError("");
    setAdminOtpLoading(false);
  };

  const resendAdminOtp = async () => {
    try {
      setAdminOtpLoading(true);
      setAdminOtpError("");
      const data = await loginAdmin({ identifier, password });
      if (data?.requiresTwoFactor && data?.twoFactor?.challengeId) {
        setAdminTwoFactor(data.twoFactor);
        setAdminOtp("");
        return;
      }
      await completeSignIn(data);
    } catch (e) {
      setAdminOtpError(e?.message || "Failed to resend code");
    } finally {
      setAdminOtpLoading(false);
    }
  };

  const verifyAdminOtp = async () => {
    try {
      const challengeId = adminTwoFactor?.challengeId;
      if (!challengeId) throw new Error("Missing sign-in challenge. Please try again.");

      const code = String(adminOtp || "").trim();
      if (!code) throw new Error("Enter the 6-digit code.");

      setAdminOtpLoading(true);
      setAdminOtpError("");
      const data = await verifyAdminTwoFactor({ challengeId, code });
      closeAdminOtp();
      await completeSignIn(data);
    } catch (e) {
      setAdminOtpError(e?.message || "Could not verify code");
    } finally {
      setAdminOtpLoading(false);
    }
  };

  const modeHintTitle = "One sign in";
  const modeHintText = "Use the same login for members and church team. If required, we’ll prompt for a code.";

  return (
    <Screen
      contentContainerStyle={{
        flexGrow: 1,
        justifyContent: "flex-start",
        // Keep this screen compact so the mode hint + CTA is visible without scrolling.
        paddingVertical: spacing.md,
        gap: spacing.md,
      }}
      footerContainerStyle={{ paddingVertical: spacing.md }}
      footer={
        <View style={{ gap: spacing.sm }}>
          <View style={{ gap: 2 }}>
            <Text style={{ color: palette.text, fontWeight: "700" }}>{modeHintTitle}</Text>
            <Text style={{ color: palette.muted, fontSize: typography.small }}>{modeHintText}</Text>
          </View>
          <PrimaryButton
            label={loading ? "Signing in..." : "Sign In"}
            onPress={onSubmit}
            disabled={!identifier || !password || loading || googleLoading || biometricUnlocking}
          />
          {biometricReady ? (
            <>
              <PrimaryButton
                label={biometricUnlocking ? "Unlocking..." : "Unlock with biometrics"}
                variant="secondary"
                onPress={onBiometricUnlock}
                disabled={loading || googleLoading || biometricUnlocking}
              />
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Face ID, Touch ID, or fingerprint can unlock your saved session here.
              </Text>
            </>
          ) : null}
          {GOOGLE_AUTH_ENABLED ? (
            <PrimaryButton
              label={googleLoading ? "Signing in with Google..." : "Continue with Google"}
              variant="secondary"
              onPress={onGoogleSubmit}
              disabled={loading || googleLoading || biometricUnlocking}
            />
          ) : null}
          <LinkButton label="Create an account" onPress={() => navigation.navigate("Register")} />
        </View>
      }
    >
      <View style={{ marginTop: -10, gap: spacing.md }}>
        <BrandHeader />
        <SectionTitle
          title="Welcome back"
          subtitle="Sign in with phone or email."
          align="center"
        />
      </View>
      <Card style={{ gap: spacing.md }}>
        <TextField
          label="Phone or email"
          value={identifier}
          onChangeText={setIdentifier}
          placeholder="0712345678 or you@example.com"
        />
        <TextField label="Password" value={password} onChangeText={setPassword} placeholder="Enter your password" secureTextEntry />
        <LinkButton label="Forgot password?" align="left" onPress={onForgotPassword} />
      </Card>
      <ErrorBanner message={error} />

      <Modal transparent animationType="fade" visible={!!adminTwoFactor?.challengeId} onRequestClose={closeAdminOtp}>
        <View
          style={{
            flex: 1,
            backgroundColor: "rgba(0,0,0,0.55)",
            justifyContent: "center",
            padding: spacing.lg,
          }}
        >
          <Card style={{ gap: spacing.md }}>
            <View style={{ gap: 6 }}>
              <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Enter verification code</Text>
              <Text style={{ color: palette.muted }}>
                We sent a 6-digit sign-in code to your email{adminTwoFactor?.emailMasked ? ` (${adminTwoFactor.emailMasked})` : ""}.
              </Text>
            </View>
            <TextField
              label="Code"
              value={adminOtp}
              onChangeText={setAdminOtp}
              placeholder="123456"
              keyboardType="number-pad"
            />
            <ErrorBanner message={adminOtpError} />
            <View style={{ gap: spacing.sm }}>
              <PrimaryButton
                label={adminOtpLoading ? "Verifying..." : "Verify and sign in"}
                onPress={verifyAdminOtp}
                disabled={adminOtpLoading || !adminOtp.trim()}
              />
              <PrimaryButton label="Resend code" variant="secondary" onPress={resendAdminOtp} disabled={adminOtpLoading} />
              <PrimaryButton label="Cancel" variant="ghost" onPress={closeAdminOtp} disabled={adminOtpLoading} />
            </View>
          </Card>
        </View>
      </Modal>
    </Screen>
  );
}

function PasswordResetScreen({ navigation, route }) {
  const { palette, spacing } = useTheme();

  const [step, setStep] = useState("request"); // request -> confirm
  const [identifier, setIdentifier] = useState(String(route?.params?.identifier || "").trim());
  const [code, setCode] = useState("");
  const [newPassword, setNewPassword] = useState("");
  const [newPasswordConfirm, setNewPasswordConfirm] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [status, setStatus] = useState("");

  const onRequest = async () => {
    try {
      setLoading(true);
      setError("");
      setStatus("");
      await requestPasswordReset({ identifier });
      setStatus("If the account exists, we sent a reset code to the email on file.");
      setStep("confirm");
    } catch (e) {
      setError(e?.message || "Failed to request password reset");
    } finally {
      setLoading(false);
    }
  };

  const onConfirm = async () => {
    try {
      setLoading(true);
      setError("");
      setStatus("");
      await confirmPasswordReset({
        identifier,
        code,
        newPassword,
        newPasswordConfirm,
      });
      Alert.alert("Password updated", "You can now sign in with your new password.", [
        {
          text: "OK",
          onPress: () => navigation.replace("Login"),
        },
      ]);
    } catch (e) {
      setError(e?.message || "Failed to reset password");
    } finally {
      setLoading(false);
    }
  };

  return (
    <Screen
      disableScroll
      contentContainerStyle={{
        flexGrow: 1,
        justifyContent: "center",
        gap: spacing.lg,
      }}
      footer={
        <View style={{ gap: spacing.sm }}>
          {step === "request" ? (
            <PrimaryButton label={loading ? "Sending..." : "Send reset code"} onPress={onRequest} disabled={!identifier || loading} />
          ) : (
            <PrimaryButton
              label={loading ? "Updating..." : "Reset password"}
              onPress={onConfirm}
              disabled={!identifier || !code || !newPassword || !newPasswordConfirm || loading}
            />
          )}
          <LinkButton label="Back to sign in" onPress={() => navigation.replace("Login")} />
        </View>
      }
    >
      <View style={{ marginTop: -10, gap: spacing.md }}>
        <BrandHeader />
        <SectionTitle
          title="Reset password"
          subtitle={
            step === "request"
              ? "We’ll email you a code to reset your password."
              : "Enter the code from your email and choose a new password."
          }
          align="center"
        />
      </View>

      <Card style={{ gap: spacing.md }}>
        <TextField
          label="Phone or email"
          value={identifier}
          onChangeText={setIdentifier}
          placeholder="0712345678 or you@example.com"
          editable={!loading}
        />

        {step === "confirm" ? (
          <>
            <TextField label="Reset code" value={code} onChangeText={setCode} placeholder="6-digit code" editable={!loading} />
            <TextField
              label="New password"
              value={newPassword}
              onChangeText={setNewPassword}
              placeholder="Enter a new password"
              secureTextEntry
              editable={!loading}
            />
            <TextField
              label="Confirm new password"
              value={newPasswordConfirm}
              onChangeText={setNewPasswordConfirm}
              placeholder="Confirm your new password"
              secureTextEntry
              editable={!loading}
            />
            <LinkButton
              label={loading ? "Resend disabled..." : "Resend code"}
              align="left"
              onPress={onRequest}
              disabled={loading || !identifier}
            />
          </>
        ) : null}
      </Card>

      {status ? (
        <Card style={{ backgroundColor: palette.focus, borderColor: palette.border }}>
          <Text style={{ color: palette.muted }}>{status}</Text>
        </Card>
      ) : null}

      <ErrorBanner message={error} />

    </Screen>
  );
}

function RegisterScreen({ navigation, route }) {
  const { spacing, palette, typography } = useTheme();
  const { setSession, setProfile, refreshProfile } = useContext(AuthContext);
  const [registrationMode, setRegistrationMode] = useState("existing");
  const [firstName, setFirstName] = useState("");
  const [lastName, setLastName] = useState("");
  const [birthDate, setBirthDate] = useState("");
  const [phone, setPhone] = useState("");
  const [email, setEmail] = useState("");
  const [confirmEmail, setConfirmEmail] = useState("");
  const [password, setPassword] = useState("");
  const [joinCode, setJoinCode] = useState("");
  const [addressLine1, setAddressLine1] = useState("");
  const [addressLine2, setAddressLine2] = useState("");
  const [suburb, setSuburb] = useState("");
  const [city, setCity] = useState("");
  const [province, setProvince] = useState("");
  const [postalCode, setPostalCode] = useState("");
  const [country, setCountry] = useState("");
  const [alternatePhone, setAlternatePhone] = useState("");
  const [whatsappNumber, setWhatsappNumber] = useState("");
  const [occupation, setOccupation] = useState("");
  const [baptismStatus, setBaptismStatus] = useState("UNKNOWN");
  const [emergencyContactName, setEmergencyContactName] = useState("");
  const [emergencyContactPhone, setEmergencyContactPhone] = useState("");
  const [emergencyContactRelation, setEmergencyContactRelation] = useState("");
  const [churchQuery, setChurchQuery] = useState("");
  const [churchMatches, setChurchMatches] = useState([]);
  const [churchSearching, setChurchSearching] = useState(false);
  const [acceptTerms, setAcceptTerms] = useState(false);
  const [acceptCookies, setAcceptCookies] = useState(false);
  const [loading, setLoading] = useState(false);
  const [googleLoading, setGoogleLoading] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    const bootstrap = route?.params?.googleBootstrap === true;
    const prefillEmail = String(route?.params?.email || "").trim();
    if (bootstrap && prefillEmail) {
      setEmail(prefillEmail);
      setConfirmEmail(prefillEmail);
    }
    if (bootstrap) {
      setError("Complete Sign up with Google to create a new account.");
    }
  }, [route?.params?.email, route?.params?.googleBootstrap]);

  useEffect(() => {
    let cancelled = false;
    const q = String(churchQuery || "").trim();
    if (q.length < 2) {
      setChurchMatches([]);
      return;
    }
    const t = setTimeout(async () => {
      try {
        setChurchSearching(true);
        const res = await searchChurchesPublic(q, { limit: 10 });
        const list = res?.churches || res?.data?.churches || [];
        if (!cancelled) setChurchMatches(Array.isArray(list) ? list : []);
      } catch (_e) {
        if (!cancelled) setChurchMatches([]);
      } finally {
        if (!cancelled) setChurchSearching(false);
      }
    }, 450);
    return () => {
      cancelled = true;
      clearTimeout(t);
    };
  }, [churchQuery]);

  const isExistingProfileMode = registrationMode === "existing";
  const normalizedEmailInput = String(email || "").trim().toLowerCase();
  const normalizedConfirmEmailInput = String(confirmEmail || "").trim().toLowerCase();
  const hasManualCoreFields =
    String(phone || "").trim().length > 0 &&
    normalizedEmailInput.length > 0 &&
    normalizedConfirmEmailInput.length > 0 &&
    normalizedEmailInput === normalizedConfirmEmailInput &&
    String(password || "").trim().length > 0 &&
    String(joinCode || "").trim().length > 0;
  const hasManualFullProfileFields =
    isExistingProfileMode ||
    (String(firstName || "").trim().length > 0 &&
      String(lastName || "").trim().length > 0 &&
      !!normalizeBirthDateInput(birthDate) &&
      String(addressLine1 || "").trim().length > 0 &&
      String(suburb || "").trim().length > 0 &&
      String(city || "").trim().length > 0 &&
      String(province || "").trim().length > 0 &&
      String(postalCode || "").trim().length > 0 &&
      String(country || "").trim().length > 0 &&
      String(occupation || "").trim().length > 0 &&
      String(emergencyContactName || "").trim().length > 0 &&
      String(emergencyContactPhone || "").trim().length > 0 &&
      String(emergencyContactRelation || "").trim().length > 0);
  const termsStepUnlocked = hasManualCoreFields && hasManualFullProfileFields;

  const buildRegisterPayload = ({ requireManualCredentials = true } = {}) => {
    const optionalValue = (value) => {
      const normalized = String(value || "").trim();
      return normalized || undefined;
    };
    const requiredValue = (value) => String(value || "").trim();
    const normalizedEmail = String(email || "").trim().toLowerCase();
    const normalizedConfirmEmail = String(confirmEmail || "").trim().toLowerCase();
    const requestedJoinCode = String(joinCode || "").trim().toUpperCase();
    const normalizedBirthDate = normalizeBirthDateInput(birthDate);
    const normalizedPhone = requiredValue(phone);
    const requiredFirstName = requiredValue(firstName);
    const requiredLastName = requiredValue(lastName);
    const fullName = combineNameParts(requiredFirstName, requiredLastName);
    const requiredAddressLine1 = requiredValue(addressLine1);
    const requiredSuburb = requiredValue(suburb);
    const requiredCity = requiredValue(city);
    const requiredProvince = requiredValue(province);
    const requiredPostalCode = requiredValue(postalCode);
    const requiredCountry = requiredValue(country);
    const requiredOccupation = requiredValue(occupation);
    const requiredEmergencyContactName = requiredValue(emergencyContactName);
    const requiredEmergencyContactPhone = requiredValue(emergencyContactPhone);
    const requiredEmergencyContactRelation = requiredValue(emergencyContactRelation);
    const normalizedBaptismStatus = normalizeBaptismStatus(baptismStatus, "UNKNOWN");
    const normalizedWhatsappNumber = requiredValue(whatsappNumber) || normalizedPhone;
    const isGoogleFlow = !requireManualCredentials;

    if (requireManualCredentials) {
      if (!normalizedEmail) {
        setError("Email is required");
        return null;
      }
      if (!normalizedConfirmEmail || normalizedEmail !== normalizedConfirmEmail) {
        setError("Email addresses do not match");
        return null;
      }
      if (!String(password || "").trim()) {
        setError("Password is required");
        return null;
      }
    }

    if (!normalizedPhone && !isGoogleFlow) {
      setError("Mobile number is required.");
      return null;
    }
    if (!requestedJoinCode && !isGoogleFlow) {
      setError("Join code is required");
      return null;
    }
    const requireFullProfileFields = !isExistingProfileMode && requireManualCredentials;
    if (!isExistingProfileMode) {
      if (requireManualCredentials && !requiredFirstName) {
        setError("Name is required");
        return null;
      }
      if (requireManualCredentials && !requiredLastName) {
        setError("Surname is required");
        return null;
      }
      if (requireManualCredentials && !normalizedBirthDate) {
        setError("Date of birth is required (DD-MM-YYYY)");
        return null;
      }
      if (requireFullProfileFields) {
        if (!requiredAddressLine1) {
          setError("Address line 1 is required");
          return null;
        }
        if (!requiredSuburb) {
          setError("Suburb is required");
          return null;
        }
        if (!requiredCity) {
          setError("City is required");
          return null;
        }
        if (!requiredProvince) {
          setError("Province is required");
          return null;
        }
        if (!requiredPostalCode) {
          setError("Postal code is required");
          return null;
        }
        if (!requiredCountry) {
          setError("Country is required");
          return null;
        }
        if (!requiredOccupation) {
          setError("Occupation is required");
          return null;
        }
        if (!requiredEmergencyContactName) {
          setError("Emergency contact name is required");
          return null;
        }
        if (!requiredEmergencyContactPhone) {
          setError("Emergency contact phone is required");
          return null;
        }
        if (!requiredEmergencyContactRelation) {
          setError("Emergency contact relationship is required");
          return null;
        }
      }
    }

    if (requireManualCredentials) {
      if (!acceptTerms || !acceptCookies) {
        setError("Final step: accept Terms and Privacy at the end of the form.");
        return null;
      }
    }

    return {
      normalizedEmail,
      normalizedConfirmEmail,
      normalizedBirthDate,
      requestedJoinCode,
      payload: {
        fullName: optionalValue(fullName),
        dateOfBirth: normalizedBirthDate || undefined,
        phone: normalizedPhone || undefined,
        joinCode: requestedJoinCode || undefined,
        acceptTerms: acceptTerms ? true : undefined,
        acceptCookies: acceptCookies ? true : undefined,
        addressLine1: requireFullProfileFields ? requiredAddressLine1 : optionalValue(addressLine1),
        addressLine2: optionalValue(addressLine2),
        suburb: requireFullProfileFields ? requiredSuburb : optionalValue(suburb),
        city: requireFullProfileFields ? requiredCity : optionalValue(city),
        province: requireFullProfileFields ? requiredProvince : optionalValue(province),
        postalCode: requireFullProfileFields ? requiredPostalCode : optionalValue(postalCode),
        country: requireFullProfileFields ? requiredCountry : optionalValue(country),
        alternatePhone: optionalValue(alternatePhone),
        whatsappNumber: optionalValue(normalizedWhatsappNumber),
        occupation: requireFullProfileFields ? requiredOccupation : optionalValue(occupation),
        baptismStatus: !isExistingProfileMode ? normalizedBaptismStatus : undefined,
        emergencyContactName: requireFullProfileFields ? requiredEmergencyContactName : optionalValue(emergencyContactName),
        emergencyContactPhone: requireFullProfileFields ? requiredEmergencyContactPhone : optionalValue(emergencyContactPhone),
        emergencyContactRelation: requireFullProfileFields
          ? requiredEmergencyContactRelation
          : optionalValue(emergencyContactRelation),
      },
    };
  };

  const onSubmit = async () => {
    const registerInput = buildRegisterPayload({ requireManualCredentials: true });
    if (!registerInput) return;

    const { normalizedEmail, normalizedConfirmEmail, requestedJoinCode, payload } = registerInput;

    try {
      setLoading(true);
      setError("");
      const data = await registerMember({
        ...payload,
        email: normalizedEmail,
        emailConfirm: normalizedConfirmEmail,
        password,
      });

      // Member registration requires email verification before issuing a JWT.
      if (data?.verificationRequired && !data?.token) {
        navigation.replace("VerifyEmail", {
          identifier: payload.phone || normalizedEmail,
          email: normalizedEmail,
          joinCode: requestedJoinCode || null,
        });
        return;
      }

      await setSession(data);
      if (requestedJoinCode) {
        try {
          const res = await joinChurch(requestedJoinCode);
          if (res?.token) await setSession(res);
          else if (res?.member) setProfile(res.member);
          await refreshProfile();
          navigation.replace("ChurchLife");
          return;
        } catch (_e) {
          // Account exists; let them finish joining on the join screen with the code prefilled.
          navigation.replace("JoinChurch", { joinCode: requestedJoinCode, mode: "join" });
          return;
        }
      }
      navigation.replace("JoinChurch", { mode: "join" });
    } catch (e) {
      setError(e?.message || "Registration failed");
    } finally {
      setLoading(false);
    }
  };

  const onGoogleRegister = async () => {
    const registerInput = buildRegisterPayload({ requireManualCredentials: false });
    if (!registerInput) return;

    const { payload } = registerInput;
    try {
      setGoogleLoading(true);
      setError("");
      const idToken = await requestGoogleIdentityToken();
      const data = await authenticateGoogleMember({
        mode: "register",
        idToken,
        ...payload,
      });
      const nextProfile = normalizeProfileOrganizationAliases(data?.member || data?.profile || null);
      if (data?.existingAccount === true) {
        await setSession(null);
        navigation.replace("Login", {
          identifier: String(nextProfile?.email || email || "").trim(),
          googleNotice: "This Google account already exists. Use Sign in with Google.",
        });
        return;
      }
      const hasChurch = !!(nextProfile?.organizationId || nextProfile?.churchId);
      const missingRequired = getMissingRequiredProfileKeys(nextProfile);
      if (missingRequired.length) {
        await AsyncStorage.setItem(
          GOOGLE_SIGNUP_COMPLETION_PENDING_KEY,
          String(nextProfile?.id || "pending")
        );
      } else {
        await AsyncStorage.removeItem(GOOGLE_SIGNUP_COMPLETION_PENDING_KEY);
      }
      await setSession(data);
      if (!hasChurch) {
        navigation.replace("JoinChurch", {
          mode: "join",
          requireProfileCompletion: true,
          profileCompletionSource: "google_signup",
        });
        return;
      }
      if (missingRequired.length) {
        navigation.replace("Profile", {
          requireCompletion: true,
          completionSource: "google_signup",
          missingKeys: missingRequired,
        });
        return;
      }
      navigation.replace(resolveMemberHomeRoute(nextProfile));
    } catch (e) {
      const message = e?.message || "Google sign-up failed";
      if (String(message).toLowerCase().includes("cancelled")) return;
      if (String(e?.code || "").toUpperCase() === "ACCOUNT_EXISTS") {
        navigation.replace("Login", {
          identifier: String(email || "").trim(),
          googleNotice: "This Google account already exists. Use Sign in with Google.",
        });
        return;
      }
      setError(message);
    } finally {
      setGoogleLoading(false);
    }
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton
            label={loading ? "Creating..." : "Create account"}
            onPress={onSubmit}
            disabled={
              !phone ||
              !email ||
              !confirmEmail ||
              !password ||
              !String(joinCode || "").trim() ||
              (!isExistingProfileMode &&
                (!String(firstName || "").trim() ||
                  !String(lastName || "").trim() ||
                  !normalizeBirthDateInput(birthDate) ||
                  !String(addressLine1 || "").trim() ||
                  !String(suburb || "").trim() ||
                  !String(city || "").trim() ||
                  !String(province || "").trim() ||
                  !String(postalCode || "").trim() ||
                  !String(country || "").trim() ||
                  !String(occupation || "").trim() ||
                  !String(emergencyContactName || "").trim() ||
                  !String(emergencyContactPhone || "").trim() ||
                  !String(emergencyContactRelation || "").trim())) ||
              !acceptTerms ||
              !acceptCookies ||
              loading ||
              googleLoading
            }
          />
          {GOOGLE_AUTH_ENABLED ? (
            <PrimaryButton
              label={googleLoading ? "Creating with Google..." : "Sign up with Google"}
              variant="secondary"
              onPress={onGoogleRegister}
              disabled={
                loading ||
                googleLoading
              }
            />
          ) : null}
        </View>
      }
    >
      <BrandHeader />
      <SectionTitle title="Create account" subtitle="We’ll keep your details safe." />
      <ErrorBanner message={error} />
      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>How do you want to register?</Text>
        <ChoicePillRow
          options={[
            { value: "existing", label: "I already gave details" },
            { value: "full", label: "Full new registration" },
          ]}
          value={registrationMode}
          onChange={(next) => setRegistrationMode(String(next || "existing"))}
        />
        <Text style={{ color: palette.muted }}>
          {isExistingProfileMode
            ? "Use this if your church already captured your details. You only set password, then verify email."
            : "Use full registration when your details are not yet in church CRM."}
        </Text>
      </Card>
      <Card style={{ gap: spacing.md }}>
        {!isExistingProfileMode ? (
          <>
            <TextField label="Name" value={firstName} onChangeText={setFirstName} placeholder="e.g. Thandi" />
            <TextField label="Surname" value={lastName} onChangeText={setLastName} placeholder="e.g. Dlamini" />
            <TextField
              label="Date of birth"
              value={birthDate}
              onChangeText={setBirthDate}
              placeholder="DD-MM-YYYY"
              keyboardType="numbers-and-punctuation"
              helper="Required for manual sign-up. Optional when using Google."
            />
          </>
        ) : null}
        <TextField
          label="Mobile number"
          value={phone}
          onChangeText={setPhone}
          placeholder="e.g. 0712345678"
          keyboardType="phone-pad"
          helper="Required for manual sign-up. Optional when using Google."
        />
        <TextField label="Email" value={email} onChangeText={setEmail} placeholder="you@example.com" keyboardType="email-address" />
        <TextField
          label="Confirm email"
          value={confirmEmail}
          onChangeText={setConfirmEmail}
          placeholder="re-enter your email"
          keyboardType="email-address"
        />
        <TextField label="Password" value={password} onChangeText={setPassword} placeholder="••••••" secureTextEntry />
      </Card>

      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>
          Join your church
        </Text>
        <Text style={{ color: palette.muted }}>
          Manual sign-up requires a join code. Google sign-up can skip this and link church later.
        </Text>

        <TextField
          label="Join code"
          value={joinCode}
          onChangeText={(value) => setJoinCode(String(value || "").toUpperCase())}
          placeholder="e.g. GCCOC-1234"
          autoCapitalize="characters"
        />

        <TextField
          label="Search church name"
          value={churchQuery}
          onChangeText={setChurchQuery}
          placeholder="Start typing your church name..."
        />

        {churchSearching ? <Text style={{ color: palette.muted, fontSize: typography.small }}>Searching…</Text> : null}
        {churchMatches?.length ? (
          <View style={{ gap: spacing.xs }}>
            {churchMatches.map((c) => (
              <Pressable
                key={c.id || c.joinCode || c.name}
                onPress={() => {
                  setJoinCode(String(c.joinCode || "").toUpperCase());
                  setChurchQuery(String(c.name || ""));
                  setChurchMatches([]);
                }}
                style={{
                  paddingVertical: spacing.sm,
                  paddingHorizontal: spacing.md,
                  borderRadius: 12,
                  borderWidth: 1,
                  borderColor: palette.border,
                  backgroundColor: palette.focus,
                }}
              >
                <Text style={{ color: palette.text, fontWeight: "700" }}>{c.name}</Text>
                <Text style={{ color: palette.muted, marginTop: 2 }}>{String(c.joinCode || "").toUpperCase()}</Text>
              </Pressable>
            ))}
          </View>
        ) : null}
      </Card>

      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>
          {isExistingProfileMode ? "Profile details (optional)" : "Profile details (required)"}
        </Text>
        <Text style={{ color: palette.muted }}>
          {isExistingProfileMode
            ? "If church staff already captured your details, you can leave this section blank."
            : "Complete these details now so your church CRM is fully populated from day one."}
        </Text>
        <TextField
          label={`Address line 1${isExistingProfileMode ? "" : " (required)"}`}
          value={addressLine1}
          onChangeText={setAddressLine1}
          placeholder="Street and number"
        />
        <TextField label="Address line 2" value={addressLine2} onChangeText={setAddressLine2} placeholder="Apartment, unit, building" />
        <TextField label={`Suburb${isExistingProfileMode ? "" : " (required)"}`} value={suburb} onChangeText={setSuburb} placeholder="e.g. Morningside" />
        <TextField label={`City${isExistingProfileMode ? "" : " (required)"}`} value={city} onChangeText={setCity} placeholder="e.g. Johannesburg" />
        <TextField label={`Province${isExistingProfileMode ? "" : " (required)"}`} value={province} onChangeText={setProvince} placeholder="e.g. Gauteng" />
        <TextField
          label={`Postal code${isExistingProfileMode ? "" : " (required)"}`}
          value={postalCode}
          onChangeText={setPostalCode}
          placeholder="e.g. 2000"
          keyboardType="numbers-and-punctuation"
        />
        <TextField label={`Country${isExistingProfileMode ? "" : " (required)"}`} value={country} onChangeText={setCountry} placeholder="e.g. South Africa" />
        <TextField
          label={`Emergency contact name${isExistingProfileMode ? "" : " (required)"}`}
          value={emergencyContactName}
          onChangeText={setEmergencyContactName}
          placeholder="e.g. Nomusa Dlamini"
        />
        <TextField
          label={`Emergency contact phone${isExistingProfileMode ? "" : " (required)"}`}
          value={emergencyContactPhone}
          onChangeText={setEmergencyContactPhone}
          placeholder="e.g. 0712345678"
          keyboardType="phone-pad"
        />
        <TextField
          label={`Emergency contact relationship${isExistingProfileMode ? "" : " (required)"}`}
          value={emergencyContactRelation}
          onChangeText={setEmergencyContactRelation}
          placeholder="e.g. Sister"
        />
        <TextField
          label="WhatsApp number"
          value={whatsappNumber}
          onChangeText={setWhatsappNumber}
          placeholder="Defaults to mobile number if empty"
          keyboardType="phone-pad"
        />
        <TextField
          label="Alternate phone"
          value={alternatePhone}
          onChangeText={setAlternatePhone}
          placeholder="Optional"
          keyboardType="phone-pad"
        />
        <TextField label={`Occupation${isExistingProfileMode ? "" : " (required)"}`} value={occupation} onChangeText={setOccupation} placeholder="e.g. Teacher" />
        {!isExistingProfileMode ? (
          <View style={{ gap: spacing.xs }}>
            <Text style={{ color: palette.muted, fontSize: typography.small, fontWeight: "700" }}>Have you been baptized?</Text>
            <ChoicePillRow
              options={BAPTISM_STATUS_OPTIONS}
              value={baptismStatus}
              onChange={(next) => setBaptismStatus(normalizeBaptismStatus(next, "UNKNOWN"))}
            />
            <Text style={{ color: palette.muted }}>
              This helps your church keep discipleship records up to date in CRM.
            </Text>
          </View>
        ) : null}
      </Card>

      <Card style={{ gap: spacing.sm }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Terms & Conditions</Text>
        <Text style={{ color: palette.muted }}>
          To create an account, you must agree to the Terms, Privacy, and cookie consent.
        </Text>
        {!termsStepUnlocked ? (
          <Text style={{ color: palette.muted }}>
            For manual sign-up, complete required details above first, then accept terms as the final step.
          </Text>
        ) : null}
        <Text style={{ color: palette.muted }}>
          Google sign-up can continue first; you will still confirm consent in final profile completion.
        </Text>
        <Pressable
          onPress={() => Linking.openURL("https://churpay.com/legal/terms")}
          style={({ pressed }) => ({
            paddingVertical: spacing.sm,
            opacity: pressed ? 0.7 : 1,
          })}
        >
          <Text style={{ color: palette.primary, fontWeight: "800" }}>View Terms and Conditions</Text>
        </Pressable>
        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
          <Text style={{ color: palette.text, flex: 1 }}>
            I agree to the Terms and Conditions
          </Text>
          <Switch value={acceptTerms} onValueChange={(value) => setAcceptTerms(!!value)} />
        </View>
        <Pressable
          onPress={() => Linking.openURL("https://churpay.com/legal/privacy")}
          style={({ pressed }) => ({
            paddingVertical: spacing.sm,
            opacity: pressed ? 0.7 : 1,
          })}
        >
          <Text style={{ color: palette.primary, fontWeight: "800" }}>View Privacy Policy</Text>
        </Pressable>
        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
          <Text style={{ color: palette.text, flex: 1 }}>
            I agree to cookie consent and the Privacy Policy
          </Text>
          <Switch value={acceptCookies} onValueChange={(value) => setAcceptCookies(!!value)} />
        </View>
      </Card>
    </Screen>
  );
}

function VerifyEmailScreen({ navigation, route }) {
  const { spacing, palette, typography } = useTheme();
  const { setSession, setProfile, refreshProfile } = useContext(AuthContext);

  const identifier = String(route?.params?.identifier || "").trim();
  const email = String(route?.params?.email || "").trim().toLowerCase();
  const joinCode = route?.params?.joinCode ? String(route.params.joinCode).trim().toUpperCase() : "";

  const [code, setCode] = useState("");
  const [loading, setLoading] = useState(false);
  const [resending, setResending] = useState(false);
  const [error, setError] = useState("");
  const [info, setInfo] = useState("");

  const onVerify = async () => {
    const cleaned = String(code || "").replace(/\s+/g, "");
    if (!cleaned) {
      setError("Enter the 6-digit code from your email.");
      return;
    }

    try {
      setLoading(true);
      setError("");
      setInfo("");
      const data = await verifyMemberEmail({
        identifier: identifier || undefined,
        email: email || undefined,
        code: cleaned,
      });
      await setSession(data); // should include token now

      const requestedJoinCode = joinCode;
      if (requestedJoinCode) {
        try {
          const res = await joinChurch(requestedJoinCode);
          if (res?.token) await setSession(res);
          else if (res?.member) setProfile(res.member);
          await refreshProfile();
          navigation.replace("ChurchLife");
          return;
        } catch (_e) {
          navigation.replace("JoinChurch", { joinCode: requestedJoinCode, mode: "join" });
          return;
        }
      }

      // If they already belong to a church, go home. Otherwise ask them to join.
      const next = resolveMemberHomeRoute(normalizeProfileOrganizationAliases(data?.member || data?.profile || null));
      navigation.replace(next, { mode: "join" });
    } catch (e) {
      setError(e?.message || "Verification failed");
    } finally {
      setLoading(false);
    }
  };

  const onResend = async () => {
    try {
      setResending(true);
      setError("");
      setInfo("");
      const res = await resendMemberVerification({
        identifier: identifier || undefined,
        email: email || undefined,
      });
      const expiresAt = res?.data?.expiresAt || res?.expiresAt;
      setInfo(expiresAt ? `Verification code sent. Expires at ${String(expiresAt)}.` : "Verification code sent. Check your email.");
    } catch (e) {
      setError(e?.message || "Could not resend code");
    } finally {
      setResending(false);
    }
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label={loading ? "Verifying..." : "Verify email"} onPress={onVerify} disabled={!code || loading} />
          <PrimaryButton label={resending ? "Resending..." : "Resend code"} variant="secondary" onPress={onResend} disabled={resending || loading} />
          <PrimaryButton label="Back to login" variant="ghost" onPress={() => navigation.replace("Login", { mode: "member" })} />
        </View>
      }
    >
      <BrandHeader />
      <SectionTitle title="Verify your email" subtitle="Enter the 6-digit code we sent to your email address." />

      <Card style={{ gap: spacing.md }}>
        <View style={{ gap: spacing.xs }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Verification</Text>
          <Text style={{ color: palette.muted, fontSize: typography.small }}>
            {email ? `Email: ${email}` : "Check your email for a 6-digit code."}
          </Text>
        </View>
        <TextField
          label="6-digit code"
          value={code}
          onChangeText={setCode}
          placeholder="123456"
          keyboardType="number-pad"
        />
        {info ? (
          <Card style={{ borderColor: palette.primary, backgroundColor: palette.focus }}>
            <Text style={{ color: palette.primary, fontWeight: "700" }}>Sent</Text>
            <Text style={{ color: palette.muted, marginTop: spacing.xs }}>{info}</Text>
          </Card>
        ) : null}
      </Card>

      <ErrorBanner message={error} />

    </Screen>
  );
}

function JoinChurchScreen({ navigation, route }) {
  const { spacing, palette, typography } = useTheme();
  const { profile, refreshProfile, setProfile, setSession, token, logout } = useContext(AuthContext);
  const [joinCode, setJoinCode] = useState("");
  const [churchQuery, setChurchQuery] = useState("");
  const [churchMatches, setChurchMatches] = useState([]);
  const [churchSearching, setChurchSearching] = useState(false);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const isSwitchMode = route?.params?.mode === "switch";
  const requireProfileCompletion = route?.params?.requireProfileCompletion === true;

  useEffect(() => {
    const prefill = route?.params?.joinCode;
    if (prefill) setJoinCode(String(prefill));
  }, [route?.params?.joinCode]);

  useEffect(() => {
    let cancelled = false;
    const q = String(churchQuery || "").trim();
    if (q.length < 2) {
      setChurchMatches([]);
      return;
    }
    const t = setTimeout(async () => {
      try {
        setChurchSearching(true);
        const res = await searchChurchesPublic(q, { limit: 10 });
        const list = res?.churches || res?.data?.churches || [];
        if (!cancelled) setChurchMatches(Array.isArray(list) ? list : []);
      } catch (_e) {
        if (!cancelled) setChurchMatches([]);
      } finally {
        if (!cancelled) setChurchSearching(false);
      }
    }, 450);
    return () => {
      cancelled = true;
      clearTimeout(t);
    };
  }, [churchQuery]);

  useEffect(() => {
    if (!token) navigation.replace("Welcome");
    if (isStaffRole(profile?.role, profile)) navigation.replace(resolveStaffHomeRoute(profile));
    if ((profile?.organizationId || profile?.churchId) && !isSwitchMode) {
      if (requireProfileCompletion) {
        const missingRequired = getMissingRequiredProfileKeys(profile);
        if (missingRequired.length) {
          navigation.replace("Profile", {
            requireCompletion: true,
            completionSource: route?.params?.profileCompletionSource || "google_signup",
            missingKeys: missingRequired,
          });
          return;
        }
      }
      navigation.replace(resolveMemberHomeRoute(nextProfile));
    }
  }, [
    isSwitchMode,
    navigation,
    profile,
    profile?.organizationId || profile?.churchId,
    profile?.role,
    requireProfileCompletion,
    route?.params?.profileCompletionSource,
    token,
  ]);

  const onSubmit = async () => {
    const requestedJoinCode = String(joinCode || "").trim().toUpperCase();
    if (!requestedJoinCode) {
      setError("Join code is required");
      return;
    }
    try {
      setLoading(true);
      setError("");
      const res = await joinChurch(requestedJoinCode);
      if (res?.token) await setSession(res);
      else if (res?.member) setProfile(res.member);
      const refreshed = await refreshProfile();
      const nextProfile = normalizeProfileOrganizationAliases(refreshed || res?.member || profile);
      if (isStaffRole(nextProfile?.role, nextProfile)) {
        navigation.replace(resolveStaffHomeRoute(nextProfile));
      } else if (requireProfileCompletion) {
        const missingRequired = getMissingRequiredProfileKeys(nextProfile);
        if (missingRequired.length) {
          navigation.replace("Profile", {
            requireCompletion: true,
            completionSource: route?.params?.profileCompletionSource || "google_signup",
            missingKeys: missingRequired,
          });
        } else {
          navigation.replace(resolveMemberHomeRoute(nextProfile));
        }
      } else {
        navigation.replace(resolveMemberHomeRoute(nextProfile));
      }
    } catch (e) {
      const message = e?.message || "Could not join church";
      if (String(message).toLowerCase().includes("unauthorized")) {
        await logout();
        navigation.replace("Login");
        return;
      }
      setError(message);
    } finally {
      setLoading(false);
    }
  };

  const title = isSwitchMode ? "Switch church" : "Join your church";
  const subtitle = isSwitchMode
    ? "Enter the new join code shared by your church admin."
    : "Enter the join code from your church admin.";

  return (
    <Screen footer={<PrimaryButton label={loading ? "Saving..." : isSwitchMode ? "Switch church" : "Join church"} onPress={onSubmit} disabled={!joinCode || loading} />}>
      <BrandHeader />
      <SectionTitle title={title} subtitle={subtitle} />
      <Card style={{ gap: spacing.md }}>
        <TextField
          label="Join code"
          value={joinCode}
          onChangeText={(value) => setJoinCode(String(value || "").toUpperCase())}
          placeholder="e.g. GCCOC-1234"
          autoCapitalize="characters"
        />
      </Card>
      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Find your church</Text>
        <Text style={{ color: palette.muted }}>Search by church name and tap the join code.</Text>
        <TextField
          label="Search church name"
          value={churchQuery}
          onChangeText={setChurchQuery}
          placeholder="Start typing your church name..."
        />
        {churchSearching ? <Text style={{ color: palette.muted, fontSize: typography.small }}>Searching…</Text> : null}
        {churchMatches?.length ? (
          <View style={{ gap: spacing.xs }}>
            {churchMatches.map((c) => (
              <Pressable
                key={c.id || c.joinCode || c.name}
                onPress={() => {
                  setJoinCode(String(c.joinCode || "").toUpperCase());
                  setChurchQuery(String(c.name || ""));
                  setChurchMatches([]);
                }}
                style={{
                  paddingVertical: spacing.sm,
                  paddingHorizontal: spacing.md,
                  borderRadius: 12,
                  borderWidth: 1,
                  borderColor: palette.border,
                  backgroundColor: palette.focus,
                }}
              >
                <Text style={{ color: palette.text, fontWeight: "700" }}>{c.name}</Text>
                <Text style={{ color: palette.muted, marginTop: 2 }}>{String(c.joinCode || "").toUpperCase()}</Text>
              </Pressable>
            ))}
          </View>
        ) : null}
      </Card>
      <ErrorBanner message={error} />
    </Screen>
  );
}

function GiveScreen({ navigation, route }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { profile, token, refreshProfile } = useContext(AuthContext);
  const showMemberTabs = !isKioskMode(profile);
  const memberHomeRoute = resolveMemberHomeRoute(profile);
  const [funds, setFunds] = useState([]);
  const [loading, setLoading] = useState(true);
  const [selected, setSelected] = useState(null);
  const [amount, setAmount] = useState("");
  const [titheIncome, setTitheIncome] = useState("");
  const [error, setError] = useState("");
  const [unreadCount, setUnreadCount] = useState(0);
  const lastPrefillKeyRef = useRef("");
  const routeFundCode = String(route?.params?.fundCode || "").trim().toLowerCase();

  useEffect(() => {
    if (!funds?.length) return;

    const fundCode = routeFundCode;
    const amountRaw = route?.params?.amount;
    const key = `${fundCode}|${String(amountRaw ?? "")}`;

    if (key === "|" || lastPrefillKeyRef.current === key) return;
    lastPrefillKeyRef.current = key;

    if (fundCode) {
      const match = funds.find((f) => String(f?.code || "").trim().toLowerCase() === fundCode);
      if (match) setSelected(match);
    }

    const n = Number(amountRaw);
    if (Number.isFinite(n) && n > 0) {
      setAmount(String(n));
      setError("");
    }
  }, [funds, route?.params?.amount, routeFundCode]);

  const refreshUnreadCount = useCallback(async () => {
    try {
      const res = await getUnreadNotificationCount();
      setUnreadCount(Number(res?.count || 0));
    } catch (_err) {
      // non-fatal
    }
  }, []);

  const loadFunds = useCallback(async () => {
    if (!token) {
      navigation.replace("Welcome");
      return;
    }

    if (!(profile?.organizationId || profile?.churchId)) {
      // Hydrate once from /auth/me before forcing a re-join flow.
      const hydrated = await safe(refreshProfile());
      const hydratedChurchId =
        hydrated?.organizationId || hydrated?.churchId ||
        hydrated?.member?.organizationId || hydrated?.member?.churchId ||
        hydrated?.profile?.organizationId || hydrated?.profile?.churchId ||
        null;
      if (!hydratedChurchId) {
        navigation.replace("JoinChurch");
        return;
      }
    }

    try {
      setLoading(true);
      setError("");
      const ownFundsRes = await listFunds();
      const nextFunds = ownFundsRes?.funds || [];
      setFunds(nextFunds);
      setSelected((prev) => (prev && nextFunds.some((f) => f.id === prev.id) ? prev : null));
    } catch (e) {
      setError(e?.message || "Could not load funds");
    } finally {
      setLoading(false);
    }
  }, [navigation, profile?.organizationId || profile?.churchId, refreshProfile, token]);

  useEffect(() => {
    loadFunds();
    refreshUnreadCount();
    const unsubscribe = navigation.addListener("focus", () => {
      loadFunds();
      refreshUnreadCount();
    });
    return unsubscribe;
  }, [navigation, loadFunds, refreshUnreadCount]);

  const quickAmounts = [50, 100, 200, 500];

  const onChangeAmount = (raw) => {
    setAmount(normalizeCurrencyInput(raw));
  };

  const isTitheFundSelected = useMemo(() => {
    const code = String(selected?.code || "").toLowerCase();
    const name = String(selected?.name || "").toLowerCase();
    return code.includes("tithe") || name.includes("tithe");
  }, [selected?.code, selected?.name]);

  const titheAmount = useMemo(() => {
    const income = Number.parseFloat(String(titheIncome || ""));
    if (!Number.isFinite(income) || income <= 0) return 0;
    return roundCurrency(income * 0.1);
  }, [titheIncome]);

  const applyTitheAmount = () => {
    if (!titheAmount) return;
    setAmount(String(titheAmount));
    setError("");
  };

  const onContinue = () => {
    const amt = Number.parseFloat(String(amount || ""));
    if (!selected) return setError("Choose a fund");
    if (!Number.isFinite(amt) || amt <= 0) return setError("Enter an amount");
    setError("");
    navigation.navigate("Confirm", {
      fund: selected,
      amount: amt,
    });
  };

  const welcomeTitle = useMemo(() => {
    const firstName = firstNameFromFullName(profile?.fullName);
    return firstName ? `Welcome Back ${firstName}` : "Welcome Back";
  }, [profile?.fullName]);

  return (
    <Screen
      footer={<PrimaryButton label="Continue" onPress={onContinue} disabled={loading || !selected || !Number(amount)} />}
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="Give" profile={profile} /> : null}
    >
      <BrandHeader />
      <TopHeroHeader
        tone="member"
        badge="Giving"
        title={welcomeTitle}
        subtitle="Choose a fund and set your amount."
        churchName={profile?.churchName}
        actions={[
          {
            label: unreadCount ? `Alerts (${unreadCount})` : "Alerts",
            highlight: !!unreadCount,
            onPress: () => navigation.navigate("Notifications"),
          },
          { label: "Home", onPress: () => navigation.navigate(memberHomeRoute) },
          { label: "Recurring", onPress: () => navigation.navigate("RecurringGivings") },
          { label: "History", onPress: () => navigation.navigate("MemberTransactions") },
          { label: "Other church", onPress: () => navigation.navigate("ExternalGiving") },
          { label: "Profile", onPress: () => navigation.navigate("Profile") },
        ]}
      />

      <Card style={{ gap: spacing.md }} padding={spacing.xl}>
        <View style={{ gap: spacing.xs }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Choose fund</Text>
          <Text style={{ color: palette.muted }}>
            Select where this donation should go.
          </Text>
        </View>
        {loading ? (
          <LoadingCards count={3} />
        ) : funds.length ? (
          <View style={{ gap: spacing.md }}>
            {funds.map((f) => (
              <FundCard key={f.id} fund={f} selected={selected?.id === f.id} onPress={() => setSelected(f)} />
            ))}
          </View>
        ) : (
          <Card style={{ alignItems: "center", gap: spacing.md, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.background }}>
            <Text style={{ fontSize: 28 }}>💒</Text>
            <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "700", textAlign: "center" }}>
              No funds available yet
            </Text>
            <Text style={{ color: palette.muted, textAlign: "center", fontSize: typography.body, lineHeight: 24 }}>
              Ask your church admin to create at least one fund, or confirm you’re joined to the right church.
            </Text>
            <View style={{ width: "100%", gap: spacing.xs, maxWidth: 260 }}>
              <PrimaryButton label="Refresh" variant="secondary" onPress={loadFunds} style={{ width: "100%" }} />
              <PrimaryButton
                label="Switch church"
                variant="ghost"
                onPress={() => navigation.navigate("JoinChurch", { mode: "switch" })}
                style={{ width: "100%" }}
              />
            </View>
          </Card>
        )}
      </Card>

      <Card style={{ gap: spacing.md }} padding={spacing.xl}>
        <View style={{ gap: spacing.xs }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Amount</Text>
          <Text style={{ color: palette.muted }}>Enter an amount or use a quick amount.</Text>
        </View>
        <TextField label={null} value={amount} onChangeText={onChangeAmount} placeholder="R 200.00" keyboardType="decimal-pad" />
        <View style={{ flexDirection: "row", gap: spacing.xs, flexWrap: "wrap" }}>
          {quickAmounts.map((value) => (
            <QuickAmountChip
              key={value}
              label={`R${value}`}
              active={Number(amount) === value}
              onPress={() => setAmount(String(value))}
            />
          ))}
        </View>
        <View
          style={{
            marginTop: spacing.sm,
            gap: spacing.sm,
            borderWidth: 1,
            borderColor: palette.border,
            borderRadius: radius.md,
            backgroundColor: palette.focus,
            padding: spacing.md,
          }}
        >
          <View style={{ gap: 4 }}>
            <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h3 }}>Tithe calculator</Text>
            <Text style={{ color: palette.muted }}>
              Enter your income and we calculate 10% tithe for you.
            </Text>
            {!selected ? (
              <Text style={{ color: palette.muted, fontSize: typography.small }}>Select a fund, then tap Use amount.</Text>
            ) : !isTitheFundSelected ? (
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Tip: calculator is usually used with a Tithes fund.
              </Text>
            ) : null}
          </View>
          <TextField
            label="Income amount"
            value={titheIncome}
            onChangeText={(raw) => setTitheIncome(normalizeCurrencyInput(raw))}
            placeholder="R 5000.00"
            keyboardType="decimal-pad"
          />
          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
            <Text style={{ color: palette.muted }}>Suggested tithe (10%)</Text>
            <Text style={{ color: palette.text, fontWeight: "800" }}>{money(titheAmount)}</Text>
          </View>
          <PrimaryButton
            label={`Use ${money(titheAmount)} as amount`}
            variant="secondary"
            onPress={applyTitheAmount}
            disabled={!titheAmount}
          />
        </View>
      </Card>

      <ErrorBanner message={error} />
    </Screen>
  );
}

function ExternalGivingScreen({ navigation, route }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { profile, token } = useContext(AuthContext);
  const memberHomeRoute = resolveMemberHomeRoute(profile);
  const [funds, setFunds] = useState([]);
  const [loading, setLoading] = useState(false);
  const [selected, setSelected] = useState(null);
  const [amount, setAmount] = useState("");
  const [error, setError] = useState("");
  const [unreadCount, setUnreadCount] = useState(0);
  const [externalContext, setExternalContext] = useState(null);
  const [externalJoinCode, setExternalJoinCode] = useState("");
  const [loadedJoinCode, setLoadedJoinCode] = useState("");
  const [churchQuery, setChurchQuery] = useState("");
  const [churchMatches, setChurchMatches] = useState([]);
  const [churchSearching, setChurchSearching] = useState(false);
  const lastPrefillKeyRef = useRef("");
  const routeJoinCode = String(route?.params?.joinCode || "").trim().toUpperCase();
  const routeFundCode = String(route?.params?.fundCode || "").trim().toLowerCase();

  useEffect(() => {
    if (!routeJoinCode) return;
    setExternalJoinCode(routeJoinCode);
    setLoadedJoinCode(routeJoinCode);
  }, [routeJoinCode]);

  useEffect(() => {
    if (!funds?.length) return;
    const fundCode = routeFundCode;
    const amountRaw = route?.params?.amount;
    const key = `${fundCode}|${String(amountRaw ?? "")}`;
    if (key === "|" || lastPrefillKeyRef.current === key) return;
    lastPrefillKeyRef.current = key;

    if (fundCode) {
      const match = funds.find((f) => String(f?.code || "").trim().toLowerCase() === fundCode);
      if (match) setSelected(match);
    }

    const n = Number(amountRaw);
    if (Number.isFinite(n) && n > 0) {
      setAmount(String(n));
      setError("");
    }
  }, [funds, route?.params?.amount, routeFundCode]);

  useEffect(() => {
    let cancelled = false;
    const q = String(churchQuery || "").trim();
    if (q.length < 2) {
      setChurchMatches([]);
      return;
    }
    const t = setTimeout(async () => {
      try {
        setChurchSearching(true);
        const res = await searchChurchesPublic(q, { limit: 10 });
        const list = res?.churches || res?.data?.churches || [];
        if (!cancelled) setChurchMatches(Array.isArray(list) ? list : []);
      } catch (_err) {
        if (!cancelled) setChurchMatches([]);
      } finally {
        if (!cancelled) setChurchSearching(false);
      }
    }, 450);
    return () => {
      cancelled = true;
      clearTimeout(t);
    };
  }, [churchQuery]);

  const refreshUnreadCount = useCallback(async () => {
    try {
      const res = await getUnreadNotificationCount();
      setUnreadCount(Number(res?.count || 0));
    } catch (_err) {
      // non-fatal
    }
  }, []);

  const loadExternalFunds = useCallback(async ({ joinCodeOverride } = {}) => {
    if (!token) {
      navigation.replace("Welcome");
      return;
    }

    const requestedJoinCode = String(
      typeof joinCodeOverride === "string" ? joinCodeOverride : loadedJoinCode
    )
      .trim()
      .toUpperCase();

    if (!requestedJoinCode) {
      setExternalContext(null);
      setFunds([]);
      setSelected(null);
      return;
    }

    try {
      setLoading(true);
      setError("");
      const externalRes = await getPublicGiveContext({
        joinCode: requestedJoinCode,
        fundCode: routeFundCode || undefined,
        amount: route?.params?.amount,
      });
      const data = externalRes?.data || {};
      const church = data?.church || null;
      const contextFunds = Array.isArray(data?.funds) ? data.funds : [];
      if (!church?.id) throw new Error("Church not found for that join code.");

      setLoadedJoinCode(requestedJoinCode);
      setExternalContext({
        church,
        fund: data?.fund || null,
      });
      setFunds(contextFunds);
      const preferredFundCode = String(routeFundCode || "").trim().toLowerCase();
      const nextSelected =
        contextFunds.find((f) => String(f?.id || "") === String(data?.fund?.id || "")) ||
        (preferredFundCode
          ? contextFunds.find((f) => String(f?.code || "").trim().toLowerCase() === preferredFundCode)
          : null) ||
        contextFunds[0] ||
        null;
      setSelected(nextSelected);
      if ((profile?.organizationId || profile?.churchId) && String(church.id) === String((profile.organizationId || profile.churchId))) {
        setError("This join code belongs to your own church. Use My church for regular giving.");
      }
    } catch (e) {
      setExternalContext(null);
      setFunds([]);
      setSelected(null);
      setError(e?.message || "Could not load recipient church funds");
    } finally {
      setLoading(false);
    }
  }, [loadedJoinCode, navigation, profile?.organizationId || profile?.churchId, route?.params?.amount, routeFundCode, token]);

  useEffect(() => {
    refreshUnreadCount();
    if (loadedJoinCode) {
      loadExternalFunds({ joinCodeOverride: loadedJoinCode });
    }
    const unsubscribe = navigation.addListener("focus", () => {
      refreshUnreadCount();
      if (loadedJoinCode) {
        loadExternalFunds({ joinCodeOverride: loadedJoinCode });
      }
    });
    return unsubscribe;
  }, [loadedJoinCode, loadExternalFunds, navigation, refreshUnreadCount]);

  const quickAmounts = [50, 100, 200, 500];

  const onChangeAmount = (raw) => {
    setAmount(normalizeCurrencyInput(raw));
  };

  const isExternalChurch = Boolean(
    externalContext?.church?.id &&
    (!(profile?.organizationId || profile?.churchId) || String(externalContext.church.id) !== String((profile.organizationId || profile.churchId)))
  );

  const isOwnChurchTarget = Boolean(
    externalContext?.church?.id &&
    (profile?.organizationId || profile?.churchId) &&
    String(externalContext.church.id) === String((profile.organizationId || profile.churchId))
  );

  const onContinue = () => {
    const amt = Number.parseFloat(String(amount || ""));
    if (!selected) return setError("Choose a fund");
    if (!Number.isFinite(amt) || amt <= 0) return setError("Enter an amount");
    if (!isExternalChurch) return setError("Load a valid external church join code.");

    setError("");
    navigation.navigate("Confirm", {
      fund: selected,
      amount: amt,
      externalGiving: {
        joinCode: String(externalContext?.church?.joinCode || "").trim().toUpperCase(),
        churchId: externalContext?.church?.id || null,
        churchName: externalContext?.church?.name || null,
      },
    });
  };

  const loadExternalByJoinCode = async (joinCodeRaw) => {
    const requestedJoinCode = String(joinCodeRaw || "").trim().toUpperCase();
    if (!requestedJoinCode) {
      setError("Join code is required for external giving.");
      return;
    }
    setLoadedJoinCode(requestedJoinCode);
    await loadExternalFunds({ joinCodeOverride: requestedJoinCode });
  };

  return (
    <Screen footer={<PrimaryButton label="Continue" onPress={onContinue} disabled={loading || !selected || !Number(amount) || !isExternalChurch} />}>
      <BrandHeader />
      <TopHeroHeader
        tone="member"
        badge="External Giving"
        title="Give to another church"
        subtitle="Load recipient church funds with a join code, then continue to PayFast."
        churchName={externalContext?.church?.name || null}
        actions={[
          {
            label: unreadCount ? `Alerts (${unreadCount})` : "Alerts",
            highlight: !!unreadCount,
            onPress: () => navigation.navigate("Notifications"),
          },
          { label: "Home", onPress: () => navigation.navigate(memberHomeRoute) },
          { label: "Giving", onPress: () => navigation.navigate("Give") },
          { label: "History", onPress: () => navigation.navigate("MemberTransactions") },
          { label: "Profile", onPress: () => navigation.navigate("Profile") },
        ]}
      />

      <Card style={{ gap: spacing.md }} padding={spacing.xl}>
        <View style={{ gap: spacing.xs }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Recipient church</Text>
          <Text style={{ color: palette.muted }}>Enter the church join code or search by name.</Text>
        </View>
        <TextField
          label="Join code"
          value={externalJoinCode}
          onChangeText={(value) => setExternalJoinCode(String(value || "").toUpperCase())}
          placeholder="e.g. GCCOC-1234"
          autoCapitalize="characters"
        />
        <View style={{ flexDirection: "row", gap: spacing.xs, flexWrap: "wrap" }}>
          <PrimaryButton
            label={loading ? "Loading..." : "Load church funds"}
            variant="secondary"
            onPress={() => loadExternalByJoinCode(externalJoinCode)}
            disabled={loading || !String(externalJoinCode || "").trim()}
          />
          <PrimaryButton
            label="Own church giving"
            variant="ghost"
            onPress={() => navigation.navigate("Give")}
            disabled={loading}
          />
        </View>
        <TextField
          label="Find church name"
          value={churchQuery}
          onChangeText={setChurchQuery}
          placeholder="Search church name..."
        />
        {churchSearching ? <Text style={{ color: palette.muted, fontSize: typography.small }}>Searching…</Text> : null}
        {churchMatches?.length ? (
          <View style={{ gap: spacing.xs }}>
            {churchMatches.map((c) => (
              <Pressable
                key={c.id || c.joinCode || c.name}
                onPress={() => {
                  const nextJoinCode = String(c.joinCode || "").toUpperCase();
                  setExternalJoinCode(nextJoinCode);
                  setChurchQuery(String(c.name || ""));
                  setChurchMatches([]);
                  if (nextJoinCode) {
                    loadExternalByJoinCode(nextJoinCode);
                  }
                }}
                style={{
                  paddingVertical: spacing.sm,
                  paddingHorizontal: spacing.md,
                  borderRadius: 12,
                  borderWidth: 1,
                  borderColor: palette.border,
                  backgroundColor: palette.focus,
                }}
              >
                <Text style={{ color: palette.text, fontWeight: "700" }}>{c.name}</Text>
                <Text style={{ color: palette.muted, marginTop: 2 }}>{String(c.joinCode || "").toUpperCase()}</Text>
              </Pressable>
            ))}
          </View>
        ) : null}
      </Card>

      {externalContext?.church ? (
        <Card style={{ gap: spacing.xs, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.focus }} padding={spacing.lg}>
          <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>
            {externalContext.church.name || "Recipient church"}
          </Text>
          <Text style={{ color: palette.muted, fontSize: typography.small }}>
            Join code: {String(externalContext.church.joinCode || "").toUpperCase()}
          </Text>
          {isOwnChurchTarget ? (
            <Text style={{ color: palette.muted, fontSize: typography.small, marginTop: spacing.xs }}>
              This is your own church. Use My church giving for normal member giving.
            </Text>
          ) : null}
        </Card>
      ) : null}

      <Card style={{ gap: spacing.md }} padding={spacing.xl}>
        <View style={{ gap: spacing.xs }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Choose fund</Text>
          <Text style={{ color: palette.muted }}>
            {loadedJoinCode ? "Select where this donation should go in the recipient church." : "Load a church first to view funds."}
          </Text>
        </View>
        {loading ? (
          <LoadingCards count={3} />
        ) : !loadedJoinCode ? (
          <Card style={{ alignItems: "center", gap: spacing.sm, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.background }}>
            <Text style={{ fontSize: 24 }}>🔎</Text>
            <Text style={{ color: palette.text, fontWeight: "700" }}>Enter a join code to start</Text>
          </Card>
        ) : funds.length ? (
          <View style={{ gap: spacing.md }}>
            {funds.map((f) => (
              <FundCard key={f.id} fund={f} selected={selected?.id === f.id} onPress={() => setSelected(f)} />
            ))}
          </View>
        ) : (
          <Card style={{ alignItems: "center", gap: spacing.md, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.background }}>
            <Text style={{ fontSize: 28 }}>💒</Text>
            <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "700", textAlign: "center" }}>
              No funds available yet
            </Text>
            <Text style={{ color: palette.muted, textAlign: "center", fontSize: typography.body, lineHeight: 24 }}>
              This church has no active funds yet. Ask their admin to publish at least one fund.
            </Text>
          </Card>
        )}
      </Card>

      <Card style={{ gap: spacing.md }} padding={spacing.xl}>
        <View style={{ gap: spacing.xs }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Amount</Text>
          <Text style={{ color: palette.muted }}>Enter an amount or use a quick amount.</Text>
        </View>
        <TextField label={null} value={amount} onChangeText={onChangeAmount} placeholder="R 200.00" keyboardType="decimal-pad" />
        <View style={{ flexDirection: "row", gap: spacing.xs, flexWrap: "wrap" }}>
          {quickAmounts.map((value) => (
            <QuickAmountChip
              key={value}
              label={`R${value}`}
              active={Number(amount) === value}
              onPress={() => setAmount(String(value))}
            />
          ))}
        </View>
      </Card>

      <ErrorBanner message={error} />
    </Screen>
  );
}

function ChurchLifeScreen({ navigation, route }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { width: viewportWidth, height: viewportHeight } = useWindowDimensions();
  const { token, profile } = useContext(AuthContext);
  const kioskMode = isKioskMode(profile);
  const kioskDeviceMode = normalizeDeviceMode(
    profile?.capabilities?.deviceMode || profile?.deviceMode || profile?.device_mode || ""
  );
  const showMemberTabs = !kioskMode;
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [feedback, setFeedback] = useState("");
  const [activeAction, setActiveAction] = useState("checkin");
  const [activeWorkspace, setActiveWorkspace] = useState("week");
  const [status, setStatus] = useState({ active: false, memberId: null, subscription: null });
  const [services, setServices] = useState([]);
  const [events, setEvents] = useState([]);
  const [groups, setGroups] = useState([]);
  const [groupMeetings, setGroupMeetings] = useState([]);
  const [volunteerTerms, setVolunteerTerms] = useState([]);
  const [volunteerMemberPolicy, setVolunteerMemberPolicy] = useState({ appSections: [], pendingTerms: 0, hasPendingTerms: false });
  const [volunteerSchedules, setVolunteerSchedules] = useState([]);
  const [prayerRequests, setPrayerRequests] = useState([]);
  const [childrenCheckIns, setChildrenCheckIns] = useState([]);
  const [householdChildren, setHouseholdChildren] = useState([]);
  const [householdCandidates, setHouseholdCandidates] = useState([]);
  const [householdSearch, setHouseholdSearch] = useState("");
  const [householdRelationship, setHouseholdRelationship] = useState("CHILD");
  const [householdSearching, setHouseholdSearching] = useState(false);
  const [editingHouseholdChildId, setEditingHouseholdChildId] = useState("");
  const [editingHouseholdChildName, setEditingHouseholdChildName] = useState("");
  const householdCandidatesPrefetchedRef = useRef(false);
  const [familyRelationships, setFamilyRelationships] = useState([]);
  const [familyCandidates, setFamilyCandidates] = useState([]);
  const [familySearch, setFamilySearch] = useState("");
  const [familyRelationshipType, setFamilyRelationshipType] = useState("SPOUSE");
  const [familySearching, setFamilySearching] = useState(false);
  const [selectedServiceId, setSelectedServiceId] = useState("");
  const [selectedGroupId, setSelectedGroupId] = useState("");
  const [checkInNotes, setCheckInNotes] = useState("");
  const recentCheckInSubmissionsRef = useRef(new Map());
  const [apologyReason, setApologyReason] = useState("");
  const [apologyMessage, setApologyMessage] = useState("");
  const [prayerCategory, setPrayerCategory] = useState("GENERAL");
  const [prayerVisibility, setPrayerVisibility] = useState("RESTRICTED");
  const [prayerSubject, setPrayerSubject] = useState("");
  const [prayerMessage, setPrayerMessage] = useState("");
  const [eventPosterPreview, setEventPosterPreview] = useState({ uri: "", title: "" });
  const [eventTicketModalOpen, setEventTicketModalOpen] = useState(false);
  const [eventTicketLoading, setEventTicketLoading] = useState(false);
  const [eventTicketSubmitting, setEventTicketSubmitting] = useState(false);
  const [eventTicketData, setEventTicketData] = useState(null);
  const [eventTicketEventId, setEventTicketEventId] = useState("");
  const [acceptingVolunteerTermId, setAcceptingVolunteerTermId] = useState("");
  const pendingVolunteerTermsPromptedRef = useRef(false);
  const handledCheckInDeepLinkRef = useRef("");
  const handledEventDeepLinkRef = useRef("");
  const handledEventTicketDeepLinkRef = useRef("");

  const selectedService = useMemo(() => {
    if (!services.length) return null;
    return services.find((service) => String(service?.id || "") === String(selectedServiceId || "")) || services[0] || null;
  }, [services, selectedServiceId]);

  const selectedGroup = useMemo(() => {
    if (!groups.length) return null;
    return groups.find((group) => String(group?.id || "") === String(selectedGroupId || "")) || groups[0] || null;
  }, [groups, selectedGroupId]);

  const resolveChurchLifeWorkspaceKey = useCallback((actionKey) => {
    const key = String(actionKey || "")
      .trim()
      .toLowerCase();
    if (["checkin", "apologies", "events"].includes(key)) return "week";
    if (["family", "children", "household"].includes(key)) return "family";
    return "community";
  }, []);

  const volunteerRoleLabels = useMemo(() => {
    const seen = new Set();
    const labels = [];
    (volunteerTerms || []).forEach((term) => {
      const roleName = String(term?.ministryRoleName || "").trim();
      if (!roleName) return;
      const key = roleName.toLowerCase();
      if (seen.has(key)) return;
      seen.add(key);
      labels.push(roleName);
    });
    return labels;
  }, [volunteerTerms]);

  const memberVolunteerRoleSummary = useMemo(() => {
    const name = String(profile?.fullName || "Member").trim() || "Member";
    if (!volunteerRoleLabels.length) return name;
    return `${name} (${volunteerRoleLabels.join(", ")})`;
  }, [profile?.fullName, volunteerRoleLabels]);

  const activeVolunteerTerms = useMemo(
    () =>
      (volunteerTerms || []).filter((term) => {
        const statusKey = String(term?.status || "").trim().toUpperCase();
        return statusKey === "ACTIVE" || statusKey === "REVIEW_DUE" || statusKey === "RENEWED";
      }),
    [volunteerTerms]
  );

  const pendingVolunteerTerms = useMemo(
    () =>
      activeVolunteerTerms.filter((term) => {
        if (term?.termsAcceptancePending === true) return true;
        const status = String(term?.memberTermsStatus || "").trim().toUpperCase();
        return status === "PENDING" || status === "DECLINED";
      }),
    [activeVolunteerTerms]
  );

  const volunteerAllowedManagedActions = useMemo(() => {
    const allowed = new Set();
    const addIfManaged = (value) => {
      const key = String(value || "")
        .trim()
        .toLowerCase();
      if (!CHURCH_LIFE_VOLUNTEER_MANAGED_ACTIONS.has(key)) return;
      allowed.add(key);
    };

    (activeVolunteerTerms || []).forEach((term) => {
      const policySections = Array.isArray(term?.departmentPolicy?.appSections) ? term.departmentPolicy.appSections : [];
      policySections.forEach(addIfManaged);
    });

    const memberPolicySections = Array.isArray(volunteerMemberPolicy?.appSections) ? volunteerMemberPolicy.appSections : [];
    memberPolicySections.forEach(addIfManaged);

    if (!allowed.size && activeVolunteerTerms.length) {
      CHURCH_LIFE_VOLUNTEER_DEFAULT_APP_SECTIONS.forEach(addIfManaged);
    }
    if (activeVolunteerTerms.length) allowed.add("volunteer");
    return allowed;
  }, [activeVolunteerTerms, volunteerMemberPolicy?.appSections]);

  const hasPendingVolunteerTerms =
    pendingVolunteerTerms.length > 0 ||
    (volunteerMemberPolicy?.hasPendingTerms === true && Number(volunteerMemberPolicy?.pendingTerms || 0) > 0);

  const visibleChurchLifeActions = useMemo(() => {
    const baseActions = CHURCH_LIFE_ACTIONS.filter((action) => {
      const key = String(action?.key || "").trim().toLowerCase();
      if (!CHURCH_LIFE_VOLUNTEER_MANAGED_ACTIONS.has(key)) return true;
      if (!activeVolunteerTerms.length) return true;
      if (hasPendingVolunteerTerms && key !== "volunteer") return false;
      return volunteerAllowedManagedActions.has(key);
    });

    if (!kioskMode) {
      const hasHouseholdChildren = householdChildren.length > 0;
      const hasChildrenAccess = childrenCheckIns.length > 0 || hasHouseholdChildren;
      return baseActions.filter((action) => {
        const key = String(action?.key || "").trim().toLowerCase();
        if (CHURCH_LIFE_MEMBER_ACTIONS.has(key)) return true;
        if (key === "children") return hasChildrenAccess;
        if (key === "household") return hasHouseholdChildren;
        return false;
      });
    }

    if (kioskDeviceMode && CHURCH_LIFE_KIOSK_ACTIONS[kioskDeviceMode]) {
      const allowed = CHURCH_LIFE_KIOSK_ACTIONS[kioskDeviceMode];
      return baseActions.filter((action) => allowed.has(String(action?.key || "").trim().toLowerCase()));
    }

    return baseActions;
  }, [
    activeVolunteerTerms,
    childrenCheckIns.length,
    hasPendingVolunteerTerms,
    householdChildren.length,
    kioskDeviceMode,
    kioskMode,
    volunteerAllowedManagedActions,
  ]);

  const mergeChurchLifeEvent = useCallback((eventPayload) => {
    const eventId = String(eventPayload?.id || "").trim();
    if (!eventId) return;
    setEvents((prev) =>
      (prev || []).map((row) =>
        String(row?.id || "").trim() === eventId
          ? { ...row, ...eventPayload }
          : row
      )
    );
  }, []);

  const closeEventTicketModal = useCallback(() => {
    setEventTicketModalOpen(false);
    setEventTicketLoading(false);
    setEventTicketSubmitting(false);
    setEventTicketData(null);
    setEventTicketEventId("");
  }, []);

  const openMemberEventTicketModal = useCallback(
    async ({ eventId, ticketValue } = {}) => {
      const resolvedEventId = String(eventId || "").trim();
      const ticketToken = extractEventTicketTokenFromValue(ticketValue);
      if (!resolvedEventId && !ticketToken) {
        throw new Error("Event ticket reference is missing.");
      }
      setEventTicketModalOpen(true);
      setEventTicketLoading(true);
      setEventTicketSubmitting(false);
      setEventTicketData(null);
      setEventTicketEventId(resolvedEventId);
      try {
        const response = resolvedEventId
          ? await getChurchLifeEventTicket(resolvedEventId)
          : await resolveChurchLifeEventTicket(ticketToken);
        const finalEventId = String(response?.event?.id || resolvedEventId || "").trim();
        setEventTicketData(response || null);
        setEventTicketEventId(finalEventId);
        mergeChurchLifeEvent(response?.event);
      } catch (err) {
        setEventTicketData({
          error: err?.message || "Could not load event ticket.",
        });
      } finally {
        setEventTicketLoading(false);
      }
    },
    [mergeChurchLifeEvent]
  );

  const familySummary = useMemo(() => {
    const activeRelationships = (familyRelationships || []).filter((row) => row?.active !== false);
    const byType = {};
    activeRelationships.forEach((row) => {
      const type = String(row?.relationshipType || "OTHER").trim().toUpperCase() || "OTHER";
      byType[type] = (byType[type] || 0) + 1;
    });
    const spouse = Number(byType.SPOUSE || 0);
    const children = Number(byType.CHILD || 0) + Number(byType.STEP_CHILD || 0);
    const parents =
      Number(byType.PARENT || 0) + Number(byType.MOTHER || 0) + Number(byType.FATHER || 0) + Number(byType.STEP_PARENT || 0);
    const siblings = Number(byType.SIBLING || 0) + Number(byType.BROTHER || 0) + Number(byType.SISTER || 0);
    return {
      total: activeRelationships.length,
      spouse,
      children,
      parents,
      siblings,
      byType,
    };
  }, [familyRelationships]);

  const familyLaneGroups = useMemo(() => {
    const activeRelationships = (familyRelationships || [])
      .filter((row) => row?.active !== false)
      .sort((a, b) =>
        String(a?.relatedMember?.fullName || a?.relatedMember?.memberId || "")
          .toLowerCase()
          .localeCompare(String(b?.relatedMember?.fullName || b?.relatedMember?.memberId || "").toLowerCase())
      );
    return CHURCH_FAMILY_RELATIONSHIP_LANES.map((lane) => {
      const rows = activeRelationships.filter((row) => lane.types.has(String(row?.relationshipType || "OTHER").toUpperCase()));
      return { ...lane, rows };
    }).filter((lane) => lane.rows.length > 0);
  }, [familyRelationships]);

  const visibleChurchLifeActionKeys = useMemo(
    () => new Set(visibleChurchLifeActions.map((action) => String(action?.key || "").trim().toLowerCase()).filter(Boolean)),
    [visibleChurchLifeActions]
  );
  const activeServiceStatus = selectedService?.memberStatus || null;
  const homeWorkspaceCards = useMemo(() => {
    const nextServiceLabel = String(selectedService?.serviceName || "next service").trim() || "next service";
    const volunteerSummary = volunteerRoleLabels.length
      ? `Serving in ${volunteerRoleLabels.slice(0, 2).join(", ")}${volunteerRoleLabels.length > 2 ? " +" : ""}`
      : groups.length
      ? `${groups.length} group${groups.length === 1 ? "" : "s"} connected`
      : prayerRequests.length
      ? `${prayerRequests.length} recent prayer request${prayerRequests.length === 1 ? "" : "s"}`
      : "Prayer, groups, and serving stay together here.";
    const definitions = [
      {
        key: "week",
        label: "This week",
        description: "Check in, send apologies, and stay ready for what is next.",
        summary: activeServiceStatus?.checkedInAt
          ? `Checked in for ${nextServiceLabel}`
          : activeServiceStatus?.apologyStatus
          ? `Apology saved for ${nextServiceLabel}`
          : selectedService
          ? `Next: ${nextServiceLabel}`
          : events.length
          ? `${events.length} upcoming event${events.length === 1 ? "" : "s"}`
          : "Your next service and event tools live here.",
        actionKeys: ["checkin", "apologies", "events"],
      },
      {
        key: "family",
        label: "Family & kids",
        description: "Keep family links, children pickup, and household details together.",
        summary: childrenCheckIns.length
          ? `${childrenCheckIns.length} child${childrenCheckIns.length === 1 ? "" : "ren"} ready for pickup`
          : householdChildren.length
          ? `${householdChildren.length} child profile${householdChildren.length === 1 ? "" : "s"} linked`
          : familySummary.total
          ? `${familySummary.total} family connection${familySummary.total === 1 ? "" : "s"} linked`
          : "Build your family tree and household details here.",
        actionKeys: ["family", "children", "household"],
      },
      {
        key: "community",
        label: "Community",
        description: "Prayer, serving, and groups stay in one calmer space.",
        summary: hasPendingVolunteerTerms ? "Volunteer terms need attention." : volunteerSummary,
        actionKeys: ["volunteer", "groups", "prayer"],
      },
    ];
    return definitions
      .map((workspace) => {
        const actionKeys = workspace.actionKeys.filter((key) => visibleChurchLifeActionKeys.has(key));
        if (!actionKeys.length) return null;
        return {
          ...workspace,
          actionKeys,
          defaultAction: actionKeys.includes(activeAction) ? activeAction : actionKeys[0],
          selected: activeWorkspace === workspace.key,
        };
      })
      .filter(Boolean);
  }, [
    activeAction,
    activeServiceStatus?.apologyStatus,
    activeServiceStatus?.checkedInAt,
    activeWorkspace,
    childrenCheckIns.length,
    events.length,
    familySummary.total,
    groups.length,
    hasPendingVolunteerTerms,
    householdChildren.length,
    prayerRequests.length,
    selectedService?.serviceName,
    visibleChurchLifeActionKeys,
    volunteerRoleLabels,
  ]);
  const activeWorkspaceActions = useMemo(
    () => visibleChurchLifeActions.filter((action) => resolveChurchLifeWorkspaceKey(action?.key) === activeWorkspace),
    [activeWorkspace, resolveChurchLifeWorkspaceKey, visibleChurchLifeActions]
  );
  const activeWorkspaceLabel = homeWorkspaceCards.find((workspace) => workspace.key === activeWorkspace)?.label || "Home";

  const memberHomeShortcuts = useMemo(() => {
    const nextServiceLabel = String(selectedService?.serviceName || "next service").trim() || "next service";
    const items = [];
    if (visibleChurchLifeActionKeys.has("checkin")) {
      const statusLabel = String(activeServiceStatus || "")
        .trim()
        .replace(/_/g, " ")
        .toLowerCase();
      items.push({
        key: "checkin",
        label: "Check in",
        meta: statusLabel ? `Status: ${statusLabel}` : `Next: ${nextServiceLabel}`,
        onPress: () => setActiveAction("checkin"),
        highlight: activeAction === "checkin",
      });
    }
    if (visibleChurchLifeActionKeys.has("apologies")) {
      items.push({
        key: "apologies",
        label: "Send apology",
        meta: selectedService ? `Can't make ${nextServiceLabel}?` : "Let the church know early.",
        onPress: () => setActiveAction("apologies"),
        highlight: activeAction === "apologies",
      });
    }
    if (visibleChurchLifeActionKeys.has("events")) {
      items.push({
        key: "events",
        label: "Events",
        meta: events.length ? `${events.length} upcoming event${events.length === 1 ? "" : "s"}` : "See what's coming next.",
        onPress: () => setActiveAction("events"),
        highlight: activeAction === "events",
      });
    }
    if (visibleChurchLifeActionKeys.has("children")) {
      const openChildren = Number(childrenCheckIns.length || 0);
      const householdCount = Number(householdChildren.length || 0);
      items.push({
        key: "children",
        label: "Children",
        meta: openChildren
          ? `${openChildren} child${openChildren === 1 ? "" : "ren"} ready for pickup`
          : `${householdCount} child profile${householdCount === 1 ? "" : "s"} linked`,
        onPress: () => setActiveAction("children"),
        highlight: activeAction === "children",
      });
    }
    if (visibleChurchLifeActionKeys.has("family")) {
      items.push({
        key: "family",
        label: "Family",
        meta: familySummary.total ? `${familySummary.total} linked family connection${familySummary.total === 1 ? "" : "s"}` : "Set up your family tree.",
        onPress: () => setActiveAction("family"),
        highlight: activeAction === "family",
      });
    }
    items.push({
      key: "giving",
      label: "Giving",
      meta: "Open funds and continue giving.",
      onPress: () => navigation.navigate("Give"),
      highlight: false,
    });
    return items.slice(0, 6);
  }, [
    activeAction,
    activeServiceStatus,
    childrenCheckIns.length,
    events.length,
    familySummary.total,
    householdChildren.length,
    navigation,
    selectedService,
    visibleChurchLifeActionKeys,
  ]);

  const shouldIgnoreChurchLifeModuleError = useCallback((err) => {
    const statusCode = Number(err?.status || 0);
    return statusCode === 403 || statusCode === 404 || statusCode === 429 || statusCode === 503 || statusCode >= 500;
  }, []);

  const todayIso = useMemo(() => new Date().toISOString().slice(0, 10), []);
  const todayVolunteerSchedules = useMemo(
    () => (volunteerSchedules || []).filter((row) => String(row?.scheduleDate || "") === todayIso),
    [todayIso, volunteerSchedules]
  );
  const upcomingVolunteerSchedules = useMemo(
    () =>
      (volunteerSchedules || [])
        .filter((row) => String(row?.scheduleDate || "") > todayIso)
        .sort((a, b) => String(a?.scheduleDate || "").localeCompare(String(b?.scheduleDate || ""))),
    [todayIso, volunteerSchedules]
  );
  const volunteerLocationSummary = useMemo(() => {
    const sourceRows = todayVolunteerSchedules.length ? todayVolunteerSchedules : upcomingVolunteerSchedules.slice(0, 4);
    const seen = new Set();
    const out = [];
    sourceRows.forEach((row) => {
      const location = [row?.serviceName, row?.campusName].filter(Boolean).join(" · ");
      const ministry = String(row?.ministryName || "").trim();
      const label = [ministry, location].filter(Boolean).join(" · ");
      const key = label.toLowerCase();
      if (!label || seen.has(key)) return;
      seen.add(key);
      out.push(label);
    });
    return out;
  }, [todayVolunteerSchedules, upcomingVolunteerSchedules]);

  useEffect(() => {
    if (!services.length) {
      if (selectedServiceId) setSelectedServiceId("");
      return;
    }
    if (!selectedServiceId || !services.some((service) => String(service?.id || "") === String(selectedServiceId))) {
      setSelectedServiceId(String(services[0]?.id || ""));
    }
  }, [services, selectedServiceId]);

  useEffect(() => {
    if (!groups.length) {
      if (selectedGroupId) setSelectedGroupId("");
      return;
    }
    if (!selectedGroupId || !groups.some((group) => String(group?.id || "") === String(selectedGroupId))) {
      setSelectedGroupId(String(groups[0]?.id || ""));
    }
  }, [groups, selectedGroupId]);

  useEffect(() => {
    if (!visibleChurchLifeActions.length) return;
    const hasCurrent = visibleChurchLifeActions.some((action) => String(action?.key || "") === String(activeAction || ""));
    if (!hasCurrent) {
      setActiveAction(String(visibleChurchLifeActions[0]?.key || "checkin"));
    }
  }, [activeAction, visibleChurchLifeActions]);

  useEffect(() => {
    const requestedAction = String(route?.params?.openAction || "").trim().toLowerCase();
    const deepLinkServiceId = String(route?.params?.serviceId || "").trim();
    const wantsCheckIn = requestedAction === "checkin" || !!deepLinkServiceId;
    if (!wantsCheckIn) return;
    if (deepLinkServiceId && !services.length) return;

    const marker = `${requestedAction || "checkin"}:${deepLinkServiceId || "-"}`;
    if (handledCheckInDeepLinkRef.current === marker) return;
    handledCheckInDeepLinkRef.current = marker;

    const hasCheckInAction = visibleChurchLifeActions.some(
      (action) => String(action?.key || "").trim().toLowerCase() === "checkin"
    );
    if (hasCheckInAction) {
      setActiveAction("checkin");
      if (deepLinkServiceId && services.some((service) => String(service?.id || "").trim() === deepLinkServiceId)) {
        setSelectedServiceId(deepLinkServiceId);
      }
      setFeedback("Opened from shared check-in link.");
    } else {
      setFeedback("This account does not currently have Check In access.");
    }

    if (typeof navigation?.setParams === "function") {
      navigation.setParams({ openAction: undefined, serviceId: undefined, source: undefined });
    }
  }, [navigation, route?.params?.openAction, route?.params?.serviceId, services, visibleChurchLifeActions]);

  useEffect(() => {
    if (!homeWorkspaceCards.length) return;
    if (!homeWorkspaceCards.some((workspace) => workspace.key === activeWorkspace)) {
      setActiveWorkspace(String(homeWorkspaceCards[0]?.key || "week"));
    }
  }, [activeWorkspace, homeWorkspaceCards]);

  useEffect(() => {
    const nextWorkspace = resolveChurchLifeWorkspaceKey(activeAction);
    if (!homeWorkspaceCards.some((workspace) => workspace.key === nextWorkspace)) return;
    if (nextWorkspace !== activeWorkspace) {
      setActiveWorkspace(nextWorkspace);
    }
  }, [activeAction, activeWorkspace, homeWorkspaceCards, resolveChurchLifeWorkspaceKey]);

  useEffect(() => {
    const requestedAction = String(route?.params?.openAction || "").trim().toLowerCase();
    const deepLinkEventId = String(route?.params?.eventId || "").trim();
    const wantsEvents = requestedAction === "events" || !!deepLinkEventId;
    if (!wantsEvents) return;

    const marker = `${requestedAction || "events"}:${deepLinkEventId || "-"}`;
    if (handledEventDeepLinkRef.current === marker) return;
    handledEventDeepLinkRef.current = marker;

    const hasEventsAction = visibleChurchLifeActions.some(
      (action) => String(action?.key || "").trim().toLowerCase() === "events"
    );
    if (hasEventsAction) {
      setActiveAction("events");
      const linkedEvent = (events || []).find((row) => String(row?.id || "").trim() === deepLinkEventId);
      const linkedEventTitle = String(linkedEvent?.title || "").trim();
      setFeedback(linkedEventTitle ? `Opened from shared event link: ${linkedEventTitle}.` : "Opened from shared event link.");
    } else {
      setFeedback("This account does not currently have Events access.");
    }

    if (typeof navigation?.setParams === "function") {
      navigation.setParams({ openAction: undefined, eventId: undefined, source: undefined });
    }
  }, [events, navigation, route?.params?.eventId, route?.params?.openAction, visibleChurchLifeActions]);

  useEffect(() => {
    const ticketToken = extractEventTicketTokenFromValue(route?.params?.ticket || route?.params?.ticketToken || "");
    if (!ticketToken) return;
    if (handledEventTicketDeepLinkRef.current === ticketToken) return;
    handledEventTicketDeepLinkRef.current = ticketToken;

    const hasEventsAction = visibleChurchLifeActions.some(
      (action) => String(action?.key || "").trim().toLowerCase() === "events"
    );
    if (!hasEventsAction) {
      setFeedback("This account does not currently have Events access.");
      return;
    }

    setActiveAction("events");
    setFeedback("Opened from shared ticket link.");
    openMemberEventTicketModal({ ticketValue: ticketToken }).catch((err) => {
      setError(err?.message || "Could not open ticket.");
    });

    if (typeof navigation?.setParams === "function") {
      navigation.setParams({ ticket: undefined, ticketToken: undefined, source: undefined });
    }
  }, [navigation, openMemberEventTicketModal, route?.params?.ticket, route?.params?.ticketToken, visibleChurchLifeActions]);

  useEffect(() => {
    if (!activeVolunteerTerms.length || !hasPendingVolunteerTerms) {
      pendingVolunteerTermsPromptedRef.current = false;
      return;
    }
    if (pendingVolunteerTermsPromptedRef.current) return;
    pendingVolunteerTermsPromptedRef.current = true;
    if (activeAction !== "volunteer") {
      setActiveAction("volunteer");
    }
    setFeedback("Accept your department terms to unlock volunteer actions.");
  }, [activeAction, activeVolunteerTerms.length, hasPendingVolunteerTerms]);

  useEffect(() => {
    if (activeAction !== "household" || !status?.active) return;
    if (householdCandidatesPrefetchedRef.current) return;
    householdCandidatesPrefetchedRef.current = true;
    setHouseholdSearching(true);
    listChurchLifeHouseholdMemberCandidates({
      allowEmpty: true,
      includeAll: true,
      preferChildren: true,
      limit: 30,
    })
      .then((res) => {
        const rows = Array.isArray(res?.members) ? res.members : [];
        setHouseholdCandidates(rows);
      })
      .catch(() => {})
      .finally(() => {
        setHouseholdSearching(false);
      });
  }, [activeAction, status?.active]);

  useEffect(() => {
    if (!editingHouseholdChildId) return;
    const stillExists = householdChildren.some((child) => String(child?.id || "").trim() === editingHouseholdChildId);
    if (!stillExists) {
      setEditingHouseholdChildId("");
      setEditingHouseholdChildName("");
    }
  }, [editingHouseholdChildId, householdChildren]);

  const loadChurchLife = useCallback(async ({ silent = false } = {}) => {
    if (!token) {
      navigation.replace("Welcome");
      return;
    }

    if (!silent) setLoading(true);
    setError("");

    try {
      const statusRes = await getChurchLifeStatus();
      setStatus(statusRes || { active: false, memberId: null, subscription: null });

      if (!statusRes?.active) {
        setServices([]);
        setEvents([]);
        setGroups([]);
        setGroupMeetings([]);
        setVolunteerTerms([]);
        setVolunteerMemberPolicy({ appSections: [], pendingTerms: 0, hasPendingTerms: false });
        setVolunteerSchedules([]);
        setPrayerRequests([]);
        setChildrenCheckIns([]);
        setHouseholdChildren([]);
        setHouseholdCandidates([]);
        householdCandidatesPrefetchedRef.current = false;
        setEditingHouseholdChildId("");
        setEditingHouseholdChildName("");
        setFamilyRelationships([]);
        setFamilyCandidates([]);
        return;
      }

      const [servicesRes, eventsRes, groupsRes, volunteerTermsRes, volunteerSchedulesRes, prayersRes, childrenRes, householdRes, familyRes] =
        await Promise.all([
        listChurchLifeServices({ limit: 80 }).catch((err) => {
          if (shouldIgnoreChurchLifeModuleError(err)) {
            return { services: [], unavailable: true };
          }
          throw err;
        }),
        listChurchLifeEvents({ limit: 50, includePastDays: 0 }).catch((err) => {
          if (shouldIgnoreChurchLifeModuleError(err)) {
            return { events: [], unavailable: true };
          }
          throw err;
        }),
        listChurchLifeGroups({ limit: 80 }).catch((err) => {
          if (shouldIgnoreChurchLifeModuleError(err)) {
            return { groups: [], unavailable: true };
          }
          throw err;
        }),
        listChurchLifeVolunteerTerms({ limit: 80 }).catch((err) => {
          if (shouldIgnoreChurchLifeModuleError(err)) {
            return { volunteerTerms: [], unavailable: true };
          }
          throw err;
        }),
        listChurchLifeVolunteerSchedules({ limit: 80, includePastDays: 14 }).catch((err) => {
          if (shouldIgnoreChurchLifeModuleError(err)) {
            return { schedules: [], unavailable: true };
          }
          throw err;
        }),
        listChurchLifePrayerRequests({ limit: 40 }).catch((err) => {
          if (shouldIgnoreChurchLifeModuleError(err)) {
            return { prayerRequests: [], unavailable: true };
          }
          throw err;
        }),
        listChurchLifeChildrenCheckIns({ status: "open", limit: 120 }).catch((err) => {
          if (shouldIgnoreChurchLifeModuleError(err)) {
            return { checkIns: [], unavailable: true };
          }
          throw err;
        }),
        listChurchLifeHouseholdChildren({ includeInactive: false, limit: 120 }).catch((err) => {
          if (shouldIgnoreChurchLifeModuleError(err)) {
            return { children: [], unavailable: true };
          }
          throw err;
        }),
        listChurchLifeFamilyRelationships({ includeInactive: false, limit: 200 }).catch((err) => {
          if (shouldIgnoreChurchLifeModuleError(err)) {
            return { relationships: [], unavailable: true };
          }
          throw err;
        }),
      ]);
      setServices(Array.isArray(servicesRes?.services) ? servicesRes.services : []);
      setEvents(Array.isArray(eventsRes?.events) ? eventsRes.events : []);
      setGroups(Array.isArray(groupsRes?.groups) ? groupsRes.groups : []);
      setVolunteerTerms(Array.isArray(volunteerTermsRes?.volunteerTerms) ? volunteerTermsRes.volunteerTerms : []);
      const policyFromApi = volunteerTermsRes?.member?.volunteerPolicy;
      const policySections = Array.isArray(policyFromApi?.appSections)
        ? policyFromApi.appSections
            .map((item) => String(item || "").trim().toLowerCase())
            .filter((item) => item)
        : [];
      setVolunteerMemberPolicy({
        appSections: Array.from(new Set(policySections)),
        pendingTerms: Number(policyFromApi?.pendingTerms || 0),
        hasPendingTerms: policyFromApi?.hasPendingTerms === true,
      });
      setVolunteerSchedules(Array.isArray(volunteerSchedulesRes?.schedules) ? volunteerSchedulesRes.schedules : []);
      setPrayerRequests(Array.isArray(prayersRes?.prayerRequests) ? prayersRes.prayerRequests : []);
      setChildrenCheckIns(Array.isArray(childrenRes?.checkIns) ? childrenRes.checkIns : []);
      setHouseholdChildren(Array.isArray(householdRes?.children) ? householdRes.children : []);
      setFamilyRelationships(Array.isArray(familyRes?.relationships) ? familyRes.relationships : []);
    } catch (err) {
      setError(err?.message || "Could not load Home.");
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  }, [navigation, profile?.organizationId || profile?.churchId, shouldIgnoreChurchLifeModuleError, token]);

  useEffect(() => {
    loadChurchLife();
    const unsubscribe = navigation.addListener("focus", () => {
      loadChurchLife({ silent: true });
    });
    return unsubscribe;
  }, [navigation, loadChurchLife]);

  useEffect(() => {
    const groupId = String(selectedGroup?.id || "").trim();
    if (!status?.active || activeAction !== "groups" || !groupId) {
      setGroupMeetings([]);
      return;
    }

    let cancelled = false;
    (async () => {
      try {
        const meetingsRes = await listChurchLifeGroupMeetings(groupId, { limit: 40, includePastDays: 180 });
        if (cancelled) return;
        setGroupMeetings(Array.isArray(meetingsRes?.meetings) ? meetingsRes.meetings : []);
      } catch (err) {
        if (cancelled) return;
        setGroupMeetings([]);
        setError(err?.message || "Could not load group meetings.");
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [activeAction, selectedGroup?.id, status?.active]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadChurchLife({ silent: true });
  }, [loadChurchLife]);

  const submitVolunteerTermsAcceptance = async (term) => {
    const termId = String(term?.id || "").trim();
    if (!termId) throw new Error("Volunteer term reference is missing.");
    setAcceptingVolunteerTermId(termId);
    setError("");
    try {
      await acceptChurchLifeVolunteerTerm(termId);
      setFeedback("Department terms accepted.");
      await loadChurchLife({ silent: true });
    } finally {
      setAcceptingVolunteerTermId("");
    }
  };

  const submitCheckIn = async () => {
    const serviceId = String(selectedService?.id || "").trim();
    if (!serviceId) throw new Error("Select a service first.");
    const checkInMethod = "TAP";
    const throttleKey = serviceId;
    const now = Date.now();
    const previous = Number(recentCheckInSubmissionsRef.current.get(throttleKey) || 0);
    if (previous && now - previous < CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS) {
      throw new Error("Check-in already submitted. Please wait a moment before retrying.");
    }
    recentCheckInSubmissionsRef.current.set(throttleKey, now);
    try {
      const response = await createChurchLifeCheckIn({
        serviceId,
        method: checkInMethod,
        notes: String(checkInNotes || "").trim() || undefined,
      });
      setCheckInNotes("");
      const serviceLabel = response?.service?.serviceName || "service";
      const actionLabel = response?.idempotent ? "already checked in. Existing record reused" : "checked in";
      setFeedback(`You are ${actionLabel} for ${serviceLabel}.`);
      await loadChurchLife({ silent: true });
    } catch (err) {
      recentCheckInSubmissionsRef.current.delete(throttleKey);
      throw err;
    } finally {
      const cutoff = now - CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS * 6;
      for (const [key, timestamp] of recentCheckInSubmissionsRef.current.entries()) {
        if (Number(timestamp || 0) < cutoff) {
          recentCheckInSubmissionsRef.current.delete(key);
        }
      }
    }
  };

  const submitApology = async () => {
    const serviceId = String(selectedService?.id || "").trim();
    if (!serviceId) throw new Error("Select a service first.");
    const reason = String(apologyReason || "").trim();
    const message = String(apologyMessage || "").trim();
    if (!reason && !message) throw new Error("Add a reason or short message.");
    const response = await createChurchLifeApology({
      serviceId,
      reason: reason || undefined,
      message: message || undefined,
    });
    setApologyMessage("");
    setFeedback(`Apology submitted for ${response?.service?.serviceName || "service"}.`);
    await loadChurchLife({ silent: true });
  };

  const submitPrayer = async () => {
    const message = String(prayerMessage || "").trim();
    if (!message) throw new Error("Prayer message is required.");
    await createChurchLifePrayerRequest({
      category: prayerCategory,
      visibility: prayerVisibility,
      subject: String(prayerSubject || "").trim() || undefined,
      message,
    });
    setPrayerSubject("");
    setPrayerMessage("");
    setFeedback("Prayer request sent to your church team.");
    await loadChurchLife({ silent: true });
  };

  const searchFamilyMembers = async () => {
    const query = String(familySearch || "").trim();
    if (!query) throw new Error("Enter a member ID, phone, email, or name.");
    setFamilySearching(true);
    try {
      const res = await listChurchLifeFamilyCandidates({ search: query, limit: 30 });
      const rows = Array.isArray(res?.members) ? res.members : [];
      setFamilyCandidates(rows);
      setFeedback(rows.length ? `Found ${rows.length} family match candidate(s).` : "No CRM members matched your search.");
    } finally {
      setFamilySearching(false);
    }
  };

  const submitFamilyRelationshipAdd = async (memberRow) => {
    const memberPk = String(memberRow?.memberPk || "").trim();
    if (!memberPk) throw new Error("Selected member is missing an ID.");
    const relationshipType = String(familyRelationshipType || "OTHER").trim().toUpperCase() || "OTHER";
    const response = await createChurchLifeFamilyRelationship({
      relatedMemberPk: memberPk,
      relationshipType,
    });
    const memberName = String(memberRow?.fullName || memberRow?.memberId || "Member").trim() || "Member";
    const relationshipLabel = formatTokenLabel(response?.relationship?.relationshipType || relationshipType);
    setFeedback(`${memberName} added as ${relationshipLabel.toLowerCase()} in your family tree.`);
    await loadChurchLife({ silent: true });
    if (String(familySearch || "").trim()) {
      const refreshed = await listChurchLifeFamilyCandidates({ search: String(familySearch || "").trim(), limit: 30 });
      setFamilyCandidates(Array.isArray(refreshed?.members) ? refreshed.members : []);
    }
  };

  const submitFamilyRelationshipRemove = async (relationshipRow) => {
    const relationshipId = String(relationshipRow?.id || "").trim();
    if (!relationshipId) throw new Error("Relationship is missing an ID.");
    await deleteChurchLifeFamilyRelationship(relationshipId);
    const memberName = String(relationshipRow?.relatedMember?.fullName || relationshipRow?.relatedMember?.memberId || "Member").trim() || "Member";
    setFeedback(`${memberName} removed from your family tree.`);
    await loadChurchLife({ silent: true });
    if (String(familySearch || "").trim()) {
      const refreshed = await listChurchLifeFamilyCandidates({ search: String(familySearch || "").trim(), limit: 30 });
      setFamilyCandidates(Array.isArray(refreshed?.members) ? refreshed.members : []);
    }
  };

  const searchHouseholdMembers = async ({ allowEmpty = false, silent = false } = {}) => {
    const query = String(householdSearch || "").trim();
    if (!query && !allowEmpty) throw new Error("Enter a member ID, phone, email, or name.");
    setHouseholdSearching(true);
    try {
      const res = await listChurchLifeHouseholdMemberCandidates({
        search: query,
        allowEmpty: allowEmpty || !query,
        includeAll: true,
        preferChildren: true,
        limit: 30,
      });
      const rows = Array.isArray(res?.members) ? res.members : [];
      setHouseholdCandidates(rows);
      if (!silent) {
        if (query) {
          setFeedback(rows.length ? `Found ${rows.length} CRM member(s).` : "No CRM members matched your search.");
        } else {
          setFeedback(rows.length ? `Loaded ${rows.length} CRM member(s).` : "No household candidates are available yet.");
        }
      }
    } finally {
      setHouseholdSearching(false);
    }
  };

  const submitHouseholdMemberAdd = async (memberRow) => {
    const memberPk = String(memberRow?.memberPk || "").trim();
    if (!memberPk) throw new Error("Selected member is missing an ID.");
    const relationship = String(householdRelationship || "CHILD").trim().toUpperCase() || "CHILD";
    const response = await createChurchLifeHouseholdChild({
      childMemberPk: memberPk,
      relationship,
      shareAddress: true,
    });
    const memberName = String(memberRow?.fullName || memberRow?.memberId || "Member").trim() || "Member";
    const copiedFields = Array.isArray(response?.addressSync?.copiedFields) ? response.addressSync.copiedFields : [];
    const copiedAddress = response?.addressSync?.updated === true;
    const copiedAddressText = copiedAddress
      ? ` Address updated from CRM (${copiedFields.map((field) => field.replace(/([A-Z])/g, " $1").toLowerCase()).join(", ")}).`
      : "";
    setFeedback(`${memberName} added to your household.${copiedAddressText}`);
    await loadChurchLife({ silent: true });
    const refreshed = await listChurchLifeHouseholdMemberCandidates({
      search: String(householdSearch || "").trim(),
      allowEmpty: !String(householdSearch || "").trim(),
      includeAll: true,
      preferChildren: true,
      limit: 30,
    });
    setHouseholdCandidates(Array.isArray(refreshed?.members) ? refreshed.members : []);
  };

  const startHouseholdChildEdit = (child) => {
    const childId = String(child?.id || "").trim();
    if (!childId) throw new Error("Child profile is missing an id.");
    const label = String(child?.childName || child?.childMemberName || child?.childMemberId || "").trim();
    setEditingHouseholdChildId(childId);
    setEditingHouseholdChildName(label);
  };

  const cancelHouseholdChildEdit = () => {
    setEditingHouseholdChildId("");
    setEditingHouseholdChildName("");
  };

  const submitHouseholdChildEdit = async (child) => {
    const childId = String(child?.id || editingHouseholdChildId || "").trim();
    if (!childId) throw new Error("Child profile is missing an id.");
    const childName = String(editingHouseholdChildName || "").trim();
    if (!childName) throw new Error("Child name is required.");
    const response = await updateChurchLifeHouseholdChild(childId, { childName });
    const savedName =
      String(response?.child?.childName || response?.child?.childMemberName || childName).trim() || "Child";
    setFeedback(`${savedName} profile updated.`);
    setEditingHouseholdChildId("");
    setEditingHouseholdChildName("");
    await loadChurchLife({ silent: true });
  };

  const submitHouseholdChildRemove = async (child) => {
    const childId = String(child?.id || "").trim();
    if (!childId) throw new Error("Child profile is missing an id.");
    await deleteChurchLifeHouseholdChild(childId);
    const childLabel =
      String(child?.childName || child?.childMemberName || child?.childMemberId || "Household member").trim() ||
      "Household member";
    if (editingHouseholdChildId === childId) {
      cancelHouseholdChildEdit();
    }
    setFeedback(`${childLabel} removed from household.`);
    await loadChurchLife({ silent: true });
    const refreshed = await listChurchLifeHouseholdMemberCandidates({
      search: String(householdSearch || "").trim(),
      allowEmpty: !String(householdSearch || "").trim(),
      includeAll: true,
      preferChildren: true,
      limit: 30,
    });
    setHouseholdCandidates(Array.isArray(refreshed?.members) ? refreshed.members : []);
  };

  const confirmHouseholdChildRemove = (child) => {
    const childLabel =
      String(child?.childName || child?.childMemberName || child?.childMemberId || "this household member").trim() ||
      "this household member";
    Alert.alert(
      "Remove household member?",
      `This will remove ${childLabel} from your household list.`,
      [
        { text: "Cancel", style: "cancel" },
        {
          text: "Remove",
          style: "destructive",
          onPress: () => {
            performAction(() => submitHouseholdChildRemove(child));
          },
        },
      ]
    );
  };

  const submitChildPickup = async (checkInId, childName) => {
    const id = String(checkInId || "").trim();
    if (!id) throw new Error("Child check-in record is missing.");
    await pickupChurchLifeChildCheckIn(id, { checkoutMethod: "PARENT" });
    const label = String(childName || "Child").trim() || "Child";
    setFeedback(`${label} marked as collected.`);
    await loadChurchLife({ silent: true });
  };

  const submitEventRegistration = async (eventRow) => {
    const eventId = String(eventRow?.id || "").trim();
    if (!eventId) throw new Error("Event is missing id.");
    const isTicketed = eventRow?.isTicketed === true && Number(eventRow?.price || 0) > 0;
    if (isTicketed) {
      const checkout = await createChurchLifeEventTicketCheckout(eventId, { quantity: 1 });
      const checkoutUrl = checkout?.checkoutUrl || checkout?.paymentUrl;
      if (!checkoutUrl) throw new Error("Ticket checkout link is missing.");
      const title = String(eventRow?.title || checkout?.event?.title || "event").trim() || "event";
      const paymentIntentId = checkout?.paymentIntentId || checkout?.id || null;
      const mPaymentId = checkout?.mPaymentId || checkout?.m_payment_id || null;
      navigation.navigate("Pending", {
        intent: {
          ...checkout,
          purpose: "EVENT_TICKET",
          receiptKind: "EVENT_TICKET",
          source: checkout?.source || "EVENT_TICKET",
          eventId,
          eventTitle: title,
          paymentIntentId,
          mPaymentId,
          recipientChurchName: profile?.churchName || null,
        },
      });
      await Linking.openURL(checkoutUrl);
      setFeedback(`Opening ticket checkout for ${title}.`);
      return;
    }
    const response = await registerChurchLifeEvent(eventId);
    const title = String(response?.event?.title || eventRow?.title || "event").trim() || "event";
    const reused = response?.idempotent === true;
    setFeedback(reused ? `You are already registered for ${title}.` : `Registered for ${title}.`);
    await loadChurchLife({ silent: true });
    await openMemberEventTicketModal({ eventId });
  };

  const submitEventRegistrationCancel = async (eventRow) => {
    const eventId = String(eventRow?.id || "").trim();
    if (!eventId) throw new Error("Event is missing id.");
    const response = await cancelChurchLifeEventRegistration(eventId);
    const title = String(response?.event?.title || eventRow?.title || "event").trim() || "event";
    const reused = response?.idempotent === true;
    setFeedback(reused ? `Registration was already cancelled for ${title}.` : `Cancelled registration for ${title}.`);
    await loadChurchLife({ silent: true });
  };

  const submitMemberEventTicketCheckIn = async () => {
    const eventId = String(eventTicketEventId || eventTicketData?.event?.id || "").trim();
    if (!eventId) throw new Error("Event ticket is missing an event id.");
    setEventTicketSubmitting(true);
    try {
      const response = await checkInChurchLifeEvent(eventId);
      setEventTicketData(response || null);
      setEventTicketEventId(String(response?.event?.id || eventId));
      mergeChurchLifeEvent(response?.event);
      const eventTitle = String(response?.event?.title || eventTicketData?.event?.title || "event").trim() || "event";
      setFeedback(
        response?.idempotent
          ? `You are already checked in for ${eventTitle}.`
          : `Check-in confirmed for ${eventTitle}.`
      );
    } finally {
      setEventTicketSubmitting(false);
    }
  };

  const openEventPosterPreview = (eventRow) => {
    const uri = String(eventRow?.posterUrl || eventRow?.posterDataUrl || "").trim();
    if (!uri) return;
    setEventPosterPreview({
      uri,
      title: String(eventRow?.title || "Event poster").trim() || "Event poster",
    });
  };

  const closeEventPosterPreview = () => {
    setEventPosterPreview({ uri: "", title: "" });
  };

  const performAction = async (fn) => {
    try {
      setBusy(true);
      setError("");
      setFeedback("");
      await fn();
    } catch (err) {
      setError(err?.message || "Action failed.");
    } finally {
      setBusy(false);
    }
  };

  const canOpenStaffDesk = isStaffMemberCheckInRole(profile?.role, profile) || isStaffChildrenCheckInRole(profile?.role, profile);
  const formatTokenLabel = (value) =>
    String(value || "")
      .trim()
      .replace(/_/g, " ")
      .toLowerCase()
      .replace(/\b\w/g, (char) => char.toUpperCase());
  const formatHouseholdAddress = (row) => {
    const parts = [
      row?.addressLine1,
      row?.addressLine2,
      row?.suburb,
      row?.city,
      row?.province,
      row?.postalCode,
      row?.country,
    ]
      .map((item) => String(item || "").trim())
      .filter(Boolean);
    return parts.length ? parts.join(", ") : "";
  };
  const activeEventTicket = eventTicketData?.ticket || null;
  const activeEventTicketEvent = eventTicketData?.event || activeEventTicket?.event || null;
  const activeEventTicketRegistration = eventTicketData?.registration || null;
  const activeEventTicketStatus = String(activeEventTicket?.status || activeEventTicketRegistration?.status || "")
    .trim()
    .toUpperCase();
  const eventTicketCheckedIn = activeEventTicketStatus === "CHECKED_IN";
  const eventTicketHolderName = String(activeEventTicket?.holderName || activeEventTicketRegistration?.memberName || "").trim();
  const eventTicketHolderEmail = String(activeEventTicket?.holderEmail || activeEventTicketRegistration?.memberEmail || "").trim();
  const eventTicketHolderPhone = String(activeEventTicket?.holderPhone || activeEventTicketRegistration?.memberPhone || "").trim();
  const eventTicketIsMember = String(activeEventTicket?.kind || "").trim().toUpperCase() === "MEMBER";

  return (
    <Screen
      footer={<PrimaryButton label="Open giving" variant="ghost" onPress={() => navigation.navigate("Give")} />}
      contentContainerStyle={{ paddingBottom: spacing.xl }}
      footerContainerStyle={{ paddingTop: spacing.sm }}
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="ChurchLife" profile={profile} /> : null}
    >
      <BrandHeader />
      <TopHeroHeader
        tone="member"
        badge="ChurPay Home"
        title="Home"
        subtitle="Check in, send apologies, manage family, and stay close to church life."
        churchName={profile?.churchName}
        actions={[
          ...(canOpenStaffDesk ? [{ label: "Check-ins desk", onPress: () => navigation.navigate("AdminCheckIns") }] : []),
          { label: "Giving", onPress: () => navigation.navigate("Give") },
          { label: "History", onPress: () => navigation.navigate("MemberTransactions") },
          { label: "Alerts", onPress: () => navigation.navigate("Notifications") },
          { label: "Profile", onPress: () => navigation.navigate("Profile") },
        ]}
      />

      <Card style={{ gap: spacing.sm }} padding={spacing.lg}>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
          <View style={{ flex: 1, gap: spacing.xs }}>
            <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Your church hub</Text>
            <Text style={{ color: palette.muted }}>
              {status?.active ? "Your church home is ready with check-in, family, events, and prayer tools." : churchLifeAccessMessage(status)}
            </Text>
            {status?.memberId ? (
              <Text style={{ color: palette.primary, fontWeight: "700", fontSize: typography.small }}>Member ID: {status.memberId}</Text>
            ) : null}
            <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.small }}>{memberVolunteerRoleSummary}</Text>
          </View>
          <StatusChip label={status?.active ? "ACTIVE" : "LOCKED"} active={!!status?.active} />
        </View>
        <PrimaryButton label={refreshing ? "Refreshing..." : "Refresh"} variant="secondary" onPress={onRefresh} disabled={refreshing} />
      </Card>

      <ErrorBanner message={error} />

      {feedback ? (
        <Card
          style={{
            borderColor: palette.primary,
            backgroundColor: palette.focus,
          }}
        >
          <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>{feedback}</Text>
        </Card>
      ) : null}

      {loading ? <LoadingCards count={3} /> : null}

      {!loading && !status?.active ? (
        <EmptyStateCard
          icon="🔒"
          title="Church Life is locked"
          subtitle="Your church needs ACTIVE ChurPay Growth access. Giving still works normally."
          actionLabel="Go to giving"
          onAction={() => navigation.navigate("Give")}
        />
      ) : null}

      {!loading && status?.active ? (
        <>
          {memberHomeShortcuts.length ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <View style={{ gap: spacing.xs }}>
                <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Quick actions</Text>
                <Text style={{ color: palette.muted }}>Start with the things most members do every week.</Text>
              </View>
              <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                {memberHomeShortcuts.map((shortcut) => (
                  <Pressable
                    key={shortcut.key}
                    onPress={shortcut.onPress}
                    style={({ pressed }) => ({
                      flexBasis: "48%",
                      flexGrow: 1,
                      minHeight: 92,
                      borderRadius: radius.md,
                      borderWidth: 1,
                      borderColor: shortcut.highlight ? palette.primary : palette.border,
                      backgroundColor: shortcut.highlight ? palette.focus : palette.card,
                      paddingVertical: spacing.md,
                      paddingHorizontal: spacing.md,
                      gap: spacing.xs,
                      opacity: pressed ? 0.88 : 1,
                    })}
                  >
                    <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>{shortcut.label}</Text>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>{shortcut.meta}</Text>
                  </Pressable>
                ))}
              </View>
            </Card>
          ) : null}

          {homeWorkspaceCards.length ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <View style={{ gap: spacing.xs }}>
                <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Choose a space</Text>
                <Text style={{ color: palette.muted }}>Open one focused part of church life at a time instead of everything at once.</Text>
              </View>
              <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                {homeWorkspaceCards.map((workspace) => (
                  <Pressable
                    key={workspace.key}
                    onPress={() => {
                      setActiveWorkspace(workspace.key);
                      if (workspace.defaultAction) setActiveAction(String(workspace.defaultAction));
                    }}
                    style={({ pressed }) => ({
                      flexBasis: homeWorkspaceCards.length === 1 ? "100%" : "48%",
                      flexGrow: 1,
                      minHeight: 130,
                      borderRadius: radius.md,
                      borderWidth: 1,
                      borderColor: workspace.selected ? palette.primary : palette.border,
                      backgroundColor: workspace.selected ? palette.focus : palette.card,
                      paddingVertical: spacing.md,
                      paddingHorizontal: spacing.md,
                      gap: spacing.sm,
                      opacity: pressed ? 0.88 : 1,
                    })}
                  >
                    <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                      <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3, flex: 1 }}>{workspace.label}</Text>
                      <StatusChip
                        label={`${workspace.actionKeys.length} tool${workspace.actionKeys.length === 1 ? "" : "s"}`}
                        active={workspace.selected}
                      />
                    </View>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>{workspace.description}</Text>
                    <Text style={{ color: workspace.selected ? palette.primary : palette.text, fontWeight: "700", fontSize: typography.small }}>
                      {workspace.summary}
                    </Text>
                  </Pressable>
                ))}
              </View>
              {activeWorkspaceActions.length ? (
                <View style={{ gap: spacing.xs }}>
                  <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.small }}>{`${activeWorkspaceLabel} tools`}</Text>
                  <ChoicePillRow
                    options={activeWorkspaceActions.map((item) => ({ value: item.key, label: item.label }))}
                    value={activeAction}
                    onChange={(next) => setActiveAction(String(next))}
                  />
                </View>
              ) : null}
            </Card>
          ) : null}

          {hasPendingVolunteerTerms && activeAction !== "volunteer" ? (
            <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.focus }} padding={spacing.md}>
              <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h3 }}>
                Volunteer terms pending
              </Text>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Open Volunteer and accept department terms before serving workflows continue.
              </Text>
              <PrimaryButton label="Open volunteer" onPress={() => setActiveAction("volunteer")} disabled={busy} />
            </Card>
          ) : null}

          {activeAction === "events" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Upcoming events" subtitle="Published events from your church." />
              {events.length ? (
                <View style={{ gap: spacing.md }}>
                  {events.map((event) => {
                    const posterUri = String(event?.posterUrl || event?.posterDataUrl || "").trim();
                    const registrationStatus = String(event?.myRegistrationStatus || "")
                      .trim()
                      .toUpperCase();
                    const isRegistered = registrationStatus === "REGISTERED";
                    const isCheckedIn = registrationStatus === "CHECKED_IN";
                    const isTicketed = event?.isTicketed === true && Number(event?.price || 0) > 0;
                    const capacityRaw = Number(event?.capacity || 0);
                    const hasCapacity = Number.isFinite(capacityRaw) && capacityRaw > 0;
                    const registrationsCount = Math.max(0, Number(event?.registrationsCount || 0));
                    const availableSpots = hasCapacity
                      ? Math.max(
                          Number.isFinite(Number(event?.availableSpots))
                            ? Number(event?.availableSpots)
                            : capacityRaw - registrationsCount,
                          0
                        )
                      : null;
                    const isFull = hasCapacity ? event?.isFull === true || availableSpots <= 0 : false;
                    const canRegister = !isRegistered && !isCheckedIn && !isFull;
                    return (
                      <Card key={String(event?.id)} style={{ gap: spacing.sm }} padding={spacing.md}>
                        {posterUri ? (
                          <Pressable
                            onPress={() => openEventPosterPreview(event)}
                            style={{
                              borderRadius: radius.md,
                              borderWidth: 1,
                              borderColor: palette.border,
                              backgroundColor: palette.card,
                              overflow: "hidden",
                              width: "100%",
                            }}
                          >
                            <Image
                              source={{ uri: posterUri }}
                              style={{
                                width: "100%",
                                height: 240,
                                backgroundColor: palette.card,
                              }}
                              resizeMode="contain"
                            />
                          </Pressable>
                        ) : null}
                        <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "800" }}>{event?.title || "Event"}</Text>
                        <Body>{formatDateTimeLabel(event?.startsAt)}</Body>
                        {event?.venue ? <Body>{event.venue}</Body> : null}
                        {event?.isTicketed && Number.isFinite(Number(event?.price))
                          ? <Body>Ticket: {money(event?.price)}</Body>
                          : null}
                        {isTicketed ? (
                          <Text style={{ color: palette.muted, fontSize: typography.small }}>
                            Ticketed event. Tap Buy ticket to pay with PayFast.
                          </Text>
                        ) : null}
                        {hasCapacity ? (
                          <Body>
                            Seats: {registrationsCount}/{Math.trunc(capacityRaw)}{isFull ? " (Full)" : ""}
                          </Body>
                        ) : (
                          <Body>Registrations: {registrationsCount}</Body>
                        )}
                        {registrationStatus ? (
                          <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                            Your status: {registrationStatus.replace(/_/g, " ")}
                          </Text>
                        ) : null}
                        {event?.description ? <Text style={{ color: palette.muted }}>{event.description}</Text> : null}
                        {posterUri ? (
                          <Text style={{ color: palette.muted, fontSize: typography.small }}>Tap poster to view full image</Text>
                        ) : null}
                        {(isRegistered || isCheckedIn) ? (
                          <View style={{ gap: spacing.xs }}>
                            <PrimaryButton
                              label={busy || eventTicketLoading ? "Loading..." : "View ticket"}
                              variant="secondary"
                              onPress={() =>
                                performAction(() =>
                                  openMemberEventTicketModal({
                                    eventId: event?.id,
                                  })
                                )
                              }
                              disabled={busy || eventTicketLoading}
                            />
                            {isRegistered ? (
                              <PrimaryButton
                                label={busy ? "Saving..." : "Cancel registration"}
                                variant="ghost"
                                onPress={() => performAction(() => submitEventRegistrationCancel(event))}
                                disabled={busy}
                              />
                            ) : (
                              <Text style={{ color: palette.primary, fontWeight: "700", fontSize: typography.small }}>
                                Checked in. Ticket remains available for venue proof.
                              </Text>
                            )}
                          </View>
                        ) : (
                          <View style={{ gap: spacing.xs }}>
                            <PrimaryButton
                              label={busy ? "Saving..." : isTicketed ? "Buy ticket" : "Register"}
                              onPress={() => performAction(() => submitEventRegistration(event))}
                              disabled={busy || !canRegister}
                            />
                            {isTicketed ? (
                              <PrimaryButton
                                label={busy || eventTicketLoading ? "Loading..." : "View ticket"}
                                variant="secondary"
                                onPress={() =>
                                  performAction(() =>
                                    openMemberEventTicketModal({
                                      eventId: event?.id,
                                    })
                                  )
                                }
                                disabled={busy || eventTicketLoading}
                              />
                            ) : null}
                          </View>
                        )}
                        {!canRegister && !isRegistered && !isCheckedIn && isFull ? (
                          <Text style={{ color: palette.muted, fontSize: typography.small }}>
                            This event is currently full.
                          </Text>
                        ) : null}
                      </Card>
                    );
                  })}
                </View>
              ) : (
                <EmptyStateCard icon="📅" title="No events right now" subtitle="Your church will post events here." />
              )}
            </Card>
          ) : null}

          {activeAction === "groups" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="My groups" subtitle="Track your group role and meeting attendance." />
              {groups.length ? (
                <View style={{ gap: spacing.md }}>
                  <ChoicePillRow
                    options={groups.map((group) => ({ value: group.id, label: group.name || "Group" }))}
                    value={selectedGroup?.id || ""}
                    onChange={setSelectedGroupId}
                    mapLabel={(option) => option.label}
                  />

                  {selectedGroup ? (
                    <Card
                      style={{
                        gap: spacing.xs,
                        borderWidth: 1,
                        borderColor: palette.border,
                        backgroundColor: palette.focus,
                      }}
                      padding={spacing.md}
                    >
                      <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>
                        {selectedGroup?.name || "Group"}
                      </Text>
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>
                        {formatTokenLabel(selectedGroup?.groupType || "SMALL_GROUP")}
                        {selectedGroup?.membership?.role ? ` • Role: ${formatTokenLabel(selectedGroup.membership.role)}` : ""}
                      </Text>
                      {selectedGroup?.leaderName ? (
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          Leader: {selectedGroup.leaderName}
                        </Text>
                      ) : null}
                      {selectedGroup?.nextMeeting?.meetingDate ? (
                        <Text style={{ color: palette.primary, fontWeight: "700", fontSize: typography.small }}>
                          Next meeting: {formatDateLabel(selectedGroup.nextMeeting.meetingDate)}
                        </Text>
                      ) : null}
                      {selectedGroup?.myAttendance?.markedCount ? (
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          Attendance: {selectedGroup.myAttendance.presentCount}/{selectedGroup.myAttendance.markedCount}
                          {typeof selectedGroup?.myAttendance?.attendanceRate === "number"
                            ? ` (${selectedGroup.myAttendance.attendanceRate.toFixed(0)}%)`
                            : ""}
                        </Text>
                      ) : (
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          Attendance will appear after your first marked meeting.
                        </Text>
                      )}
                    </Card>
                  ) : null}

                  {groupMeetings.length ? (
                    <View style={{ gap: spacing.sm }}>
                      {groupMeetings.slice(0, 8).map((meeting) => (
                        <Card key={String(meeting?.id || `${meeting?.meetingDate || ""}-${meeting?.status || ""}`)} style={{ gap: spacing.xs }} padding={spacing.md}>
                          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                            <Text style={{ color: palette.text, fontWeight: "700" }}>
                              {formatDateLabel(meeting?.meetingDate || meeting?.startsAt)}
                            </Text>
                            <StatusChip label={formatTokenLabel(meeting?.status || "SCHEDULED")} active={String(meeting?.status || "") !== "CANCELLED"} />
                          </View>
                          {meeting?.startsAt ? (
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>
                              Starts: {formatDateTimeLabel(meeting.startsAt)}
                            </Text>
                          ) : null}
                          {meeting?.location ? (
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>{meeting.location}</Text>
                          ) : null}
                          {meeting?.myAttendanceStatus ? (
                            <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                              Your status: {formatTokenLabel(meeting.myAttendanceStatus)}
                            </Text>
                          ) : null}
                        </Card>
                      ))}
                    </View>
                  ) : (
                    <EmptyStateCard icon="👥" title="No group meetings yet" subtitle="Your leader will publish upcoming meetings here." />
                  )}
                </View>
              ) : (
                <EmptyStateCard icon="👥" title="No group assignment yet" subtitle="Ask your church admin to assign you to a group." />
              )}
            </Card>
          ) : null}

          {activeAction === "volunteer" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Volunteer ministry" subtitle="See your current roles and rota assignments." />

              {hasPendingVolunteerTerms ? (
                <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.focus }} padding={spacing.md}>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>
                    Terms acceptance required
                  </Text>
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>
                    Accept your department terms to unlock volunteer actions for your assignment.
                  </Text>
                </Card>
              ) : null}

              {volunteerTerms.length ? (
                <View style={{ gap: spacing.sm }}>
                  {volunteerTerms.map((term) => {
                    const ministryName = String(term?.ministryName || "Ministry").trim() || "Ministry";
                    const roleName = String(term?.ministryRoleName || "Role").trim() || "Role";
                    const statusText = String(term?.status || "ACTIVE")
                      .trim()
                      .toUpperCase();
                    const endDateLabel = term?.endDate ? formatDateLabel(term.endDate) : "Open-ended";
                    const policySections = Array.isArray(term?.departmentPolicy?.appSections) ? term.departmentPolicy.appSections : [];
                    const policySectionsLabel = policySections.length
                      ? policySections.map((section) => volunteerAppSectionLabel(section)).join(", ")
                      : "Volunteer";
                    const alertScopeLabel = volunteerAlertScopeLabel(term?.departmentPolicy?.alertScope);
                    const alertLocationLabel = term?.departmentPolicy?.alertIncludeLocation === false ? "no location" : "with location";
                    return (
                      <Card
                        key={String(term?.id || `${ministryName}-${roleName}-${term?.startDate || ""}`)}
                        style={{ gap: spacing.xs }}
                        padding={spacing.md}
                      >
                        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                          <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>
                            {`${ministryName} (${roleName})`}
                          </Text>
                          <StatusChip label={statusText} active={statusText === "ACTIVE" || statusText === "REVIEW_DUE"} />
                        </View>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {`Term: ${formatDateLabel(term?.startDate)} → ${endDateLabel}`}
                        </Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {`Load: ${String(term?.loadLevel || "NORMAL")} · Active roles: ${Number(term?.activeRolesCount || 0)}`}
                        </Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {`App access: ${policySectionsLabel}`}
                        </Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {`Alerts: ${alertScopeLabel} (${alertLocationLabel})`}
                        </Text>
                        {term?.termsAcceptancePending ? (
                          <Card style={{ gap: spacing.xs, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.background }} padding={spacing.sm}>
                            <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.small }}>
                              {String(term?.departmentPolicy?.memberTermsTitle || "Department terms")}
                            </Text>
                            {term?.departmentPolicy?.memberTermsText ? (
                              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                                {String(term.departmentPolicy.memberTermsText)}
                              </Text>
                            ) : null}
                            <PrimaryButton
                              label={
                                acceptingVolunteerTermId === String(term?.id || "") && busy
                                  ? "Accepting..."
                                  : "Accept department terms"
                              }
                              onPress={() => performAction(() => submitVolunteerTermsAcceptance(term))}
                              disabled={busy || acceptingVolunteerTermId === String(term?.id || "")}
                            />
                          </Card>
                        ) : term?.memberTermsStatus === "ACCEPTED" ? (
                          <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                            {`Terms accepted${term?.memberTermsAcceptedAt ? ` · ${formatDateLabel(term.memberTermsAcceptedAt)}` : ""}`}
                          </Text>
                        ) : null}
                      </Card>
                    );
                  })}
                </View>
              ) : (
                <EmptyStateCard
                  icon="🤝"
                  title="No volunteer roles yet"
                  subtitle="Your pastor/admin will assign ministry roles here."
                />
              )}

              {volunteerLocationSummary.length ? (
                <Card style={{ gap: spacing.xs, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
                  <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h3 }}>Where you are serving</Text>
                  {volunteerLocationSummary.map((item) => (
                    <Text key={item} style={{ color: palette.muted, fontSize: typography.small }}>
                      {`• ${item}`}
                    </Text>
                  ))}
                </Card>
              ) : null}

              <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
                <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h3 }}>Today&apos;s rota</Text>
                {todayVolunteerSchedules.length ? (
                  <View style={{ gap: spacing.sm }}>
                    {todayVolunteerSchedules.map((row) => (
                      <Card key={String(row?.id || "")} style={{ gap: spacing.xs }} padding={spacing.sm}>
                        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                          <Text style={{ color: palette.text, fontWeight: "700" }}>
                            {String(row?.title || row?.ministryName || "Schedule")}
                          </Text>
                          <StatusChip
                            label={String(row?.assignment?.status || "ASSIGNED").replaceAll("_", " ")}
                            active={String(row?.assignment?.status || "").toUpperCase() !== "DECLINED"}
                          />
                        </View>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {`${formatDateLabel(row?.scheduleDate)} · ${String(row?.ministryName || "Ministry")}`}
                        </Text>
                        {row?.assignment?.alertIncludeLocation !== false && (row?.serviceName || row?.campusName) ? (
                          <Text style={{ color: palette.muted, fontSize: typography.small }}>
                            {`Serving at: ${[row?.serviceName, row?.campusName].filter(Boolean).join(" · ")}`}
                          </Text>
                        ) : null}
                        {row?.assignment?.ministryRoleName ? (
                          <Text style={{ color: palette.primary, fontWeight: "700", fontSize: typography.small }}>
                            {`Role: ${row.assignment.ministryRoleName}`}
                          </Text>
                        ) : null}
                      </Card>
                    ))}
                  </View>
                ) : upcomingVolunteerSchedules.length ? (
                  <View style={{ gap: spacing.sm }}>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>
                      No rota assignment for today. Upcoming:
                    </Text>
                    {upcomingVolunteerSchedules.slice(0, 3).map((row) => (
                      <Card key={String(row?.id || "")} style={{ gap: spacing.xs }} padding={spacing.sm}>
                        <Text style={{ color: palette.text, fontWeight: "700" }}>{String(row?.title || row?.ministryName || "Schedule")}</Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {`${formatDateLabel(row?.scheduleDate)} · ${String(row?.ministryName || "Ministry")}`}
                        </Text>
                        {row?.assignment?.alertIncludeLocation !== false && (row?.serviceName || row?.campusName) ? (
                          <Text style={{ color: palette.muted, fontSize: typography.small }}>
                            {`Serving at: ${[row?.serviceName, row?.campusName].filter(Boolean).join(" · ")}`}
                          </Text>
                        ) : null}
                      </Card>
                    ))}
                  </View>
                ) : (
                  <Body muted>No rota assignments yet.</Body>
                )}
              </Card>
            </Card>
          ) : null}

          {activeAction === "checkin" || activeAction === "apologies" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <View style={{ gap: spacing.xs }}>
                <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Select service</Text>
                <Text style={{ color: palette.muted }}>Check-in and apologies are tied to one service.</Text>
              </View>

              {services.length ? (
                <>
                  <ChoicePillRow
                    options={services.map((service) => ({
                      value: service.id,
                      label: `${service.serviceName || "Service"} • ${formatDateLabel(service.serviceDate || service.startsAt)}`,
                    }))}
                    value={selectedService?.id || ""}
                    onChange={setSelectedServiceId}
                    mapLabel={(option) => option.label}
                  />
                  <Card
                    style={{
                      gap: spacing.xs,
                      borderWidth: 1,
                      borderColor: palette.border,
                      backgroundColor: palette.focus,
                    }}
                    padding={spacing.md}
                  >
                    <Text style={{ color: palette.text, fontWeight: "700" }}>{formatServiceLabel(selectedService)}</Text>
                    {selectedService?.startsAt ? <Body>Starts: {formatDateTimeLabel(selectedService.startsAt)}</Body> : null}
                    {activeServiceStatus?.checkedInAt ? (
                      <Text style={{ color: palette.primary, fontWeight: "700", fontSize: typography.small }}>
                        Checked in: {formatDateTimeLabel(activeServiceStatus.checkedInAt)}
                      </Text>
                    ) : null}
                    {activeServiceStatus?.checkInMethod ? (
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>
                        Mode: {formatTokenLabel(activeServiceStatus.checkInMethod)}
                      </Text>
                    ) : null}
                    {activeServiceStatus?.apologyStatus ? (
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>
                        Apology: {String(activeServiceStatus.apologyStatus).toUpperCase()}
                      </Text>
                    ) : null}
                  </Card>
                </>
              ) : (
                <EmptyStateCard icon="⛪" title="No published services" subtitle="Ask your church admin to publish at least one service." />
              )}
            </Card>
          ) : null}

          {activeAction === "children" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Children pickup" subtitle="Collect your checked-in children after service." />
              {childrenCheckIns.length ? (
                <View style={{ gap: spacing.sm }}>
                  {childrenCheckIns.map((row) => {
                    const checkedOut = String(row?.status || "").toUpperCase() === "CHECKED_OUT";
                    const childLabel = row?.childName || row?.childMemberId || "Child";
                    const serviceLabel = row?.serviceName
                      ? `${row.serviceName} • ${formatDateLabel(row?.serviceDate || row?.serviceStartsAt)}`
                      : formatDateLabel(row?.serviceDate || row?.serviceStartsAt);
                    return (
                      <Card key={String(row?.id || `${row?.childMemberId || "child"}-${row?.checkedInAt || ""}`)} style={{ gap: spacing.xs }} padding={spacing.md}>
                        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                          <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>{childLabel}</Text>
                          <StatusChip label={checkedOut ? "CHECKED OUT" : "CHECKED IN"} active={!checkedOut} />
                        </View>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>{serviceLabel || "Service"}</Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          Checked in: {formatDateTimeLabel(row?.checkedInAt)}
                        </Text>
                        {checkedOut ? (
                          <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                            Collected: {formatDateTimeLabel(row?.checkedOutAt)}
                          </Text>
                        ) : (
                          <PrimaryButton
                            label={busy ? "Confirming..." : "Confirm pickup"}
                            onPress={() => performAction(() => submitChildPickup(row?.id, childLabel))}
                            disabled={busy || !row?.id}
                          />
                        )}
                      </Card>
                    );
                  })}
                </View>
              ) : (
                <EmptyStateCard
                  icon="🧒"
                  title="No children to collect"
                  subtitle="When a teacher checks in your child, pickup will appear here."
                />
              )}
            </Card>
          ) : null}

          {activeAction === "family" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle
                title="Family Tree"
                subtitle="Build your real family network from church CRM profiles, even when relatives live at different addresses."
              />

              <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                  <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h3 }}>Current family network</Text>
                  <StatusChip
                    label={`${familySummary.total} link${familySummary.total === 1 ? "" : "s"}`}
                    active={familySummary.total > 0}
                  />
                </View>
                <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.xs }}>
                  <StatusChip label={`Spouse ${familySummary.spouse}`} active={familySummary.spouse > 0} />
                  <StatusChip label={`Children ${familySummary.children}`} active={familySummary.children > 0} />
                  <StatusChip label={`Parents ${familySummary.parents}`} active={familySummary.parents > 0} />
                  <StatusChip label={`Siblings ${familySummary.siblings}`} active={familySummary.siblings > 0} />
                </View>

                {familyRelationships.length ? (
                  <View style={{ gap: spacing.sm }}>
                    {familyLaneGroups.map((lane) => (
                      <Card key={lane.key} style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.sm}>
                        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.small }}>
                            {`${lane.icon} ${lane.label}`}
                          </Text>
                          <StatusChip
                            label={`${lane.rows.length} ${lane.rows.length === 1 ? "member" : "members"}`}
                            active
                          />
                        </View>
                        <View style={{ gap: spacing.xs }}>
                          {lane.rows.map((relationship) => {
                            const related = relationship?.relatedMember || {};
                            const relatedName = String(related?.fullName || related?.memberId || "").trim() || "Family member";
                            const relatedRole = String(related?.role || "").trim();
                            const relatedRoleLabel = relatedRole ? formatTokenLabel(relatedRole) : "";
                            const displayName = relatedRoleLabel ? `${relatedName} (${relatedRoleLabel})` : relatedName;
                            const relationshipLabel = formatTokenLabel(relationship?.relationshipType || "OTHER");
                            const contactLine = [related?.phone, related?.email].filter(Boolean).join(" • ");
                            const profileLine = [related?.memberId, related?.householdName, related?.householdRole].filter(Boolean).join(" • ");
                            return (
                              <Card
                                key={String(relationship?.id || `${relatedName}-${relationship?.relationshipType || "OTHER"}`)}
                                style={{ gap: spacing.xs, borderWidth: 1, borderColor: palette.border }}
                                padding={spacing.sm}
                              >
                                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                                  <Text style={{ color: palette.text, fontWeight: "700", flex: 1 }}>{displayName}</Text>
                                  <StatusChip
                                    label={relationship?.active === false ? "INACTIVE" : "ACTIVE"}
                                    active={relationship?.active !== false}
                                  />
                                </View>
                                <Text style={{ color: palette.muted, fontSize: typography.small }}>{relationshipLabel}</Text>
                                {profileLine ? <Text style={{ color: palette.muted, fontSize: typography.small }}>{profileLine}</Text> : null}
                                {contactLine ? <Text style={{ color: palette.muted, fontSize: typography.small }}>{contactLine}</Text> : null}
                                <PrimaryButton
                                  label={busy ? "Updating..." : "Remove from tree"}
                                  variant="secondary"
                                  onPress={() => performAction(() => submitFamilyRelationshipRemove(relationship))}
                                  disabled={busy || !relationship?.id}
                                />
                              </Card>
                            );
                          })}
                        </View>
                      </Card>
                    ))}
                  </View>
                ) : (
                  <Body muted>No family members linked yet.</Body>
                )}
              </Card>

              <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
                <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h3 }}>Add member from CRM</Text>
                <Body muted>Only members in your church can be linked. Use exact member ID or phone for faster match.</Body>
                <TextField
                  label="Member search"
                  value={familySearch}
                  onChangeText={setFamilySearch}
                  placeholder="Member ID, phone, email, or name"
                  autoCapitalize="none"
                />
                <ChoicePillRow
                  options={CHURCH_FAMILY_RELATIONSHIP_OPTIONS}
                  value={familyRelationshipType}
                  onChange={(next) => setFamilyRelationshipType(String(next || "OTHER"))}
                />
                <PrimaryButton
                  label={familySearching ? "Searching..." : "Search CRM"}
                  variant="secondary"
                  onPress={() => {
                    setError("");
                    setFeedback("");
                    searchFamilyMembers().catch((err) => setError(err?.message || "Could not search family candidates."));
                  }}
                  disabled={familySearching || busy || !String(familySearch || "").trim()}
                />

                {familyCandidates.length ? (
                  <View style={{ gap: spacing.sm }}>
                    {familyCandidates.map((member) => {
                      const memberPk = String(member?.memberPk || "").trim();
                      const memberLabel = String(member?.fullName || member?.memberId || "").trim() || "Member";
                      const roleLabel = formatTokenLabel(member?.role || "member");
                      const addressLabel = formatHouseholdAddress(member);
                      const existingTypes = Array.isArray(member?.existingRelationshipTypes)
                        ? member.existingRelationshipTypes.map((type) => formatTokenLabel(type)).join(", ")
                        : "";
                      return (
                        <Card key={memberPk || memberLabel} style={{ gap: spacing.xs }} padding={spacing.sm}>
                          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                            <Text style={{ color: palette.text, fontWeight: "700", flex: 1 }}>{memberLabel}</Text>
                            <StatusChip
                              label={member?.alreadyRelated ? "ALREADY RELATED" : "AVAILABLE"}
                              active={!member?.alreadyRelated}
                            />
                          </View>
                          <Text style={{ color: palette.muted, fontSize: typography.small }}>
                            {`${roleLabel}${member?.memberId ? ` • ${member.memberId}` : ""}`}
                          </Text>
                          {(member?.phone || member?.email) ? (
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>
                              {[member?.phone, member?.email].filter(Boolean).join(" • ")}
                            </Text>
                          ) : null}
                          {existingTypes ? (
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>{`Existing: ${existingTypes}`}</Text>
                          ) : null}
                          {addressLabel ? <Text style={{ color: palette.muted, fontSize: typography.small }}>{addressLabel}</Text> : null}
                          <PrimaryButton
                            label={busy ? "Saving..." : "Add to family tree"}
                            onPress={() => performAction(() => submitFamilyRelationshipAdd(member))}
                            disabled={busy || !memberPk || member?.alreadyRelated === true}
                          />
                        </Card>
                      );
                    })}
                  </View>
                ) : (
                  <Body muted>Search CRM to find church members and build your family tree.</Body>
                )}
              </Card>
            </Card>
          ) : null}

          {activeAction === "household" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle
                title="Household from CRM"
                subtitle="Household is for members who live at the same address. Use Family Tree for relatives living elsewhere."
              />

              <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
                <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h3 }}>Current household members</Text>
                {householdChildren.length ? (
                  <View style={{ gap: spacing.sm }}>
                    {householdChildren.map((child) => {
                      const childId = String(child?.id || "").trim();
                      const isEditingChild = childId && childId === editingHouseholdChildId;
                      const childLabel =
                        String(child?.childName || child?.childMemberName || child?.childMemberId || "").trim() || "Household member";
                      const relationshipLabel = formatTokenLabel(child?.relationship || "CHILD");
                      return (
                        <Card key={String(child?.id || `${childLabel}-${child?.createdAt || ""}`)} style={{ gap: spacing.xs }} padding={spacing.sm}>
                          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                            <Text style={{ color: palette.text, fontWeight: "700" }}>{childLabel}</Text>
                            <StatusChip label={child?.active === false ? "INACTIVE" : "ACTIVE"} active={child?.active !== false} />
                          </View>
                          <Text style={{ color: palette.muted, fontSize: typography.small }}>
                            {`${relationshipLabel}${child?.childMemberId ? ` • ${child.childMemberId}` : ""}`}
                          </Text>
                          {child?.ageGroup ? (
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>
                              {`Age group: ${formatTokenLabel(child.ageGroup)}`}
                            </Text>
                          ) : null}
                          {isEditingChild ? (
                            <View style={{ gap: spacing.xs }}>
                              <TextField
                                label="Child name"
                                value={editingHouseholdChildName}
                                onChangeText={setEditingHouseholdChildName}
                                placeholder="Child name"
                                autoCapitalize="words"
                              />
                              <View style={{ flexDirection: "row", gap: spacing.xs }}>
                                <PrimaryButton
                                  label={busy ? "Saving..." : "Save name"}
                                  onPress={() => performAction(() => submitHouseholdChildEdit(child))}
                                  disabled={busy || !String(editingHouseholdChildName || "").trim()}
                                  style={{ flex: 1 }}
                                />
                                <PrimaryButton
                                  label="Cancel"
                                  variant="ghost"
                                  onPress={cancelHouseholdChildEdit}
                                  disabled={busy}
                                  style={{ flex: 1 }}
                                />
                              </View>
                              <PrimaryButton
                                label="Remove from household"
                                variant="ghost"
                                onPress={() => confirmHouseholdChildRemove(child)}
                                disabled={busy || !childId}
                              />
                            </View>
                          ) : (
                            <View style={{ flexDirection: "row", gap: spacing.xs }}>
                              <PrimaryButton
                                label="Edit name"
                                variant="secondary"
                                onPress={() => {
                                  setError("");
                                  setFeedback("");
                                  startHouseholdChildEdit(child);
                                }}
                                disabled={busy || !childId}
                                style={{ flex: 1 }}
                              />
                              <PrimaryButton
                                label="Remove"
                                variant="ghost"
                                onPress={() => confirmHouseholdChildRemove(child)}
                                disabled={busy || !childId}
                                style={{ flex: 1 }}
                              />
                            </View>
                          )}
                        </Card>
                      );
                    })}
                  </View>
                ) : (
                  <Body muted>No household members added yet.</Body>
                )}
              </Card>

              <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
                <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h3 }}>Add from CRM</Text>
                <Body muted>Children are prioritized. Search by name, phone, email, or member ID if needed.</Body>
                <TextField
                  label="Member search"
                  value={householdSearch}
                  onChangeText={setHouseholdSearch}
                  placeholder="Member ID, phone, email, or name"
                  autoCapitalize="none"
                />
                <ChoicePillRow
                  options={[
                    { value: "CHILD", label: "Child" },
                    { value: "SPOUSE", label: "Spouse" },
                    { value: "SIBLING", label: "Sibling" },
                    { value: "PARENT", label: "Parent" },
                    { value: "OTHER", label: "Other" },
                  ]}
                  value={householdRelationship}
                  onChange={(next) => setHouseholdRelationship(String(next || "CHILD"))}
                />
                <PrimaryButton
                  label={householdSearching ? "Loading..." : String(householdSearch || "").trim() ? "Search CRM" : "Load CRM list"}
                  variant="secondary"
                  onPress={() => {
                    setError("");
                    setFeedback("");
                    searchHouseholdMembers({ allowEmpty: true }).catch((err) =>
                      setError(err?.message || "Could not load CRM members.")
                    );
                  }}
                  disabled={householdSearching || busy}
                />

                {householdCandidates.length ? (
                  <View style={{ gap: spacing.sm }}>
                    {householdCandidates.map((member) => {
                      const memberPk = String(member?.memberPk || "").trim();
                      const memberLabel = String(member?.fullName || member?.memberId || "").trim() || "Member";
                      const roleLabel = formatTokenLabel(member?.role || "member");
                      const addressLabel = formatHouseholdAddress(member);
                      return (
                        <Card key={memberPk || memberLabel} style={{ gap: spacing.xs }} padding={spacing.sm}>
                          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                            <Text style={{ color: palette.text, fontWeight: "700", flex: 1 }}>{memberLabel}</Text>
                            <StatusChip
                              label={member?.alreadyLinked ? "ALREADY LINKED" : "AVAILABLE"}
                              active={!member?.alreadyLinked}
                            />
                          </View>
                          <Text style={{ color: palette.muted, fontSize: typography.small }}>
                            {`${roleLabel}${member?.memberId ? ` • ${member.memberId}` : ""}`}
                          </Text>
                          {(member?.phone || member?.email) ? (
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>
                              {[member?.phone, member?.email].filter(Boolean).join(" • ")}
                            </Text>
                          ) : null}
                          {addressLabel ? (
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>{addressLabel}</Text>
                          ) : null}
                          <PrimaryButton
                            label={busy ? "Saving..." : "Add to household"}
                            onPress={() => performAction(() => submitHouseholdMemberAdd(member))}
                            disabled={busy || !memberPk || member?.alreadyLinked === true}
                          />
                        </Card>
                      );
                    })}
                  </View>
                ) : (
                  <Body muted>Use search or load CRM list to choose children you can add to your household.</Body>
                )}
              </Card>
            </Card>
          ) : null}

          {activeAction === "checkin" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Check in" subtitle="Track in-person attendance quickly." />
              <TextField
                label="Notes (optional)"
                value={checkInNotes}
                onChangeText={setCheckInNotes}
                placeholder="Optional check-in note"
              />
              <PrimaryButton label={busy ? "Checking in..." : "Check in now"} onPress={() => performAction(submitCheckIn)} disabled={busy || !selectedService} />
            </Card>
          ) : null}

          {activeAction === "apologies" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Submit apology" subtitle="Tell your church if you cannot attend this service." />
              <ChoicePillRow
                options={CHURCH_LIFE_APOLOGY_REASONS.map((reason) => ({ value: reason, label: reason }))}
                value={apologyReason}
                onChange={(next) => setApologyReason(String(next))}
              />
              <TextField
                label="Reason (optional)"
                value={apologyReason}
                onChangeText={setApologyReason}
                placeholder="Reason"
              />
              <View style={{ gap: spacing.xs }}>
                <Text style={{ color: palette.muted, fontSize: typography.small, fontWeight: "600" }}>Message (optional)</Text>
                <TextInput
                  value={apologyMessage}
                  onChangeText={setApologyMessage}
                  multiline
                  numberOfLines={4}
                  placeholder="Add a short message"
                  placeholderTextColor={palette.muted}
                  style={{
                    borderWidth: 1,
                    borderColor: palette.border,
                    borderRadius: radius.md,
                    backgroundColor: palette.card,
                    color: palette.text,
                    paddingHorizontal: spacing.md,
                    paddingVertical: spacing.sm,
                    minHeight: 96,
                    textAlignVertical: "top",
                  }}
                />
              </View>
              <PrimaryButton
                label={busy ? "Submitting..." : "Submit apology"}
                onPress={() => performAction(submitApology)}
                disabled={busy || !selectedService}
              />
            </Card>
          ) : null}

          {activeAction === "prayer" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Prayer request" subtitle="Sensitive categories default to restricted visibility." />
              <ChoicePillRow
                options={CHURCH_LIFE_PRAYER_CATEGORIES.map((category) => ({
                  value: category,
                  label: category.replaceAll("_", " "),
                }))}
                value={prayerCategory}
                onChange={(next) => setPrayerCategory(String(next))}
                mapLabel={(option) => option.label}
              />
              <ChoicePillRow
                options={CHURCH_LIFE_PRAYER_VISIBILITIES.map((visibility) => ({
                  value: visibility,
                  label: visibility.replaceAll("_", " "),
                }))}
                value={prayerVisibility}
                onChange={(next) => setPrayerVisibility(String(next))}
                mapLabel={(option) => option.label}
              />
              <TextField
                label="Subject (optional)"
                value={prayerSubject}
                onChangeText={setPrayerSubject}
                placeholder="Short subject"
              />
              <View style={{ gap: spacing.xs }}>
                <Text style={{ color: palette.muted, fontSize: typography.small, fontWeight: "600" }}>Prayer message</Text>
                <TextInput
                  value={prayerMessage}
                  onChangeText={setPrayerMessage}
                  multiline
                  numberOfLines={5}
                  placeholder="Share your prayer request"
                  placeholderTextColor={palette.muted}
                  style={{
                    borderWidth: 1,
                    borderColor: palette.border,
                    borderRadius: radius.md,
                    backgroundColor: palette.card,
                    color: palette.text,
                    paddingHorizontal: spacing.md,
                    paddingVertical: spacing.sm,
                    minHeight: 120,
                    textAlignVertical: "top",
                  }}
                />
              </View>
              <PrimaryButton
                label={busy ? "Sending..." : "Send prayer request"}
                onPress={() => performAction(submitPrayer)}
                disabled={busy}
              />

              <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
                <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h3 }}>My recent requests</Text>
                {prayerRequests.length ? (
                  <View style={{ gap: spacing.sm }}>
                    {prayerRequests.slice(0, 5).map((item) => (
                      <View
                        key={String(item?.id)}
                        style={{
                          borderWidth: 1,
                          borderColor: palette.border,
                          borderRadius: radius.md,
                          backgroundColor: palette.card,
                          padding: spacing.sm,
                          gap: spacing.xs,
                        }}
                      >
                        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                          <Text style={{ color: palette.text, fontWeight: "700" }}>
                            {String(item?.category || "GENERAL").replaceAll("_", " ")}
                          </Text>
                          <StatusChip label={String(item?.status || "NEW")} active />
                        </View>
                        <Body>{item?.subject || item?.message || "-"}</Body>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>{formatDateTimeLabel(item?.createdAt)}</Text>
                      </View>
                    ))}
                  </View>
                ) : (
                  <Body muted>No prayer requests yet.</Body>
                )}
              </Card>
            </Card>
          ) : null}
        </>
      ) : null}

      <Modal
        visible={eventTicketModalOpen}
        transparent
        animationType="fade"
        onRequestClose={closeEventTicketModal}
      >
        <View
          style={{
            flex: 1,
            backgroundColor: "rgba(0,0,0,0.75)",
            justifyContent: "center",
            padding: spacing.lg,
          }}
        >
          <Pressable style={StyleSheet.absoluteFill} onPress={closeEventTicketModal} />
          <Card
            style={{
              gap: spacing.sm,
              width: "100%",
              maxWidth: Math.min(viewportWidth - spacing.lg * 2, 560),
              alignSelf: "center",
              borderWidth: 1,
              borderColor: palette.border,
            }}
            padding={spacing.md}
          >
            <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>Event ticket</Text>
            {eventTicketLoading ? (
              <View style={{ alignItems: "center", justifyContent: "center", paddingVertical: spacing.xl, gap: spacing.sm }}>
                <ActivityIndicator color={palette.primary} />
                <Text style={{ color: palette.muted, fontSize: typography.small }}>Loading ticket...</Text>
              </View>
            ) : eventTicketData?.error ? (
              <View style={{ gap: spacing.sm }}>
                <ErrorBanner message={eventTicketData.error} />
                <PrimaryButton
                  label="Close"
                  variant="secondary"
                  onPress={closeEventTicketModal}
                />
              </View>
            ) : activeEventTicket ? (
              <View style={{ gap: spacing.sm }}>
                <View style={{ gap: spacing.xs }}>
                  <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>
                    {activeEventTicketEvent?.title || "Church event"}
                  </Text>
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>
                    {formatDateTimeLabel(activeEventTicketEvent?.startsAt)}
                  </Text>
                  {activeEventTicketEvent?.venue ? (
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>{activeEventTicketEvent.venue}</Text>
                  ) : null}
                </View>

                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                  <StatusChip
                    label={activeEventTicketStatus ? activeEventTicketStatus.replace(/_/g, " ") : "REGISTERED"}
                    active={eventTicketCheckedIn || activeEventTicketStatus === "REGISTERED"}
                  />
                  {eventTicketIsMember ? <Text style={{ color: palette.muted, fontSize: typography.small }}>Member ticket</Text> : null}
                </View>

                {activeEventTicket?.qrValue ? (
                  <View style={{ alignItems: "center", gap: spacing.xs }}>
                    <View
                      style={{
                        padding: spacing.md,
                        borderRadius: radius.md,
                        borderWidth: 1,
                        borderColor: palette.border,
                        backgroundColor: "#ffffff",
                      }}
                    >
                      <QRCode value={activeEventTicket.qrValue} size={180} />
                    </View>
                    <Text style={{ color: palette.muted, fontSize: typography.small, textAlign: "center" }}>
                      Show this QR at the venue for scan check-in.
                    </Text>
                  </View>
                ) : activeEventTicket?.qrImageUrl ? (
                  <View style={{ alignItems: "center", gap: spacing.xs }}>
                    <Image
                      source={{ uri: activeEventTicket.qrImageUrl }}
                      style={{
                        width: 180,
                        height: 180,
                        borderRadius: radius.md,
                        borderWidth: 1,
                        borderColor: palette.border,
                        backgroundColor: "#ffffff",
                      }}
                      resizeMode="contain"
                    />
                    <Text style={{ color: palette.muted, fontSize: typography.small, textAlign: "center" }}>
                      Show this QR at the venue for scan check-in.
                    </Text>
                  </View>
                ) : null}

                {activeEventTicket?.ticketCode ? (
                  <Card style={{ gap: spacing.xs, borderWidth: 1, borderColor: palette.border }} padding={spacing.sm}>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>Ticket code</Text>
                    <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>
                      {activeEventTicket.ticketCode}
                    </Text>
                    {eventTicketHolderName ? (
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>Holder: {eventTicketHolderName}</Text>
                    ) : null}
                    {eventTicketHolderEmail ? (
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>{eventTicketHolderEmail}</Text>
                    ) : null}
                    {!eventTicketHolderEmail && eventTicketHolderPhone ? (
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>{eventTicketHolderPhone}</Text>
                    ) : null}
                    {activeEventTicket?.checkedInAt ? (
                      <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                        Checked in: {formatDateTimeLabel(activeEventTicket.checkedInAt)}
                      </Text>
                    ) : null}
                  </Card>
                ) : null}

                {!eventTicketCheckedIn ? (
                  <PrimaryButton
                    label={eventTicketSubmitting ? "Checking in..." : "Check in now"}
                    onPress={() => {
                      setError("");
                      setFeedback("");
                      submitMemberEventTicketCheckIn().catch((err) => {
                        setError(err?.message || "Could not check in event ticket.");
                      });
                    }}
                    disabled={eventTicketSubmitting || eventTicketLoading}
                  />
                ) : (
                  <Text style={{ color: palette.primary, fontWeight: "700", fontSize: typography.small }}>
                    Check-in already confirmed. Keep this ticket as your proof.
                  </Text>
                )}
                <PrimaryButton
                  label={eventTicketLoading ? "Refreshing..." : "Refresh ticket"}
                  variant="ghost"
                  onPress={() =>
                    openMemberEventTicketModal({
                      eventId: eventTicketEventId || activeEventTicketEvent?.id,
                      ticketValue: activeEventTicket?.token || activeEventTicket?.webTicketUrl || activeEventTicket?.qrValue,
                    }).catch((err) => {
                      setError(err?.message || "Could not refresh ticket.");
                    })
                  }
                  disabled={eventTicketSubmitting || eventTicketLoading}
                />
                <PrimaryButton
                  label="Close"
                  variant="secondary"
                  onPress={closeEventTicketModal}
                  disabled={eventTicketSubmitting}
                />
              </View>
            ) : (
              <View style={{ gap: spacing.sm }}>
                <Text style={{ color: palette.muted }}>No ticket data yet.</Text>
                <PrimaryButton label="Close" variant="secondary" onPress={closeEventTicketModal} />
              </View>
            )}
          </Card>
        </View>
      </Modal>

      <Modal
        visible={!!eventPosterPreview.uri}
        transparent
        animationType="fade"
        onRequestClose={closeEventPosterPreview}
      >
        <View
          style={{
            flex: 1,
            backgroundColor: "rgba(0,0,0,0.75)",
            justifyContent: "center",
            padding: spacing.lg,
          }}
        >
          <Pressable style={StyleSheet.absoluteFill} onPress={closeEventPosterPreview} />
          <Card
            style={{
              gap: spacing.sm,
              width: "100%",
              maxWidth: Math.min(viewportWidth - spacing.lg * 2, 520),
              alignSelf: "center",
              borderWidth: 1,
              borderColor: palette.border,
            }}
            padding={spacing.md}
          >
            <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>
              {eventPosterPreview.title || "Event poster"}
            </Text>
            <View
              style={{
                width: "100%",
                height: Math.max(280, Math.min(viewportHeight * 0.65, 560)),
                borderRadius: radius.md,
                borderWidth: 1,
                borderColor: palette.border,
                backgroundColor: palette.card,
                overflow: "hidden",
              }}
            >
              {eventPosterPreview.uri ? (
                <Image
                  source={{ uri: eventPosterPreview.uri }}
                  style={{ width: "100%", height: "100%" }}
                  resizeMode="contain"
                />
              ) : null}
            </View>
            <PrimaryButton label="Close" variant="secondary" onPress={closeEventPosterPreview} />
          </Card>
        </View>
      </Modal>
    </Screen>
  );
}

function ConfirmScreen({ navigation, route }) {
  const { spacing, palette, typography } = useTheme();
  const { profile } = useContext(AuthContext);
  const [submitting, setSubmitting] = useState(false);
  const [cashSubmitting, setCashSubmitting] = useState(false);
  const [error, setError] = useState("");
  const fund = route.params?.fund;
  const amount = route.params?.amount;
  const externalGiving = route.params?.externalGiving || null;
  const isExternalGiving = Boolean(
    externalGiving?.joinCode &&
    (externalGiving?.organizationId || externalGiving?.churchId) &&
    (
      !(profile?.organizationId || profile?.churchId) ||
      String((externalGiving?.organizationId || externalGiving?.churchId)) !== String((profile?.organizationId || profile?.churchId))
    )
  );
  const recipientChurchName = isExternalGiving ? externalGiving?.churchName || "Recipient church" : profile?.churchName;
  const pricing = useMemo(() => estimateCheckoutPricing(Number(amount || 0)), [amount]);
  const cashPricing = useMemo(() => estimateCashPricing(Number(amount || 0)), [amount]);
  const [serviceDate, setServiceDate] = useState(nextSundayIso());
  const [notes, setNotes] = useState("");
  const [saveCard, setSaveCard] = useState(false);
  const [recurringFrequency, setRecurringFrequency] = useState("monthly");
  const [recurringCycles, setRecurringCycles] = useState("0");
  const [recurringBillingDate, setRecurringBillingDate] = useState(formatDateInput(new Date()));
  const [recurringSubmitting, setRecurringSubmitting] = useState(false);
  const canSaveCard = Boolean(profile?.email) && !isExternalGiving;
  const hasSavedCard = Boolean(profile?.hasSavedCard) && !isExternalGiving;

  const createIntent = async ({ useSavedCard = false } = {}) => {
    try {
      setSubmitting(true);
      setError("");
      const res = isExternalGiving
        ? await createExternalGivingPaymentIntent({
            joinCode: String(externalGiving?.joinCode || "").trim().toUpperCase(),
            fundId: fund?.id,
            amount: Number(amount),
            channel: "member_app",
          })
        : await createPaymentIntent({
            fundId: fund.id,
            amount: Number(amount),
            saveCard: !useSavedCard && saveCard,
            useSavedCard,
          });
      const payload = res?.data || res || {};
      const checkoutUrl = payload?.checkoutUrl || payload?.paymentUrl;
      if (checkoutUrl) {
        navigation.navigate("Pending", {
          intent: {
            ...payload,
            paymentIntentId: payload?.paymentIntentId || payload?.id || null,
            mPaymentId: payload?.mPaymentId || payload?.m_payment_id || null,
            fundName: payload?.fund?.name || fund?.name || null,
            recipientChurchName: payload?.church?.name || recipientChurchName || null,
            pricing: payload?.pricing || {
              donationAmount: Number(payload?.amount || pricing.donationAmount),
              churpayFee: Number(payload?.processingFee || pricing.churpayFee),
              totalCharged: Number(payload?.totalCharged || pricing.totalCharged),
            },
          },
        });
        await Linking.openURL(checkoutUrl);
      } else {
        throw new Error("Checkout link missing");
      }
    } catch (e) {
      setError(e?.message || "Could not start payment");
    } finally {
      setSubmitting(false);
    }
  };

  const createRecurring = async () => {
    try {
      setRecurringSubmitting(true);
      setError("");
      if (isExternalGiving) throw new Error("Recurring setup is only available for your own church.");
      if (!fund?.id) throw new Error("Choose a fund first");

      const cyclesValue = Number.parseInt(String(recurringCycles || "").trim(), 10);
      if (!Number.isInteger(cyclesValue) || cyclesValue < 0) {
        throw new Error("Cycles must be 0 or a positive number");
      }
      if (!isIsoDate(recurringBillingDate)) {
        throw new Error("Billing date must be YYYY-MM-DD");
      }

      const res = await createRecurringGiving({
        fundId: fund.id,
        amount: Number(amount),
        frequency: recurringFrequency,
        billingDate: recurringBillingDate,
        cycles: cyclesValue,
        notes: notes?.trim() ? notes.trim() : undefined,
      });

      const data = res?.data || {};
      const checkoutUrl = data?.checkoutUrl || res?.checkoutUrl || data?.paymentUrl || res?.paymentUrl;
      const setupPaymentIntentId = data?.setupPaymentIntentId || res?.setupPaymentIntentId;
      const mPaymentId = data?.mPaymentId || res?.mPaymentId;

      if (setupPaymentIntentId || mPaymentId) {
        navigation.navigate("Pending", {
          intent: {
            paymentIntentId: setupPaymentIntentId,
            mPaymentId,
            pricing: data?.pricing || pricing,
            amount: Number(amount),
          },
        });
      }

      if (checkoutUrl) {
        await Linking.openURL(checkoutUrl);
      } else {
        throw new Error("Recurring checkout link missing");
      }
    } catch (e) {
      setError(e?.message || "Could not start recurring setup");
    } finally {
      setRecurringSubmitting(false);
    }
  };

  const saveCash = async (flow) => {
    try {
      setCashSubmitting(true);
      setError("");
      const res = isExternalGiving
        ? await createExternalCashGiving({
            joinCode: String(externalGiving?.joinCode || "").trim().toUpperCase(),
            fundId: fund?.id,
            amount: Number(amount),
            flow,
            serviceDate,
            notes: notes?.trim() ? notes.trim() : undefined,
            channel: "member_app",
          })
        : await createCashGiving({
            fundId: fund.id,
            amount: Number(amount),
            flow,
            serviceDate,
            notes: notes?.trim() ? notes.trim() : undefined,
          });
      navigation.replace("CashReceipt", { cash: res });
    } catch (e) {
      setError(e?.message || "Could not save cash giving");
    } finally {
      setCashSubmitting(false);
    }
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.md }}>
          {hasSavedCard ? (
            <PrimaryButton
              label={submitting ? "Opening saved card..." : "Pay with saved card"}
              onPress={() => createIntent({ useSavedCard: true })}
              disabled={submitting || cashSubmitting || recurringSubmitting}
            />
          ) : null}
          <PrimaryButton
            label={submitting ? "Opening PayFast..." : saveCard ? "Pay with PayFast (save card)" : "Pay with PayFast"}
            onPress={() => createIntent({ useSavedCard: false })}
            disabled={submitting || cashSubmitting || recurringSubmitting}
          />
          {!isExternalGiving ? (
            <PrimaryButton
              label={recurringSubmitting ? "Opening recurring setup..." : "Set up recurring with PayFast"}
              variant="secondary"
              onPress={createRecurring}
              disabled={submitting || cashSubmitting || recurringSubmitting}
            />
          ) : null}
          {!isExternalGiving ? (
            <PrimaryButton
              label="Share a giving link (someone else pays)"
              variant="ghost"
              onPress={() =>
                navigation.navigate("GivingLink", {
                  fund,
                  amount: Number(amount),
                })
              }
              disabled={submitting || cashSubmitting || recurringSubmitting}
            />
          ) : null}
          <PrimaryButton
            label={cashSubmitting ? "Saving cash record..." : "Record as Cash (now)"}
            variant="secondary"
            onPress={() => saveCash("recorded")}
            disabled={submitting || cashSubmitting || recurringSubmitting}
          />
          <PrimaryButton
            label={cashSubmitting ? "Saving..." : "Prepare Cash (for service)"}
            variant="ghost"
            onPress={() => saveCash("prepared")}
            disabled={submitting || cashSubmitting || recurringSubmitting}
          />
          <PrimaryButton label="Back" variant="ghost" onPress={() => navigation.goBack()} />
        </View>
      }
    >
      <BrandHeader />
      <SectionTitle
        title={isExternalGiving ? "Confirm external payment" : "Confirm payment"}
        subtitle={
          isExternalGiving
            ? "You are giving to another church as a donor. Review details before PayFast."
            : "Review your giving details before redirecting to PayFast."
        }
        churchName={recipientChurchName}
      />
      <Card style={{ gap: spacing.md }}>
        {isExternalGiving ? (
          <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
            <Text style={{ color: palette.muted }}>Recipient church</Text>
            <Text style={{ color: palette.text, fontWeight: "700", maxWidth: "65%", textAlign: "right" }}>
              {recipientChurchName}
            </Text>
          </View>
        ) : null}
        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.muted }}>Fund</Text>
          <Text style={{ color: palette.text, fontWeight: "700", maxWidth: "65%", textAlign: "right" }}>{fund?.name || "-"}</Text>
        </View>
        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.muted }}>Donation</Text>
          <Text style={{ color: palette.text, fontWeight: "700" }}>{money(pricing.donationAmount)}</Text>
        </View>
        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.muted }}>Churpay fee</Text>
          <Text style={{ color: palette.text, fontWeight: "700" }}>{money(pricing.churpayFee)}</Text>
        </View>
        <View style={{ height: 1, backgroundColor: palette.border }} />
        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.text, fontWeight: "700" }}>Total today</Text>
          <Text style={{ color: palette.text, fontWeight: "800" }}>{money(pricing.totalCharged)}</Text>
        </View>
        <Text style={{ color: palette.muted, fontSize: typography.small }}>You will be redirected securely to PayFast to complete this payment.</Text>
        <View style={{ height: 1, backgroundColor: palette.border }} />
        {canSaveCard ? (
          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
            <View style={{ flex: 1, paddingRight: spacing.md }}>
              <Text style={{ color: palette.text, fontWeight: "700" }}>Save card for next time</Text>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                PayFast will remember your card so you can check out faster next time.
              </Text>
            </View>
            <Switch
              value={!!saveCard}
              onValueChange={setSaveCard}
              disabled={submitting || cashSubmitting || recurringSubmitting}
              trackColor={{ false: "#334155", true: palette.primary }}
              thumbColor={saveCard ? "#ffffff" : "#cbd5e1"}
            />
          </View>
        ) : (
          <Text style={{ color: palette.muted, fontSize: typography.small }}>
            {isExternalGiving ? "Saved-card checkout is only available for your own church." : "Add an email in Profile to enable saved card checkouts."}
          </Text>
        )}
      </Card>

      {!isExternalGiving ? (
      <Card style={{ gap: spacing.md }}>
        <View style={{ gap: spacing.xs }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Recurring setup</Text>
          <Text style={{ color: palette.muted }}>
            Set this amount to repeat automatically via PayFast. You will approve once now to activate it.
          </Text>
        </View>
        <View style={{ flexDirection: "row", gap: spacing.xs, flexWrap: "wrap" }}>
          {RECURRING_FREQUENCY_OPTIONS.map((option) => {
            const active = recurringFrequency === option.code;
            return (
              <Pressable
                key={option.code}
                onPress={() => setRecurringFrequency(option.code)}
                style={{
                  paddingVertical: spacing.xs,
                  paddingHorizontal: spacing.md,
                  borderRadius: 999,
                  borderWidth: 1,
                  borderColor: active ? palette.primary : palette.border,
                  backgroundColor: active ? palette.focus : palette.card,
                }}
              >
                <Text style={{ color: active ? palette.primary : palette.text, fontWeight: "700", fontSize: typography.small }}>
                  {option.label}
                </Text>
              </Pressable>
            );
          })}
        </View>
        <TextField
          label="Start billing date (YYYY-MM-DD)"
          value={recurringBillingDate}
          onChangeText={setRecurringBillingDate}
          placeholder={formatDateInput(new Date())}
          autoCapitalize="none"
        />
        <TextField
          label="Cycles (0 = ongoing)"
          value={recurringCycles}
          onChangeText={(raw) => setRecurringCycles(String(raw || "").replace(/[^0-9]/g, ""))}
          placeholder="0"
          keyboardType="number-pad"
        />
        <Text style={{ color: palette.muted, fontSize: typography.small }}>
          You can view and cancel plans anytime from the Recurring screen.
        </Text>
      </Card>
      ) : null}

      <Card style={{ gap: spacing.md }}>
        <View style={{ gap: spacing.xs }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Cash giving (no in-app payment)</Text>
          <Text style={{ color: palette.muted }}>
            {isExternalGiving
              ? "Record external donor cash giving for recipient church records. You will not be charged in the app."
              : "Record your cash giving for receipts and church records. You will not be charged in the app."}
          </Text>
        </View>

        <TextField
          label="Service date (YYYY-MM-DD)"
          value={serviceDate}
          onChangeText={setServiceDate}
          placeholder={nextSundayIso()}
          autoCapitalize="none"
        />
        <TextField
          label="Notes (optional)"
          value={notes}
          onChangeText={setNotes}
          placeholder="e.g. Sunday service giving"
        />

        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.muted }}>Cash amount</Text>
          <Text style={{ color: palette.text, fontWeight: "700" }}>{money(cashPricing.donationAmount)}</Text>
        </View>
        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.muted }}>Churpay record fee</Text>
          <Text style={{ color: palette.text, fontWeight: "700" }}>{money(cashPricing.churpayFee)}</Text>
        </View>
        <View style={{ height: 1, backgroundColor: palette.border }} />
        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.text, fontWeight: "700" }}>Total (cash)</Text>
          <Text style={{ color: palette.text, fontWeight: "800" }}>{money(cashPricing.totalCharged)}</Text>
        </View>
        <Text style={{ color: palette.muted, fontSize: typography.small }}>
          {isExternalGiving
            ? "Prepared cash records can be confirmed by the recipient church admin after counting."
            : "Prepared cash records can be confirmed by your church admin after counting."}
        </Text>
      </Card>
      <ErrorBanner message={error} />
    </Screen>
  );
}

function GivingLinkScreen({ navigation, route }) {
  const { spacing, palette, typography } = useTheme();
  const { profile } = useContext(AuthContext);
  const fund = route.params?.fund;
  const defaultAmount = Number(route.params?.amount || 0) || 0;

  const [allowOpenAmount, setAllowOpenAmount] = useState(false);
  const [amountFixed, setAmountFixed] = useState(defaultAmount ? String(defaultAmount) : "");
  const [expiresInHours, setExpiresInHours] = useState("48");
  const [maxUses, setMaxUses] = useState("1");
  const [message, setMessage] = useState("");
  const [creating, setCreating] = useState(false);
  const [error, setError] = useState("");
  const [result, setResult] = useState(null);

  const pricingPreview = useMemo(() => {
    const amt = Number(amountFixed || 0);
    if (!Number.isFinite(amt) || amt <= 0) return estimateCheckoutPricing(0);
    return estimateCheckoutPricing(amt);
  }, [amountFixed]);

  const shareUrl = result?.shareUrl || "";

  const onCreate = async () => {
    try {
      setCreating(true);
      setError("");
      if (!fund?.id) throw new Error("Choose a fund first");

      const hours = Number(expiresInHours || 48);
      const uses = Number(maxUses || 1);

      const payload = {
        fundId: fund.id,
        amountType: allowOpenAmount ? "OPEN" : "FIXED",
        expiresInHours: Number.isFinite(hours) ? hours : 48,
        maxUses: Number.isFinite(uses) ? uses : 1,
        message: message?.trim() ? message.trim() : undefined,
      };

      if (!allowOpenAmount) {
        const amt = Number(amountFixed);
        if (!Number.isFinite(amt) || amt <= 0) throw new Error("Enter a valid amount");
        payload.amountFixed = amt;
      }

      const res = await createGivingLink(payload);
      const share = res?.data?.shareUrl || "";
      if (!share) throw new Error("Share link missing");
      setResult({
        givingLink: res?.data?.givingLink || null,
        shareUrl: share,
        fund: res?.data?.fund || fund,
      });
    } catch (e) {
      setError(e?.message || "Could not create giving link");
    } finally {
      setCreating(false);
    }
  };

  const copyLink = async () => {
    if (!shareUrl) return;
    await Clipboard.setStringAsync(shareUrl);
    Alert.alert("Copied", "Giving link copied.");
  };

  const shareLink = async () => {
    if (!shareUrl) return;
    const title = `${profile?.churchName || "Churpay"} giving link`;
    const lines = [
      "Someone wants you to give on their behalf.",
      fund?.name ? `Fund: ${fund.name}` : null,
      allowOpenAmount ? "Amount: choose any amount" : `Amount: ${money(Number(amountFixed || 0))}`,
      message?.trim() ? `Message: ${message.trim()}` : null,
      `Link: ${shareUrl}`,
    ].filter(Boolean);
    await Share.share({ title, message: lines.join("\n") });
  };

  const openLink = async () => {
    if (!shareUrl) return;
    await Linking.openURL(shareUrl);
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          {!result ? (
            <PrimaryButton label={creating ? "Creating..." : "Create link"} onPress={onCreate} disabled={creating} />
          ) : (
            <View style={{ gap: spacing.sm }}>
              <PrimaryButton label="Share link" variant="secondary" onPress={shareLink} />
              <PrimaryButton label="Copy link" variant="ghost" onPress={copyLink} />
              <PrimaryButton label="Open link" variant="ghost" onPress={openLink} />
            </View>
          )}
          <PrimaryButton label="Back" variant="ghost" onPress={() => navigation.goBack()} />
        </View>
      }
    >
      <BrandHeader />
      <SectionTitle
        title="Share a giving link"
        subtitle="Let someone give on your behalf. They can open a link or scan a QR code to pay with PayFast."
        churchName={profile?.churchName}
      />

      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Details</Text>
        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.muted }}>Fund</Text>
          <Text style={{ color: palette.text, fontWeight: "700", maxWidth: "65%", textAlign: "right" }}>{fund?.name || "-"}</Text>
        </View>

        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
          <View style={{ flex: 1, paddingRight: spacing.md }}>
            <Text style={{ color: palette.text, fontWeight: "700" }}>Allow payer to choose amount</Text>
            <Text style={{ color: palette.muted, fontSize: typography.small }}>If enabled, the payer can enter any amount.</Text>
          </View>
          <Switch value={allowOpenAmount} onValueChange={setAllowOpenAmount} />
        </View>

        {!allowOpenAmount ? (
          <>
            <TextField label="Amount (fixed)" value={amountFixed} onChangeText={setAmountFixed} keyboardType="decimal-pad" placeholder="100" />
            <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
              <Text style={{ color: palette.muted }}>Churpay fee</Text>
              <Text style={{ color: palette.text, fontWeight: "700" }}>{money(pricingPreview.churpayFee)}</Text>
            </View>
            <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
              <Text style={{ color: palette.muted }}>Total charged</Text>
              <Text style={{ color: palette.text, fontWeight: "800" }}>{money(pricingPreview.totalCharged)}</Text>
            </View>
          </>
        ) : null}

        <TextField label="Message (optional)" value={message} onChangeText={setMessage} placeholder="e.g. Please give on my behalf" />

        <View style={{ flexDirection: "row", gap: spacing.sm }}>
          <View style={{ flex: 1 }}>
            <TextField label="Expires (hours)" value={expiresInHours} onChangeText={setExpiresInHours} keyboardType="number-pad" placeholder="48" />
          </View>
          <View style={{ flex: 1 }}>
            <TextField label="Max uses" value={maxUses} onChangeText={setMaxUses} keyboardType="number-pad" placeholder="1" />
          </View>
        </View>

        <Text style={{ color: palette.muted, fontSize: typography.small }}>
          This creates a secure link that expires automatically. It can be used up to the max uses you set.
        </Text>
      </Card>

      {result ? (
        <Card style={{ alignItems: "center", gap: spacing.md }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Scan QR to pay</Text>
          <Text style={{ color: palette.muted, textAlign: "center" }}>
            The payer can scan this QR code to open the link and pay with PayFast. No login required.
          </Text>
          <View style={{ padding: spacing.md, backgroundColor: "#fff", borderRadius: 16 }}>
            <QRCode value={shareUrl} size={200} />
          </View>
          <Text style={{ color: palette.muted, fontSize: typography.small }} numberOfLines={2}>
            {shareUrl}
          </Text>
        </Card>
      ) : null}

      <ErrorBanner message={error} />
    </Screen>
  );
}

function PendingScreen({ navigation, route }) {
  const { spacing, palette, radius, typography } = useTheme();
  const { profile } = useContext(AuthContext);
  const intent = route.params?.intent || {};
  const recipientChurchName = intent?.recipientChurchName || intent?.church?.name || profile?.churchName;
  const paymentIntentId = intent?.paymentIntentId || intent?.id || null;
  const fallbackRef = intent?.mPaymentId || intent?.m_payment_id || null;
  const [status, setStatus] = useState("PENDING");
  const [checking, setChecking] = useState(false);
  const [error, setError] = useState("");

  const checkStatus = useCallback(async () => {
    if (!paymentIntentId) return;
    try {
      setChecking(true);
      const latest = await getPaymentIntent(paymentIntentId);
      const nextStatus = String(latest?.status || "PENDING").toUpperCase();
      setStatus(nextStatus);

      if (nextStatus === "PAID") {
        const intentKind = String(intent?.receiptKind || intent?.purpose || intent?.source || "").trim().toUpperCase();
        const isEventTicket = intentKind === "EVENT_TICKET";
        const eventId = String(intent?.eventId || "").trim();
        if (isEventTicket && eventId) {
          await registerChurchLifeEvent(eventId, { ticketPaymentIntentId: paymentIntentId });
        }
        navigation.replace("Success", {
          intent: {
            ...intent,
            ...latest,
            paymentIntentId,
            mPaymentId: latest?.m_payment_id || fallbackRef,
            receiptKind: isEventTicket ? "EVENT_TICKET" : intent?.receiptKind || null,
          },
        });
        return;
      }

      if (nextStatus === "FAILED" || nextStatus === "CANCELLED") {
        setError(`Payment ${nextStatus.toLowerCase()}. You can try again.`);
      } else {
        setError("");
      }
    } catch (e) {
      setError(e?.message || "Could not verify payment status");
    } finally {
      setChecking(false);
    }
  }, [fallbackRef, intent, navigation, paymentIntentId]);

  useEffect(() => {
    if (!paymentIntentId) return;
    checkStatus();
    const timer = setInterval(checkStatus, 7000);
    return () => clearInterval(timer);
  }, [checkStatus, paymentIntentId]);

  const onCopyReference = async () => {
    if (!fallbackRef) return;
    await Clipboard.setStringAsync(fallbackRef);
    Alert.alert("Copied", "Payment reference copied.");
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label={checking ? "Checking..." : "Refresh status"} onPress={checkStatus} disabled={checking || !paymentIntentId} />
          <PrimaryButton label="Back home" variant="ghost" onPress={() => navigation.navigate(resolveMemberHomeRoute(profile))} />
        </View>
      }
    >
      <BrandHeader />
      <SectionTitle
        title="Payment pending"
        subtitle="Waiting for PayFast confirmation. Keep this screen open while payment completes."
        churchName={recipientChurchName}
      />
      <Card style={{ alignItems: "center", gap: spacing.md }}>
        <View
          style={{
            width: 104,
            height: 104,
            borderRadius: 52,
            alignItems: "center",
            justifyContent: "center",
            backgroundColor: palette.focus,
            borderWidth: 1,
            borderColor: palette.border,
          }}
        >
          <Text style={{ color: palette.primary, fontSize: 44 }}>⏳</Text>
        </View>
        <StatusChip label={status} active={status === "PAID" || status === "PENDING"} />
        <Text style={{ color: palette.muted, textAlign: "center" }}>
          {status === "PENDING" ? "Waiting for PayFast confirmation" : `Payment ${status.toLowerCase()}`}
        </Text>
        {fallbackRef ? (
          <View
            style={{
              width: "100%",
              paddingHorizontal: spacing.lg,
              paddingVertical: spacing.sm,
              borderRadius: radius.md,
              backgroundColor: palette.focus,
              borderWidth: 1,
              borderColor: palette.border,
              gap: spacing.sm,
            }}
          >
            <Text style={{ color: palette.muted, fontSize: typography.small }}>Reference</Text>
            <Text style={{ color: palette.text, fontWeight: "700" }}>{fallbackRef}</Text>
            <PrimaryButton label="Copy reference" variant="ghost" onPress={onCopyReference} />
          </View>
        ) : null}
      </Card>
      <ErrorBanner message={error} />
    </Screen>
  );
}

function SuccessScreen({ navigation, route }) {
  const { spacing, palette, radius, typography } = useTheme();
  const { profile } = useContext(AuthContext);
  const intent = route.params?.intent || {};
  const recipientChurchName = intent?.recipientChurchName || intent?.church?.name || profile?.churchName;
  const isPaid = String(intent?.status || "").toUpperCase() === "PAID";
  const paymentRef = intent?.mPaymentId || intent?.m_payment_id || null;
  const isEventTicket = String(intent?.receiptKind || intent?.purpose || intent?.source || "").trim().toUpperCase() === "EVENT_TICKET";
  const eventTitle = String(intent?.eventTitle || intent?.event?.title || "").trim() || "Event";
  const onShareReceipt = async () => {
    const message = [
      isEventTicket ? "Churpay event ticket receipt" : "Churpay receipt",
      `Amount: ${money(intent?.amount || 0)}`,
      isEventTicket ? `Event: ${eventTitle}` : intent?.fundName ? `Fund: ${intent.fundName}` : null,
      paymentRef ? `Reference: ${paymentRef}` : null,
      recipientChurchName ? `Church: ${recipientChurchName}` : null,
    ]
      .filter(Boolean)
      .join("\n");
    await Share.share({ title: "Churpay receipt", message });
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label="Back home" onPress={() => navigation.navigate(resolveMemberHomeRoute(profile))} />
          <PrimaryButton
            label="View transactions"
            variant="ghost"
            onPress={() => {
              if (isStaffRole(profile?.role, profile)) {
                navigation.navigate("AdminTransactions");
              } else {
                navigation.navigate("MemberTransactions");
              }
            }}
          />
          <PrimaryButton label="Share receipt" variant="secondary" onPress={onShareReceipt} />
        </View>
      }
    >
      <BrandHeader />
      <SectionTitle
        title={isEventTicket ? "Ticket payment complete" : "Thank you for giving"}
        subtitle={isEventTicket ? "Your ticket purchase was confirmed." : "Your generosity makes a difference."}
        churchName={recipientChurchName}
      />
      <Card style={{ alignItems: "center", gap: spacing.md }}>
        <View
          style={{
            width: 104,
            height: 104,
            borderRadius: 52,
            alignItems: "center",
            justifyContent: "center",
            backgroundColor: palette.focus,
            borderWidth: 1,
            borderColor: palette.border,
          }}
        >
          <Text style={{ color: palette.primary, fontSize: 48 }}>❤</Text>
        </View>
        <Body muted>
          {isPaid ? (isEventTicket ? "Ticket and registration confirmed" : "Payment confirmed") : "Payment created"}
        </Body>
        {isEventTicket ? <Text style={{ color: palette.text, fontWeight: "700" }}>{eventTitle}</Text> : null}
        {paymentRef ? (
          <View
            style={{
              paddingHorizontal: spacing.lg,
              paddingVertical: spacing.sm,
              borderRadius: radius.pill,
              backgroundColor: palette.focus,
            }}
          >
            <Text style={{ color: palette.text }}>Ref: {paymentRef}</Text>
          </View>
        ) : null}
      </Card>
    </Screen>
  );
}

function CashReceiptScreen({ navigation, route }) {
  const { spacing, palette, radius, typography } = useTheme();
  const { profile } = useContext(AuthContext);
  const cash = route.params?.cash || {};
  const receiptChurchName = cash?.church?.name || profile?.churchName || null;
  const status = String(cash?.status || "").toUpperCase() || "RECORDED";
  const reference = cash?.reference || null;
  const fundName = cash?.fund?.name || cash?.fundName || "-";
  const serviceDate = cash?.serviceDate || null;

  const statusLabel =
    status === "PREPARED"
      ? "Cash (Prepared)"
      : status === "CONFIRMED"
        ? "Cash (Confirmed)"
        : status === "REJECTED"
          ? "Cash (Rejected)"
          : "Cash (Recorded)";

  const onShareReceipt = async () => {
    const message = [
      "Churpay receipt (Cash)",
      `Amount: ${money(cash?.amount || 0)}`,
      `Status: ${statusLabel}`,
      serviceDate ? `Service date: ${serviceDate}` : null,
      fundName ? `Fund: ${fundName}` : null,
      reference ? `Reference: ${reference}` : null,
      receiptChurchName ? `Church: ${receiptChurchName}` : null,
    ]
      .filter(Boolean)
      .join("\n");
    await Share.share({ title: "Churpay receipt", message });
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label="Back home" onPress={() => navigation.navigate(resolveMemberHomeRoute(profile))} />
          <PrimaryButton label="View transactions" variant="ghost" onPress={() => navigation.navigate("MemberTransactions")} />
          <PrimaryButton label="Share receipt" variant="secondary" onPress={onShareReceipt} />
        </View>
      }
    >
      <BrandHeader />
      <SectionTitle
        title="Cash giving saved"
        subtitle="Recorded for receipts and church records."
        churchName={receiptChurchName}
      />
      <Card style={{ alignItems: "center", gap: spacing.md }}>
        <View
          style={{
            width: 104,
            height: 104,
            borderRadius: 52,
            alignItems: "center",
            justifyContent: "center",
            backgroundColor: palette.focus,
            borderWidth: 1,
            borderColor: palette.border,
          }}
        >
          <Text style={{ color: palette.primary, fontSize: 46 }}>💵</Text>
        </View>
        <StatusChip label={statusLabel} active={status !== "REJECTED"} />
        <Body muted>
          {status === "PREPARED"
            ? "This is a prepared record. Your church admin can confirm it after counting."
            : status === "REJECTED"
              ? "This cash record was rejected by an admin."
              : "Cash giving recorded."}
        </Body>

        <View
          style={{
            width: "100%",
            paddingHorizontal: spacing.lg,
            paddingVertical: spacing.sm,
            borderRadius: radius.md,
            backgroundColor: palette.focus,
            borderWidth: 1,
            borderColor: palette.border,
            gap: spacing.sm,
          }}
        >
          <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
            <Text style={{ color: palette.muted, fontSize: typography.small }}>Fund</Text>
            <Text style={{ color: palette.text, fontWeight: "700", maxWidth: "65%", textAlign: "right" }}>{fundName}</Text>
          </View>
          {serviceDate ? (
            <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>Service date</Text>
              <Text style={{ color: palette.text, fontWeight: "700" }}>{serviceDate}</Text>
            </View>
          ) : null}
          <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
            <Text style={{ color: palette.muted, fontSize: typography.small }}>Amount</Text>
            <Text style={{ color: palette.text, fontWeight: "800" }}>{money(cash?.amount || 0)}</Text>
          </View>
          {reference ? (
            <View style={{ gap: spacing.xs }}>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>Reference</Text>
              <Text style={{ color: palette.text, fontWeight: "700" }}>{reference}</Text>
            </View>
          ) : null}
        </View>
      </Card>
    </Screen>
  );
}

function MemberTransactionsScreen({ navigation }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { profile, token, logout } = useContext(AuthContext);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [txns, setTxns] = useState([]);

  const load = useCallback(async () => {
    if (!token) {
      navigation.replace("Welcome");
      return;
    }
    if (!(profile?.organizationId || profile?.churchId)) {
      navigation.replace("JoinChurch");
      return;
    }
    try {
      setLoading(true);
      setError("");
      const res = await listTransactions({ limit: 50 });
      setTxns(res?.transactions || []);
    } catch (e) {
      const message = e?.message || "Could not load transactions";
      if (String(message).toLowerCase().includes("unauthorized")) {
        await logout();
        navigation.replace("Login");
        return;
      }
      setError(message);
    } finally {
      setLoading(false);
    }
  }, [logout, navigation, profile?.organizationId || profile?.churchId, token]);

  useEffect(() => {
    load();
  }, [load]);

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label={loading ? "Refreshing..." : "Refresh"} onPress={load} disabled={loading} />
          <PrimaryButton label="Recurring plans" variant="secondary" onPress={() => navigation.navigate("RecurringGivings")} />
          <PrimaryButton label="Back home" variant="ghost" onPress={() => navigation.navigate(resolveMemberHomeRoute(profile))} />
        </View>
      }
    >
      <BrandHeader />
      <SectionTitle title="Your giving history" subtitle="PayFast and Cash records for receipts and church records." churchName={profile?.churchName} />
      {loading ? <LoadingCards count={3} /> : null}
      {!loading && txns.length ? (
        <View style={{ gap: spacing.sm }}>
          {txns.map((t) => {
            const status = String(t.status || "").toUpperCase();
            const provider = String(t.provider || "").toLowerCase();
            const isCash = provider === "cash";
            const persona = resolveTransactionPersona(t);
            const badge = isCash
              ? status === "PREPARED"
                ? "Cash (Prepared)"
                : status === "CONFIRMED"
                  ? "Cash (Confirmed)"
                  : status === "REJECTED"
                    ? "Cash (Rejected)"
                    : "Cash (Recorded)"
              : "PayFast";
            const when = t.serviceDate || t.createdAt;

            return (
              <Card key={t.id} style={{ gap: spacing.xs }}>
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
                  <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>{t.fundName || t.fundCode || "Fund"}</Text>
                  <View style={{ paddingHorizontal: spacing.sm, paddingVertical: 6, borderRadius: radius.pill, backgroundColor: palette.focus, borderWidth: 1, borderColor: palette.border }}>
                    <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.small }}>{badge}</Text>
                  </View>
                </View>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  {when ? String(when).slice(0, 10) : "-"} • Ref: {t.reference}
                </Text>
                {String(t.paymentSource || "").toUpperCase() === "EXTERNAL_GIVE" && t.churchName ? (
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>
                    Given to: {t.churchName}
                  </Text>
                ) : null}
                {persona.onBehalf ? (
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>
                    Paid for {persona.beneficiaryLabel} • Payer: {persona.payerLabel}
                  </Text>
                ) : persona.visitor ? (
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>Visitor: {persona.payerLabel}</Text>
                ) : null}
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
                  <StatusChip label={status || "UNKNOWN"} active={status === "PAID" || status === "RECORDED" || status === "CONFIRMED" || status === "PREPARED"} />
                  <Text style={{ color: palette.text, fontWeight: "800" }}>{money(t.amount || 0)}</Text>
                </View>
              </Card>
            );
          })}
        </View>
      ) : null}
      {!loading && !txns.length ? (
        <EmptyStateCard icon="📜" title="No records yet" subtitle="Your PayFast and cash records will appear here." actionLabel="Refresh" onAction={load} />
      ) : null}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function RecurringGivingsScreen({ navigation }) {
  const { spacing, palette, typography } = useTheme();
  const { profile, token, logout } = useContext(AuthContext);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [items, setItems] = useState([]);
  const [cancelingId, setCancelingId] = useState("");

  const load = useCallback(async () => {
    if (!token) {
      navigation.replace("Welcome");
      return;
    }
    if (!(profile?.organizationId || profile?.churchId)) {
      navigation.replace("JoinChurch");
      return;
    }
    try {
      setLoading(true);
      setError("");
      const res = await listRecurringGivings({ limit: 50 });
      setItems(res?.recurringGivings || []);
    } catch (e) {
      const message = e?.message || "Could not load recurring plans";
      if (String(message).toLowerCase().includes("unauthorized")) {
        await logout();
        navigation.replace("Login");
        return;
      }
      setError(message);
    } finally {
      setLoading(false);
    }
  }, [logout, navigation, profile?.organizationId || profile?.churchId, token]);

  useEffect(() => {
    load();
  }, [load]);

  const onCancel = (row) => {
    const recurringId = String(row?.id || "").trim();
    if (!recurringId) return;
    Alert.alert("Cancel recurring plan?", "Future automatic charges will stop for this plan.", [
      { text: "Keep plan", style: "cancel" },
      {
        text: "Cancel plan",
        style: "destructive",
        onPress: async () => {
          try {
            setCancelingId(recurringId);
            setError("");
            await cancelRecurringGiving(recurringId);
            await load();
          } catch (e) {
            setError(e?.message || "Could not cancel recurring plan");
          } finally {
            setCancelingId("");
          }
        },
      },
    ]);
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label={loading ? "Refreshing..." : "Refresh"} onPress={load} disabled={loading || !!cancelingId} />
          <PrimaryButton label="Back home" variant="ghost" onPress={() => navigation.navigate(resolveMemberHomeRoute(profile))} />
        </View>
      }
    >
      <BrandHeader />
      <SectionTitle
        title="Recurring plans"
        subtitle="Manage automatic PayFast donations."
        churchName={profile?.churchName}
      />
      {loading ? <LoadingCards count={3} /> : null}
      {!loading && items.length ? (
        <View style={{ gap: spacing.sm }}>
          {items.map((row) => {
            const status = String(row?.status || "").toUpperCase();
            const cycles = Number(row?.cycles || 0);
            const cyclesCompleted = Number(row?.cyclesCompleted || 0);
            const canCancel = status === "ACTIVE" || status === "PENDING_SETUP" || status === "PAUSED";
            const nextChargeDate = row?.nextBillingDate || row?.billingDate;
            const cycleLabel = cycles > 0 ? `${cyclesCompleted}/${cycles} cycles` : `${cyclesCompleted} cycles`;

            return (
              <Card key={row.id} style={{ gap: spacing.xs }}>
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.md }}>
                  <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2, flex: 1 }}>
                    {row?.fundName || row?.fundCode || "Fund"}
                  </Text>
                  <StatusChip label={status || "UNKNOWN"} active={isRecurringStatusActive(status)} />
                </View>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  {recurringFrequencyLabel(row?.frequency)} • Start: {row?.billingDate ? String(row.billingDate).slice(0, 10) : "-"}
                </Text>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  Next charge: {nextChargeDate ? String(nextChargeDate).slice(0, 10) : "-"} • {cycleLabel}
                </Text>
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
                  <View>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>Donation</Text>
                    <Text style={{ color: palette.text, fontWeight: "700" }}>{money(row?.donationAmount || 0)}</Text>
                  </View>
                  <View style={{ alignItems: "flex-end" }}>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>Total charged</Text>
                    <Text style={{ color: palette.text, fontWeight: "800" }}>{money(row?.grossAmount || 0)}</Text>
                  </View>
                </View>
                {row?.notes ? <Text style={{ color: palette.muted, fontSize: typography.small }}>{row.notes}</Text> : null}
                {canCancel ? (
                  <PrimaryButton
                    label={cancelingId === row.id ? "Cancelling..." : "Cancel plan"}
                    variant="ghost"
                    onPress={() => onCancel(row)}
                    disabled={!!cancelingId}
                    style={{ alignSelf: "flex-start", minWidth: 160 }}
                  />
                ) : null}
              </Card>
            );
          })}
        </View>
      ) : null}
      {!loading && !items.length ? (
        <EmptyStateCard
          icon="🔁"
          title="No recurring plans yet"
          subtitle="Create your first recurring plan from the Confirm payment screen."
          actionLabel="Back to giving"
          onAction={() => navigation.navigate("Give")}
        />
      ) : null}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function NotificationsScreen({ navigation }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { token, logout, profile, notificationsEnabled, notificationsSettingsLoading, pushActiveTokenCount } = useContext(AuthContext);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [items, setItems] = useState([]);
  const [unreadCount, setUnreadCount] = useState(0);
  const [openedNotification, setOpenedNotification] = useState(null);

  const load = useCallback(async () => {
    if (notificationsSettingsLoading) {
      setLoading(true);
      return;
    }
    if (!token) {
      navigation.replace("Welcome");
      return;
    }
    try {
      setLoading(true);
      setError("");
      const [countRes, listRes] = await Promise.all([
        safe(getUnreadNotificationCount()),
        listNotifications({ limit: 50 }),
      ]);
      setUnreadCount(Number(countRes?.count || 0));
      setItems(listRes?.notifications || []);
    } catch (e) {
      const message = e?.message || "Could not load alerts";
      if (String(message).toLowerCase().includes("unauthorized")) {
        await logout();
        navigation.replace("Login");
        return;
      }
      setError(message);
    } finally {
      setLoading(false);
    }
  }, [logout, navigation, notificationsEnabled, notificationsSettingsLoading, token]);

  useEffect(() => {
    load();
    const unsub = navigation.addListener("focus", load);
    return unsub;
  }, [load, navigation]);

  const onMarkAllRead = async () => {
    try {
      setError("");
      await markAllNotificationsRead();
      await load();
    } catch (e) {
      setError(e?.message || "Could not mark all as read");
    }
  };

  const openNotification = async (n) => {
    try {
      setError("");
      if (n?.id && !n?.readAt) {
        await markNotificationRead(n.id);
        setItems((prev) =>
          prev.map((it) => (it.id === n.id ? { ...it, readAt: new Date().toISOString() } : it))
        );
        setUnreadCount((c) => Math.max(0, Number(c || 0) - 1));
      }
      const title = n?.title || "Alert";
      const body = n?.body || "";
      setOpenedNotification({
        id: n?.id || null,
        title,
        body: body || " ",
        createdAt: n?.createdAt || null,
      });
    } catch (e) {
      setError(e?.message || "Could not open alert");
    }
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label={loading ? "Refreshing..." : "Refresh"} onPress={load} disabled={loading} variant="secondary" />
          <PrimaryButton
            label={unreadCount ? `Mark all read (${unreadCount})` : "Mark all read"}
            onPress={onMarkAllRead}
            disabled={loading || !unreadCount}
            variant="secondary"
          />
          {!notificationsEnabled ? (
            <PrimaryButton label="Enable push alerts" onPress={() => navigation.navigate("Profile")} variant="secondary" />
          ) : null}
          <PrimaryButton label="Back home" variant="ghost" onPress={() => navigation.navigate(resolveMemberHomeRoute(profile))} />
        </View>
      }
    >
      <BrandHeader />
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.md }}>
        <View style={{ flex: 1 }}>
          <SectionTitle title="Alerts" subtitle="Updates about your giving and account." />
        </View>
        {unreadCount ? <StatusChip label={`${unreadCount} new`} active /> : null}
      </View>

      {loading ? <LoadingCards count={3} /> : null}

      {!loading && items?.length ? (
        <View style={{ gap: spacing.sm }}>
          {items.map((n) => {
            const isUnread = !n.readAt;
            const when = n.createdAt ? new Date(n.createdAt).toLocaleString() : "";
            return (
              <Pressable key={n.id} onPress={() => openNotification(n)} style={{ opacity: 0.98 }}>
                <Card
                  style={{
                    gap: spacing.xs,
                    borderColor: isUnread ? palette.primary : palette.border,
                    borderWidth: 1,
                    backgroundColor: isUnread ? palette.focus : palette.card,
                  }}
                >
                  <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "flex-start", gap: spacing.sm }}>
                    <View style={{ flex: 1 }}>
                      <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>{n.title}</Text>
                      {when ? <Text style={{ color: palette.muted, fontSize: typography.small, marginTop: 2 }}>{when}</Text> : null}
                    </View>
                    {isUnread ? (
                      <View style={{ paddingHorizontal: spacing.sm, paddingVertical: 6, borderRadius: radius.pill, backgroundColor: palette.primary }}>
                        <Text style={{ color: palette.onPrimary, fontWeight: "800", fontSize: typography.small }}>NEW</Text>
                      </View>
                    ) : null}
                  </View>
                  {n.body ? <Text style={{ color: palette.muted, fontSize: typography.body, lineHeight: 20 }}>{n.body}</Text> : null}
                </Card>
              </Pressable>
            );
          })}
        </View>
      ) : null}

      {!loading && !notificationsEnabled ? (
        <Card style={{ gap: spacing.xs }}>
          <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Push alerts are off</Text>
          <Text style={{ color: palette.muted }}>
            In-app alerts still work. Enable push in Profile if you want phone notifications.
          </Text>
        </Card>
      ) : null}

      {!loading && notificationsEnabled && Number(pushActiveTokenCount || 0) === 0 ? (
        <Card style={{ gap: spacing.xs }}>
          <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Push setup pending</Text>
          <Text style={{ color: palette.muted }}>
            Alerts are enabled but this device is not registered yet. Open Profile and tap Retry push setup.
          </Text>
        </Card>
      ) : null}

      {!loading && !items?.length ? (
        <EmptyStateCard
          icon="🔔"
          title="No alerts yet"
          subtitle="When something happens, you’ll see it here."
          actionLabel="Refresh"
          onAction={load}
        />
      ) : null}

      <ErrorBanner message={error} />

      <Modal
        transparent
        animationType="fade"
        visible={!!openedNotification}
        onRequestClose={() => setOpenedNotification(null)}
      >
        <View style={styles.modalBackdrop}>
          <Card padding={0} style={{ width: "100%", maxWidth: 760, maxHeight: "94%", flex: 1, overflow: "hidden" }}>
            <View
              style={{
                paddingHorizontal: spacing.lg,
                paddingVertical: spacing.md,
                borderBottomWidth: 1,
                borderBottomColor: palette.border,
                gap: spacing.sm,
              }}
            >
              <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "flex-start", gap: spacing.md }}>
                <View style={{ flex: 1, gap: spacing.xs }}>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h1 }}>
                    {openedNotification?.title || "Alert"}
                  </Text>
                  {openedNotification?.createdAt ? (
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>
                      {new Date(openedNotification.createdAt).toLocaleString()}
                    </Text>
                  ) : null}
                </View>
                <Pressable onPress={() => setOpenedNotification(null)} style={{ paddingVertical: 6, paddingHorizontal: spacing.sm }}>
                  <Text style={{ color: palette.primary, fontWeight: "800" }}>Close</Text>
                </Pressable>
              </View>
              <Text style={{ color: palette.muted }}>
                Read the full message below without leaving the alerts screen.
              </Text>
            </View>
            <ScrollView style={{ flex: 1 }} contentContainerStyle={{ padding: spacing.lg, gap: spacing.md }}>
              <Text style={{ color: palette.text, lineHeight: 28, fontSize: typography.body }}>
                {openedNotification?.body || " "}
              </Text>
            </ScrollView>
            <View
              style={{
                paddingHorizontal: spacing.lg,
                paddingVertical: spacing.md,
                borderTopWidth: 1,
                borderTopColor: palette.border,
              }}
            >
              <PrimaryButton label="Close message" onPress={() => setOpenedNotification(null)} />
            </View>
          </Card>
        </View>
      </Modal>
    </Screen>
  );
}

function ProfileScreen({ navigation, route }) {
  const { spacing, palette, typography } = useTheme();
  const {
    profile,
    refreshProfile,
    setProfile,
    logout,
    token,
    notificationsEnabled,
    notificationsSettingsLoading,
    updateNotificationsEnabled,
    retryPushRegistration,
    refreshPushTokenState,
    pushRegistrationStatus,
    pushRegistrationMessage,
    pushActiveTokenCount,
    pushLastSeenAt,
    pushDiagnosticsLoading,
  } = useContext(AuthContext);
  const initialNameParts = useMemo(() => splitNameParts(profile?.fullName || ""), [profile?.fullName]);
  const [firstName, setFirstName] = useState(initialNameParts.firstName);
  const [lastName, setLastName] = useState(initialNameParts.lastName);
  const [phone, setPhone] = useState(profile?.phone || "");
  const [email, setEmail] = useState(profile?.email || "");
  const [dateOfBirth, setDateOfBirth] = useState(profile?.dateOfBirth || "");
  const [addressLine1, setAddressLine1] = useState(profile?.addressLine1 || "");
  const [addressLine2, setAddressLine2] = useState(profile?.addressLine2 || "");
  const [suburb, setSuburb] = useState(profile?.suburb || "");
  const [city, setCity] = useState(profile?.city || "");
  const [province, setProvince] = useState(profile?.province || "");
  const [postalCode, setPostalCode] = useState(profile?.postalCode || "");
  const [country, setCountry] = useState(profile?.country || "");
  const [alternatePhone, setAlternatePhone] = useState(profile?.alternatePhone || "");
  const [whatsappNumber, setWhatsappNumber] = useState(profile?.whatsappNumber || "");
  const [occupation, setOccupation] = useState(profile?.occupation || "");
  const [baptismStatus, setBaptismStatus] = useState(normalizeBaptismStatus(profile?.baptismStatus, "UNKNOWN"));
  const [emergencyContactName, setEmergencyContactName] = useState(profile?.emergencyContactName || "");
  const [emergencyContactPhone, setEmergencyContactPhone] = useState(profile?.emergencyContactPhone || "");
  const [emergencyContactRelation, setEmergencyContactRelation] = useState(profile?.emergencyContactRelation || "");
  const [biometricSupported, setBiometricSupported] = useState(false);
  const [biometricEnabled, setBiometricEnabledState] = useState(false);
  const [biometricLoading, setBiometricLoading] = useState(true);
  const [notificationsSaving, setNotificationsSaving] = useState(false);
  const [pushStatusRefreshing, setPushStatusRefreshing] = useState(false);
  const [whatsAppConsentLoading, setWhatsAppConsentLoading] = useState(true);
  const [whatsAppConsentSaving, setWhatsAppConsentSaving] = useState(false);
  const [whatsAppConsentUnavailable, setWhatsAppConsentUnavailable] = useState(false);
  const [whatsAppConsent, setWhatsAppConsent] = useState({
    whatsappOptIn: false,
    consentContact: false,
    consentData: false,
    consentUpdatedAt: null,
  });
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [completionAcceptTerms, setCompletionAcceptTerms] = useState(profile?.termsAcceptedAt ? true : false);
  const [completionAcceptCookies, setCompletionAcceptCookies] = useState(profile?.cookieConsentAt ? true : false);
  const [profileWorkspace, setProfileWorkspace] = useState("details");
  const requireCompletion = route?.params?.requireCompletion === true;
  const isStaff = isStaffRole(profile?.role, profile);
  const isChurchAdmin = isAdminRole(profile?.role);
  const canOpenStaffDesk = isStaffMemberCheckInRole(profile?.role, profile) || isStaffChildrenCheckInRole(profile?.role, profile);
  const canOpenMemberHome = !!(profile?.organizationId || profile?.churchId);
  const memberHomeRoute = resolveMemberHomeRoute(profile);
  const showMemberTabs = !requireCompletion && !isKioskMode(profile);
  const completionMissingKeys = useMemo(
    () =>
      getMissingRequiredProfileKeys({
        phone,
        dateOfBirth,
        addressLine1,
        suburb,
        city,
        province,
        postalCode,
        country,
        occupation,
        emergencyContactName,
        emergencyContactPhone,
        emergencyContactRelation,
        legalAcceptanceRequired: !(completionAcceptTerms && completionAcceptCookies),
      }),
    [
      addressLine1,
      city,
      country,
      dateOfBirth,
      emergencyContactName,
      emergencyContactPhone,
      emergencyContactRelation,
      occupation,
      phone,
      postalCode,
      province,
      suburb,
      completionAcceptTerms,
      completionAcceptCookies,
    ]
  );
  const completionMissingLabels = useMemo(
    () => completionMissingKeys.map((key) => GOOGLE_SIGNUP_REQUIRED_PROFILE_LABELS[key] || key),
    [completionMissingKeys]
  );

  useEffect(() => {
    if (!profile) navigation.replace("Welcome");
  }, [navigation, profile]);

  useEffect(() => {
    const nextParts = splitNameParts(profile?.fullName || "");
    setFirstName(nextParts.firstName);
    setLastName(nextParts.lastName);
    setPhone(profile?.phone || "");
    setEmail(profile?.email || "");
    setDateOfBirth(profile?.dateOfBirth || "");
    setAddressLine1(profile?.addressLine1 || "");
    setAddressLine2(profile?.addressLine2 || "");
    setSuburb(profile?.suburb || "");
    setCity(profile?.city || "");
    setProvince(profile?.province || "");
    setPostalCode(profile?.postalCode || "");
    setCountry(profile?.country || "");
    setAlternatePhone(profile?.alternatePhone || "");
    setWhatsappNumber(profile?.whatsappNumber || "");
    setOccupation(profile?.occupation || "");
    setBaptismStatus(normalizeBaptismStatus(profile?.baptismStatus, "UNKNOWN"));
    setEmergencyContactName(profile?.emergencyContactName || "");
    setEmergencyContactPhone(profile?.emergencyContactPhone || "");
    setEmergencyContactRelation(profile?.emergencyContactRelation || "");
    setCompletionAcceptTerms(profile?.termsAcceptedAt ? true : false);
    setCompletionAcceptCookies(profile?.cookieConsentAt ? true : false);
  }, [profile]);

  useEffect(() => {
    let cancelled = false;
    (async () => {
      try {
        setBiometricLoading(true);
        const capability = await canUseBiometrics();
        const enabled = await getBiometricEnabled().catch(() => false);
        if (!cancelled) {
          setBiometricSupported(!!capability?.ok);
          setBiometricEnabledState(!!enabled);
        }
      } finally {
        if (!cancelled) setBiometricLoading(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    let cancelled = false;

    (async () => {
      if (!token) return;
      try {
        setWhatsAppConsentLoading(true);
        setWhatsAppConsentUnavailable(false);
        const res = await getWhatsAppConsent();
        if (cancelled) return;
        if (res?.ok && res?.consent) {
          setWhatsAppConsent({
            whatsappOptIn: res.consent.whatsappOptIn === true,
            consentContact: res.consent.consentContact === true,
            consentData: res.consent.consentData === true,
            consentUpdatedAt: res.consent.consentUpdatedAt || null,
          });
          return;
        }
        if (res?.unavailable) {
          setWhatsAppConsentUnavailable(true);
          return;
        }
      } catch (e) {
        if (!cancelled) {
          setError(e?.message || "Could not load WhatsApp consent");
        }
      } finally {
        if (!cancelled) {
          setWhatsAppConsentLoading(false);
        }
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [token, profile?.id]);

  const onToggleBiometrics = async (nextValue) => {
    try {
      setError("");
      setBiometricLoading(true);
      const next = !!nextValue;
      const updated = await setBiometricEnabled(next);
      setBiometricEnabledState(!!updated);
      Alert.alert(
        "Biometric unlock",
        next
          ? "Enabled. Next time you open Churpay, you'll be prompted to unlock your session."
          : "Disabled. You can sign in with your password as normal."
      );
    } catch (e) {
      setBiometricEnabledState(false);
      setError(e?.message || "Could not update biometric settings");
    } finally {
      setBiometricLoading(false);
    }
  };

  const onToggleNotifications = async (nextValue) => {
    try {
      setError("");
      setNotificationsSaving(true);
      const next = !!nextValue;
      await updateNotificationsEnabled(next);
      Alert.alert(
        "Notifications",
        next
          ? "Alerts enabled. If you do not receive push notifications, use Retry push setup below."
          : "Alerts disabled. You can re-enable them anytime from Profile."
      );
    } catch (e) {
      setError(e?.message || "Could not update notification settings");
    } finally {
      setNotificationsSaving(false);
    }
  };

  const onRetryPushSetup = async () => {
    try {
      setError("");
      retryPushRegistration?.();
      setPushStatusRefreshing(true);
      await safe(new Promise((resolve) => setTimeout(resolve, 800)));
      await safe(refreshPushTokenState?.());
      Alert.alert("Push setup", "Retry started. If needed, open device settings and allow notifications.");
    } catch (e) {
      setError(e?.message || "Could not retry push setup");
    } finally {
      setPushStatusRefreshing(false);
    }
  };

  const onRefreshPushStatus = async () => {
    try {
      setError("");
      setPushStatusRefreshing(true);
      await refreshPushTokenState?.();
    } catch (e) {
      setError(e?.message || "Could not refresh push status");
    } finally {
      setPushStatusRefreshing(false);
    }
  };

  const onSaveWhatsAppConsent = async () => {
    try {
      setError("");
      setWhatsAppConsentSaving(true);
      const res = await updateWhatsAppConsent({
        whatsappOptIn: whatsAppConsent.whatsappOptIn === true,
        consentContact: whatsAppConsent.consentContact === true,
        consentData: whatsAppConsent.consentData === true,
        consentSource: "member_app",
      });
      if (res?.ok && res?.consent) {
        setWhatsAppConsent({
          whatsappOptIn: res.consent.whatsappOptIn === true,
          consentContact: res.consent.consentContact === true,
          consentData: res.consent.consentData === true,
          consentUpdatedAt: res.consent.consentUpdatedAt || null,
        });
        setProfile((current) =>
          current
            ? {
                ...current,
                consentContact: res.consent.consentContact === true,
                consentData: res.consent.consentData === true,
                consentUpdatedAt: res.consent.profileConsentUpdatedAt || res.consent.consentUpdatedAt || null,
              }
            : current
        );
        setWhatsAppConsentUnavailable(false);
        Alert.alert("WhatsApp consent updated");
        return;
      }
      if (res?.unavailable) {
        setWhatsAppConsentUnavailable(true);
        throw new Error(res?.error || "WhatsApp consent service is unavailable right now.");
      }
      throw new Error("Could not update WhatsApp consent");
    } catch (e) {
      setError(e?.message || "Could not update WhatsApp consent");
    } finally {
      setWhatsAppConsentSaving(false);
    }
  };

  const onSave = async () => {
    try {
      setLoading(true);
      setError("");
      const updates = {};

      const currentNameParts = splitNameParts(profile?.fullName || "");
      const nextFirstName = String(firstName || "").trim();
      const nextLastName = String(lastName || "").trim();
      const fullNameChanged =
        nextFirstName !== currentNameParts.firstName || nextLastName !== currentNameParts.lastName;
      if (fullNameChanged) {
        if (!nextFirstName) throw new Error("Name is required.");
        if (!nextLastName) throw new Error("Surname is required.");
      }
      const nextFullName = combineNameParts(nextFirstName, nextLastName);
      const nextPhone = String(phone || "").trim();
      const nextEmail = String(email || "").trim();

      const nextAddressLine1 = String(addressLine1 || "").trim();
      const nextAddressLine2 = String(addressLine2 || "").trim();
      const nextSuburb = String(suburb || "").trim();
      const nextCity = String(city || "").trim();
      const nextProvince = String(province || "").trim();
      const nextPostalCode = String(postalCode || "").trim();
      const nextCountry = String(country || "").trim();
      const nextAlternatePhone = String(alternatePhone || "").trim();
      const nextWhatsappNumber = String(whatsappNumber || "").trim();
      const nextOccupation = String(occupation || "").trim();
      const nextBaptismStatus = normalizeBaptismStatus(baptismStatus, "UNKNOWN");
      const nextEmergencyContactName = String(emergencyContactName || "").trim();
      const nextEmergencyContactPhone = String(emergencyContactPhone || "").trim();
      const nextEmergencyContactRelation = String(emergencyContactRelation || "").trim();

      if (nextFullName !== String(profile?.fullName || "").trim()) updates.fullName = nextFullName;
      if (nextPhone !== String(profile?.phone || "").trim()) updates.phone = nextPhone;
      if (nextEmail !== String(profile?.email || "").trim()) updates.email = nextEmail;

      const dobRaw = String(dateOfBirth || "").trim();
      const currentDob = String(profile?.dateOfBirth || "").trim();
      const currentDobNormalized = currentDob ? normalizeBirthDateInput(currentDob) : null;
      if (!dobRaw && currentDob) {
        updates.dateOfBirth = null; // allow clearing
      } else if (dobRaw) {
        const normalizedDob = normalizeBirthDateInput(dobRaw);
        if (!normalizedDob) {
          throw new Error("Date of birth must be YYYY-MM-DD (or DD-MM-YYYY) and cannot be in the future.");
        }
        if (normalizedDob !== currentDobNormalized) updates.dateOfBirth = normalizedDob;
      }

      if (requireCompletion) {
        if (!nextFirstName) throw new Error("Name is required.");
        if (!nextLastName) throw new Error("Surname is required.");
        const completionMissing = getMissingRequiredProfileKeys({
          phone: nextPhone,
          dateOfBirth: dobRaw,
          addressLine1: nextAddressLine1,
          suburb: nextSuburb,
          city: nextCity,
          province: nextProvince,
          postalCode: nextPostalCode,
          country: nextCountry,
          occupation: nextOccupation,
          emergencyContactName: nextEmergencyContactName,
          emergencyContactPhone: nextEmergencyContactPhone,
          emergencyContactRelation: nextEmergencyContactRelation,
        });
        if (completionMissing.length) {
          const fieldLabel = GOOGLE_SIGNUP_REQUIRED_PROFILE_LABELS[completionMissing[0]] || completionMissing[0];
          throw new Error(`${fieldLabel} is required.`);
        }
        if (!completionAcceptTerms) {
          throw new Error("Accept Terms and Conditions to continue.");
        }
        if (!completionAcceptCookies) {
          throw new Error("Accept Privacy and cookie consent to continue.");
        }
      }

      const profileFieldUpdates = [
        ["addressLine1", nextAddressLine1, String(profile?.addressLine1 || "").trim()],
        ["addressLine2", nextAddressLine2, String(profile?.addressLine2 || "").trim()],
        ["suburb", nextSuburb, String(profile?.suburb || "").trim()],
        ["city", nextCity, String(profile?.city || "").trim()],
        ["province", nextProvince, String(profile?.province || "").trim()],
        ["postalCode", nextPostalCode, String(profile?.postalCode || "").trim()],
        ["country", nextCountry, String(profile?.country || "").trim()],
        ["alternatePhone", nextAlternatePhone, String(profile?.alternatePhone || "").trim()],
        ["whatsappNumber", nextWhatsappNumber, String(profile?.whatsappNumber || "").trim()],
        ["occupation", nextOccupation, String(profile?.occupation || "").trim()],
        ["emergencyContactName", nextEmergencyContactName, String(profile?.emergencyContactName || "").trim()],
        ["emergencyContactPhone", nextEmergencyContactPhone, String(profile?.emergencyContactPhone || "").trim()],
        ["emergencyContactRelation", nextEmergencyContactRelation, String(profile?.emergencyContactRelation || "").trim()],
      ];
      for (const [field, nextValue, currentValue] of profileFieldUpdates) {
        if (nextValue !== currentValue) updates[field] = nextValue || null;
      }
      if (nextBaptismStatus !== normalizeBaptismStatus(profile?.baptismStatus, "UNKNOWN")) {
        updates.baptismStatus = nextBaptismStatus;
      }
      if (requireCompletion && completionAcceptTerms) updates.acceptTerms = true;
      if (requireCompletion && completionAcceptCookies) updates.acceptCookies = true;

      if (!Object.keys(updates).length) {
        if (requireCompletion) {
          const completionMissingNoChange = getMissingRequiredProfileKeys({
            phone: nextPhone,
            dateOfBirth: dobRaw,
            addressLine1: nextAddressLine1,
            suburb: nextSuburb,
            city: nextCity,
            province: nextProvince,
            postalCode: nextPostalCode,
            country: nextCountry,
            occupation: nextOccupation,
            emergencyContactName: nextEmergencyContactName,
            emergencyContactPhone: nextEmergencyContactPhone,
            emergencyContactRelation: nextEmergencyContactRelation,
            legalAcceptanceRequired: !(completionAcceptTerms && completionAcceptCookies),
          });
          if (!completionMissingNoChange.length) {
            await AsyncStorage.removeItem(GOOGLE_SIGNUP_COMPLETION_PENDING_KEY).catch(() => {});
            Alert.alert("Profile completed", "Your account setup is complete.");
            navigation.replace(memberHomeRoute);
            return;
          }
          throw new Error("Complete all required fields before continuing.");
        }
        Alert.alert("No changes", "Nothing to update.");
        return;
      }

      const res = await updateProfile(updates);
      if (res?.member || res?.profile) setProfile(res.member || res.profile);
      const refreshedProfile = await refreshProfile();
      if (requireCompletion) {
        const missingAfterSave = getMissingRequiredProfileKeys(refreshedProfile || res?.member || res?.profile || {});
        if (missingAfterSave.length) {
          const fieldLabel = GOOGLE_SIGNUP_REQUIRED_PROFILE_LABELS[missingAfterSave[0]] || missingAfterSave[0];
          throw new Error(`${fieldLabel} is still missing.`);
        }
        await AsyncStorage.removeItem(GOOGLE_SIGNUP_COMPLETION_PENDING_KEY).catch(() => {});
        Alert.alert("Profile completed", "Your account setup is complete.");
        navigation.replace(memberHomeRoute);
        return;
      }
      Alert.alert("Profile updated");
    } catch (e) {
      setError(e?.message || "Could not update profile");
    } finally {
      setLoading(false);
    }
  };

  const onLogout = async () => {
    await logout();
    navigation.reset({ index: 0, routes: [{ name: "Welcome" }] });
  };

  const pushStatusSummary = useMemo(() => {
    if (notificationsSettingsLoading) return "Checking your notification setting...";
    if (!notificationsEnabled) return "Notifications are disabled.";
    if (pushRegistrationStatus === "registered" && Number(pushActiveTokenCount || 0) > 0) {
      return `Notifications are enabled. This device has ${Number(pushActiveTokenCount || 0)} active push token${Number(pushActiveTokenCount || 0) === 1 ? "" : "s"}.`;
    }
    if (pushRegistrationStatus === "registering" || pushRegistrationStatus === "checking") {
      return "Setting up push notifications for this device...";
    }
    if (pushRegistrationStatus === "blocked") {
      return "Notifications are enabled in ChurPay, but blocked in device settings.";
    }
    if (pushRegistrationStatus === "unsupported") {
      return "This build does not include push notification support.";
    }
    if (pushRegistrationStatus === "error") {
      return pushRegistrationMessage || "Push setup is pending. Retry push setup below.";
    }
    return "Push setup is pending. Retry push setup below.";
  }, [
    notificationsEnabled,
    notificationsSettingsLoading,
    pushActiveTokenCount,
    pushRegistrationMessage,
    pushRegistrationStatus,
  ]);

  const pushLastSeenLabel = useMemo(() => {
    if (!pushLastSeenAt) return "";
    const timestamp = new Date(pushLastSeenAt);
    if (Number.isNaN(timestamp.getTime())) return "";
    return timestamp.toLocaleString();
  }, [pushLastSeenAt]);

  const needsPushRetry =
    !!notificationsEnabled &&
    !notificationsSettingsLoading &&
    (pushRegistrationStatus !== "registered" || Number(pushActiveTokenCount || 0) === 0);

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton
            label={loading ? "Saving..." : requireCompletion ? "Complete profile" : "Save changes"}
            onPress={onSave}
            disabled={loading}
          />
          {!requireCompletion && isChurchAdmin ? (
            <View style={{ gap: spacing.xs }}>
              <PrimaryButton label="Church settings" variant="secondary" onPress={() => navigation.navigate("AdminChurch")} />
            </View>
          ) : null}
          {!requireCompletion && canOpenStaffDesk ? (
            <PrimaryButton label="Check-ins desk" variant="secondary" onPress={() => navigation.navigate("AdminCheckIns")} />
          ) : null}
          {!requireCompletion && canOpenMemberHome ? (
            <PrimaryButton label="Home" variant="ghost" onPress={() => navigation.navigate(memberHomeRoute)} />
          ) : null}
          <PrimaryButton label="Log out" variant="ghost" onPress={onLogout} />
        </View>
      }
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="Profile" profile={profile} /> : null}
    >
      <BrandHeader />
      <TopHeroHeader
        tone={isChurchAdmin ? "admin" : "member"}
        badge={isChurchAdmin ? "Admin Workspace" : isStaff ? "Volunteer Workspace" : "Member Account"}
        title={requireCompletion ? "Complete your profile" : "Your profile"}
        subtitle={
          requireCompletion
            ? "Please finish required details so your account setup is complete."
            : "Manage your details and church."
        }
        churchName={profile?.churchName}
        actions={
          requireCompletion
            ? []
            : isChurchAdmin
            ? [
                { label: "Church settings", onPress: () => navigation.navigate("AdminChurch") },
                { label: "Transactions", onPress: () => navigation.navigate("AdminTransactions") },
                ...(canOpenMemberHome ? [{ label: "Home", onPress: () => navigation.navigate(memberHomeRoute) }] : []),
              ]
            : isStaff
              ? [
                  ...(canOpenStaffDesk ? [{ label: "Check-ins desk", onPress: () => navigation.navigate("AdminCheckIns") }] : []),
                  ...(canOpenMemberHome ? [{ label: "Home", onPress: () => navigation.navigate(memberHomeRoute) }] : []),
                  { label: "Giving", onPress: () => navigation.navigate("Give") },
                ]
            : [
                { label: "History", onPress: () => navigation.navigate("MemberTransactions") },
                {
                  label: profile?.organizationId || profile?.churchId ? "Switch church" : "Join church",
                  onPress: () => navigation.navigate("JoinChurch", { mode: profile?.organizationId || profile?.churchId ? "switch" : "join" }),
                },
              ]
        }
      />
      {isChurchAdmin ? <AdminTabBar navigation={navigation} activeTab="profile" /> : null}
      <ErrorBanner message={error} />
      <Card style={{ gap: spacing.sm }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Profile sections</Text>
        <Body muted>Switch sections instead of scrolling through one long profile page.</Body>
        <ChoicePillRow
          options={PROFILE_WORKSPACE_OPTIONS}
          value={profileWorkspace}
          onChange={(next) => setProfileWorkspace(String(next || "details"))}
        />
        <Body muted>{PROFILE_WORKSPACE_HELPERS[profileWorkspace] || PROFILE_WORKSPACE_HELPERS.details}</Body>
      </Card>
      {profileWorkspace === "details" ? (
        <>
      {requireCompletion ? (
        <Card style={{ gap: spacing.sm }}>
          <Body muted>Required for account setup</Body>
          {completionMissingLabels.length ? (
            <>
              <Body>Complete these fields to continue:</Body>
              <Body muted>{completionMissingLabels.join(", ")}</Body>
            </>
          ) : (
            <Body muted>All required fields captured. Save to continue.</Body>
          )}
        </Card>
      ) : null}
      <Card style={{ gap: spacing.md }}>
        <TextField label="Name" value={firstName} onChangeText={setFirstName} />
        <TextField label="Surname" value={lastName} onChangeText={setLastName} />
        <TextField
          label="Date of birth"
          value={dateOfBirth}
          onChangeText={setDateOfBirth}
          placeholder="YYYY-MM-DD (or DD-MM-YYYY)"
        />
        <Body muted>
          {requireCompletion
            ? "Date of birth is required to complete account setup."
            : "We use this to wish you a happy birthday message. Leave blank if you prefer."}
        </Body>
        <TextField label="Mobile number" value={phone} onChangeText={setPhone} keyboardType="phone-pad" />
        <TextField label="Email" value={email} onChangeText={setEmail} keyboardType="email-address" />
      </Card>
      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Address details</Text>
        <TextField
          label={`Address line 1${requireCompletion ? " (required)" : ""}`}
          value={addressLine1}
          onChangeText={setAddressLine1}
          placeholder="Street and number"
        />
        <TextField label="Address line 2" value={addressLine2} onChangeText={setAddressLine2} placeholder="Apartment, unit, building" />
        <TextField
          label={`Suburb${requireCompletion ? " (required)" : ""}`}
          value={suburb}
          onChangeText={setSuburb}
          placeholder="e.g. Morningside"
        />
        <TextField label={`City${requireCompletion ? " (required)" : ""}`} value={city} onChangeText={setCity} placeholder="e.g. Johannesburg" />
        <TextField
          label={`Province${requireCompletion ? " (required)" : ""}`}
          value={province}
          onChangeText={setProvince}
          placeholder="e.g. Gauteng"
        />
        <TextField
          label={`Postal code${requireCompletion ? " (required)" : ""}`}
          value={postalCode}
          onChangeText={setPostalCode}
          keyboardType="numbers-and-punctuation"
          placeholder="e.g. 2000"
        />
        <TextField
          label={`Country${requireCompletion ? " (required)" : ""}`}
          value={country}
          onChangeText={setCountry}
          placeholder="e.g. South Africa"
        />
      </Card>
      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Contact and care details</Text>
        <TextField label="WhatsApp number" value={whatsappNumber} onChangeText={setWhatsappNumber} keyboardType="phone-pad" />
        <TextField label="Alternate phone" value={alternatePhone} onChangeText={setAlternatePhone} keyboardType="phone-pad" />
        <TextField
          label={`Occupation${requireCompletion ? " (required)" : ""}`}
          value={occupation}
          onChangeText={setOccupation}
          placeholder="e.g. Teacher"
        />
        <TextField
          label={`Emergency contact name${requireCompletion ? " (required)" : ""}`}
          value={emergencyContactName}
          onChangeText={setEmergencyContactName}
          placeholder="e.g. Nomusa Dlamini"
        />
        <TextField
          label={`Emergency contact phone${requireCompletion ? " (required)" : ""}`}
          value={emergencyContactPhone}
          onChangeText={setEmergencyContactPhone}
          placeholder="e.g. 0712345678"
          keyboardType="phone-pad"
        />
        <TextField
          label={`Emergency contact relationship${requireCompletion ? " (required)" : ""}`}
          value={emergencyContactRelation}
          onChangeText={setEmergencyContactRelation}
          placeholder="e.g. Sister"
        />
      </Card>
      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Church life</Text>
        <View style={{ gap: spacing.xs }}>
          <Text style={{ color: palette.muted, fontSize: typography.small, fontWeight: "700" }}>Have you been baptized?</Text>
          <ChoicePillRow
            options={BAPTISM_STATUS_OPTIONS}
            value={baptismStatus}
            onChange={(next) => setBaptismStatus(normalizeBaptismStatus(next, "UNKNOWN"))}
          />
          <Body muted>This answer is stored on your church CRM profile.</Body>
        </View>
      </Card>
        </>
      ) : null}
      {profileWorkspace === "communications" ? (
        <>
      {requireCompletion ? (
        <Card style={{ gap: spacing.sm }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Terms & Privacy</Text>
          <Text style={{ color: palette.muted }}>
            Final step: confirm consent after completing all required profile details.
          </Text>
          <Pressable
            onPress={() => Linking.openURL("https://churpay.com/legal/terms")}
            style={({ pressed }) => ({
              paddingVertical: spacing.sm,
              opacity: pressed ? 0.7 : 1,
            })}
          >
            <Text style={{ color: palette.primary, fontWeight: "800" }}>View Terms and Conditions</Text>
          </Pressable>
          <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
            <Text style={{ color: palette.text, flex: 1 }}>
              I agree to the Terms and Conditions
            </Text>
            <Switch value={completionAcceptTerms} onValueChange={(value) => setCompletionAcceptTerms(!!value)} />
          </View>
          <Pressable
            onPress={() => Linking.openURL("https://churpay.com/legal/privacy")}
            style={({ pressed }) => ({
              paddingVertical: spacing.sm,
              opacity: pressed ? 0.7 : 1,
            })}
          >
            <Text style={{ color: palette.primary, fontWeight: "800" }}>View Privacy Policy</Text>
          </Pressable>
          <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
            <Text style={{ color: palette.text, flex: 1 }}>
              I agree to cookie consent and the Privacy Policy
            </Text>
            <Switch value={completionAcceptCookies} onValueChange={(value) => setCompletionAcceptCookies(!!value)} />
          </View>
        </Card>
      ) : null}
      <Card style={{ gap: spacing.sm, marginTop: spacing.md }}>
        <Body muted>Notifications</Body>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
          <View style={{ flex: 1, paddingRight: spacing.md }}>
            <Body>Alerts & push notifications</Body>
            <Body muted>Turn updates on or off for giving and account activity.</Body>
          </View>
          <Switch
            value={!!notificationsEnabled}
            disabled={notificationsSaving}
            onValueChange={onToggleNotifications}
            trackColor={{ false: "#334155", true: palette.primary }}
            thumbColor={notificationsEnabled ? "#ffffff" : "#cbd5e1"}
          />
        </View>
        <Body muted>{pushStatusSummary}</Body>
        {pushLastSeenLabel ? <Body muted>Last token heartbeat: {pushLastSeenLabel}</Body> : null}
        {pushRegistrationMessage && pushRegistrationStatus === "error" ? <Body muted>{pushRegistrationMessage}</Body> : null}
        {needsPushRetry ? (
          <PrimaryButton
            label={pushStatusRefreshing || pushDiagnosticsLoading ? "Retrying push setup..." : "Retry push setup"}
            onPress={onRetryPushSetup}
            disabled={pushStatusRefreshing || pushDiagnosticsLoading || notificationsSaving}
            variant="secondary"
          />
        ) : null}
        <PrimaryButton
          label={pushStatusRefreshing || pushDiagnosticsLoading ? "Refreshing push status..." : "Refresh push status"}
          onPress={onRefreshPushStatus}
          disabled={pushStatusRefreshing || pushDiagnosticsLoading || notificationsSaving}
          variant="ghost"
        />
        {pushRegistrationStatus === "blocked" ? (
          <PrimaryButton
            label="Open device settings"
            onPress={() => {
              void openNotificationSystemSettings();
            }}
            variant="ghost"
          />
        ) : null}
      </Card>
      <Card style={{ gap: spacing.sm, marginTop: spacing.md }}>
        <Body muted>WhatsApp messaging consent</Body>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
          <View style={{ flex: 1, paddingRight: spacing.md }}>
            <Body>WhatsApp updates</Body>
            <Body muted>Allow church updates via WhatsApp.</Body>
          </View>
          <Switch
            value={!!whatsAppConsent.whatsappOptIn}
            disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
            onValueChange={(nextValue) => setWhatsAppConsent((prev) => ({ ...prev, whatsappOptIn: !!nextValue }))}
            trackColor={{ false: "#334155", true: palette.primary }}
            thumbColor={whatsAppConsent.whatsappOptIn ? "#ffffff" : "#cbd5e1"}
          />
        </View>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
          <View style={{ flex: 1, paddingRight: spacing.md }}>
            <Body>Contact consent</Body>
            <Body muted>Allow church contact for care/follow-up.</Body>
          </View>
          <Switch
            value={!!whatsAppConsent.consentContact}
            disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
            onValueChange={(nextValue) => setWhatsAppConsent((prev) => ({ ...prev, consentContact: !!nextValue }))}
            trackColor={{ false: "#334155", true: palette.primary }}
            thumbColor={whatsAppConsent.consentContact ? "#ffffff" : "#cbd5e1"}
          />
        </View>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
          <View style={{ flex: 1, paddingRight: spacing.md }}>
            <Body>Data consent</Body>
            <Body muted>Allow processing for personalized church communication.</Body>
          </View>
          <Switch
            value={!!whatsAppConsent.consentData}
            disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
            onValueChange={(nextValue) => setWhatsAppConsent((prev) => ({ ...prev, consentData: !!nextValue }))}
            trackColor={{ false: "#334155", true: palette.primary }}
            thumbColor={whatsAppConsent.consentData ? "#ffffff" : "#cbd5e1"}
          />
        </View>
        <PrimaryButton
          label={whatsAppConsentSaving ? "Saving consent..." : "Save WhatsApp consent"}
          onPress={onSaveWhatsAppConsent}
          disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
          variant="secondary"
        />
        <Body muted>
          {whatsAppConsentLoading
            ? "Checking WhatsApp consent..."
            : whatsAppConsentUnavailable
              ? "WhatsApp consent settings are currently unavailable."
              : whatsAppConsent.whatsappOptIn && whatsAppConsent.consentContact && whatsAppConsent.consentData
                ? "WhatsApp delivery is enabled for your member profile."
                : "Enable all three consent toggles to receive WhatsApp church updates."}
        </Body>
        <Body muted>Your contact and data consent choices are synced to your church CRM profile.</Body>
      </Card>
        </>
      ) : null}
      {profileWorkspace === "security" ? (
        <>
      <Card style={{ gap: spacing.sm, marginTop: spacing.md }}>
        <Body muted>Security</Body>
        {biometricSupported ? (
          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
            <View style={{ flex: 1, paddingRight: spacing.md }}>
              <Body>Biometric unlock</Body>
              <Body muted>Use Face ID / Touch ID / fingerprint to unlock your saved session on launch or from sign-in.</Body>
            </View>
            <Switch
              value={biometricEnabled}
              disabled={biometricLoading}
              onValueChange={onToggleBiometrics}
              trackColor={{ false: "#334155", true: palette.primary }}
              thumbColor={biometricEnabled ? "#ffffff" : "#cbd5e1"}
            />
          </View>
        ) : (
          <Body muted>{biometricLoading ? "Checking device biometrics..." : "Biometric unlock is not available on this device."}</Body>
        )}
      </Card>
      <Card style={{ gap: spacing.sm, marginTop: spacing.md }}>
        <Body muted>Church</Body>
        <Body>{profile?.churchName || "Not joined"}</Body>
        {isChurchAdmin ? (
          <PrimaryButton label="Church settings" variant="ghost" onPress={() => navigation.navigate("AdminChurch")} />
        ) : canOpenStaffDesk ? (
          <PrimaryButton label="Check-ins desk" variant="ghost" onPress={() => navigation.navigate("AdminCheckIns")} />
        ) : (
          <PrimaryButton
            label={profile?.organizationId || profile?.churchId ? "Switch church" : "Join a church"}
            variant="ghost"
            onPress={() => navigation.navigate("JoinChurch", { mode: profile?.organizationId || profile?.churchId ? "switch" : "join" })}
          />
        )}
      </Card>
      <Card style={{ gap: spacing.sm, marginTop: spacing.md }}>
        <Body muted>App build</Body>
        <Body muted>
          {`Channel: ${Updates.channel || "-"}`}{`\n`}
          {`Runtime: ${Updates.runtimeVersion || "-"}`}{`\n`}
          {`Update ID: ${Updates.updateId || "-"}`}{`\n`}
          {`Embedded: ${Updates.isEmbeddedLaunch ? "yes" : "no"}`}
        </Body>
      </Card>
        </>
      ) : null}
    </Screen>
  );
}

function PastorCenterScreen({ navigation }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { width: viewportWidth } = useWindowDimensions();
  const { profile } = useContext(AuthContext);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [pastorOverview, setPastorOverview] = useState({
    attention: {},
    snapshot: {},
    trend: { weeks: [] },
    generatedAt: null,
    church: null,
    unavailable: false,
  });
  const [insights, setInsights] = useState({ overview: {}, weeklyTrend: [], unavailable: false });
  const [services, setServices] = useState([]);
  const [followups, setFollowups] = useState([]);
  const [prayerRequests, setPrayerRequests] = useState([]);
  const [broadcasts, setBroadcasts] = useState([]);
  const [broadcastSegments, setBroadcastSegments] = useState(PASTOR_BROADCAST_SEGMENT_FALLBACK);
  const [announcementModalOpen, setAnnouncementModalOpen] = useState(false);
  const [announcementSending, setAnnouncementSending] = useState(false);
  const [announcementError, setAnnouncementError] = useState("");
  const [announcementTitle, setAnnouncementTitle] = useState("");
  const [announcementBody, setAnnouncementBody] = useState("");
  const [announcementSegmentKey, setAnnouncementSegmentKey] = useState("ALL_MEMBERS");
  const [announcementSegmentTag, setAnnouncementSegmentTag] = useState("");
  const [volunteerAttention, setVolunteerAttention] = useState({ summary: {}, overloadMembers: [], unavailable: false });
  const [schedules, setSchedules] = useState([]);
  const [drillIn, setDrillIn] = useState({ visible: false, title: "", subtitle: "", items: [] });
  const [activeTab, setActiveTab] = useState("overview");
  const [privacyMode, setPrivacyMode] = useState(false);
  const [followupFilter, setFollowupFilter] = useState("");
  const [prayerFilter, setPrayerFilter] = useState("");
  const showMemberTabs = !isKioskMode(profile);
  const isWideLayout = viewportWidth >= 900;
  const pastorTabs = useMemo(
    () => [
      { value: "overview", label: "Overview" },
      { value: "insights", label: "Insights" },
      { value: "services", label: "Services" },
      { value: "followups", label: "Follow-ups" },
      { value: "prayer", label: "Prayer" },
      { value: "broadcasts", label: "Broadcasts" },
      { value: "volunteers", label: "Volunteers" },
      { value: "schedules", label: "Schedules" },
    ],
    []
  );

  const todayIso = useMemo(() => new Date().toISOString().slice(0, 10), []);
  const pastorDataLoadedAtRef = useRef({
    overview: 0,
    insights: 0,
    services: 0,
    followups: 0,
    prayer: 0,
    broadcasts: 0,
    volunteers: 0,
    schedules: 0,
  });
  const pastorDataInFlightRef = useRef({});

  const safeRead = useCallback(async (reader, fallback) => {
    try {
      return await reader();
    } catch (err) {
      const statusCode = Number(err?.status || 0);
      if (statusCode === 403 || statusCode === 404 || statusCode === 429 || statusCode === 503) {
        return { ...fallback, unavailable: true };
      }
      throw err;
    }
  }, []);

  useEffect(() => {
    let cancelled = false;
    AsyncStorage.getItem("churpay.pastor.privacyMode")
      .then((value) => {
        if (cancelled) return;
        setPrivacyMode(value === "1");
      })
      .catch(() => {});
    return () => {
      cancelled = true;
    };
  }, []);

  const togglePrivacyMode = useCallback(async () => {
    const next = !privacyMode;
    setPrivacyMode(next);
    try {
      await AsyncStorage.setItem("churpay.pastor.privacyMode", next ? "1" : "0");
    } catch (_) {
      // Ignore storage failures.
    }
  }, [privacyMode]);

  const resolvePastorLoadScope = useCallback((tabName) => {
    const tab = String(tabName || "overview").trim().toLowerCase();
    if (tab === "overview" || tab === "insights") return ["overview", "insights"];
    if (tab === "services") return ["overview", "services"];
    if (tab === "followups") return ["overview", "followups"];
    if (tab === "prayer") return ["overview", "prayer"];
    if (tab === "broadcasts") return ["overview", "broadcasts"];
    if (tab === "volunteers") return ["overview", "volunteers"];
    if (tab === "schedules") return ["overview", "schedules"];
    return ["overview"];
  }, []);

  const loadPastorDataset = useCallback(
    async (key, { force = false } = {}) => {
      const datasetKey = String(key || "").trim().toLowerCase();
      if (!datasetKey) return;

      const now = Date.now();
      const loadedAt = Number(pastorDataLoadedAtRef.current[datasetKey] || 0);
      if (!force && loadedAt > 0 && now - loadedAt < PASTOR_CENTER_DATA_STALE_MS) {
        return;
      }

      const active = pastorDataInFlightRef.current[datasetKey];
      if (active) {
        await active;
        return;
      }

      const request = (async () => {
        if (datasetKey === "overview") {
          const pastorOverviewRes = await safeRead(() => getPastorOverview(), {
            attention: {},
            snapshot: {},
            trend: { weeks: [] },
            generatedAt: null,
            church: null,
          });
          setPastorOverview({
            attention: pastorOverviewRes?.attention || {},
            snapshot: pastorOverviewRes?.snapshot || {},
            trend: pastorOverviewRes?.trend || { weeks: [] },
            generatedAt: pastorOverviewRes?.generatedAt || null,
            church: pastorOverviewRes?.church || null,
            unavailable: pastorOverviewRes?.unavailable === true,
          });
          pastorDataLoadedAtRef.current.overview = Date.now();
          return;
        }

        if (datasetKey === "insights") {
          const insightsRes = await safeRead(() => getAdminOperationsInsights({ weeks: 8, serviceLimit: 20 }), {
            overview: {},
            weeklyTrend: [],
          });
          setInsights(insightsRes || { overview: {}, weeklyTrend: [], unavailable: false });
          pastorDataLoadedAtRef.current.insights = Date.now();
          return;
        }

        if (datasetKey === "services") {
          const servicesRes = await safeRead(() => listAdminChurchLifeServices({ limit: 40 }), { services: [] });
          setServices(Array.isArray(servicesRes?.services) ? servicesRes.services : []);
          pastorDataLoadedAtRef.current.services = Date.now();
          return;
        }

        if (datasetKey === "followups") {
          const followupsRes = await safeRead(() => listAdminChurchLifeFollowups({ limit: 80 }), { followups: [] });
          setFollowups(Array.isArray(followupsRes?.followups) ? followupsRes.followups : []);
          pastorDataLoadedAtRef.current.followups = Date.now();
          return;
        }

        if (datasetKey === "prayer") {
          const prayersRes = await safeRead(() => listAdminChurchLifePrayerRequests({ limit: 80 }), { prayerRequests: [] });
          setPrayerRequests(Array.isArray(prayersRes?.prayerRequests) ? prayersRes.prayerRequests : []);
          pastorDataLoadedAtRef.current.prayer = Date.now();
          return;
        }

        if (datasetKey === "broadcasts") {
          const [broadcastsRes, segmentsRes] = await Promise.all([
            safeRead(() => listAdminChurchLifeBroadcasts({ limit: 20 }), { broadcasts: [] }),
            safeRead(() => listAdminChurchLifeBroadcastSegments(), { segments: PASTOR_BROADCAST_SEGMENT_FALLBACK }),
          ]);
          setBroadcasts(Array.isArray(broadcastsRes?.broadcasts) ? broadcastsRes.broadcasts : []);
          setBroadcastSegments(normalizePastorBroadcastSegments(segmentsRes?.segments));
          pastorDataLoadedAtRef.current.broadcasts = Date.now();
          return;
        }

        if (datasetKey === "volunteers") {
          const volunteerRes = await safeRead(() => getAdminChurchLifeVolunteerTermAttention({ days: 30 }), {
            summary: {},
            overloadMembers: [],
          });
          setVolunteerAttention(volunteerRes || { summary: {}, overloadMembers: [], unavailable: false });
          pastorDataLoadedAtRef.current.volunteers = Date.now();
          return;
        }

        if (datasetKey === "schedules") {
          const schedulesRes = await safeRead(() => listAdminChurchLifeSchedules({ limit: 40, fromDate: todayIso }), {
            schedules: [],
          });
          setSchedules(Array.isArray(schedulesRes?.schedules) ? schedulesRes.schedules : []);
          pastorDataLoadedAtRef.current.schedules = Date.now();
        }
      })();

      pastorDataInFlightRef.current[datasetKey] = request;
      try {
        await request;
      } finally {
        if (pastorDataInFlightRef.current[datasetKey] === request) {
          delete pastorDataInFlightRef.current[datasetKey];
        }
      }
    },
    [safeRead, todayIso]
  );

  const loadCenter = useCallback(
    async ({ silent = false, force = false, tabOverride } = {}) => {
      if (!isPastorLeadershipRole(profile?.role)) return;
      const scope = resolvePastorLoadScope(tabOverride || activeTab);
      try {
        if (!silent) setLoading(true);
        setError("");
        await Promise.all(scope.map((key) => loadPastorDataset(key, { force })));
      } catch (e) {
        setError(e?.message || "Could not load Pastor Center");
      } finally {
        if (!silent) setLoading(false);
      }
    },
    [activeTab, loadPastorDataset, profile?.role, resolvePastorLoadScope]
  );

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadCenter({ silent: true, force: true });
    setRefreshing(false);
  }, [loadCenter]);

  useEffect(() => {
    if (!profile) {
      navigation.replace("Welcome");
      return;
    }
    if (!isPastorLeadershipRole(profile?.role)) {
      navigation.replace(resolveStaffHomeRoute(profile));
      return;
    }
    loadCenter({ tabOverride: activeTab });
    const unsubscribe = navigation.addListener("focus", () => {
      loadCenter({ silent: true, tabOverride: activeTab });
    });
    return unsubscribe;
  }, [activeTab, loadCenter, navigation, profile]);

  const weeklySnapshot = useMemo(() => {
    const rows = Array.isArray(insights?.weeklyTrend) ? insights.weeklyTrend : [];
    const sorted = [...rows].sort((a, b) => String(a?.weekStart || "").localeCompare(String(b?.weekStart || "")));
    const currentWeek = sorted.length ? sorted[sorted.length - 1] : null;
    const previousWeek = sorted.length > 1 ? sorted[sorted.length - 2] : null;
    return { currentWeek, previousWeek };
  }, [insights?.weeklyTrend]);

  const upcomingServices = useMemo(() => {
    const rows = Array.isArray(services) ? services : [];
    const upcoming = rows
      .filter((row) => String(row?.serviceDate || "") >= todayIso)
      .sort((a, b) => String(a?.serviceDate || "").localeCompare(String(b?.serviceDate || "")));
    const source = upcoming.length ? upcoming : [...rows].sort((a, b) => String(b?.serviceDate || "").localeCompare(String(a?.serviceDate || "")));
    return source.slice(0, 4);
  }, [services, todayIso]);

  const followupSummary = useMemo(() => {
    const rows = Array.isArray(followups) ? followups : [];
    let openCount = 0;
    let urgentCount = 0;
    let assignedToMe = 0;
    for (const row of rows) {
      const status = String(row?.status || "").trim().toUpperCase();
      const priority = String(row?.priority || "").trim().toUpperCase();
      if (!["DONE", "CLOSED", "COMPLETED", "CANCELLED", "CANCELED"].includes(status)) openCount += 1;
      if (priority === "URGENT" || priority === "HIGH") urgentCount += 1;
      if (String(row?.assignedMemberId || "") === String(profile?.id || "")) assignedToMe += 1;
    }
    return { openCount, urgentCount, assignedToMe };
  }, [followups, profile?.id]);

  const prayerSummary = useMemo(() => {
    const rows = Array.isArray(prayerRequests) ? prayerRequests : [];
    let newCount = 0;
    let inProgressCount = 0;
    let closedCount = 0;
    let assignedToMeCount = 0;
    for (const row of rows) {
      const status = String(row?.status || "").trim().toUpperCase();
      if (status === "NEW") newCount += 1;
      if (status === "IN_PROGRESS" || status === "ASSIGNED") inProgressCount += 1;
      if (status === "CLOSED") closedCount += 1;
      if (String(row?.assignedToUserId || "") === String(profile?.id || "")) assignedToMeCount += 1;
    }
    return { newCount, inProgressCount, closedCount, assignedToMeCount };
  }, [prayerRequests, profile?.id]);

  const todayScheduleSummary = useMemo(() => {
    const rows = (Array.isArray(schedules) ? schedules : []).filter((row) => String(row?.scheduleDate || "") === todayIso);
    return rows.reduce(
      (acc, row) => {
        acc.todaySchedules += 1;
        acc.assignments += Number(row?.assignmentCount || 0);
        acc.served += Number(row?.servedCount || 0);
        acc.noShow += Number(row?.noShowCount || 0);
        return acc;
      },
      { todaySchedules: 0, assignments: 0, served: 0, noShow: 0 }
    );
  }, [schedules, todayIso]);

  const attention = pastorOverview?.attention || {};
  const snapshot = pastorOverview?.snapshot || {};
  const trend = pastorOverview?.trend || { weeks: [] };
  const trendWeeks = Array.isArray(trend?.weeks) ? trend.weeks : [];

  const lastUpdatedLabel = useMemo(() => {
    const generatedAt = pastorOverview?.generatedAt;
    if (!generatedAt) return "Last updated: --";
    const diffMs = Date.now() - new Date(generatedAt).getTime();
    const minutes = Math.max(0, Math.round(diffMs / 60000));
    if (minutes < 1) return "Last updated: just now";
    return `Last updated: ${minutes} min ago`;
  }, [pastorOverview?.generatedAt]);

  const headerSubtitle = useMemo(() => {
    const parts = [];
    if (profile?.churchName) parts.push(profile.churchName);
    if (lastUpdatedLabel) parts.push(lastUpdatedLabel);
    return parts.join(" · ");
  }, [lastUpdatedLabel, profile?.churchName]);

  const openFollowupsDue = useCallback(() => {
    setFollowupFilter("due");
    setPrayerFilter("");
    setActiveTab("followups");
  }, []);

  const openFirstTimeGuests = useCallback(() => {
    setFollowupFilter("first_time");
    setPrayerFilter("");
    setActiveTab("followups");
  }, []);

  const openMissedThreeWeeks = useCallback(() => {
    setFollowupFilter("");
    setPrayerFilter("");
    setActiveTab("insights");
  }, []);

  const openUrgentPrayer = useCallback(() => {
    setPrayerFilter("urgent");
    setFollowupFilter("");
    setActiveTab("prayer");
  }, []);

  useEffect(() => {
    if (activeTab !== "followups" && followupFilter) setFollowupFilter("");
    if (activeTab !== "prayer" && prayerFilter) setPrayerFilter("");
  }, [activeTab, followupFilter, prayerFilter]);

  const filteredFollowups = useMemo(() => {
    const rows = Array.isArray(followups) ? followups : [];
    if (!followupFilter) return rows;
    if (followupFilter === "first_time") {
      return rows.filter((row) => String(row?.followupType || "").toUpperCase() === "VISITOR_CALL");
    }
    if (followupFilter === "due") {
      const now = new Date();
      return rows.filter((row) => {
        const status = String(row?.status || "").trim().toUpperCase();
        if (["DONE", "CLOSED", "COMPLETED", "CANCELLED", "CANCELED"].includes(status)) return false;
        if (!row?.dueAt) return false;
        const dueAt = new Date(row.dueAt);
        return Number.isFinite(dueAt.getTime()) ? dueAt <= now : false;
      });
    }
    return rows;
  }, [followups, followupFilter]);

  const filteredPrayerRequests = useMemo(() => {
    const rows = Array.isArray(prayerRequests) ? prayerRequests : [];
    if (prayerFilter !== "urgent") return rows;
    return rows.filter((row) => {
      const status = String(row?.status || "").trim().toUpperCase();
      const category = String(row?.category || "").trim().toUpperCase();
      return status === "NEW" && CHURCH_LIFE_PRAYER_URGENT_CATEGORIES.has(category);
    });
  }, [prayerRequests, prayerFilter]);

  const attentionRows = useMemo(
    () => [
      { key: "followups", label: "Follow-ups due", count: Number(attention?.followupsDue || 0), onPress: openFollowupsDue },
      { key: "first_time", label: "First-time guests", count: Number(attention?.firstTimeGuests || 0), onPress: openFirstTimeGuests },
      { key: "missed", label: "Missed 3 weeks", count: Number(attention?.missedThreeWeeks || 0), onPress: openMissedThreeWeeks },
      { key: "urgent_prayer", label: "Urgent prayer", count: Number(attention?.urgentPrayer || 0), onPress: openUrgentPrayer },
    ],
    [attention?.followupsDue, attention?.firstTimeGuests, attention?.missedThreeWeeks, attention?.urgentPrayer, openFollowupsDue, openFirstTimeGuests, openMissedThreeWeeks, openUrgentPrayer]
  );

  const maskSensitive = useCallback(
    (value, index, fallback = "Member") => {
      if (!privacyMode) return String(value || fallback || "").trim() || fallback;
      return `${fallback} #${index + 1}`;
    },
    [privacyMode]
  );

  const closeDrillIn = useCallback(() => {
    setDrillIn((current) => ({ ...current, visible: false }));
  }, []);

  const openDrillIn = useCallback(
    (section) => {
      const base = { visible: true, title: "Details", subtitle: "", items: [] };
      if (section === "insights") {
        const rows = Array.isArray(insights?.weeklyTrend) ? insights.weeklyTrend : [];
        setDrillIn({
          ...base,
          title: "Weekly Insights Trend",
          subtitle: "Admin operations insights endpoint",
          items: rows
            .slice(-8)
            .reverse()
            .map((row, index) => ({
              id: `${row?.weekStart || "week"}-${index}`,
              title: `${formatDateLabel(row?.weekStart)} · Giving ${money(row?.givingAmount || 0)}`,
              subtitle: `Attendees ${Number(row?.uniqueAttendees || 0)} · Donors ${Number(row?.donorCount || 0)}`,
            })),
        });
        return;
      }
      if (section === "services") {
        setDrillIn({
          ...base,
          title: "Services",
          subtitle: "Admin church-life services endpoint",
          items: (Array.isArray(services) ? services : []).map((row, index) => ({
            id: row?.id || `service-${index}`,
            title: `${String(row?.serviceName || "Service").trim() || "Service"} · ${formatDateLabel(row?.serviceDate)}`,
            subtitle: row?.campusName ? `Campus ${row.campusName}` : "Campus Main / Unassigned",
          })),
        });
        return;
      }
      if (section === "followups") {
        const rows = (Array.isArray(followups) ? followups : []).slice(0, 60);
        setDrillIn({
          ...base,
          title: "Follow-up Inbox",
          subtitle: "Admin church-life follow-ups endpoint",
          items: rows.map((row, index) => ({
            id: row?.id || `followup-${index}`,
            title: `${maskSensitive(row?.title || row?.personName || "Follow-up", index, "Follow-up")} · ${String(row?.status || "OPEN").toUpperCase()}`,
            subtitle: `${maskSensitive(row?.personName || row?.visitorName || row?.memberName || "Member", index, "Member")} · Due ${formatDateTimeLabel(
              row?.dueAt || row?.createdAt
            )}`,
          })),
        });
        return;
      }
      if (section === "prayer") {
        const rows = (Array.isArray(prayerRequests) ? prayerRequests : []).slice(0, 60);
        const resolveAssignedLabel = (row, index) => {
          if (privacyMode) return "Assigned";
          return String(row?.assignedToUserName || row?.assignedTeam || "Unassigned").trim() || "Unassigned";
        };
        setDrillIn({
          ...base,
          title: "Prayer Inbox",
          subtitle: "Admin church-life prayer requests endpoint",
          items: rows.map((row, index) => ({
            id: row?.id || `prayer-${index}`,
            title: `${maskSensitive(row?.subject || row?.memberName || "Prayer request", index, "Prayer request")} · ${String(
              row?.status || "NEW"
            ).toUpperCase()}`,
            subtitle: `${maskSensitive(row?.memberName || row?.memberId || "Member", index, "Member")} · ${resolveAssignedLabel(row, index)}`,
          })),
        });
        return;
      }
      if (section === "broadcasts") {
        const rows = (Array.isArray(broadcasts) ? broadcasts : []).slice(0, 40);
        setDrillIn({
          ...base,
          title: "Broadcast History",
          subtitle: "Admin church-life broadcasts endpoint",
          items: rows.map((row, index) => ({
            id: row?.id || `broadcast-${index}`,
            title: `${String(row?.title || "Broadcast").trim() || "Broadcast"} · ${String(row?.status || "QUEUED").toUpperCase()}`,
            subtitle: `Audience ${Number(row?.audienceCount || 0)} · Sent ${formatDateTimeLabel(row?.sentAt || row?.createdAt)}`,
          })),
        });
        return;
      }
      if (section === "volunteers") {
        const overloadRows = Array.isArray(volunteerAttention?.overloadMembers) ? volunteerAttention.overloadMembers : [];
        const todayRows = (Array.isArray(schedules) ? schedules : []).filter((row) => String(row?.scheduleDate || "") === todayIso);
        const items = [
          ...overloadRows.map((row, index) => ({
            id: row?.memberPk || `overload-${index}`,
            title: `${maskSensitive(row?.memberName || row?.memberId || "Volunteer", index, "Volunteer")} · load ${Number(
              row?.activeRoles || 0
            )}`,
            subtitle: "High load alert from volunteer attention endpoint",
          })),
          ...todayRows.map((row, index) => ({
            id: row?.id || `schedule-${index}`,
            title: `${String(row?.title || row?.ministryName || "Schedule").trim() || "Schedule"} · today`,
            subtitle: `Assignments ${Number(row?.assignmentCount || 0)} · Served ${Number(row?.servedCount || 0)} · No-show ${Number(
              row?.noShowCount || 0
            )}`,
          })),
        ];
        setDrillIn({
          ...base,
          title: "Volunteer Governance",
          subtitle: "Volunteer attention + schedules endpoints",
          items,
        });
      }
    },
    [broadcasts, followups, insights?.weeklyTrend, maskSensitive, prayerRequests, schedules, todayIso, volunteerAttention?.overloadMembers, privacyMode]
  );

  const formatDelta = useCallback((currentValue, previousValue) => {
    const currentNum = Number(currentValue || 0);
    const previousNum = Number(previousValue || 0);
    if (!Number.isFinite(currentNum) || !Number.isFinite(previousNum) || previousNum === 0) return "n/a";
    const deltaPct = ((currentNum - previousNum) / Math.abs(previousNum)) * 100;
    const sign = deltaPct >= 0 ? "+" : "";
    return `${sign}${deltaPct.toFixed(1)}%`;
  }, []);

  const MetricTile = ({ label, value }) => (
    <View
      style={{
        flexBasis: "48%",
        flexGrow: 1,
        borderWidth: 1,
        borderColor: palette.border,
        borderRadius: radius.md,
        paddingVertical: spacing.sm,
        paddingHorizontal: spacing.sm,
        backgroundColor: palette.focus,
        gap: spacing.xs,
      }}
    >
      <Text style={{ color: palette.muted, fontSize: typography.small }}>{label}</Text>
      <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "800" }}>{value}</Text>
    </View>
  );

  const SnapshotTile = ({ label, value, valueColor, onPress = null, meta = "" }) => {
    const baseStyle = {
      flexBasis: "48%",
      flexGrow: 1,
      borderWidth: 1,
      borderColor: palette.border,
      borderRadius: radius.md,
      paddingVertical: spacing.sm,
      paddingHorizontal: spacing.sm,
      backgroundColor: palette.focus,
      gap: spacing.xs,
      minHeight: 92,
    };
    if (typeof onPress === "function") {
      return (
        <Pressable
          onPress={onPress}
          style={({ pressed }) => ({
            ...baseStyle,
            opacity: pressed ? 0.86 : 1,
          })}
        >
          <Text style={{ color: palette.muted, fontSize: typography.small }}>{label}</Text>
          <Text style={{ color: valueColor || palette.text, fontSize: typography.h2, fontWeight: "800" }}>{value}</Text>
          <Text style={{ color: palette.muted, fontSize: typography.small }}>{meta || "Open"}</Text>
        </Pressable>
      );
    }
    return (
      <View style={baseStyle}>
        <Text style={{ color: palette.muted, fontSize: typography.small }}>{label}</Text>
        <Text style={{ color: valueColor || palette.text, fontSize: typography.h2, fontWeight: "800" }}>{value}</Text>
        {meta ? <Text style={{ color: palette.muted, fontSize: typography.small }}>{meta}</Text> : null}
      </View>
    );
  };

  const TrendChart = ({ data = [] }) => {
    const rows = Array.isArray(data) ? data : [];
    if (!rows.length) {
      return <Body muted>No attendance data yet.</Body>;
    }
    const values = rows.map((row) => Number(row?.attendance || 0));
    const max = Math.max(...values, 1);
    const min = Math.min(0, ...values);
    const span = max - min || 1;
    const chartLeft = 15;
    const chartRight = 4;
    const chartTop = 8;
    const chartBottom = 14;
    const chartWidth = 100 - chartLeft - chartRight;
    const chartHeight = 100 - chartTop - chartBottom;
    const pointRows = values.map((value, index) => {
      const x = chartLeft + (chartWidth * index) / Math.max(values.length - 1, 1);
      const y = chartTop + chartHeight * (1 - (value - min) / span);
      return { x, y, value };
    });
    const polylinePoints = pointRows.map((point) => `${point.x.toFixed(2)},${point.y.toFixed(2)}`).join(" ");
    const tickIndices = [...new Set([0, Math.floor((rows.length - 1) / 2), rows.length - 1])]
      .filter((index) => index >= 0 && index < rows.length)
      .sort((a, b) => a - b);
    const formatTickLabel = (row, index) => {
      const weekStart = String(row?.weekStart || "").trim();
      if (!weekStart) return `W${index + 1}`;
      const weekDate = new Date(`${weekStart}T00:00:00`);
      if (Number.isNaN(weekDate.getTime())) return `W${index + 1}`;
      return weekDate.toLocaleDateString(undefined, { month: "short", day: "numeric" });
    };
    const formatAxisLabel = (value) => {
      const n = Number(value || 0);
      if (!Number.isFinite(n)) return "0";
      if (Math.abs(n) >= 1000) {
        const scaled = n / 1000;
        const fixed = Math.abs(scaled) >= 100 ? scaled.toFixed(0) : scaled.toFixed(1);
        return `${fixed.replace(/\.0$/, "")}k`;
      }
      return String(Math.round(n));
    };
    const averageValue = values.reduce((sum, value) => sum + (Number.isFinite(value) ? value : 0), 0) / Math.max(values.length, 1);
    const averageY = chartTop + chartHeight * (1 - (averageValue - min) / span);
    const gridSteps = 4;

    return (
      <View style={{ gap: spacing.xs }}>
        <View
          style={{
            height: 210,
            borderWidth: 1,
            borderColor: palette.border,
            borderRadius: radius.lg,
            backgroundColor: palette.focus,
            paddingVertical: 4,
            paddingHorizontal: 4,
          }}
        >
          <Svg width="100%" height="100%" viewBox="0 0 100 100" preserveAspectRatio="xMidYMid meet">
            {Array.from({ length: gridSteps + 1 }, (_, index) => {
              const ratio = index / gridSteps;
              const y = chartTop + chartHeight * ratio;
              const tickValue = max - span * ratio;
              return (
                <React.Fragment key={`grid-${index}`}>
                  <Line
                    x1={chartLeft}
                    y1={y}
                    x2={100 - chartRight}
                    y2={y}
                    stroke={palette.border}
                    strokeWidth={0.45}
                    strokeDasharray="2 2"
                  />
                  <SvgText
                    x={chartLeft - 1}
                    y={y + 1}
                    fill={palette.muted}
                    fontSize="3"
                    textAnchor="end"
                  >
                    {formatAxisLabel(tickValue)}
                  </SvgText>
                </React.Fragment>
              );
            })}
            <SvgText
              x="3"
              y="52"
              fill={palette.muted}
              fontSize="3"
              textAnchor="middle"
              transform="rotate(-90 3 52)"
            >
              Attendees
            </SvgText>
            <Line
              x1={chartLeft}
              y1={averageY}
              x2={100 - chartRight}
              y2={averageY}
              stroke={palette.muted}
              strokeWidth={0.4}
              strokeDasharray="2 2"
            />
            <Polyline points={polylinePoints} fill="none" stroke={palette.primary} strokeWidth="1.4" />
            {pointRows.map((point, index) => (
              <Circle
                key={`point-${index}`}
                cx={point.x}
                cy={point.y}
                r={index === pointRows.length - 1 ? 1.55 : 1}
                fill={index === pointRows.length - 1 ? palette.primary : palette.focus}
                stroke={palette.primary}
                strokeWidth={index === pointRows.length - 1 ? 1 : 0.75}
              />
            ))}
            {tickIndices.map((index) => {
              const point = pointRows[index];
              const anchor = index === 0 ? "start" : index === rows.length - 1 ? "end" : "middle";
              const x = anchor === "start" ? chartLeft : anchor === "end" ? 100 - chartRight : point.x;
              return (
                <SvgText
                  key={`x-${index}`}
                  x={x}
                  y={99}
                  fill={palette.muted}
                  fontSize="3"
                  textAnchor={anchor}
                >
                  {formatTickLabel(rows[index], index)}
                </SvgText>
              );
            })}
          </Svg>
        </View>
        <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.xs }}>
          <View
            style={{
              width: 10,
              height: 10,
              borderRadius: 99,
              backgroundColor: palette.primary,
            }}
          />
          <Text style={{ color: palette.muted, fontSize: typography.small }}>Attendance</Text>
        </View>
      </View>
    );
  };

  const QuickActionButton = ({ label, meta, onPress }) => (
    <Pressable
      onPress={onPress}
      style={({ pressed }) => ({
        flexBasis: "48%",
        flexGrow: 1,
        borderWidth: 1,
        borderColor: palette.border,
        borderRadius: radius.md,
        paddingVertical: spacing.md,
        paddingHorizontal: spacing.md,
        alignItems: "flex-start",
        justifyContent: "center",
        backgroundColor: palette.card,
        gap: spacing.xs,
        opacity: pressed ? 0.88 : 1,
      })}
    >
      <Text style={{ color: palette.text, fontWeight: "700" }}>{label}</Text>
      <Text style={{ color: palette.muted, fontSize: typography.small }}>{meta}</Text>
    </Pressable>
  );

  const MiniActionRow = ({ actions = [] }) => (
    <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.xs, paddingBottom: 2 }}>
      {actions.map((action) => (
        <Pressable
          key={action.label}
          onPress={action.onPress}
          style={({ pressed }) => ({
            paddingVertical: 7,
            paddingHorizontal: spacing.md,
            borderRadius: radius.pill,
            borderWidth: 1,
            borderColor: action.highlight ? palette.primary : palette.border,
            backgroundColor: action.highlight ? palette.focus : palette.card,
            opacity: pressed ? 0.88 : 1,
          })}
        >
          <Text style={{ color: palette.text, fontSize: typography.small, fontWeight: "700" }}>{action.label}</Text>
        </Pressable>
      ))}
    </ScrollView>
  );

  const latestBroadcast = broadcasts.length ? broadcasts[0] : null;
  const canOpenFinanceScreens = isAdminRole(profile?.role);
  const attentionActiveRows = attentionRows.filter((row) => row.count > 0).slice(0, 4);
  const retentionValue = Number(trend?.retention4w || 0);
  const retentionPct = `${Math.round(retentionValue * 100)}%`;
  const returningCount = Number(trend?.returningCount || 0);
  const firstTimeCount = Number(trend?.firstTimeCount || 0);
  const growthPulse = useMemo(() => {
    const attendanceSeries = trendWeeks.slice(-8).map((row) => Number(row?.attendance || 0));
    const recentAttendance = attendanceSeries.slice(-4).reduce((sum, value) => sum + (Number.isFinite(value) ? value : 0), 0);
    const previousAttendance = attendanceSeries
      .slice(0, Math.max(0, attendanceSeries.length - 4))
      .reduce((sum, value) => sum + (Number.isFinite(value) ? value : 0), 0);
    const attendanceDeltaPct = previousAttendance > 0 ? ((recentAttendance - previousAttendance) / previousAttendance) * 100 : null;

    const insightRows = Array.isArray(insights?.weeklyTrend) ? insights.weeklyTrend : [];
    const sortedInsightRows = [...insightRows]
      .filter((row) => row && row.weekStart)
      .sort((a, b) => String(a.weekStart).localeCompare(String(b.weekStart)));
    const recentFirstTime = sortedInsightRows
      .slice(-4)
      .reduce((sum, row) => sum + Number(row?.firstTimeVisitors || 0), 0);
    const previousFirstTime = sortedInsightRows
      .slice(-8, -4)
      .reduce((sum, row) => sum + Number(row?.firstTimeVisitors || 0), 0);
    const firstTimeDeltaPct = previousFirstTime > 0 ? ((recentFirstTime - previousFirstTime) / previousFirstTime) * 100 : null;

    let key = "STABLE";
    if ((Number.isFinite(attendanceDeltaPct) && attendanceDeltaPct >= 8) || retentionValue >= 0.62) key = "UP";
    if ((Number.isFinite(attendanceDeltaPct) && attendanceDeltaPct <= -8) || retentionValue <= 0.4) key = "DOWN";

    return {
      key,
      attendanceDeltaPct,
      firstTimeDeltaPct,
    };
  }, [insights?.weeklyTrend, retentionValue, trendWeeks]);
  const growthPulseLabel = growthPulse.key === "UP" ? "Growing" : growthPulse.key === "DOWN" ? "Needs focus" : "Stable";
  const growthPulseColor =
    growthPulse.key === "UP" ? palette.primary : growthPulse.key === "DOWN" ? palette.danger : palette.muted;
  const attendancePulseLabel = Number.isFinite(growthPulse.attendanceDeltaPct)
    ? `${growthPulse.attendanceDeltaPct >= 0 ? "+" : ""}${growthPulse.attendanceDeltaPct.toFixed(1)}%`
    : "n/a";
  const visitorMomentumLabel = Number.isFinite(growthPulse.firstTimeDeltaPct)
    ? `${growthPulse.firstTimeDeltaPct >= 0 ? "+" : ""}${growthPulse.firstTimeDeltaPct.toFixed(1)}%`
    : "n/a";
  const pulseSummary = Number.isFinite(growthPulse.attendanceDeltaPct)
    ? `Attendance ${growthPulse.attendanceDeltaPct >= 0 ? "up" : "down"} ${Math.abs(growthPulse.attendanceDeltaPct).toFixed(1)}% vs prior 4 weeks.`
    : "Keep recording attendance weekly to unlock trend movement.";
  const visitorSummary = Number.isFinite(growthPulse.firstTimeDeltaPct)
    ? `First-time momentum ${growthPulse.firstTimeDeltaPct >= 0 ? "improving" : "softening"} (${visitorMomentumLabel}).`
    : "First-time momentum appears once enough weekly data is captured.";
  const followupFilterLabel =
    followupFilter === "first_time" ? "First-time guests" : followupFilter === "due" ? "Follow-ups due" : "";
  const prayerFilterLabel = prayerFilter === "urgent" ? "Urgent prayer" : "";
  const upcomingScheduleRows = useMemo(() => {
    const rows = Array.isArray(schedules) ? schedules : [];
    const upcoming = rows
      .filter((row) => String(row?.scheduleDate || "") >= todayIso)
      .sort((a, b) => String(a?.scheduleDate || "").localeCompare(String(b?.scheduleDate || "")));
    return upcoming.slice(0, 6);
  }, [schedules, todayIso]);
  const openPlanService = useCallback(() => {
    setFollowupFilter("");
    setPrayerFilter("");
    setActiveTab("services");
  }, []);
  const openRecordGuest = useCallback(() => {
    setPrayerFilter("");
    setFollowupFilter("first_time");
    setActiveTab("followups");
  }, []);
  const announcementSegment = useMemo(() => {
    const key = String(announcementSegmentKey || "").trim().toUpperCase() || "ALL_MEMBERS";
    return (
      (Array.isArray(broadcastSegments) ? broadcastSegments : []).find((row) => String(row?.key || "").trim().toUpperCase() === key) ||
      { key, label: key, requiresTag: key === "TAG" }
    );
  }, [announcementSegmentKey, broadcastSegments]);
  const announcementRequiresTag = announcementSegment?.requiresTag === true;
  const resetAnnouncementComposer = useCallback(() => {
    setAnnouncementError("");
    setAnnouncementTitle("");
    setAnnouncementBody("");
    setAnnouncementSegmentKey("ALL_MEMBERS");
    setAnnouncementSegmentTag("");
  }, []);
  const closeAnnouncementModal = useCallback(() => {
    if (announcementSending) return;
    setAnnouncementModalOpen(false);
  }, [announcementSending]);
  const openSendAnnouncement = useCallback(() => {
    setFollowupFilter("");
    setPrayerFilter("");
    setActiveTab("broadcasts");
    resetAnnouncementComposer();
    setAnnouncementModalOpen(true);
  }, [resetAnnouncementComposer]);
  const submitAnnouncement = useCallback(async () => {
    const title = String(announcementTitle || "").trim().slice(0, 140);
    const body = String(announcementBody || "").trim().slice(0, 2000);
    const segmentKey = String(announcementSegmentKey || "ALL_MEMBERS")
      .trim()
      .toUpperCase();
    const segmentTag = String(announcementSegmentTag || "").trim().slice(0, 120);

    if (!title) {
      setAnnouncementError("Title is required.");
      return;
    }
    if (!body) {
      setAnnouncementError("Message is required.");
      return;
    }
    if (announcementRequiresTag && !segmentTag) {
      setAnnouncementError("Tag is required for custom-tag audience.");
      return;
    }

    try {
      setAnnouncementSending(true);
      setAnnouncementError("");
      await createAdminChurchLifeBroadcast({
        title,
        body,
        segmentKey,
        segmentTag: announcementRequiresTag ? segmentTag : "",
        data: {
          source: "PASTOR_CENTER_MOBILE",
          generatedAt: new Date().toISOString(),
        },
      });
      setAnnouncementModalOpen(false);
      resetAnnouncementComposer();
      await loadPastorDataset("broadcasts", { force: true });
      Alert.alert("Announcement sent", "Your message was delivered to the selected audience.");
    } catch (err) {
      setAnnouncementError(err?.message || "Could not send announcement.");
    } finally {
      setAnnouncementSending(false);
    }
  }, [
    announcementBody,
    announcementRequiresTag,
    announcementSegmentKey,
    announcementSegmentTag,
    announcementTitle,
    loadPastorDataset,
    resetAnnouncementComposer,
  ]);

  return (
    <Screen
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="PastorCenter" profile={profile} /> : null}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
    >
      <BrandHeader />
      <View style={{ gap: spacing.sm }}>
        <View style={{ flexDirection: "row", alignItems: "flex-start", justifyContent: "space-between", gap: spacing.md }}>
          <View style={{ flex: 1, gap: 4 }}>
            <Text style={{ color: palette.text, fontSize: typography.h1, fontWeight: "800" }}>Pastor</Text>
            <Text style={{ color: palette.muted }}>{headerSubtitle || "Last updated: --"}</Text>
          </View>
          <View style={{ alignItems: "flex-end", gap: 4 }}>
            <Text style={{ color: palette.muted, fontSize: typography.small }}>Privacy mode</Text>
            <Switch
              value={privacyMode}
              onValueChange={togglePrivacyMode}
              trackColor={{ false: "#334155", true: palette.primary }}
              thumbColor={privacyMode ? palette.onPrimary : "#f4f4f5"}
            />
          </View>
        </View>
        <ChoicePillRow
          options={pastorTabs}
          value={activeTab}
          onChange={(next) => setActiveTab(String(next || "overview"))}
          mapLabel={(option) => option.label}
        />
      </View>

      {loading ? (
        <LoadingCards count={4} />
      ) : (
        <View style={{ gap: spacing.md }}>
          {activeTab === "overview" ? (
            <View style={{ gap: spacing.md }}>
              {pastorOverview?.unavailable ? (
                <Card style={{ gap: spacing.xs }}>
                  <Text style={{ color: palette.text, fontWeight: "700" }}>Pastor overview is unavailable</Text>
                  <Body muted>Run the pastor overview migrations to enable church leadership analytics.</Body>
                </Card>
              ) : null}
              <Card
                style={{
                  gap: spacing.sm,
                  borderColor: growthPulse.key === "UP" ? palette.primary : growthPulse.key === "DOWN" ? palette.danger : palette.border,
                  backgroundColor: palette.focus,
                }}
              >
                <View style={{ flexDirection: "row", alignItems: "flex-start", justifyContent: "space-between", gap: spacing.md }}>
                  <View style={{ flex: 1, gap: 4 }}>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>Church pulse</Text>
                    <Text style={{ color: growthPulseColor, fontWeight: "800", fontSize: typography.h1 }}>{growthPulseLabel}</Text>
                    <Text style={{ color: palette.text }}>{pulseSummary}</Text>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>{visitorSummary}</Text>
                  </View>
                  <View
                    style={{
                      borderRadius: radius.md,
                      borderWidth: 1,
                      borderColor: palette.border,
                      backgroundColor: palette.card,
                      paddingVertical: spacing.sm,
                      paddingHorizontal: spacing.md,
                      gap: 2,
                      minWidth: 120,
                    }}
                  >
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>4-week retention</Text>
                    <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>{retentionPct}</Text>
                  </View>
                </View>
              </Card>

              <View style={{ flexDirection: isWideLayout ? "row" : "column", gap: spacing.md }}>
                <View style={{ flex: 1, gap: spacing.md }}>
                  <Card style={{ gap: spacing.sm }}>
                    <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Needs attention today</Text>
                    {!attentionActiveRows.length ? (
                      <Body muted>No urgent items. You're up to date.</Body>
                    ) : (
                      attentionActiveRows.map((row, index) => (
                        <Pressable
                          key={row.key}
                          onPress={row.onPress}
                          style={({ pressed }) => ({
                            flexDirection: "row",
                            alignItems: "center",
                            justifyContent: "space-between",
                            gap: spacing.sm,
                            paddingVertical: spacing.sm,
                            borderBottomWidth: index === attentionActiveRows.length - 1 ? 0 : 1,
                            borderColor: palette.border,
                            opacity: pressed ? 0.85 : 1,
                          })}
                        >
                          <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.sm, flex: 1 }}>
                            <View
                              style={{
                                width: 32,
                                height: 32,
                                borderRadius: 16,
                                alignItems: "center",
                                justifyContent: "center",
                                backgroundColor: palette.focus,
                                borderWidth: 1,
                                borderColor: palette.border,
                              }}
                            >
                              <Text style={{ color: palette.primary, fontWeight: "800" }}>!</Text>
                            </View>
                            <Text style={{ color: palette.text, fontWeight: "700" }}>{row.label}</Text>
                          </View>
                          <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.sm }}>
                            <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>{row.count}</Text>
                            <Text style={{ color: palette.muted, fontSize: typography.h2 }}>{">"}</Text>
                          </View>
                        </Pressable>
                      ))
                    )}
                  </Card>

                  <Card style={{ gap: spacing.sm }}>
                    <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Quick actions</Text>
                    <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                      <QuickActionButton label="Plan a service" meta="Set date, team, and flow" onPress={openPlanService} />
                      <QuickActionButton label="Record a guest" meta="Capture first-time visitor care" onPress={openRecordGuest} />
                      <QuickActionButton label="Send announcement" meta="Broadcast to members" onPress={openSendAnnouncement} />
                      <QuickActionButton
                        label="Open check-in desk"
                        meta="Launch live service check-ins"
                        onPress={() => navigation.navigate("AdminCheckIns")}
                      />
                    </View>
                  </Card>
                </View>

                <View style={{ flex: 1, gap: spacing.md }}>
                  <Card style={{ gap: spacing.sm }}>
                    <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>This Sunday snapshot</Text>
                    <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                      <SnapshotTile
                        label="Attendance"
                        value={String(Number(snapshot?.attendanceThisSunday || 0))}
                        onPress={() => setActiveTab("insights")}
                        meta="Open growth insights"
                      />
                      <SnapshotTile
                        label="New people"
                        value={String(Number(snapshot?.newPeopleThisSunday || 0))}
                        onPress={openRecordGuest}
                        meta="Open follow-up flow"
                      />
                      <SnapshotTile
                        label="Services today"
                        value={String(Number(snapshot?.servicesToday || 0))}
                        onPress={openPlanService}
                        meta="Open services"
                      />
                      <SnapshotTile
                        label="Church pulse"
                        value={growthPulseLabel}
                        valueColor={growthPulseColor}
                        onPress={() => setActiveTab("insights")}
                        meta="Open insights"
                      />
                    </View>
                  </Card>

                  <Card style={{ gap: spacing.sm }}>
                    <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Attendance trend</Text>
                    <TrendChart data={trendWeeks} />
                    <View style={{ gap: 4 }}>
                      <Text style={{ color: palette.muted }}>4-week retention: {retentionPct}</Text>
                      <Text style={{ color: palette.muted }}>
                        Returning vs first-time: {returningCount} / {firstTimeCount}
                      </Text>
                      <Text style={{ color: palette.muted }}>Attendance vs prior 4w: {attendancePulseLabel}</Text>
                    </View>
                  </Card>
                </View>
              </View>
            </View>
          ) : null}

          {activeTab === "insights" ? (
            <View style={{ gap: spacing.md }}>
              <Card style={{ gap: spacing.sm }}>
                <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Growth insights (week-to-date)</Text>
                <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                  <MetricTile label="Attendees this week" value={String(Number(weeklySnapshot.currentWeek?.uniqueAttendees || 0))} />
                  <MetricTile label="First-time this week" value={String(Number(weeklySnapshot.currentWeek?.firstTimeVisitors || 0))} />
                  <MetricTile label="Returning this week" value={String(Number(weeklySnapshot.currentWeek?.returningVisitors || 0))} />
                  <MetricTile
                    label="Attendance vs last week"
                    value={formatDelta(weeklySnapshot.currentWeek?.uniqueAttendees || 0, weeklySnapshot.previousWeek?.uniqueAttendees || 0)}
                  />
                </View>
                <Body muted>
                  Donor participation: {`${Number(weeklySnapshot.currentWeek?.donorParticipationRatePct || 0).toFixed(1)}%`} · This week giving:{" "}
                  {money(weeklySnapshot.currentWeek?.givingAmount || 0)}
                </Body>
                <MiniActionRow
                  actions={[
                    ...(canOpenFinanceScreens ? [{ label: "Transactions", onPress: () => navigation.navigate("AdminTransactions") }] : []),
                    { label: "Insights details", onPress: () => openDrillIn("insights") },
                  ]}
                />
                {insights?.unavailable ? <Body muted>Insights are temporarily unavailable for this role or church setup.</Body> : null}
              </Card>
            </View>
          ) : null}

          {activeTab === "services" ? (
            <View style={{ gap: spacing.md }}>
              <Card style={{ gap: spacing.sm }}>
                <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Services</Text>
                {upcomingServices.length ? (
                  upcomingServices.map((row) => (
                    <View key={row.id} style={{ gap: 2, paddingVertical: 2 }}>
                      <Text style={{ color: palette.text, fontWeight: "700" }}>
                        {String(row?.serviceName || "Service").trim() || "Service"} · {formatDateLabel(row?.serviceDate)}
                      </Text>
                      <Body muted>{row?.campusName ? `Campus: ${row.campusName}` : "Campus: Main / Unassigned"}</Body>
                    </View>
                  ))
                ) : (
                  <Body muted>No published services found yet.</Body>
                )}
                <MiniActionRow
                  actions={[
                    { label: "Plan a service", onPress: () => navigation.navigate("ChurchLife") },
                    { label: "Services details", onPress: () => openDrillIn("services") },
                  ]}
                />
              </Card>
            </View>
          ) : null}

          {activeTab === "followups" ? (
            <View style={{ gap: spacing.md }}>
              <Card style={{ gap: spacing.sm }}>
                <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.sm }}>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Follow-ups</Text>
                  {followupFilterLabel ? <StatusChip label={followupFilterLabel} /> : null}
                </View>
                <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                  <MetricTile label="Open tasks" value={String(followupSummary.openCount)} />
                  <MetricTile label="Urgent tasks" value={String(followupSummary.urgentCount)} />
                  <MetricTile label="Assigned to me" value={String(followupSummary.assignedToMe)} />
                </View>
                {filteredFollowups.length ? (
                  filteredFollowups.slice(0, 4).map((row, index) => (
                    <View key={row.id || `followup-${index}`} style={{ gap: 2, paddingVertical: 2 }}>
                      <Text style={{ color: palette.text, fontWeight: "700" }}>
                        {maskSensitive(row?.title || row?.personName || "Follow-up", index, "Follow-up")}
                      </Text>
                      <Body muted>
                        {maskSensitive(row?.personName || row?.visitorName || row?.memberName || "Member", index, "Member")} · Due{" "}
                        {formatDateTimeLabel(row?.dueAt || row?.createdAt)}
                      </Body>
                    </View>
                  ))
                ) : (
                  <Body muted>No follow-ups waiting right now.</Body>
                )}
                <MiniActionRow
                  actions={[
                    { label: "View all", onPress: () => openDrillIn("followups") },
                    { label: "Home", onPress: () => navigation.navigate("ChurchLife") },
                    ...(followupFilter ? [{ label: "Clear filter", onPress: () => setFollowupFilter("") }] : []),
                  ]}
                />
              </Card>
            </View>
          ) : null}

          {activeTab === "prayer" ? (
            <View style={{ gap: spacing.md }}>
              <Card style={{ gap: spacing.sm }}>
                <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.sm }}>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Prayer inbox</Text>
                  {prayerFilterLabel ? <StatusChip label={prayerFilterLabel} /> : null}
                </View>
                <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                  <MetricTile label="New" value={String(prayerSummary.newCount)} />
                  <MetricTile label="In progress" value={String(prayerSummary.inProgressCount)} />
                  <MetricTile label="Assigned to me" value={String(prayerSummary.assignedToMeCount)} />
                  <MetricTile label="Closed" value={String(prayerSummary.closedCount)} />
                </View>
                {filteredPrayerRequests.length ? (
                  filteredPrayerRequests.slice(0, 4).map((row, index) => (
                    <View key={row.id || `prayer-${index}`} style={{ gap: 2, paddingVertical: 2 }}>
                      <Text style={{ color: palette.text, fontWeight: "700" }}>
                        {maskSensitive(row?.subject || row?.memberName || "Prayer request", index, "Prayer request")}
                      </Text>
                      <Body muted>
                        {maskSensitive(row?.memberName || row?.memberId || "Member", index, "Member")} ·{" "}
                        {String(row?.status || "NEW").toUpperCase()}
                      </Body>
                    </View>
                  ))
                ) : (
                  <Body muted>No prayer requests right now.</Body>
                )}
                <MiniActionRow
                  actions={[
                    { label: "View all", onPress: () => openDrillIn("prayer") },
                    { label: "Home", onPress: () => navigation.navigate("ChurchLife") },
                    ...(prayerFilter ? [{ label: "Clear filter", onPress: () => setPrayerFilter("") }] : []),
                  ]}
                />
              </Card>
            </View>
          ) : null}

          {activeTab === "broadcasts" ? (
            <View style={{ gap: spacing.md }}>
              <Card style={{ gap: spacing.sm }}>
                <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Broadcasts</Text>
                {latestBroadcast ? (
                  <>
                    <Text style={{ color: palette.text, fontWeight: "700" }}>
                      {String(latestBroadcast?.title || "Latest broadcast").trim() || "Latest broadcast"}
                    </Text>
                    <Body muted>
                      {String(latestBroadcast?.status || "queued").toUpperCase()} · Audience {Number(latestBroadcast?.audienceCount || 0)} · Sent{" "}
                      {formatDateTimeLabel(latestBroadcast?.sentAt || latestBroadcast?.createdAt)}
                    </Body>
                  </>
                ) : (
                  <Body muted>No broadcast history yet.</Body>
                )}
                {broadcasts.slice(1, 3).map((row, index) => (
                  <View key={row.id || `broadcast-${index}`} style={{ gap: 2, paddingVertical: 2 }}>
                    <Text style={{ color: palette.text, fontWeight: "700" }}>{String(row?.title || "Broadcast").trim() || "Broadcast"}</Text>
                    <Body muted>
                      {String(row?.status || "queued").toUpperCase()} · Audience {Number(row?.audienceCount || 0)} · Sent{" "}
                      {formatDateTimeLabel(row?.sentAt || row?.createdAt)}
                    </Body>
                  </View>
                ))}
                <MiniActionRow
                  actions={[
                    { label: "Broadcast history", onPress: () => openDrillIn("broadcasts") },
                    { label: "Send announcement", onPress: openSendAnnouncement },
                  ]}
                />
              </Card>
            </View>
          ) : null}

          {activeTab === "volunteers" ? (
            <View style={{ gap: spacing.md }}>
              <Card style={{ gap: spacing.sm }}>
                <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Volunteers</Text>
                <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                  <MetricTile label="Open terms" value={String(Number(volunteerAttention?.summary?.openTerms || 0))} />
                  <MetricTile label="Reviews due (30d)" value={String(Number(volunteerAttention?.summary?.reviewsDue || 0))} />
                  <MetricTile label="High load" value={String(Number(volunteerAttention?.summary?.highLoadMembers || 0))} />
                  <MetricTile label="Overload" value={String(Number(volunteerAttention?.summary?.overloadMembers || 0))} />
                </View>
                <Body muted>
                  Today schedules: {todayScheduleSummary.todaySchedules} · Assignments: {todayScheduleSummary.assignments} · Served:{" "}
                  {todayScheduleSummary.served} · No-show: {todayScheduleSummary.noShow}
                </Body>
                {Array.isArray(volunteerAttention?.overloadMembers) && volunteerAttention.overloadMembers.length ? (
                  volunteerAttention.overloadMembers.slice(0, 3).map((row, index) => (
                    <View key={row?.memberPk || `overload-${index}`} style={{ gap: 2, paddingVertical: 2 }}>
                      <Text style={{ color: palette.text, fontWeight: "700" }}>
                        {maskSensitive(row?.memberName || row?.memberId || "Volunteer", index, "Volunteer")}
                      </Text>
                      <Body muted>Active roles: {Number(row?.activeRoles || 0)}</Body>
                    </View>
                  ))
                ) : (
                  <Body muted>No volunteer load alerts right now.</Body>
                )}
                <MiniActionRow
                  actions={[
                    { label: "Volunteer details", onPress: () => openDrillIn("volunteers") },
                    { label: "Check-ins", onPress: () => navigation.navigate("AdminCheckIns") },
                  ]}
                />
                {volunteerAttention?.unavailable ? (
                  <Body muted>Volunteer governance metrics are temporarily unavailable for this role or church setup.</Body>
                ) : null}
              </Card>
            </View>
          ) : null}

          {activeTab === "schedules" ? (
            <View style={{ gap: spacing.md }}>
              <Card style={{ gap: spacing.sm }}>
                <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Schedules</Text>
                <Body muted>
                  Today schedules: {todayScheduleSummary.todaySchedules} · Assignments: {todayScheduleSummary.assignments} · Served:{" "}
                  {todayScheduleSummary.served} · No-show: {todayScheduleSummary.noShow}
                </Body>
                {upcomingScheduleRows.length ? (
                  upcomingScheduleRows.map((row, index) => (
                    <View key={row?.id || `schedule-${index}`} style={{ gap: 2, paddingVertical: 2 }}>
                      <Text style={{ color: palette.text, fontWeight: "700" }}>
                        {String(row?.title || row?.ministryName || "Schedule").trim() || "Schedule"} · {formatDateLabel(row?.scheduleDate)}
                      </Text>
                      <Body muted>
                        Assignments {Number(row?.assignmentCount || 0)} · Served {Number(row?.servedCount || 0)} · No-show{" "}
                        {Number(row?.noShowCount || 0)}
                      </Body>
                    </View>
                  ))
                ) : (
                  <Body muted>No upcoming schedules found.</Body>
                )}
                <MiniActionRow
                  actions={[
                    { label: "Schedule details", onPress: () => openDrillIn("volunteers") },
                    { label: "Home", onPress: () => navigation.navigate("ChurchLife") },
                  ]}
                />
              </Card>
            </View>
          ) : null}
        </View>
      )}

      <ErrorBanner message={error} />

      <Modal transparent animationType="fade" visible={announcementModalOpen} onRequestClose={closeAnnouncementModal}>
        <View style={styles.modalBackdrop}>
          <Card padding={0} style={{ width: "100%", maxWidth: 860, maxHeight: "94%", flex: 1, overflow: "hidden" }}>
            <View
              style={{
                paddingHorizontal: spacing.lg,
                paddingVertical: spacing.md,
                borderBottomWidth: 1,
                borderBottomColor: palette.border,
                gap: spacing.sm,
              }}
            >
              <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "flex-start", gap: spacing.md }}>
                <View style={{ flex: 1, gap: spacing.xs }}>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h1 }}>Send announcement</Text>
                  <Text style={{ color: palette.muted }}>Compose and deliver a message to the selected church audience.</Text>
                </View>
                <Pressable onPress={closeAnnouncementModal} style={{ paddingVertical: 6, paddingHorizontal: spacing.sm }}>
                  <Text style={{ color: palette.primary, fontWeight: "800" }}>Close</Text>
                </Pressable>
              </View>
            </View>

            <ScrollView style={{ flex: 1 }} contentContainerStyle={{ gap: spacing.sm, padding: spacing.lg }}>
              <TextField
                label="Title"
                value={announcementTitle}
                onChangeText={setAnnouncementTitle}
                placeholder="Sunday service update"
                maxLength={140}
              />

              <View style={{ gap: spacing.xs }}>
                <Text style={{ color: palette.muted, fontSize: typography.small, fontWeight: "700" }}>Audience</Text>
                <ChoicePillRow
                  options={broadcastSegments}
                  value={announcementSegmentKey}
                  onChange={(next) => {
                    const key = String(next || "ALL_MEMBERS")
                      .trim()
                      .toUpperCase();
                    setAnnouncementSegmentKey(key || "ALL_MEMBERS");
                    if (key !== "TAG") setAnnouncementSegmentTag("");
                  }}
                  mapLabel={(option) => option?.label || option?.key || "Audience"}
                />
              </View>

              {announcementRequiresTag ? (
                <TextField
                  label="Custom tag"
                  value={announcementSegmentTag}
                  onChangeText={setAnnouncementSegmentTag}
                  placeholder="e.g. ushers"
                  autoCapitalize="none"
                  maxLength={120}
                />
              ) : null}

              <View style={{ gap: spacing.xs }}>
                <Text style={{ color: palette.muted, fontSize: typography.small, fontWeight: "700" }}>Message</Text>
                <TextInput
                  value={announcementBody}
                  onChangeText={setAnnouncementBody}
                  multiline
                  numberOfLines={6}
                  maxLength={2000}
                  placeholder="Write your church announcement..."
                  placeholderTextColor={palette.muted}
                  style={{
                    borderWidth: 1,
                    borderColor: palette.border,
                    borderRadius: radius.md,
                    backgroundColor: palette.card,
                    color: palette.text,
                    paddingHorizontal: spacing.md,
                    paddingVertical: spacing.sm,
                    minHeight: 140,
                    textAlignVertical: "top",
                  }}
                />
              </View>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Selected audience: {announcementSegment?.label || "All members"}
              </Text>
            </ScrollView>

            <View
              style={{
                paddingHorizontal: spacing.lg,
                paddingVertical: spacing.md,
                borderTopWidth: 1,
                borderTopColor: palette.border,
                gap: spacing.sm,
              }}
            >
              <ErrorBanner message={announcementError} />
              <PrimaryButton
                label={announcementSending ? "Sending..." : "Send announcement"}
                onPress={submitAnnouncement}
                disabled={announcementSending}
              />
              <PrimaryButton
                label="Cancel"
                variant="secondary"
                onPress={closeAnnouncementModal}
                disabled={announcementSending}
              />
            </View>
          </Card>
        </View>
      </Modal>

      <Modal transparent animationType="fade" visible={!!drillIn?.visible} onRequestClose={closeDrillIn}>
        <View style={styles.modalBackdrop}>
          <Card style={{ width: "100%", maxWidth: 680, maxHeight: "85%", gap: spacing.md }}>
            <View style={{ gap: spacing.xs }}>
              <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>{drillIn?.title || "Details"}</Text>
              {drillIn?.subtitle ? <Text style={{ color: palette.muted }}>{drillIn.subtitle}</Text> : null}
            </View>

            <ScrollView
              style={{ maxHeight: 420 }}
              contentContainerStyle={{
                gap: spacing.xs,
                paddingBottom: spacing.sm,
              }}
            >
              {(Array.isArray(drillIn?.items) ? drillIn.items : []).length ? (
                (Array.isArray(drillIn?.items) ? drillIn.items : []).map((item, index) => (
                  <View
                    key={item?.id || `item-${index}`}
                    style={{
                      borderWidth: 1,
                      borderColor: palette.border,
                      borderRadius: radius.md,
                      backgroundColor: palette.focus,
                      paddingVertical: spacing.sm,
                      paddingHorizontal: spacing.sm,
                      gap: spacing.xs,
                    }}
                  >
                    <Text style={{ color: palette.text, fontWeight: "700" }}>{String(item?.title || "Item").trim() || "Item"}</Text>
                    {item?.subtitle ? <Text style={{ color: palette.muted }}>{String(item.subtitle)}</Text> : null}
                  </View>
                ))
              ) : (
                <Body muted>No rows to display for this endpoint right now.</Body>
              )}
            </ScrollView>

            <View style={{ gap: spacing.sm }}>
              <PrimaryButton label="Close" variant="secondary" onPress={closeDrillIn} />
            </View>
          </Card>
        </View>
      </Modal>
    </Screen>
  );
}

function AdminChurchScreen({ navigation }) {
  const { spacing, palette, typography } = useTheme();
  const { profile, setProfile, refreshProfile } = useContext(AuthContext);
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [churchExists, setChurchExists] = useState(false);
  const [name, setName] = useState("");
  const [joinCode, setJoinCode] = useState("");
  const [error, setError] = useState("");
  const [unreadCount, setUnreadCount] = useState(0);

  const isAdmin = isAdminRole(profile?.role);

  const refreshUnreadCount = useCallback(async () => {
    try {
      const res = await getUnreadNotificationCount();
      setUnreadCount(Number(res?.count || 0));
    } catch (_err) {
      // non-fatal
    }
  }, []);

  const loadChurch = useCallback(async () => {
    try {
      setLoading(true);
      setError("");
      const res = await getMyChurchProfile();
      const church = res?.church || null;
      if (!church) {
        setChurchExists(false);
        setName("");
        setJoinCode("");
        return;
      }
      setChurchExists(true);
      setName(church.name || "");
      setJoinCode(church.joinCode || "");
    } catch (e) {
      if (String(e?.message || "").includes("No church assigned") || String(e?.message || "").includes("HTTP 404")) {
        setChurchExists(false);
        setName("");
        setJoinCode("");
      } else {
        setError(e?.message || "Could not load church profile");
      }
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    if (!profile) {
      navigation.replace("Welcome");
      return;
    }
    if (!isAdmin) {
      navigation.replace(resolveMemberHomeRoute(profile));
      return;
    }
    loadChurch();
    refreshUnreadCount();
    const unsubscribe = navigation.addListener("focus", () => {
      loadChurch();
      refreshUnreadCount();
    });
    return unsubscribe;
  }, [isAdmin, loadChurch, navigation, profile, refreshUnreadCount]);

  const onSave = async () => {
    try {
      setSaving(true);
      setError("");
      const payload = { name: String(name || "").trim() };
      const normalizedJoinCode = String(joinCode || "").trim().toUpperCase();
      if (!payload.name) throw new Error("Church name is required");
      if (normalizedJoinCode) payload.joinCode = normalizedJoinCode;

      const res = churchExists ? await updateMyChurchProfile(payload) : await createMyChurchProfile(payload);
      if (res?.member) setProfile(res.member);
      await refreshProfile();
      await loadChurch();
      Alert.alert(churchExists ? "Church updated" : "Church created");
    } catch (e) {
      setError(e?.message || "Could not save church profile");
    } finally {
      setSaving(false);
    }
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label={saving ? "Saving..." : churchExists ? "Save church profile" : "Create church"} onPress={onSave} disabled={saving} />
          <PrimaryButton label="Back" variant="ghost" onPress={() => navigation.goBack()} />
        </View>
      }
    >
      <BrandHeader />
      <TopHeroHeader
        tone="admin"
        badge="Admin Workspace"
        title="Church profile"
        subtitle="Set your church name. Join code can be auto-generated from your church name."
        churchName={profile?.churchName}
        actions={[
          {
            label: unreadCount ? `Alerts (${unreadCount})` : "Alerts",
            highlight: !!unreadCount,
            onPress: () => navigation.navigate("Notifications"),
          },
          { label: "Funds", onPress: () => navigation.replace("AdminFunds") },
          { label: "Check-ins", onPress: () => navigation.replace("AdminCheckIns") },
          { label: "Transactions", onPress: () => navigation.replace("AdminTransactions") },
        ]}
      />
      {loading ? (
        <LoadingCards count={2} />
      ) : (
        <Card style={{ gap: spacing.md }}>
          <TextField label="Church name" value={name} onChangeText={setName} placeholder="Great Commission Church of Christ" />
          <TextField label="Join code (optional)" value={joinCode} onChangeText={setJoinCode} placeholder="Auto from name (e.g. GCCOC-1234)" autoCapitalize="characters" />
          <Body muted>Members join with this code. Leave blank to auto-generate from church abbreviation.</Body>
        </Card>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function AdminFundsScreen({ navigation }) {
  const { spacing, palette, typography } = useTheme();
  const { profile } = useContext(AuthContext);
  const [funds, setFunds] = useState([]);
  const [churchJoinCode, setChurchJoinCode] = useState("");
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [unreadCount, setUnreadCount] = useState(0);
  const [name, setName] = useState("");
  const [code, setCode] = useState("");
  const [refreshing, setRefreshing] = useState(false);
  const [creating, setCreating] = useState(false);
  const [summary, setSummary] = useState({ activeCount: 0, lastDonationAt: null });

  const isAdmin = isAdminRole(profile?.role);

  const refreshUnreadCount = useCallback(async () => {
    try {
      const res = await getUnreadNotificationCount();
      setUnreadCount(Number(res?.count || 0));
    } catch (_err) {
      // non-fatal
    }
  }, []);

  const loadFunds = useCallback(async () => {
    if (!isAdmin) return;
    try {
      setLoading(true);
      setError("");
      const [res, recentRes, churchRes] = await Promise.all([
        listFunds(true),
        getAdminRecentTransactions({ limit: 1 }),
        getMyChurchProfile().catch(() => null),
      ]);
      const rows = res?.funds || [];
      setFunds(rows);
      let resolvedJoinCode = String(churchRes?.church?.joinCode || "").trim().toUpperCase();
      if (!resolvedJoinCode && rows.length) {
        try {
          const qrRes = await getChurchQr({ fundId: rows[0]?.id });
          resolvedJoinCode = String(qrRes?.qr?.payload?.joinCode || qrRes?.qrPayload?.joinCode || "")
            .trim()
            .toUpperCase();
        } catch (_err) {
          // Keep empty. We'll show a non-scannable warning instead of a broken payload QR.
        }
      }
      setChurchJoinCode(resolvedJoinCode);
      setSummary({
        activeCount: rows.filter((fund) => fund.active).length,
        lastDonationAt: recentRes?.transactions?.[0]?.createdAt || null,
      });
    } catch (e) {
      setError(e?.message || "Could not load funds");
    } finally {
      setLoading(false);
    }
  }, [isAdmin]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadFunds();
    setRefreshing(false);
  }, [loadFunds]);

  useEffect(() => {
    if (!profile) {
      navigation.replace("Welcome");
      return;
    }
    if (!isAdmin) {
          navigation.replace(resolveMemberHomeRoute(nextProfile));
      return;
    }
    loadFunds();
    refreshUnreadCount();
    const unsubscribe = navigation.addListener("focus", () => {
      loadFunds();
      refreshUnreadCount();
    });
    return unsubscribe;
  }, [isAdmin, loadFunds, navigation, profile, refreshUnreadCount]);

  const onCreate = async () => {
    try {
      setError("");
      setCreating(true);
      await createFund({ name, code: String(code || "").trim().toUpperCase() || undefined });
      setName("");
      setCode("");
      await loadFunds();
    } catch (e) {
      setError(e?.message || "Could not create fund");
    } finally {
      setCreating(false);
    }
  };

  const toggleActive = async (fund) => {
    try {
      await apiUpdateFund({ fundId: fund.id, active: !fund.active, name: fund.name });
      await loadFunds();
    } catch (e) {
      setError(e?.message || "Could not update fund");
    }
  };

  const buildFundGiveLink = useCallback(
    (fund) => {
      const joinCode = String(churchJoinCode || "").trim().toUpperCase();
      const fundCode = String(fund?.code || "").trim();
      if (!joinCode || !fundCode) return "";
      const params = new URLSearchParams();
      params.set("fund", fundCode);
      return `https://churpay.com/g/${encodeURIComponent(joinCode)}?${params.toString()}`;
    },
    [churchJoinCode]
  );

  const shareFundQr = async (fund) => {
    const link = buildFundGiveLink(fund);
    if (!link) {
      Alert.alert("Join code missing", "Set your church join code in Church settings before sharing Fund QR links.");
      return;
    }
    await Share.share({
      title: `${fund.name} QR`,
      message: `${fund.name}\n${link}`,
    });
  };

  const copyFundPayload = async (fund) => {
    const link = buildFundGiveLink(fund);
    if (!link) {
      Alert.alert("Join code missing", "Set your church join code in Church settings before copying Fund QR links.");
      return;
    }
    await Clipboard.setStringAsync(link);
    Alert.alert("Copied", "Give link copied.");
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label="Church settings" variant="ghost" onPress={() => navigation.navigate("AdminChurch")} />
        </View>
      }
    >
      <BrandHeader />
      <TopHeroHeader
        tone="admin"
        badge="Admin Workspace"
        title="Funds"
        subtitle="Create, edit and control giving funds."
        churchName={profile?.churchName}
        actions={[
          {
            label: unreadCount ? `Alerts (${unreadCount})` : "Alerts",
            highlight: !!unreadCount,
            onPress: () => navigation.navigate("Notifications"),
          },
          { label: "Check-ins", onPress: () => navigation.navigate("AdminCheckIns") },
          { label: "Church settings", onPress: () => navigation.navigate("AdminChurch") },
          { label: "Profile", onPress: () => navigation.navigate("Profile") },
        ]}
      />
      <AdminTabBar navigation={navigation} activeTab="funds" />

      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Funds overview</Text>
        <View style={{ flexDirection: "row", gap: spacing.md }}>
          <View style={{ flex: 1 }}>
            <Text style={{ color: palette.muted, fontSize: typography.small }}>Funds active</Text>
            <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>{summary.activeCount}</Text>
          </View>
          <View style={{ flex: 1 }}>
            <Text style={{ color: palette.muted, fontSize: typography.small }}>Last donation</Text>
            <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.body }}>
              {summary.lastDonationAt ? new Date(summary.lastDonationAt).toLocaleDateString() : "--"}
            </Text>
          </View>
        </View>
      </Card>

      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Create fund</Text>
        <TextField label="Fund name" value={name} onChangeText={setName} placeholder="Building Project" />
        <TextField label="Code (optional)" value={code} onChangeText={setCode} placeholder="BLDG" autoCapitalize="characters" />
        <PrimaryButton label={creating ? "Creating..." : "Create fund"} onPress={onCreate} disabled={!name || creating} />
      </Card>

      {loading ? (
        <LoadingCards count={3} />
      ) : (
        <ScrollView refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />} contentContainerStyle={{ gap: spacing.sm, marginTop: spacing.md }}>
          {funds.map((f) => (
            <Card key={f.id} padding={spacing.md} style={{ gap: spacing.md }}>
              {(() => {
                const fundGiveLink = buildFundGiveLink(f);
                return (
                  <>
              <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "flex-start", gap: spacing.sm }}>
                <View>
                  <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "700" }}>{f.name}</Text>
                  <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.xs, marginTop: spacing.xs }}>
                    <StatusChip label={String(f.code || "N/A").toUpperCase()} active={!!f.code} />
                    <StatusChip label={f.active ? "Active" : "Inactive"} active={!!f.active} />
                  </View>
                </View>
                <PrimaryButton label={f.active ? "Disable" : "Enable"} variant="ghost" onPress={() => toggleActive(f)} />
              </View>

              <View style={{ alignItems: "center", gap: spacing.sm }}>
                <Text style={{ color: palette.muted }}>Fund QR</Text>
                {fundGiveLink ? (
                  <QRCode value={fundGiveLink} size={112} />
                ) : (
                  <Text style={{ color: palette.muted, fontSize: typography.small, textAlign: "center" }}>
                    Set church join code in Church settings to generate a scannable QR link.
                  </Text>
                )}
                <View style={{ width: "100%", flexDirection: "row", gap: spacing.xs }}>
                  <View style={{ flex: 1 }}>
                    <PrimaryButton label="Share QR" variant="ghost" onPress={() => shareFundQr(f)} disabled={!fundGiveLink} />
                  </View>
                  <View style={{ flex: 1 }}>
                    <PrimaryButton label="Copy give link" variant="ghost" onPress={() => copyFundPayload(f)} disabled={!fundGiveLink} />
                  </View>
                </View>
              </View>
                  </>
                );
              })()}
            </Card>
          ))}
          {funds.length === 0 ? (
            <EmptyStateCard icon="💸" title="No funds yet" subtitle="Create your first fund to start receiving donations." />
          ) : null}
        </ScrollView>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function AdminCheckInsScreen({ navigation, route }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { profile, logout } = useContext(AuthContext);
  const roleKey = normalizeStaffRole(profile?.role);
  const kioskMode = isKioskMode(profile);
  const memberHomeRoute = resolveMemberHomeRoute(profile);
  const kioskDeviceMode = normalizeDeviceMode(
    profile?.capabilities?.deviceMode || profile?.deviceMode || profile?.device_mode || ""
  );
  const kioskModeLabel = kioskDeviceMode
    ? `${kioskDeviceMode === "DOOR" ? "Door" : kioskDeviceMode === "KIDS" ? "Kids" : "Visitor"} Tablet`
    : "Kiosk Tablet";
  const kioskAllowsMembers = !kioskMode || kioskDeviceMode === "DOOR" || kioskDeviceMode === "VISITOR";
  const kioskAllowsChildren = !kioskMode || kioskDeviceMode === "KIDS";
  const kioskAllowsEvents = !kioskMode || kioskDeviceMode === "DOOR" || kioskDeviceMode === "VISITOR";
  const kioskVisitorOnly = kioskMode && kioskDeviceMode === "VISITOR";
  const canAccessStaffPortal = isStaffRole(profile?.role, profile);
  const baseCanMemberCheckIn = isStaffMemberCheckInRole(profile?.role, profile);
  const baseCanChildrenCheckIn = isStaffChildrenCheckInRole(profile?.role, profile);
  const canMemberCheckIn = baseCanMemberCheckIn && kioskAllowsMembers;
  const canMemberLive = (baseCanMemberCheckIn || roleKey === "finance") && (!kioskMode || kioskDeviceMode === "DOOR");
  const canMemberMode = canMemberCheckIn || canMemberLive;
  const canEventDeskCheckIn = baseCanMemberCheckIn && kioskAllowsEvents;
  const canChildrenCheckIn = baseCanChildrenCheckIn && kioskAllowsChildren;
  const canOpenMemberHome = !!(profile?.organizationId || profile?.churchId) && !kioskMode;
  const canProvisionMembers =
    canAccessStaffPortal && (kioskMode || canMemberCheckIn || canChildrenCheckIn || canEventDeskCheckIn);
  const defaultCheckInMode = canMemberMode
    ? "members"
    : canEventDeskCheckIn
    ? "events"
    : canChildrenCheckIn
    ? "children"
    : canProvisionMembers
    ? "register"
    : "members";
  const [services, setServices] = useState([]);
  const [selectedServiceId, setSelectedServiceId] = useState("");
  const [activeMode, setActiveMode] = useState(defaultCheckInMode);
  const [checkInSubject, setCheckInSubject] = useState("member");
  const [visitorDetailsExpanded, setVisitorDetailsExpanded] = useState(false);
  const [memberRef, setMemberRef] = useState("");
  const [visitorName, setVisitorName] = useState("");
  const [visitorPhone, setVisitorPhone] = useState("");
  const [visitorEmail, setVisitorEmail] = useState("");
  const [visitorDateOfBirth, setVisitorDateOfBirth] = useState("");
  const [visitorAddress, setVisitorAddress] = useState("");
  const [visitorCameWith, setVisitorCameWith] = useState("");
  const [visitorHeardAbout, setVisitorHeardAbout] = useState("");
  const [notes, setNotes] = useState("");
  const [liveRows, setLiveRows] = useState([]);
  const [summary, setSummary] = useState({ total: 0, tapCount: 0, qrCount: 0, usherCount: 0, lastCheckInAt: null });
  const [eventDeskEvents, setEventDeskEvents] = useState([]);
  const [selectedEventId, setSelectedEventId] = useState("");
  const [eventTicketValue, setEventTicketValue] = useState("");
  const [eventRegistrationIdInput, setEventRegistrationIdInput] = useState("");
  const [eventRegistrationKind, setEventRegistrationKind] = useState("MEMBER");
  const [eventCheckInResult, setEventCheckInResult] = useState(null);
  const [eventScannerVisible, setEventScannerVisible] = useState(false);
  const [eventScannerBusy, setEventScannerBusy] = useState(false);
  const [eventScannerLocked, setEventScannerLocked] = useState(false);
  const [childrenParentRef, setChildrenParentRef] = useState("");
  const [childrenDeskFlow, setChildrenDeskFlow] = useState("PROFILED");
  const [childrenRosterMode, setChildrenRosterMode] = useState("");
  const [childrenRosterLoading, setChildrenRosterLoading] = useState(false);
  const [childrenHousehold, setChildrenHousehold] = useState([]);
  const [selectedHouseholdChildId, setSelectedHouseholdChildId] = useState("");
  const [walkInChildName, setWalkInChildName] = useState("");
  const [walkInGuardianExpanded, setWalkInGuardianExpanded] = useState(false);
  const [walkInGuardianName, setWalkInGuardianName] = useState("");
  const [walkInGuardianPhone, setWalkInGuardianPhone] = useState("");
  const [childrenRosterSearch, setChildrenRosterSearch] = useState("");
  const [childrenMethod, setChildrenMethod] = useState(roleKey === "teacher" ? "TEACHER" : "USHER");
  const [childrenNotes, setChildrenNotes] = useState("");
  const [childrenStatusFilter, setChildrenStatusFilter] = useState("open");
  const [childrenAttendanceSearch, setChildrenAttendanceSearch] = useState("");
  const [childrenRows, setChildrenRows] = useState([]);
  const [childrenSummary, setChildrenSummary] = useState({
    total: 0,
    checkedInCount: 0,
    checkedOutCount: 0,
    lastCheckInAt: null,
    lastPickupAt: null,
  });
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [childrenSubmitting, setChildrenSubmitting] = useState(false);
  const [eventSubmitting, setEventSubmitting] = useState(false);
  const [registerSubmitting, setRegisterSubmitting] = useState(false);
  const [registerFirstName, setRegisterFirstName] = useState("");
  const [registerLastName, setRegisterLastName] = useState("");
  const [registerPhone, setRegisterPhone] = useState("");
  const [registerEmail, setRegisterEmail] = useState("");
  const [registerDateOfBirth, setRegisterDateOfBirth] = useState("");
  const [error, setError] = useState("");
  const [feedback, setFeedback] = useState("");
  const [unreadCount, setUnreadCount] = useState(0);
  const todayIso = useMemo(() => formatDateInput(new Date()), []);
  const recentMemberCheckInSubmissionsRef = useRef(new Map());
  const recentChildCheckInSubmissionsRef = useRef(new Map());
  const handledDeskRouteTicketRef = useRef("");
  const pendingDeskRouteEventIdRef = useRef("");
  const redactKioskLabel = useCallback(
    (value, index, fallback) => {
      if (!kioskMode) return String(value || fallback || "").trim() || String(fallback || "");
      return maskKioskIdentity(value, index, fallback);
    },
    [kioskMode]
  );
  const childKioskLabel = useCallback(
    (value, index, fallback = "Child") => {
      const plain = formatPersonName(value) || String(fallback || "");
      // Teachers on kids desk must see child names to run check-in safely.
      if (!kioskMode || roleKey === "teacher") return plain;
      return maskKioskIdentity(plain, index, fallback);
    },
    [kioskMode, roleKey]
  );
  const signOutTablet = useCallback(async () => {
    try {
      await logout();
    } catch (_err) {
      // no-op
    }
  }, [logout]);
  const isCheckInOpenService = useCallback(
    (service) => {
      if (!service || typeof service !== "object") return false;
      if (service?.checkInOpen === false) return false;
      if (service?.isClosed === true) return false;
      if (service?.published === false) return false;
      const serviceDate = String(service?.serviceDate || "").trim().slice(0, 10);
      if (serviceDate && serviceDate < todayIso) return false;
      return true;
    },
    [todayIso]
  );
  const resetLiveState = useCallback(() => {
    setLiveRows([]);
    setSummary({ total: 0, tapCount: 0, qrCount: 0, usherCount: 0, lastCheckInAt: null });
  }, []);
  const resetChildrenState = useCallback(() => {
    setChildrenRows([]);
    setChildrenSummary({
      total: 0,
      checkedInCount: 0,
      checkedOutCount: 0,
      lastCheckInAt: null,
      lastPickupAt: null,
    });
  }, []);
  const resetEventDeskState = useCallback(() => {
    setEventDeskEvents([]);
    setSelectedEventId("");
    setEventTicketValue("");
    setEventRegistrationIdInput("");
    setEventCheckInResult(null);
    setEventScannerVisible(false);
    setEventScannerLocked(false);
  }, []);
  const isPermissionDeniedError = useCallback((err) => {
    const status = Number(err?.status || 0);
    const code = String(err?.code || err?.data?.code || "")
      .trim()
      .toUpperCase();
    const message = String(err?.message || "")
      .trim()
      .toLowerCase();
    return status === 403 || code === "CHURCH_LIFE_PERMISSION_DENIED" || message === "forbidden";
  }, []);

  useEffect(() => {
    const allowedModes = [];
    if (canMemberMode) allowedModes.push("members");
    if (canEventDeskCheckIn) allowedModes.push("events");
    if (canChildrenCheckIn) allowedModes.push("children");
    if (canProvisionMembers) allowedModes.push("register");
    const nextMode = allowedModes.includes(activeMode) ? activeMode : allowedModes[0] || "members";
    if (nextMode !== activeMode) setActiveMode(nextMode);
    setChildrenMethod(roleKey === "teacher" ? "TEACHER" : "USHER");
    if (kioskVisitorOnly && checkInSubject !== "visitor") {
      setCheckInSubject("visitor");
    }
  }, [
    activeMode,
    canChildrenCheckIn,
    canEventDeskCheckIn,
    canMemberMode,
    canProvisionMembers,
    checkInSubject,
    kioskVisitorOnly,
    roleKey,
  ]);

  useEffect(() => {
    if (checkInSubject !== "visitor" && visitorDetailsExpanded) {
      setVisitorDetailsExpanded(false);
    }
  }, [checkInSubject, visitorDetailsExpanded]);

  useEffect(() => {
    if (!String(walkInChildName || "").trim() && walkInGuardianExpanded) {
      setWalkInGuardianExpanded(false);
    }
  }, [walkInChildName, walkInGuardianExpanded]);

  useEffect(() => {
    const requestedMode = String(route?.params?.mode || route?.params?.deskMode || "")
      .trim()
      .toLowerCase();
    const requestedTicketRaw = String(route?.params?.ticket || route?.params?.ticketToken || "").trim();
    const requestedEventId = String(route?.params?.eventId || "").trim();
    const requestedTicket = extractEventTicketTokenFromValue(requestedTicketRaw);
    let shouldClearParams = false;

    if (UUID_REGEX.test(requestedEventId)) {
      pendingDeskRouteEventIdRef.current = requestedEventId;
      shouldClearParams = true;
    }

    if (requestedTicket && canEventDeskCheckIn && handledDeskRouteTicketRef.current !== requestedTicket) {
      handledDeskRouteTicketRef.current = requestedTicket;
      setActiveMode("events");
      setEventTicketValue(requestedTicket);
      setFeedback("Ticket loaded. Confirm the event, then tap Check in ticket.");
      shouldClearParams = true;
    }

    if (["members", "events", "children", "register"].includes(requestedMode)) {
      const allowedModes = [];
      if (canMemberMode) allowedModes.push("members");
      if (canEventDeskCheckIn) allowedModes.push("events");
      if (canChildrenCheckIn) allowedModes.push("children");
      if (canProvisionMembers) allowedModes.push("register");
      if (allowedModes.includes(requestedMode) && requestedMode !== activeMode) {
        setActiveMode(requestedMode);
        shouldClearParams = true;
      }
    }

    if (shouldClearParams && typeof navigation?.setParams === "function") {
      navigation.setParams({
        mode: undefined,
        deskMode: undefined,
        ticket: undefined,
        ticketToken: undefined,
        eventId: undefined,
        source: undefined,
      });
    }
  }, [
    activeMode,
    canChildrenCheckIn,
    canEventDeskCheckIn,
    canMemberMode,
    canProvisionMembers,
    navigation,
    route?.params?.deskMode,
    route?.params?.eventId,
    route?.params?.mode,
    route?.params?.ticket,
    route?.params?.ticketToken,
  ]);

  const refreshUnreadCount = useCallback(async () => {
    try {
      const res = await getUnreadNotificationCount();
      setUnreadCount(Number(res?.count || 0));
    } catch (_err) {
      // non-fatal
    }
  }, []);

  const loadLiveCheckIns = useCallback(
    async (serviceId) => {
      const finalServiceId = String(serviceId || "").trim();
      if (!finalServiceId) {
        setLiveRows([]);
        setSummary({ total: 0, tapCount: 0, qrCount: 0, usherCount: 0, lastCheckInAt: null });
        return;
      }
      const res = await listAdminChurchLifeLiveCheckIns({ serviceId: finalServiceId, limit: 150 });
      setLiveRows(Array.isArray(res?.rows) ? res.rows : []);
      setSummary({
        total: Number(res?.summary?.total || 0),
        tapCount: Number(res?.summary?.tapCount || 0),
        qrCount: Number(res?.summary?.qrCount || 0),
        usherCount: Number(res?.summary?.usherCount || 0),
        lastCheckInAt: res?.summary?.lastCheckInAt || null,
      });
    },
    []
  );

  const loadChildrenCheckIns = useCallback(
    async (serviceId, status = childrenStatusFilter) => {
      const finalServiceId = String(serviceId || "").trim();
      if (!finalServiceId) {
        setChildrenRows([]);
        setChildrenSummary({
          total: 0,
          checkedInCount: 0,
          checkedOutCount: 0,
          lastCheckInAt: null,
          lastPickupAt: null,
        });
        return;
      }
      const res = await listAdminChurchLifeChildrenCheckIns({
        serviceId: finalServiceId,
        status: status || "open",
        limit: 180,
      });
      setChildrenRows(Array.isArray(res?.checkIns) ? res.checkIns : []);
      setChildrenSummary({
        total: Number(res?.summary?.total || 0),
        checkedInCount: Number(res?.summary?.checkedInCount || 0),
        checkedOutCount: Number(res?.summary?.checkedOutCount || 0),
        lastCheckInAt: res?.summary?.lastCheckInAt || null,
        lastPickupAt: res?.summary?.lastPickupAt || null,
      });
    },
    [childrenStatusFilter]
  );

  const loadChildrenHouseholdRoster = useCallback(
    async ({ parentRef = "", includeAll = true, announce = false, source = "HOUSEHOLD" } = {}) => {
      const ref = String(parentRef || "").trim();
      const rosterSource = ["WALK_IN", "HOUSEHOLD"].includes(String(source || "").trim().toUpperCase())
        ? String(source || "").trim().toUpperCase()
        : "HOUSEHOLD";
      const shouldIncludeAll = rosterSource === "WALK_IN" ? true : includeAll || !ref;
      setChildrenRosterLoading(true);
      try {
        const res = await getAdminChurchLifeChildrenHousehold({
          parentRef: rosterSource === "WALK_IN" || shouldIncludeAll ? "" : ref,
          includeAll: rosterSource === "WALK_IN" ? true : shouldIncludeAll,
          limit: 500,
          source: rosterSource,
        });
        const rows = Array.isArray(res?.children) ? res.children : [];
        setChildrenRosterMode(rosterSource);
        setChildrenHousehold(rows);
        setSelectedHouseholdChildId("");
        if (announce) {
          if (rosterSource === "WALK_IN") {
            setFeedback(`Loaded ${rows.length} walk-in child record${rows.length === 1 ? "" : "s"}.`);
          } else if (shouldIncludeAll) {
            setFeedback(`Loaded ${rows.length} profiled child record${rows.length === 1 ? "" : "s"}.`);
          } else {
            const parentLabel = formatPersonName(res?.parent?.fullName || res?.parent?.memberId || ref) || ref;
            setFeedback(`Loaded ${rows.length} profiled child record${rows.length === 1 ? "" : "s"} for ${parentLabel}.`);
          }
        }
        return res;
      } finally {
        setChildrenRosterLoading(false);
      }
    },
    []
  );

  const loadEventDeskEvents = useCallback(async () => {
    const res = await listAdminChurchLifeEvents({
      status: "PUBLISHED",
      timeScope: "UPCOMING",
      limit: 120,
    });
    const rows = Array.isArray(res?.events) ? res.events : [];
    setEventDeskEvents(rows);
    setSelectedEventId((prev) => {
      const pendingEventId = String(pendingDeskRouteEventIdRef.current || "").trim();
      if (pendingEventId && rows.some((row) => String(row?.id || "").trim() === pendingEventId)) {
        pendingDeskRouteEventIdRef.current = "";
        return pendingEventId;
      }
      const current = String(prev || "").trim();
      if (current && rows.some((row) => String(row?.id || "") === current)) return current;
      return String(rows[0]?.id || "");
    });
  }, []);

  const loadBundle = useCallback(async () => {
    if (!canAccessStaffPortal) return;
    try {
      setLoading(true);
      setError("");
      const servicesRes = await listAdminChurchLifeServices({ limit: 120, activeOnly: true });
      const rows = Array.isArray(servicesRes?.services) ? servicesRes.services : [];
      const openRows = rows.filter((row) => isCheckInOpenService(row));
      setServices(openRows);

      const keepCurrent = openRows.some((service) => String(service?.id || "") === String(selectedServiceId || ""));
      const fallbackServiceId = String(openRows[0]?.id || "");
      const nextServiceId = keepCurrent ? String(selectedServiceId || "") : fallbackServiceId;
      setSelectedServiceId(nextServiceId);
      const tasks = [];
      if (canMemberLive) {
        tasks.push(
          loadLiveCheckIns(nextServiceId).catch((err) => {
            if (isPermissionDeniedError(err)) {
              resetLiveState();
              return;
            }
            throw err;
          })
        );
      } else {
        resetLiveState();
      }
      if (canChildrenCheckIn) {
        tasks.push(
          loadChildrenCheckIns(nextServiceId, childrenStatusFilter).catch((err) => {
            if (isPermissionDeniedError(err)) {
              resetChildrenState();
              return;
            }
            resetChildrenState();
            setError(err?.message || "Could not load children check-ins");
          })
        );
        if (childrenRosterMode) {
          tasks.push(
            loadChildrenHouseholdRoster({
              parentRef: childrenRosterMode === "WALK_IN" ? "" : childrenParentRef,
              includeAll: childrenRosterMode === "WALK_IN" ? true : !String(childrenParentRef || "").trim(),
              source: childrenRosterMode,
            }).catch((err) => {
              if (isPermissionDeniedError(err)) {
                setChildrenHousehold([]);
                setSelectedHouseholdChildId("");
                return;
              }
              setChildrenHousehold([]);
              setSelectedHouseholdChildId("");
              setError(err?.message || "Could not load children roster");
            })
          );
        } else {
          setChildrenHousehold([]);
          setSelectedHouseholdChildId("");
        }
      } else {
        resetChildrenState();
        setChildrenHousehold([]);
        setSelectedHouseholdChildId("");
      }
      if (canEventDeskCheckIn) {
        tasks.push(
          loadEventDeskEvents().catch((err) => {
            if (isPermissionDeniedError(err)) {
              resetEventDeskState();
              return;
            }
            throw err;
          })
        );
      } else {
        resetEventDeskState();
      }
      if (tasks.length) await Promise.all(tasks);
    } catch (e) {
      setError(e?.message || "Could not load check-ins");
      resetLiveState();
      resetChildrenState();
      resetEventDeskState();
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  }, [
    canAccessStaffPortal,
    canChildrenCheckIn,
    childrenParentRef,
    childrenRosterMode,
    canEventDeskCheckIn,
    canMemberLive,
    childrenStatusFilter,
    isCheckInOpenService,
    isPermissionDeniedError,
    loadEventDeskEvents,
    loadChildrenHouseholdRoster,
    loadChildrenCheckIns,
    loadLiveCheckIns,
    resetChildrenState,
    resetEventDeskState,
    resetLiveState,
    selectedServiceId,
  ]);

  useEffect(() => {
    if (!profile) {
      navigation.replace("Welcome");
      return;
    }
    if (!canAccessStaffPortal) {
        navigation.replace(resolveMemberHomeRoute(nextProfile));
      return;
    }
    if (!(profile?.organizationId || profile?.churchId)) {
      navigation.replace(isAdminRole(profile?.role) ? "AdminChurch" : "JoinChurch");
      return;
    }
    loadBundle();
    refreshUnreadCount();
    const unsubscribe = navigation.addListener("focus", () => {
      loadBundle();
      refreshUnreadCount();
    });
    return unsubscribe;
  }, [canAccessStaffPortal, loadBundle, navigation, profile, refreshUnreadCount]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadBundle();
  }, [loadBundle]);

  useEffect(() => {
    if (!selectedServiceId || loading) return;
    const tasks = [];
    if (canMemberLive) {
      tasks.push(
        loadLiveCheckIns(selectedServiceId).catch((e) => {
          if (isPermissionDeniedError(e)) {
            resetLiveState();
            return;
          }
          setError(e?.message || "Could not load live check-ins");
        })
      );
    }
    if (canChildrenCheckIn) {
      tasks.push(
        loadChildrenCheckIns(selectedServiceId, childrenStatusFilter).catch((e) => {
          if (isPermissionDeniedError(e)) {
            resetChildrenState();
            return;
          }
          setError(e?.message || "Could not load children check-ins");
        })
      );
    }
    if (tasks.length) void Promise.all(tasks);
  }, [
    canChildrenCheckIn,
    canMemberLive,
    childrenStatusFilter,
    isPermissionDeniedError,
    selectedServiceId,
    loading,
    loadChildrenCheckIns,
    loadLiveCheckIns,
    resetChildrenState,
    resetLiveState,
  ]);

  useEffect(() => {
    if (activeMode !== "events" && eventScannerVisible) {
      setEventScannerVisible(false);
      setEventScannerLocked(false);
    }
  }, [activeMode, eventScannerVisible]);

  const onCheckIn = async () => {
    let throttleKey = "";
    let submittedAt = 0;
    try {
      setError("");
      setFeedback("");
      if (!canMemberCheckIn) throw new Error("Your role cannot perform member check-ins.");
      const serviceId = String(selectedServiceId || "").trim();
      const visitorMode = kioskVisitorOnly || String(checkInSubject || "member").toLowerCase() === "visitor";
      const member = String(memberRef || "").trim();
      const visitorNameValue = String(visitorName || "").trim();
      const visitorPhoneValue = String(visitorPhone || "").trim();
      const visitorEmailValue = String(visitorEmail || "").trim().toLowerCase();
      const visitorDateOfBirthInput = String(visitorDateOfBirth || "").trim();
      const visitorDateOfBirthValue = normalizeBirthDateInput(visitorDateOfBirthInput);
      const visitorAddressValue = String(visitorAddress || "").trim();
      const visitorCameWithValue = String(visitorCameWith || "").trim();
      const visitorHeardAboutValue = String(visitorHeardAbout || "").trim();
      if (!serviceId) throw new Error("Select a service first.");
      if (visitorMode) {
        if (!visitorNameValue) throw new Error("Visitor name is required.");
        if (!visitorDateOfBirthValue) throw new Error("Visitor date of birth is required (DD-MM-YYYY).");
        throttleKey = `${serviceId}:visitor:${visitorNameValue.toLowerCase()}:${visitorPhoneValue.toLowerCase()}:${visitorEmailValue}`;
      } else {
        if (!member) throw new Error("Member reference is required.");
        throttleKey = `${serviceId}:member:${member.toLowerCase()}`;
      }
      submittedAt = Date.now();
      const previous = Number(recentMemberCheckInSubmissionsRef.current.get(throttleKey) || 0);
      if (previous && submittedAt - previous < CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS) {
        throw new Error("Duplicate submission blocked. Wait a moment before retrying.");
      }
      recentMemberCheckInSubmissionsRef.current.set(throttleKey, submittedAt);
      setSubmitting(true);
      const res = await createAdminChurchLifeUsherCheckIn({
        serviceId,
        checkInSubject: visitorMode ? "VISITOR" : "MEMBER",
        memberRef: visitorMode ? undefined : member,
        visitorName: visitorMode ? visitorNameValue : undefined,
        visitorPhone: visitorMode ? visitorPhoneValue || undefined : undefined,
        visitorEmail: visitorMode ? visitorEmailValue || undefined : undefined,
        visitorDateOfBirth: visitorMode ? visitorDateOfBirthValue || undefined : undefined,
        visitorAddress: visitorMode ? visitorAddressValue || undefined : undefined,
        visitorCameWith: visitorMode ? visitorCameWithValue || undefined : undefined,
        visitorHeardAbout: visitorMode ? visitorHeardAboutValue || undefined : undefined,
        notes: String(notes || "").trim() || undefined,
      });
      if (kioskMode) {
        if (visitorMode) {
          setFeedback(res?.idempotent ? "Visitor was already checked in." : "Visitor checked in successfully.");
        } else {
          setFeedback(res?.idempotent ? "Check-in already exists for this member." : "Member checked in successfully.");
        }
      } else {
        if (visitorMode) {
          const visitorLabel = res?.visitor?.name || visitorNameValue || "Visitor";
          const actionLabel = res?.idempotent ? "was already checked in (existing record reused)" : "checked in successfully";
          setFeedback(`${visitorLabel} ${actionLabel}.`);
        } else {
          const memberLabel = formatChurchLifeMemberLabel(res?.checkIn, member);
          const actionLabel = res?.idempotent ? "was already checked in (existing record reused)" : "checked in successfully";
          setFeedback(`${memberLabel} ${actionLabel}.`);
        }
      }
      setMemberRef("");
      setVisitorName("");
      setVisitorPhone("");
      setVisitorEmail("");
      setVisitorDateOfBirth("");
      setVisitorAddress("");
      setVisitorCameWith("");
      setVisitorHeardAbout("");
      setNotes("");
      if (canMemberLive) {
        await loadLiveCheckIns(serviceId);
      }
    } catch (e) {
      if (throttleKey) {
        recentMemberCheckInSubmissionsRef.current.delete(throttleKey);
      }
      setError(e?.message || "Could not complete check-in");
    } finally {
      const cutoff = (submittedAt || Date.now()) - CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS * 6;
      for (const [key, timestamp] of recentMemberCheckInSubmissionsRef.current.entries()) {
        if (Number(timestamp || 0) < cutoff) {
          recentMemberCheckInSubmissionsRef.current.delete(key);
        }
      }
      setSubmitting(false);
    }
  };

  const onRegisterDeskMember = async () => {
    try {
      setError("");
      setFeedback("");
      if (!canProvisionMembers) throw new Error("This kiosk cannot register members.");
      const firstName = String(registerFirstName || "").trim();
      const lastName = String(registerLastName || "").trim();
      const fullName = combineNameParts(firstName, lastName);
      const phone = String(registerPhone || "").trim();
      const email = String(registerEmail || "").trim().toLowerCase();
      const normalizedDateOfBirth = normalizeBirthDateInput(registerDateOfBirth);
      if (!firstName) throw new Error("Name is required.");
      if (!lastName) throw new Error("Surname is required.");
      if (!phone && !email) throw new Error("Phone or email is required.");
      if (!normalizedDateOfBirth) throw new Error("Date of birth is required (DD-MM-YYYY).");

      setRegisterSubmitting(true);
      const response = await registerAdminChurchLifeMember({
        fullName,
        phone: phone || undefined,
        email: email || undefined,
        dateOfBirth: normalizedDateOfBirth,
      });
      const memberLabel =
        String(response?.member?.fullName || response?.member?.memberId || fullName).trim() || "Member";
      setFeedback(
        response?.existing
          ? `${memberLabel} already existed. Profile refreshed and ready for app activation.`
          : `${memberLabel} captured successfully. Ask them to create password in the app and verify email.`
      );
      setRegisterFirstName("");
      setRegisterLastName("");
      setRegisterPhone("");
      setRegisterEmail("");
      setRegisterDateOfBirth("");
    } catch (e) {
      setError(e?.message || "Could not register member");
    } finally {
      setRegisterSubmitting(false);
    }
  };

  const onEventDeskCheckIn = async () => {
    try {
      setError("");
      setFeedback("");
      if (!canEventDeskCheckIn) throw new Error("Your role cannot process event ticket check-ins.");
      const eventId = String(selectedEventId || "").trim();
      if (!eventId) throw new Error("Select an event first.");
      const rawTicketValue = String(eventTicketValue || "").trim();
      const ticketToken = extractEventTicketTokenFromValue(rawTicketValue);
      const registrationId = String(eventRegistrationIdInput || "").trim();
      if (!ticketToken && !registrationId) {
        throw new Error("Paste ticket QR/link or enter a registration id.");
      }

      setEventSubmitting(true);
      const res = await checkInAdminChurchLifeEvent(eventId, {
        ticketToken: ticketToken || undefined,
        ticketValue: !ticketToken && rawTicketValue ? rawTicketValue : undefined,
        registrationId: registrationId || undefined,
        registrationKind: registrationId ? eventRegistrationKind : undefined,
      });
      setEventCheckInResult(res || null);
      setEventTicketValue("");
      setEventRegistrationIdInput("");

      const normalizedEventId = String(res?.event?.id || eventId).trim();
      if (normalizedEventId) {
        setEventDeskEvents((prev) => {
          const list = Array.isArray(prev) ? prev : [];
          const existing = list.some((row) => String(row?.id || "").trim() === normalizedEventId);
          if (!existing) return list;
          return list.map((row) =>
            String(row?.id || "").trim() === normalizedEventId
              ? { ...row, ...(res?.event || {}) }
              : row
          );
        });
      }

      const eventTitle = String(res?.event?.title || "event").trim() || "event";
      if (kioskMode) {
        setFeedback(res?.idempotent ? `Ticket already checked in for ${eventTitle}.` : `Ticket checked in for ${eventTitle}.`);
      } else {
        const holderName =
          String(res?.ticket?.holderName || res?.registration?.memberName || res?.registration?.fullName || "").trim() ||
          "Attendee";
        setFeedback(
          res?.idempotent
            ? `${holderName} was already checked in for ${eventTitle}.`
            : `${holderName} checked in for ${eventTitle}.`
        );
      }
    } catch (e) {
      setError(e?.message || "Could not check in event ticket");
    } finally {
      setEventSubmitting(false);
    }
  };

  const onCloseEventScanner = useCallback(() => {
    setEventScannerVisible(false);
    setEventScannerLocked(false);
  }, []);

  const onOpenEventScanner = useCallback(async () => {
    try {
      setError("");
      setFeedback("");
      if (!canEventDeskCheckIn) throw new Error("Your role cannot process event ticket check-ins.");
      if (!ExpoCameraView) {
        throw new Error("Camera scanner is unavailable in this app build. Please update the app.");
      }
      setEventScannerBusy(true);
      let permission = null;
      if (typeof getExpoCameraPermissionsAsync === "function") {
        permission = await getExpoCameraPermissionsAsync();
      }
      if (!isCameraPermissionGranted(permission) && typeof requestExpoCameraPermissionsAsync === "function") {
        permission = await requestExpoCameraPermissionsAsync();
      }
      if (!isCameraPermissionGranted(permission) && typeof requestExpoCameraPermissionsAsync === "function") {
        throw new Error("Camera permission denied. Enable camera access in phone settings.");
      }
      setEventScannerLocked(false);
      setEventScannerVisible(true);
    } catch (e) {
      setError(e?.message || "Could not open camera scanner");
    } finally {
      setEventScannerBusy(false);
    }
  }, [canEventDeskCheckIn]);

  const onEventQrScanned = useCallback(
    (scanResult) => {
      if (eventScannerLocked) return;
      const rawValue = String(scanResult?.data || "").trim();
      if (!rawValue) return;
      setEventScannerLocked(true);
      const parsedTicket = extractEventTicketTokenFromValue(rawValue);
      const finalTicketValue = parsedTicket || rawValue;
      setEventTicketValue(finalTicketValue);
      setEventRegistrationIdInput("");
      setEventCheckInResult(null);
      try {
        const parsedUrl = new URL(rawValue, "https://api.churpay.com");
        const scannedEventId = String(parsedUrl.searchParams.get("eventId") || parsedUrl.searchParams.get("event") || "").trim();
        if (UUID_REGEX.test(scannedEventId)) {
          setSelectedEventId(scannedEventId);
        }
      } catch (_err) {
        // Ignore URL parse errors for plain QR token values.
      }
      setEventScannerVisible(false);
      setFeedback("Ticket scanned. Tap Check in ticket.");
      setTimeout(() => setEventScannerLocked(false), 600);
    },
    [eventScannerLocked]
  );

  const onFindChildrenHousehold = async (source = "HOUSEHOLD") => {
    try {
      setError("");
      setFeedback("");
      if (!canChildrenCheckIn) throw new Error("Your role cannot access children's household data.");
      const ref = String(childrenParentRef || "").trim();
      const rosterSource = String(source || "HOUSEHOLD")
        .trim()
        .toUpperCase();
      await loadChildrenHouseholdRoster({
        parentRef: rosterSource === "WALK_IN" ? "" : ref,
        includeAll: rosterSource === "WALK_IN" ? true : !ref,
        announce: true,
        source: rosterSource,
      });
    } catch (e) {
      setChildrenHousehold([]);
      setSelectedHouseholdChildId("");
      setError(e?.message || "Could not load parent household");
    }
  };

  const onChildCheckIn = async () => {
    let throttleKey = "";
    let submittedAt = 0;
    try {
      setError("");
      setFeedback("");
      if (!canChildrenCheckIn) throw new Error("Your role cannot perform children check-ins.");
      const serviceId = String(selectedServiceId || "").trim();
      const selectedChildRef = String(selectedHouseholdChildId || "").trim();
      const selectedChild =
        filteredChildrenHousehold.find(
          (child) => String(child?.selectionKey || child?.id || "").trim() === selectedChildRef
        ) ||
        childrenHousehold.find(
          (child) => String(child?.selectionKey || child?.id || "").trim() === selectedChildRef
        ) || null;
      const selectedChildSource = resolveKidsRosterSource(selectedChild);
      const selectedChildSignature = buildKidsRosterSignature(selectedChild);
      const matchedHouseholdRows =
        selectedChildSource === "WALK_IN" || !selectedChild
          ? []
          : childrenHousehold.filter((child) => {
              if (resolveKidsRosterSource(child) !== "HOUSEHOLD") return false;
              const selectedChildPk = String(selectedChild?.childMemberPk || "").trim();
              if (selectedChildPk && String(child?.childMemberPk || "").trim() === selectedChildPk) return true;
              const selectedChildMemberId = String(selectedChild?.childMemberId || "").trim().toLowerCase();
              if (selectedChildMemberId && String(child?.childMemberId || "").trim().toLowerCase() === selectedChildMemberId) return true;
              const selectedParentPk = String(selectedChild?.parentMemberPk || "").trim();
              if (selectedParentPk && String(child?.parentMemberPk || "").trim() === selectedParentPk) return true;
              const selectedParentMemberId = String(selectedChild?.parentMemberId || "").trim().toLowerCase();
              if (selectedParentMemberId && String(child?.parentMemberId || "").trim().toLowerCase() === selectedParentMemberId) return true;
              if (selectedChildSignature && buildKidsRosterSignature(child) === selectedChildSignature) return true;
              return false;
            });
      const selectedHouseholdChildIds = Array.isArray(selectedChild?.householdChildIds)
        ? selectedChild.householdChildIds
        : [];
      const householdChildCandidates = [
        String(selectedChild?.id || "").trim(),
        ...matchedHouseholdRows.flatMap((child) => [
          String(child?.id || "").trim(),
          String(child?.selectionKey || "").trim(),
          ...(Array.isArray(child?.householdChildIds) ? child.householdChildIds.map((id) => String(id || "").trim()) : []),
        ]),
        ...selectedHouseholdChildIds.map((id) => String(id || "").trim()),
        selectedChildRef,
      ].filter((id, index, list) => UUID_REGEX.test(id) && list.indexOf(id) === index);
      const householdChildId =
        selectedChildSource !== "WALK_IN" && householdChildCandidates.length ? householdChildCandidates[0] : "";
      const childName = formatPersonName(walkInChildName);
      const parentName = formatPersonName(walkInGuardianName);
      const parentPhone = String(walkInGuardianPhone || "").trim();
      const effectiveChildName =
        childName || formatPersonName(selectedChild?.childName || selectedChild?.childMemberName || "");
      const effectiveParentName = parentName || formatPersonName(selectedChild?.parentMemberName || "");
      const effectiveParentPhone = parentPhone || String(selectedChild?.parentPhone || "").trim();
      const effectiveParentEmail = String(selectedChild?.parentEmail || "").trim();
      if (!serviceId) throw new Error("Select a service first.");
      if (!householdChildId && !effectiveChildName) {
        throw new Error("Select a household child or enter a walk-in child name.");
      }
      const childRef = householdChildId || selectedChildRef || effectiveChildName.toLowerCase();
      throttleKey = `${serviceId}:${childRef}`;
      submittedAt = Date.now();
      const previous = Number(recentChildCheckInSubmissionsRef.current.get(throttleKey) || 0);
      if (previous && submittedAt - previous < CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS) {
        throw new Error("Duplicate child check-in blocked. Wait a moment before retrying.");
      }
      recentChildCheckInSubmissionsRef.current.set(throttleKey, submittedAt);
      setChildrenSubmitting(true);
      const res = await createAdminChurchLifeChildCheckIn({
        serviceId,
        householdChildId: householdChildId || undefined,
        householdChildIds: householdChildCandidates.length ? householdChildCandidates : undefined,
        childName: !householdChildId ? effectiveChildName : undefined,
        parentName: !householdChildId && effectiveParentName ? effectiveParentName : undefined,
        parentPhone: !householdChildId && effectiveParentPhone ? effectiveParentPhone : undefined,
        parentEmail: !householdChildId && effectiveParentEmail ? effectiveParentEmail : undefined,
        checkInMethod: childrenMethod,
        checkInNotes: String(childrenNotes || "").trim() || undefined,
      });
      const childLabel = res?.checkIn?.childName || res?.checkIn?.childMemberId || "Child";
      setChildrenNotes("");
      if (!householdChildId) {
        setWalkInChildName("");
        setWalkInGuardianName("");
        setWalkInGuardianPhone("");
        setWalkInGuardianExpanded(false);
      }
      setFeedback(kioskMode ? "Child checked in successfully." : `${childLabel} checked in successfully.`);
      const tasks = [loadChildrenCheckIns(serviceId, childrenStatusFilter)];
      if (childrenRosterMode) {
        tasks.push(
          loadChildrenHouseholdRoster({
            parentRef: childrenRosterMode === "WALK_IN" ? "" : childrenParentRef,
            includeAll: childrenRosterMode === "WALK_IN" ? true : !String(childrenParentRef || "").trim(),
            source: childrenRosterMode,
          })
        );
      }
      if (canMemberLive) tasks.push(loadLiveCheckIns(serviceId));
      await Promise.all(tasks);
    } catch (e) {
      if (throttleKey) {
        recentChildCheckInSubmissionsRef.current.delete(throttleKey);
      }
      const duplicateCode = String(e?.code || "").trim().toUpperCase();
      if (duplicateCode === "CHILD_ALREADY_CHECKED_IN" || duplicateCode === "WALK_IN_CHILD_ALREADY_CHECKED_IN") {
        const duplicateLabel =
          formatPersonName(e?.data?.checkIn?.childName || e?.data?.checkIn?.childMemberId || "Child") || "Child";
        setFeedback(`${duplicateLabel} is already checked in for this service.`);
        if (selectedServiceId) {
          await loadChildrenCheckIns(selectedServiceId, childrenStatusFilter).catch(() => {});
        }
        return;
      }
      setError(e?.message || "Could not check in child");
    } finally {
      const cutoff = (submittedAt || Date.now()) - CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS * 6;
      for (const [key, timestamp] of recentChildCheckInSubmissionsRef.current.entries()) {
        if (Number(timestamp || 0) < cutoff) {
          recentChildCheckInSubmissionsRef.current.delete(key);
        }
      }
      setChildrenSubmitting(false);
    }
  };

  const onChildPickup = async (checkInId, childLabel) => {
    try {
      setError("");
      setFeedback("");
      if (!canChildrenCheckIn) throw new Error("Your role cannot process children pickup.");
      const id = String(checkInId || "").trim();
      if (!id) throw new Error("Child check-in record is missing.");
      setChildrenSubmitting(true);
      await pickupAdminChurchLifeChildCheckIn(id, {
        checkoutMethod: roleKey === "teacher" ? "TEACHER" : "USHER",
      });
      setFeedback(kioskMode ? "Child checked out successfully." : `${childLabel || "Child"} checked out successfully.`);
      await loadChildrenCheckIns(selectedServiceId, childrenStatusFilter);
    } catch (e) {
      setError(e?.message || "Could not complete child pickup");
    } finally {
      setChildrenSubmitting(false);
    }
  };

  const selectedService = services.find((service) => String(service?.id || "") === String(selectedServiceId || "")) || null;
  const selectedEvent = eventDeskEvents.find((event) => String(event?.id || "") === String(selectedEventId || "")) || null;
  const roleBadge = roleKey === "teacher" ? "Teacher Workspace" : "Staff Workspace";
  const deskCards = useMemo(
    () =>
      [
        ...(canMemberMode
          ? [
              {
                key: "members",
                label: canMemberCheckIn ? (kioskVisitorOnly ? "Visitor desk" : "Door desk") : "Live attendance",
                description: canMemberCheckIn
                  ? kioskVisitorOnly
                    ? "Capture visitors quickly and keep the line moving."
                    : "Check members and visitors in for the active service."
                  : "Watch member attendance update in real time.",
                summary: selectedService
                  ? formatServiceLabel(selectedService)
                  : canMemberCheckIn
                  ? "Choose a service for arrivals."
                  : `${summary.total} checked in so far`,
                heroTitle: canMemberCheckIn ? (kioskVisitorOnly ? "Visitor desk" : "Door desk") : "Live attendance",
                heroSubtitle: canMemberCheckIn
                  ? "Run arrivals, capture visitors, and keep service entry flowing."
                  : "Keep an eye on live service attendance without opening extra tools.",
              },
            ]
          : []),
        ...(canEventDeskCheckIn
          ? [
              {
                key: "events",
                label: "Event desk",
                description: "Scan tickets, paste links, and confirm event entry.",
                summary: selectedEvent
                  ? selectedEvent.title || "Event selected"
                  : eventDeskEvents.length
                  ? `${eventDeskEvents.length} published event${eventDeskEvents.length === 1 ? "" : "s"}`
                  : "No event selected yet.",
                heroTitle: "Event desk",
                heroSubtitle: "Handle event access with ticket scans, pasted links, or manual registration lookup.",
              },
            ]
          : []),
        ...(canChildrenCheckIn
          ? [
              {
                key: "children",
                label: "Kids desk",
                description: "Check children in safely and complete pickup from one desk.",
                summary: selectedService
                  ? formatServiceLabel(selectedService)
                  : `${childrenSummary.checkedInCount} child${childrenSummary.checkedInCount === 1 ? "" : "ren"} checked in`,
                heroTitle: "Kids desk",
                heroSubtitle: "Run children check-in and pickup with one focused workflow.",
              },
            ]
          : []),
        ...(canProvisionMembers
          ? [
              {
                key: "register",
                label: "Registration",
                description: "Capture a member profile now and let them activate later in the app.",
                summary: "Name, contact details, and date of birth are captured here.",
                heroTitle: "Registration desk",
                heroSubtitle: "Register unactivated members without pulling staff into other desk flows.",
              },
            ]
          : []),
      ].filter(Boolean),
    [
      canChildrenCheckIn,
      canEventDeskCheckIn,
      canMemberCheckIn,
      canMemberMode,
      canProvisionMembers,
      childrenSummary.checkedInCount,
      eventDeskEvents.length,
      kioskVisitorOnly,
      selectedEvent,
      selectedService,
      summary.total,
    ]
  );
  const activeDeskCard = deskCards.find((desk) => desk.key === activeMode) || deskCards[0] || null;
  const filteredChildrenHousehold = useMemo(() => {
    const needle = String(childrenRosterSearch || "")
      .trim()
      .toLowerCase();
    const rows = Array.isArray(childrenHousehold) ? [...childrenHousehold] : [];
    const profiledRows = rows.filter((child) => isChildrenChurchRosterProfile(child));
    const profiledSignatures = new Set(profiledRows.map((child) => buildKidsRosterSignature(child)).filter(Boolean));
    const seenWalkInKeys = new Set();
    const seenWalkInSignatures = new Set();
    const walkInRows = rows.filter((child) => resolveKidsRosterSource(child) === "WALK_IN").filter((child) => {
      const ageGroup = String(child?.childAgeGroup || child?.ageGroup || "")
        .trim()
        .toUpperCase();
      if (ageGroup === "ADULT" || ageGroup === "SENIOR") return false;
      const selectionKey = String(child?.selectionKey || child?.id || "").trim();
      if (selectionKey) {
        if (seenWalkInKeys.has(selectionKey)) return false;
        seenWalkInKeys.add(selectionKey);
      }
      const signature = buildKidsRosterSignature(child);
      if (signature) {
        if (profiledSignatures.has(signature) || seenWalkInSignatures.has(signature)) return false;
        seenWalkInSignatures.add(signature);
      }
      return true;
    });
    const scopedRows =
      childrenRosterMode === "WALK_IN"
        ? walkInRows
        : childrenRosterMode === "HOUSEHOLD"
        ? profiledRows
        : [];
    const filtered = needle
      ? scopedRows.filter((child) =>
          [
            child?.childName,
            child?.childMemberName,
            child?.childMemberId,
            child?.childAgeGroup,
            child?.ageGroup,
            child?.schoolGrade,
            child?.parentMemberName,
            child?.parentPhone,
            child?.parentEmail,
            child?.source,
          ]
            .filter(Boolean)
            .join(" ")
            .toLowerCase()
            .includes(needle)
        )
      : scopedRows;
    return filtered.sort((a, b) => {
      const childCompare = String(a?.childName || a?.childMemberName || a?.childMemberId || "")
        .toLowerCase()
        .localeCompare(String(b?.childName || b?.childMemberName || b?.childMemberId || "").toLowerCase());
      if (childCompare !== 0) return childCompare;
      return formatParentDisplayName(a, "")
        .toLowerCase()
        .localeCompare(formatParentDisplayName(b, "").toLowerCase());
    });
  }, [childrenHousehold, childrenRosterMode, childrenRosterSearch]);
  useEffect(() => {
    const visibleSelectionKeys = filteredChildrenHousehold
      .map((child) => String(child?.selectionKey || child?.id || "").trim())
      .filter(Boolean);
    const selectedRef = String(selectedHouseholdChildId || "").trim();
    if (!visibleSelectionKeys.length) {
      if (selectedRef) setSelectedHouseholdChildId("");
      return;
    }
    if (!selectedRef || visibleSelectionKeys.includes(selectedRef)) return;
    setSelectedHouseholdChildId("");
  }, [filteredChildrenHousehold, selectedHouseholdChildId]);
  const visibleChildrenRows = useMemo(() => {
    const needle = String(childrenAttendanceSearch || "")
      .trim()
      .toLowerCase();
    const rows = Array.isArray(childrenRows) ? [...childrenRows] : [];
    const filtered = needle
      ? rows.filter((row) =>
          [
            row?.childName,
            row?.childMemberId,
            row?.parentMemberName,
            row?.parentPhone,
            row?.parentEmail,
            row?.serviceName,
            row?.childAgeGroup,
            row?.ageGroup,
            row?.source,
          ]
            .filter(Boolean)
            .join(" ")
            .toLowerCase()
            .includes(needle)
        )
      : rows;
    return filtered.sort((a, b) => {
      const aCheckedOut = String(a?.status || "").trim().toUpperCase() === "CHECKED_OUT" ? 1 : 0;
      const bCheckedOut = String(b?.status || "").trim().toUpperCase() === "CHECKED_OUT" ? 1 : 0;
      if (aCheckedOut !== bCheckedOut) return aCheckedOut - bCheckedOut;
      const aTime = Date.parse(a?.checkedInAt || a?.createdAt || 0) || 0;
      const bTime = Date.parse(b?.checkedInAt || b?.createdAt || 0) || 0;
      return bTime - aTime;
    });
  }, [childrenAttendanceSearch, childrenRows]);
  const childrenWaitingRows = useMemo(
    () => visibleChildrenRows.filter((row) => String(row?.status || "").trim().toUpperCase() !== "CHECKED_OUT"),
    [visibleChildrenRows]
  );
  const childrenPickedUpRows = useMemo(
    () => visibleChildrenRows.filter((row) => String(row?.status || "").trim().toUpperCase() === "CHECKED_OUT"),
    [visibleChildrenRows]
  );
  const visibleWalkInChildrenCount = useMemo(
    () =>
      visibleChildrenRows.filter((row) => String(row?.source || "").trim().toUpperCase() === "WALK_IN").length,
    [visibleChildrenRows]
  );
  const childrenRosterModeLabel = childrenRosterMode === "WALK_IN" ? "walk-ins" : childrenRosterMode === "HOUSEHOLD" ? "profiled children" : "";
  const childrenProfiledFlowActive = childrenDeskFlow === "PROFILED";
  const childrenWalkInFlowActive = childrenDeskFlow === "WALK_IN";
  const childrenPickupFlowActive = childrenDeskFlow === "PICKUP";
  const childrenProfiledRosterVisible = childrenProfiledFlowActive && childrenRosterMode === "HOUSEHOLD";
  const childrenWalkInRosterVisible = childrenWalkInFlowActive && childrenRosterMode === "WALK_IN";
  const selectedRosterChild =
    filteredChildrenHousehold.find(
      (child) => String(child?.selectionKey || child?.id || "").trim() === String(selectedHouseholdChildId || "").trim()
    ) || null;

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          {kioskMode ? <PrimaryButton label="Sign out tablet" variant="ghost" onPress={() => void signOutTablet()} /> : null}
          <PrimaryButton
              label={refreshing ? "Refreshing..." : "Refresh"}
              onPress={onRefresh}
              disabled={refreshing || submitting || childrenSubmitting || eventSubmitting || registerSubmitting}
              variant="secondary"
            />
          {!kioskMode ? (
            <PrimaryButton
              label={isAdminRole(profile?.role) ? "Church settings" : "Profile"}
              variant="ghost"
              onPress={() => navigation.navigate(isAdminRole(profile?.role) ? "AdminChurch" : "Profile")}
            />
          ) : null}
          {canOpenMemberHome ? (
            <PrimaryButton label="Home" variant="ghost" onPress={() => navigation.navigate(memberHomeRoute)} />
          ) : null}
        </View>
      }
    >
      <BrandHeader />
      <TopHeroHeader
        tone="admin"
        badge={kioskMode ? kioskModeLabel : roleBadge}
        title={activeDeskCard?.heroTitle || "Check-ins"}
        subtitle={
          kioskMode
            ? `Tablet kiosk mode for ${String(activeDeskCard?.label || "one desk").toLowerCase()}. Access is scoped to this device role with redacted identities where required.`
            : activeDeskCard?.heroSubtitle || "Check in members, scan event tickets, manage the kids desk, and complete pickup."
        }
        churchName={profile?.churchName}
        actions={[
          ...(kioskMode
            ? []
            : [
                {
                  label: unreadCount ? `Alerts (${unreadCount})` : "Alerts",
                  highlight: !!unreadCount,
                  onPress: () => navigation.navigate("Notifications"),
                },
                ...(isAdminRole(profile?.role) ? [{ label: "Transactions", onPress: () => navigation.navigate("AdminTransactions") }] : []),
                ...(profile?.organizationId || profile?.churchId ? [{ label: "Home", onPress: () => navigation.navigate(memberHomeRoute) }] : []),
                { label: "Profile", onPress: () => navigation.navigate("Profile") },
              ]),
        ]}
      />
      {!kioskMode ? <AdminTabBar navigation={navigation} activeTab="checkins" /> : null}

      {deskCards.length ? (
        <Card style={{ gap: spacing.md }}>
          <SectionTitle
            title={deskCards.length > 1 ? "Choose workspace" : "Current workspace"}
            subtitle={
              deskCards.length > 1
                ? "Open the desk that matches the serving job in front of you."
                : "This screen is already focused on one serving job."
            }
          />
          <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
            {deskCards.map((desk) => (
              <Pressable
                key={desk.key}
                onPress={() => setActiveMode(desk.key)}
                disabled={desk.key === activeMode}
                style={({ pressed }) => ({
                  flexBasis: deskCards.length === 1 ? "100%" : "48%",
                  flexGrow: 1,
                  minHeight: 128,
                  borderRadius: radius.md,
                  borderWidth: 1,
                  borderColor: desk.key === activeMode ? palette.primary : palette.border,
                  backgroundColor: desk.key === activeMode ? palette.focus : palette.card,
                  paddingVertical: spacing.md,
                  paddingHorizontal: spacing.md,
                  gap: spacing.sm,
                  opacity: pressed ? 0.88 : 1,
                })}
              >
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3, flex: 1 }}>{desk.label}</Text>
                  <StatusChip label={desk.key === activeMode ? "OPEN" : "DESK"} active={desk.key === activeMode} />
                </View>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>{desk.description}</Text>
                <Text style={{ color: desk.key === activeMode ? palette.primary : palette.text, fontSize: typography.small, fontWeight: "700" }}>
                  {desk.summary}
                </Text>
              </Pressable>
            ))}
          </View>
        </Card>
      ) : null}

      {activeMode === "members" || activeMode === "children" ? (
        <Card style={{ gap: spacing.md }}>
          <SectionTitle
            title={activeMode === "children" ? "Select kids service" : "Select service"}
            subtitle={activeMode === "children" ? "Kids check-in and pickup are tied to one service." : "Door check-ins are tied to one service."}
          />
          {services.length ? (
            <>
              <ChoicePillRow
                options={services.map((service) => ({
                  value: service.id,
                  label: `${service.serviceName || "Service"} • ${formatDateLabel(service.serviceDate || service.startsAt)}`,
                }))}
                value={selectedServiceId}
                onChange={(next) => setSelectedServiceId(String(next || ""))}
                mapLabel={(item) => item.label}
              />
              {selectedService ? (
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  Active service: {formatServiceLabel(selectedService)}
                </Text>
              ) : null}
            </>
          ) : (
            <EmptyStateCard
              icon="⛪"
              title="No active services"
              subtitle="Past services are closed automatically. Create/publish a new service for check-in."
            />
          )}
        </Card>
      ) : null}

      {activeMode === "members" ? (
        <>
          {canMemberCheckIn ? (
            <Card style={{ gap: spacing.md }}>
              <SectionTitle
                title={kioskVisitorOnly ? "Visitor desk" : "Door desk"}
                subtitle={
                  checkInSubject === "visitor"
                    ? "Capture the essentials first, then open extra visitor details only if you have time."
                    : "Look up a member by member ID, phone, email, or UUID."
                }
              />
              <ChoicePillRow
                options={
                  kioskVisitorOnly
                    ? [{ value: "visitor", label: "Visitor" }]
                    : [
                        { value: "member", label: "Member" },
                        { value: "visitor", label: "Visitor" },
                      ]
                }
                value={checkInSubject}
                onChange={(next) => setCheckInSubject(String(next || "member"))}
              />
              {checkInSubject === "visitor" ? (
                <>
                  <TextField
                    label="Visitor name"
                    value={visitorName}
                    onChangeText={setVisitorName}
                    placeholder="Full name"
                  />
                  <TextField
                    label="Date of birth (required)"
                    value={visitorDateOfBirth}
                    onChangeText={setVisitorDateOfBirth}
                    placeholder="DD-MM-YYYY"
                    keyboardType="numbers-and-punctuation"
                  />
                  <TextField
                    label="Visitor phone (optional)"
                    value={visitorPhone}
                    onChangeText={setVisitorPhone}
                    placeholder="0820000000"
                    keyboardType="phone-pad"
                  />
                  <TextField
                    label="Visitor email (optional)"
                    value={visitorEmail}
                    onChangeText={setVisitorEmail}
                    placeholder="name@email.com"
                    autoCapitalize="none"
                  />
                  <PrimaryButton
                    label={visitorDetailsExpanded ? "Hide extra visitor fields" : "Add more visitor details"}
                    variant="ghost"
                    onPress={() => setVisitorDetailsExpanded((prev) => !prev)}
                    disabled={submitting}
                  />
                  {visitorDetailsExpanded ? (
                    <>
                      <TextField
                        label="Home address (optional)"
                        value={visitorAddress}
                        onChangeText={setVisitorAddress}
                        placeholder="Street, area"
                      />
                      <TextField
                        label="Person they came with (optional)"
                        value={visitorCameWith}
                        onChangeText={setVisitorCameWith}
                        placeholder="Name of friend/family"
                      />
                      <TextField
                        label="How they heard about us (optional)"
                        value={visitorHeardAbout}
                        onChangeText={setVisitorHeardAbout}
                        placeholder="Friend, social media, flyer..."
                      />
                    </>
                  ) : null}
                </>
              ) : (
                <TextField
                  label="Member reference"
                  value={memberRef}
                  onChangeText={setMemberRef}
                  placeholder="TGCC003757-00011 or 0658760444"
                  autoCapitalize="none"
                />
              )}
              <TextField
                label="Notes (optional)"
                value={notes}
                onChangeText={setNotes}
                placeholder="Optional usher note"
              />
              <PrimaryButton
                label={submitting ? "Checking in..." : checkInSubject === "visitor" ? "Check in visitor" : "Check in member"}
                onPress={onCheckIn}
                disabled={
                  submitting ||
                  !selectedServiceId ||
                  (checkInSubject === "visitor"
                    ? !String(visitorName || "").trim() || !normalizeBirthDateInput(visitorDateOfBirth)
                    : !String(memberRef || "").trim())
                }
              />
            </Card>
          ) : null}

          {canMemberLive ? (
            <Card style={{ gap: spacing.md }}>
              <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Live attendance</Text>
              <View style={{ flexDirection: "row", gap: spacing.sm }}>
                <View
                  style={{
                    flex: 1,
                    borderWidth: 1,
                    borderColor: palette.border,
                    borderRadius: radius.md,
                    backgroundColor: palette.focus,
                    padding: spacing.sm,
                    gap: 4,
                  }}
                >
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>Total</Text>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>{summary.total}</Text>
                </View>
                <View
                  style={{
                    flex: 1,
                    borderWidth: 1,
                    borderColor: palette.border,
                    borderRadius: radius.md,
                    backgroundColor: palette.focus,
                    padding: spacing.sm,
                    gap: 4,
                  }}
                >
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>Usher</Text>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>{summary.usherCount}</Text>
                </View>
                <View
                  style={{
                    flex: 1,
                    borderWidth: 1,
                    borderColor: palette.border,
                    borderRadius: radius.md,
                    backgroundColor: palette.focus,
                    padding: spacing.sm,
                    gap: 4,
                  }}
                >
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>Tap/QR</Text>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>
                    {summary.tapCount + summary.qrCount}
                  </Text>
                </View>
              </View>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Last check-in: {summary.lastCheckInAt ? formatDateTimeLabel(summary.lastCheckInAt) : "-"}
              </Text>
            </Card>
          ) : null}
        </>
      ) : null}

      {activeMode === "events" ? (
        <>
          <Card style={{ gap: spacing.md }}>
            <SectionTitle title="Event desk" subtitle="Scan or paste a ticket value to check attendees in quickly." />
            {eventDeskEvents.length ? (
              <ChoicePillRow
                options={eventDeskEvents.map((event) => ({
                  value: event.id,
                  label: `${event.title || "Event"} • ${formatDateLabel(event?.startsAt)}`,
                }))}
                value={selectedEventId}
                onChange={(next) => {
                  setSelectedEventId(String(next || ""));
                  setEventCheckInResult(null);
                }}
              />
            ) : (
              <Body muted>No published events available for event desk check-in yet.</Body>
            )}
            {selectedEvent ? (
              <Card style={{ gap: spacing.xs, borderWidth: 1, borderColor: palette.border }} padding={spacing.sm}>
                <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>
                  {selectedEvent.title || "Event"}
                </Text>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  {formatDateTimeLabel(selectedEvent?.startsAt)}
                  {selectedEvent?.venue ? ` • ${selectedEvent.venue}` : ""}
                </Text>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  Registrations: {Number(selectedEvent?.totalRegistrationCount || selectedEvent?.registrationsCount || 0)}
                  {Number(selectedEvent?.ticketTarget || 0) > 0
                    ? ` / Target ${Math.trunc(Number(selectedEvent.ticketTarget || 0))}`
                    : ""}
                </Text>
                {selectedEvent?.isTicketed && Number(selectedEvent?.price || 0) > 0 ? (
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>
                    Ticket price: {money(selectedEvent?.price)}
                  </Text>
                ) : null}
              </Card>
            ) : null}
            <TextField
              label="Ticket link / QR value"
              value={eventTicketValue}
              onChangeText={setEventTicketValue}
              placeholder="Paste full URL or ticket token"
              autoCapitalize="none"
            />
            <PrimaryButton
              label={eventScannerBusy ? "Opening camera..." : "Scan QR with camera"}
              variant="secondary"
              onPress={() => {
                void onOpenEventScanner();
              }}
              disabled={eventScannerBusy || eventSubmitting}
            />
            <TextField
              label="Registration id (optional fallback)"
              value={eventRegistrationIdInput}
              onChangeText={setEventRegistrationIdInput}
              placeholder="UUID"
              autoCapitalize="none"
            />
            <ChoicePillRow
              options={[
                { value: "MEMBER", label: "Member" },
                { value: "EXTERNAL", label: "External" },
              ]}
              value={eventRegistrationKind}
              onChange={(next) => setEventRegistrationKind(String(next || "MEMBER"))}
            />
            <PrimaryButton
              label={eventSubmitting ? "Checking in..." : "Check in ticket"}
              onPress={onEventDeskCheckIn}
              disabled={eventSubmitting || !selectedEventId || (!String(eventTicketValue || "").trim() && !String(eventRegistrationIdInput || "").trim())}
            />
          </Card>

          {eventCheckInResult?.ticket ? (
            <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }}>
              <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Check-in proof</Text>
                <StatusChip
                  label={String(eventCheckInResult?.ticket?.status || "CHECKED_IN").replace(/_/g, " ")}
                  active
                />
              </View>
              <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h3 }}>
                {kioskMode ? "Attendee confirmed" : eventCheckInResult?.ticket?.holderName || "Attendee"}
              </Text>
              {!kioskMode && eventCheckInResult?.ticket?.holderEmail ? (
                <Text style={{ color: palette.muted, fontSize: typography.small }}>{eventCheckInResult.ticket.holderEmail}</Text>
              ) : null}
              {!kioskMode && !eventCheckInResult?.ticket?.holderEmail && eventCheckInResult?.ticket?.holderPhone ? (
                <Text style={{ color: palette.muted, fontSize: typography.small }}>{eventCheckInResult.ticket.holderPhone}</Text>
              ) : null}
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Code: {eventCheckInResult?.ticket?.ticketCode || "-"}
              </Text>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Checked in: {formatDateTimeLabel(eventCheckInResult?.ticket?.checkedInAt || eventCheckInResult?.registration?.checkedInAt)}
              </Text>
              {eventCheckInResult?.ticket?.qrValue ? (
                <View style={{ alignItems: "center", paddingTop: spacing.xs }}>
                  <View
                    style={{
                      padding: spacing.sm,
                      borderRadius: radius.md,
                      borderWidth: 1,
                      borderColor: palette.border,
                      backgroundColor: "#ffffff",
                    }}
                  >
                    <QRCode value={eventCheckInResult.ticket.qrValue} size={140} />
                  </View>
                </View>
              ) : null}
            </Card>
          ) : null}

          <Modal transparent animationType="slide" visible={eventScannerVisible} onRequestClose={onCloseEventScanner}>
            <View style={styles.modalBackdrop}>
              <Card style={{ width: "100%", maxWidth: 560, gap: spacing.md }}>
                <SectionTitle title="Scan event ticket QR" subtitle="Point camera at attendee ticket QR code." />
                {ExpoCameraView ? (
                  <View
                    style={{
                      height: 340,
                      borderRadius: radius.md,
                      overflow: "hidden",
                      borderWidth: 1,
                      borderColor: palette.border,
                      backgroundColor: "#000000",
                    }}
                  >
                    <ExpoCameraView
                      style={{ flex: 1 }}
                      facing={EXPO_CAMERA_FACING_BACK}
                      type={EXPO_CAMERA_FACING_BACK}
                      barcodeScannerSettings={{ barcodeTypes: ["qr"] }}
                      barCodeScannerSettings={{ barCodeTypes: ["qr"] }}
                      onBarcodeScanned={eventScannerLocked ? undefined : onEventQrScanned}
                      onBarCodeScanned={eventScannerLocked ? undefined : onEventQrScanned}
                    />
                  </View>
                ) : (
                  <Body muted>Camera scanner unavailable in this build. Update the app to the latest version.</Body>
                )}
                <PrimaryButton label="Close scanner" variant="ghost" onPress={onCloseEventScanner} />
              </Card>
            </View>
          </Modal>
        </>
      ) : null}

      {activeMode === "children" ? (
        <>
          <Card style={{ gap: spacing.md }}>
            <SectionTitle
              title="Kids desk"
              subtitle="Open one workflow at a time so check-in and pickup stay calm at the desk."
            />
            <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
              {[
                {
                  key: "PROFILED",
                  label: "Profiled child",
                  meta: "Find a child already linked to the kids desk and check them in safely.",
                },
                {
                  key: "WALK_IN",
                  label: "Walk-in child",
                  meta: "Capture a child quickly even if the adult only knows a name right now.",
                },
                {
                  key: "PICKUP",
                  label: "Pickup",
                  meta: "See who is still waiting, search quickly, and check children out.",
                },
              ].map((tile) => {
                const active = childrenDeskFlow === tile.key;
                return (
                  <Pressable
                    key={tile.key}
                    onPress={() => {
                      setChildrenDeskFlow(tile.key);
                      setError("");
                      setFeedback("");
                      setChildrenRosterSearch("");
                      if (tile.key === "PROFILED") {
                        setSelectedHouseholdChildId("");
                        setWalkInChildName("");
                        setWalkInGuardianName("");
                        setWalkInGuardianPhone("");
                        void onFindChildrenHousehold("HOUSEHOLD");
                      } else if (tile.key === "WALK_IN") {
                        setSelectedHouseholdChildId("");
                        void onFindChildrenHousehold("WALK_IN");
                      }
                    }}
                    style={({ pressed }) => ({
                      flexBasis: "31%",
                      flexGrow: 1,
                      minHeight: 124,
                      borderRadius: radius.md,
                      borderWidth: 1,
                      borderColor: active ? palette.primary : palette.border,
                      backgroundColor: active ? palette.focus : palette.card,
                      paddingVertical: spacing.md,
                      paddingHorizontal: spacing.md,
                      gap: spacing.xs,
                      opacity: pressed ? 0.88 : 1,
                    })}
                  >
                    <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                      <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3, flex: 1 }}>{tile.label}</Text>
                      <StatusChip label={active ? "OPEN" : "VIEW"} active={active} />
                    </View>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>{tile.meta}</Text>
                  </Pressable>
                );
              })}
            </View>
          </Card>

          {(childrenProfiledFlowActive || childrenWalkInFlowActive) ? (
            <Card style={{ gap: spacing.md }}>
              <SectionTitle
                title={childrenProfiledFlowActive ? "Profiled child" : "Walk-in child"}
                subtitle={
                  childrenProfiledFlowActive
                    ? "Find an existing child profile first, then choose the child you want to check in."
                    : "Capture a new walk-in quickly or reuse a recent walk-in from history."
                }
              />
              {childrenProfiledFlowActive ? (
                <>
                  <TextField
                    label="Parent reference"
                    value={childrenParentRef}
                    onChangeText={setChildrenParentRef}
                    placeholder="Optional: member ID, phone, email, UUID, or parent name/surname"
                    autoCapitalize="none"
                  />
                  <View style={{ flexDirection: "row", gap: spacing.sm }}>
                    <View style={{ flex: 1 }}>
                      <PrimaryButton
                        label={childrenRosterLoading && childrenRosterMode === "HOUSEHOLD" ? "Loading..." : "Load profiled children"}
                        variant="secondary"
                        onPress={() => {
                          void onFindChildrenHousehold("HOUSEHOLD");
                        }}
                        disabled={childrenSubmitting || childrenRosterLoading}
                      />
                    </View>
                    {String(childrenParentRef || "").trim() ? (
                      <View style={{ flex: 1 }}>
                        <PrimaryButton
                          label="Clear parent filter"
                          variant="ghost"
                          onPress={() => {
                            setChildrenParentRef("");
                            setChildrenRosterSearch("");
                            setChildrenRosterMode("");
                            setChildrenHousehold([]);
                            setSelectedHouseholdChildId("");
                          }}
                          disabled={childrenSubmitting || childrenRosterLoading}
                        />
                      </View>
                    ) : null}
                  </View>
                </>
              ) : (
                <>
                  <Card style={{ gap: spacing.xs, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.focus }} padding={spacing.md}>
                    <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>Quick walk-in</Text>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>
                      Only the child&apos;s name is required if the adult does not know every detail yet.
                    </Text>
                  </Card>
                  <TextField
                    label="Walk-in child name (no parent profile)"
                    value={walkInChildName}
                    onChangeText={(value) => {
                      setWalkInChildName(value);
                      if (String(value || "").trim()) setSelectedHouseholdChildId("");
                    }}
                    placeholder="e.g. Sipho Dlamini"
                  />
                  <PrimaryButton
                    label={childrenRosterLoading && childrenRosterMode === "WALK_IN" ? "Loading..." : "Browse recent walk-ins"}
                    variant="secondary"
                    onPress={() => {
                      void onFindChildrenHousehold("WALK_IN");
                    }}
                    disabled={childrenSubmitting || childrenRosterLoading}
                  />
                  <PrimaryButton
                    label={walkInGuardianExpanded ? "Hide optional guardian details" : "Add optional guardian details"}
                    variant="ghost"
                    onPress={() => setWalkInGuardianExpanded((prev) => !prev)}
                    disabled={childrenSubmitting}
                  />
                  {walkInGuardianExpanded ? (
                    <View style={{ flexDirection: "row", gap: spacing.sm }}>
                      <View style={{ flex: 1 }}>
                        <TextField
                          label="Guardian name (optional)"
                          value={walkInGuardianName}
                          onChangeText={setWalkInGuardianName}
                          placeholder="Optional"
                        />
                      </View>
                      <View style={{ flex: 1 }}>
                        <TextField
                          label="Guardian phone (optional)"
                          value={walkInGuardianPhone}
                          onChangeText={setWalkInGuardianPhone}
                          placeholder="Optional"
                          keyboardType="phone-pad"
                        />
                      </View>
                    </View>
                  ) : null}
                </>
              )}

              {(childrenProfiledRosterVisible || childrenWalkInRosterVisible) ? (
                <>
                  <TextField
                    label={childrenProfiledFlowActive ? "Find profiled child" : "Find recent walk-in"}
                    value={childrenRosterSearch}
                    onChangeText={setChildrenRosterSearch}
                    placeholder={
                      childrenProfiledFlowActive ? "Find child, parent, or age group" : "Find walk-in child or guardian"
                    }
                  />
                  {selectedRosterChild ? (
                    <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                      {childrenProfiledFlowActive
                        ? `Selected child: ${formatPersonName(selectedRosterChild?.childName || selectedRosterChild?.childMemberName || "Child")}`
                        : `Selected recent walk-in: ${formatPersonName(selectedRosterChild?.childName || "Child")}`}
                    </Text>
                  ) : (
                    <Body muted>
                      {childrenProfiledFlowActive
                        ? "Tap a profiled child card before checking in."
                        : "Type a new child name or tap a recent walk-in card below."}
                    </Body>
                  )}
                  {filteredChildrenHousehold.length ? (
                    <View style={{ gap: spacing.sm }}>
                      {filteredChildrenHousehold.map((child, index) => {
                        const selectionKey = String(child?.selectionKey || child?.id || "");
                        const selected = String(selectedHouseholdChildId || "") === selectionKey;
                        const childLabel = childKioskLabel(child.childName || child.childMemberId || "Child", index, "Child");
                        const parentLabel = kioskMode ? "Redacted" : formatParentDisplayName(child);
                        const ageGroupLabel = String(child?.childAgeGroup || child?.ageGroup || "").trim();
                        const walkInSource = String(child?.source || "").trim().toUpperCase() === "WALK_IN";
                        return (
                          <Pressable
                            key={selectionKey || `${childLabel}-${index}`}
                            onPress={() => {
                              setSelectedHouseholdChildId(selectionKey);
                              setWalkInChildName("");
                              setWalkInGuardianName("");
                              setWalkInGuardianPhone("");
                            }}
                            style={({ pressed }) => ({
                              borderWidth: 1,
                              borderColor: selected ? palette.primary : palette.border,
                              borderRadius: radius.md,
                              backgroundColor: selected ? palette.focus : palette.card,
                              paddingVertical: spacing.sm,
                              paddingHorizontal: spacing.md,
                              gap: spacing.xs,
                              opacity: pressed ? 0.88 : 1,
                            })}
                          >
                            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                              <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3, flex: 1 }}>{childLabel}</Text>
                              <StatusChip label={selected ? "SELECTED" : walkInSource ? "WALK-IN" : "PROFILE"} active={selected} />
                            </View>
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>
                              {[
                                ageGroupLabel ? ageGroupLabel.toUpperCase() : "",
                                !kioskMode ? `Parent: ${parentLabel}` : "",
                              ]
                                .filter(Boolean)
                                .join(" • ")}
                            </Text>
                          </Pressable>
                        );
                      })}
                    </View>
                  ) : childrenRosterLoading ? null : (
                    <Body muted>{`No ${childrenRosterModeLabel || "children"} match this filter.`}</Body>
                  )}
                </>
              ) : childrenRosterLoading ? (
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  {`Loading ${childrenRosterModeLabel || "child list"}...`}
                </Text>
              ) : (
                <Body muted>
                  {childrenProfiledFlowActive
                    ? "Tap Load profiled children to browse names."
                    : "Tap Browse recent walk-ins if you want to reuse a child from history."}
                </Body>
              )}

              <ChoicePillRow
                options={[
                  { value: "TEACHER", label: "Teacher" },
                  { value: "USHER", label: "Usher" },
                  { value: "QR", label: "QR" },
                  { value: "KIOSK", label: "Kiosk" },
                  { value: "MANUAL", label: "Manual" },
                ]}
                value={childrenMethod}
                onChange={(next) => setChildrenMethod(String(next || "TEACHER"))}
              />
              <TextField
                label="Notes (optional)"
                value={childrenNotes}
                onChangeText={setChildrenNotes}
                placeholder="Optional note"
              />
              <PrimaryButton
                label={
                  childrenSubmitting
                    ? "Checking in..."
                    : childrenProfiledFlowActive
                    ? "Check in selected child"
                    : "Create walk-in check-in"
                }
                onPress={onChildCheckIn}
                disabled={
                  childrenSubmitting ||
                  !selectedServiceId ||
                  (childrenProfiledFlowActive
                    ? !selectedHouseholdChildId
                    : !selectedHouseholdChildId && !String(walkInChildName || "").trim())
                }
              />
            </Card>
          ) : null}

          {childrenPickupFlowActive ? (
            <Card style={{ gap: spacing.md }}>
              <View style={{ gap: spacing.xs }}>
                <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Pickup board</Text>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  Open children stay at the top so teachers can see who is still waiting.
                </Text>
                <ChoicePillRow
                  options={[
                    { value: "open", label: "Checked in" },
                    { value: "checked_out", label: "Checked out" },
                    { value: "all", label: "All" },
                  ]}
                  value={childrenStatusFilter}
                  onChange={(next) => setChildrenStatusFilter(String(next || "open"))}
                />
              </View>
              <TextField
                label="Find child or parent"
                value={childrenAttendanceSearch}
                onChangeText={setChildrenAttendanceSearch}
                placeholder="Search child, parent, age group, or service"
              />
              <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                <View
                  style={{
                    minWidth: 110,
                    flexGrow: 1,
                    borderWidth: 1,
                    borderColor: palette.border,
                    borderRadius: radius.md,
                    backgroundColor: palette.focus,
                    padding: spacing.sm,
                    gap: 4,
                  }}
                >
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>Checked in</Text>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>
                    {childrenSummary.checkedInCount}
                  </Text>
                </View>
                <View
                  style={{
                    minWidth: 110,
                    flexGrow: 1,
                    borderWidth: 1,
                    borderColor: palette.border,
                    borderRadius: radius.md,
                    backgroundColor: palette.focus,
                    padding: spacing.sm,
                    gap: 4,
                  }}
                >
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>Picked up</Text>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>
                    {childrenSummary.checkedOutCount}
                  </Text>
                </View>
                <View
                  style={{
                    minWidth: 110,
                    flexGrow: 1,
                    borderWidth: 1,
                    borderColor: palette.border,
                    borderRadius: radius.md,
                    backgroundColor: palette.focus,
                    padding: spacing.sm,
                    gap: 4,
                  }}
                >
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>Walk-ins shown</Text>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>{visibleWalkInChildrenCount}</Text>
                </View>
              </View>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Last check-in: {childrenSummary.lastCheckInAt ? formatDateTimeLabel(childrenSummary.lastCheckInAt) : "-"}
              </Text>
              {!visibleChildrenRows.length && childrenAttendanceSearch ? (
                <Body muted>No children match this search yet.</Body>
              ) : null}
              {visibleChildrenRows.length ? (
                <View style={{ gap: spacing.sm }}>
                  {(childrenStatusFilter === "open"
                    ? childrenWaitingRows
                    : childrenStatusFilter === "checked_out"
                    ? childrenPickedUpRows
                    : visibleChildrenRows
                  ).map((row, index) => {
                    const childLabel = childKioskLabel(row?.childName || row?.childMemberId || "Child", index, "Child");
                    const parentLabel = kioskMode
                      ? "Redacted"
                      : formatParentDisplayName(row);
                    const checkedOut = String(row?.status || "").toUpperCase() === "CHECKED_OUT";
                    const ageGroupLabel = String(row?.childAgeGroup || row?.ageGroup || "").trim();
                    const walkInSource = String(row?.source || "").trim().toUpperCase() === "WALK_IN";
                    const serviceLabel = row?.serviceName
                      ? `${row.serviceName} • ${formatDateLabel(row?.serviceDate || row?.serviceStartsAt)}`
                      : formatDateLabel(row?.serviceDate || row?.serviceStartsAt);
                    return (
                      <Card key={String(row?.id)} style={{ gap: spacing.xs }} padding={spacing.sm}>
                        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                          <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>{childLabel}</Text>
                          <StatusChip label={checkedOut ? "PICKED UP" : "CHECKED IN"} active={!checkedOut} />
                        </View>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {[serviceLabel, ageGroupLabel ? ageGroupLabel.toUpperCase() : "", walkInSource ? "WALK-IN" : ""]
                            .filter(Boolean)
                            .join(" • ")}
                        </Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>Parent: {parentLabel}</Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          Checked in: {formatDateTimeLabel(row?.checkedInAt)}
                        </Text>
                        {checkedOut ? (
                          <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                            Picked up: {formatDateTimeLabel(row?.checkedOutAt)}
                          </Text>
                        ) : (
                          <PrimaryButton
                            label={childrenSubmitting ? "Saving..." : "Check out child"}
                            variant="secondary"
                            onPress={() => onChildPickup(row?.id, childLabel)}
                            disabled={childrenSubmitting || !row?.id}
                          />
                        )}
                      </Card>
                    );
                  })}
                </View>
              ) : (
                <EmptyStateCard
                  icon="🧒"
                  title="No children check-ins yet"
                  subtitle="Children checked in for this service will appear here."
                />
              )}
            </Card>
          ) : null}
        </>
      ) : null}

      {activeMode === "register" ? (
        <Card style={{ gap: spacing.md }}>
          <SectionTitle
            title="Registration desk"
            subtitle="Capture unregistered members here. They complete activation in the app by setting password and verifying email."
          />
          <TextField
            label="Name"
            value={registerFirstName}
            onChangeText={setRegisterFirstName}
            placeholder="e.g. Thandi"
          />
          <TextField
            label="Surname"
            value={registerLastName}
            onChangeText={setRegisterLastName}
            placeholder="e.g. Dlamini"
          />
          <TextField
            label="Phone (recommended)"
            value={registerPhone}
            onChangeText={setRegisterPhone}
            placeholder="e.g. 0712345678"
            keyboardType="phone-pad"
          />
          <TextField
            label="Email (recommended)"
            value={registerEmail}
            onChangeText={setRegisterEmail}
            placeholder="member@email.com"
            autoCapitalize="none"
            keyboardType="email-address"
          />
          <TextField
            label="Date of birth (required)"
            value={registerDateOfBirth}
            onChangeText={setRegisterDateOfBirth}
            placeholder="DD-MM-YYYY"
            keyboardType="numbers-and-punctuation"
          />
          <PrimaryButton
            label={registerSubmitting ? "Saving..." : "Save member profile"}
            onPress={onRegisterDeskMember}
            disabled={
              registerSubmitting ||
              !String(registerFirstName || "").trim() ||
              !String(registerLastName || "").trim() ||
              !normalizeBirthDateInput(registerDateOfBirth) ||
              (!String(registerPhone || "").trim() && !String(registerEmail || "").trim())
            }
          />
        </Card>
      ) : null}

      {feedback ? (
        <Card style={{ borderColor: palette.primary, backgroundColor: palette.focus }}>
          <Text style={{ color: palette.primary, fontWeight: "700" }}>{feedback}</Text>
        </Card>
      ) : null}

      {loading ? (
        <LoadingCards count={2} />
      ) : activeMode === "members" && canMemberLive && liveRows.length ? (
        <View style={{ gap: spacing.sm }}>
          {liveRows.map((row, index) => (
            <Card key={row.id} style={{ gap: spacing.xs }}>
              <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>
                {kioskMode ? redactKioskLabel(formatChurchLifeMemberLabel(row, "Member"), index, "Member") : formatChurchLifeMemberLabel(row, "Member")}
              </Text>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                {kioskMode ? "Member ID redacted" : row?.memberId || "No member ID"} • {String(row?.method || "USHER").toUpperCase()}
              </Text>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Checked in: {formatDateTimeLabel(row?.checkedInAt)}
              </Text>
              {!kioskMode && row?.notes ? <Text style={{ color: palette.muted, fontSize: typography.small }}>{row.notes}</Text> : null}
            </Card>
          ))}
        </View>
      ) : activeMode === "members" && canMemberLive ? (
        <EmptyStateCard icon="✅" title="No check-ins yet" subtitle="Once you check in members, they appear here in real time." />
      ) : null}

      <ErrorBanner message={error} />
    </Screen>
  );
}

function AdminQrScreen({ navigation }) {
  const { spacing, palette, typography } = useTheme();
  const { profile } = useContext(AuthContext);
  const [funds, setFunds] = useState([]);
  const [selectedFundId, setSelectedFundId] = useState("");
  const [amount, setAmount] = useState("");
  const [qrValue, setQrValue] = useState("");
  const [qrPayload, setQrPayload] = useState(null);
  const [deepLink, setDeepLink] = useState("");
  const [webLink, setWebLink] = useState("");
  const [loading, setLoading] = useState(true);
  const [generating, setGenerating] = useState(false);
  const [error, setError] = useState("");
  const [unreadCount, setUnreadCount] = useState(0);

  const isAdmin = isAdminRole(profile?.role);

  const refreshUnreadCount = useCallback(async () => {
    try {
      const res = await getUnreadNotificationCount();
      setUnreadCount(Number(res?.count || 0));
    } catch (_err) {
      // non-fatal
    }
  }, []);

  const loadFunds = useCallback(async () => {
    if (!isAdmin) return;
    try {
      setLoading(true);
      setError("");
      const res = await listFunds(true);
      const rows = (res?.funds || []).filter((f) => f.active !== false);
      setFunds(rows);
      if (!selectedFundId && rows.length) {
        setSelectedFundId(rows[0].id);
      }
    } catch (e) {
      setError(e?.message || "Could not load funds");
    } finally {
      setLoading(false);
    }
  }, [isAdmin, selectedFundId]);

  useEffect(() => {
    if (!profile) {
      navigation.replace("Welcome");
      return;
    }
    if (!isAdmin) {
      navigation.replace(resolveMemberHomeRoute(profile));
      return;
    }
    loadFunds();
    refreshUnreadCount();
    const unsubscribe = navigation.addListener("focus", () => {
      loadFunds();
      refreshUnreadCount();
    });
    return unsubscribe;
  }, [isAdmin, loadFunds, navigation, profile, refreshUnreadCount]);

  const onGenerate = async () => {
    try {
      setGenerating(true);
      setError("");
      if (!selectedFundId) throw new Error("Select a fund");
      const amountValue = amount ? Number(amount) : undefined;
      const res = await getChurchQr({ fundId: selectedFundId, amount: amountValue });
      setQrValue(res?.qr?.value || "");
      setQrPayload(res?.qr?.payload || res?.qrPayload || null);
      setDeepLink(res?.deepLink || "");
      setWebLink(res?.webLink || "");
    } catch (e) {
      setError(e?.message || "Could not generate QR");
    } finally {
      setGenerating(false);
    }
  };

  const selectedFund = funds.find((fund) => fund.id === selectedFundId);

  const copyValue = async (label, value) => {
    if (!value) return;
    await Clipboard.setStringAsync(String(value));
    Alert.alert("Copied", `${label} copied.`);
  };

  const shareLink = async () => {
    const message = webLink || deepLink || qrValue;
    if (!message) return;
    await Share.share({ title: "Churpay QR", message });
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label="Church settings" variant="ghost" onPress={() => navigation.navigate("AdminChurch")} />
        </View>
      }
    >
      <BrandHeader />
      <TopHeroHeader
        tone="admin"
        badge="Admin Workspace"
        title="QR Codes"
        subtitle="Generate QR donation links in three quick steps."
        churchName={profile?.churchName}
        actions={[
          {
            label: unreadCount ? `Alerts (${unreadCount})` : "Alerts",
            highlight: !!unreadCount,
            onPress: () => navigation.navigate("Notifications"),
          },
          { label: "Funds", onPress: () => navigation.replace("AdminFunds") },
          { label: "Church settings", onPress: () => navigation.navigate("AdminChurch") },
        ]}
      />
      <AdminTabBar navigation={navigation} activeTab="qr" />

      {loading ? (
        <LoadingCards count={2} />
      ) : (
        <Card style={{ gap: spacing.md }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>1. Choose fund</Text>
          <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.xs }}>
            {funds.map((f) => (
              <Pressable
                key={f.id}
                onPress={() => setSelectedFundId(f.id)}
                style={{
                  paddingVertical: spacing.xs,
                  paddingHorizontal: spacing.md,
                  borderRadius: 999,
                  backgroundColor: selectedFundId === f.id ? palette.primary : palette.focus,
                }}
              >
                <Text style={{ color: selectedFundId === f.id ? "#fff" : palette.text, fontWeight: "600" }}>
                  {f.name}
                </Text>
              </Pressable>
            ))}
          </ScrollView>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>2. Optional amount</Text>
          <TextField label="Preset amount (optional)" value={amount} onChangeText={setAmount} keyboardType="decimal-pad" placeholder="10.00" />
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>3. Generate</Text>
          <PrimaryButton label={generating ? "Generating..." : "Generate QR"} onPress={onGenerate} disabled={generating || !selectedFundId} />
        </Card>
      )}

      {qrValue ? (
        <Card style={{ alignItems: "center", gap: spacing.md }}>
          <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "700" }}>{profile?.churchName || "Church"}</Text>
          <Text style={{ color: palette.muted }}>{selectedFund?.name || "Selected fund"}</Text>
          {amount ? <StatusChip label={`Amount ${money(amount)}`} active /> : null}
          <View style={{ padding: spacing.md, backgroundColor: "#fff", borderRadius: 16 }}>
            <QRCode value={qrValue} size={180} />
          </View>
          <View style={{ width: "100%", gap: spacing.xs }}>
            <PrimaryButton label="Share QR link" variant="secondary" onPress={shareLink} />
            <PrimaryButton label="Copy payload" variant="ghost" onPress={() => copyValue("Payload", JSON.stringify(qrPayload || {}))} />
            <PrimaryButton label="Copy web link" variant="ghost" onPress={() => copyValue("Web link", webLink)} />
          </View>
          {deepLink ? (
            <Text style={{ color: palette.muted, fontSize: typography.small }} numberOfLines={2}>
              {deepLink}
            </Text>
          ) : null}
        </Card>
      ) : null}

      {funds.length === 0 && !loading ? (
        <EmptyStateCard icon="📱" title="No active funds" subtitle="Create and enable at least one fund before generating QR codes." />
      ) : null}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function AdminTransactionsScreen({ navigation }) {
  const { spacing, palette, typography } = useTheme();
  const { profile } = useContext(AuthContext);
  const [txns, setTxns] = useState([]);
  const [funds, setFunds] = useState([]);
  const [fundId, setFundId] = useState("");
  const [fromDate, setFromDate] = useState("");
  const [toDate, setToDate] = useState("");
  const [grandTotal, setGrandTotal] = useState("0.00");
  const [loading, setLoading] = useState(true);
  const [exporting, setExporting] = useState(false);
  const [error, setError] = useState("");
  const [unreadCount, setUnreadCount] = useState(0);
  const [refreshing, setRefreshing] = useState(false);
  const [selectedTxn, setSelectedTxn] = useState(null);
  const [cashActionLoading, setCashActionLoading] = useState(false);
  const [rejectCashOpen, setRejectCashOpen] = useState(false);
  const [rejectCashNote, setRejectCashNote] = useState("");

  const isAdmin = isAdminRole(profile?.role);

  const refreshUnreadCount = useCallback(async () => {
    try {
      const res = await getUnreadNotificationCount();
      setUnreadCount(Number(res?.count || 0));
    } catch (_err) {
      // non-fatal
    }
  }, []);

  const loadData = useCallback(async () => {
    if (!isAdmin) return;
    try {
      setLoading(true);
      setError("");
      const [fundsRes, totalsRes, recentRes] = await Promise.all([
        listFunds(true),
        getAdminDashboardTotals(),
        getAdminRecentTransactions({
          limit: 50,
          fundId: fundId || undefined,
          from: fromDate || undefined,
          to: toDate || undefined,
        }),
      ]);

      setFunds(fundsRes?.funds || []);
      setGrandTotal(totalsRes?.grandTotal || "0.00");
      setTxns(recentRes?.transactions || []);
    } catch (e) {
      setError(e?.message || "Could not load transactions");
    } finally {
      setLoading(false);
    }
  }, [fundId, fromDate, isAdmin, toDate]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadData();
    setRefreshing(false);
  }, [loadData]);

  useEffect(() => {
    if (!profile) {
      navigation.replace("Welcome");
      return;
    }
    if (!isAdmin) {
      navigation.replace(resolveMemberHomeRoute(profile));
      return;
    }
    loadData();
    refreshUnreadCount();
    const unsubscribe = navigation.addListener("focus", () => {
      loadData();
      refreshUnreadCount();
    });
    return unsubscribe;
  }, [isAdmin, loadData, navigation, profile, refreshUnreadCount]);

  const applyFilters = async () => {
    await loadData();
  };

  const applyQuickRange = (days) => {
    const today = new Date();
    const from = new Date();
    from.setDate(today.getDate() - (days - 1));
    setFromDate(formatDateInput(from));
    setToDate(formatDateInput(today));
  };

  const hasQuickRange = (days) => {
    const today = new Date();
    const from = new Date();
    from.setDate(today.getDate() - (days - 1));
    return fromDate === formatDateInput(from) && toDate === formatDateInput(today);
  };

  const onExportCsv = async () => {
    try {
      setExporting(true);
      setError("");
      const csv = await exportAdminTransactionsCsv({
        limit: 1000,
        fundId: fundId || undefined,
        from: fromDate || undefined,
        to: toDate || undefined,
      });

      await Share.share({
        title: "Churpay transactions export",
        message: csv,
      });
    } catch (e) {
      setError(e?.message || "Could not export CSV");
    } finally {
      setExporting(false);
    }
  };

  const copyReference = async (reference) => {
    if (!reference) return;
    await Clipboard.setStringAsync(reference);
    Alert.alert("Copied", "Transaction reference copied.");
  };

  const isCashPending = (txn) => {
    const provider = String(txn?.provider || "").toLowerCase();
    const status = String(txn?.status || "").toUpperCase();
    const verified = !!txn?.cashVerifiedByAdmin;
    return provider === "cash" && !verified && (status === "PREPARED" || status === "RECORDED");
  };

  const onConfirmCash = async () => {
    if (!selectedTxn) return;
    const paymentIntentId = selectedTxn.paymentIntentId || selectedTxn.payment_intent_id || null;
    if (!paymentIntentId) {
      Alert.alert("Missing record id", "This cash record is missing a payment intent id. Refresh and try again.");
      return;
    }
    try {
      setCashActionLoading(true);
      setError("");
      await confirmAdminCashGiving(paymentIntentId);
      Alert.alert("Confirmed", "Cash record confirmed.");
      setSelectedTxn(null);
      await loadData();
    } catch (e) {
      setError(e?.message || "Could not confirm cash record");
    } finally {
      setCashActionLoading(false);
    }
  };

  const onOpenRejectCash = () => {
    setRejectCashNote("");
    setRejectCashOpen(true);
  };

  const onRejectCash = async () => {
    if (!selectedTxn) return;
    const paymentIntentId = selectedTxn.paymentIntentId || selectedTxn.payment_intent_id || null;
    const note = String(rejectCashNote || "").trim();
    if (!paymentIntentId) {
      Alert.alert("Missing record id", "This cash record is missing a payment intent id. Refresh and try again.");
      return;
    }
    if (!note) {
      Alert.alert("Reason required", "Please enter a short reason for rejecting this cash record.");
      return;
    }
    try {
      setCashActionLoading(true);
      setError("");
      await rejectAdminCashGiving(paymentIntentId, note);
      Alert.alert("Rejected", "Cash record rejected.");
      setRejectCashOpen(false);
      setSelectedTxn(null);
      await loadData();
    } catch (e) {
      setError(e?.message || "Could not reject cash record");
    } finally {
      setCashActionLoading(false);
    }
  };

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label={exporting ? "Exporting..." : "Export CSV (share)"} variant="secondary" onPress={onExportCsv} disabled={exporting} />
          <PrimaryButton label="Church settings" variant="ghost" onPress={() => navigation.navigate("AdminChurch")} />
        </View>
      }
    >
      <BrandHeader />
      <TopHeroHeader
        tone="admin"
        badge="Admin Workspace"
        title="Transactions"
        subtitle="Review received donations and filter by period or fund."
        churchName={profile?.churchName}
        actions={[
          {
            label: unreadCount ? `Alerts (${unreadCount})` : "Alerts",
            highlight: !!unreadCount,
            onPress: () => navigation.navigate("Notifications"),
          },
          { label: "Check-ins", onPress: () => navigation.navigate("AdminCheckIns") },
          { label: "Church settings", onPress: () => navigation.navigate("AdminChurch") },
          { label: "Profile", onPress: () => navigation.navigate("Profile") },
        ]}
      />
      <AdminTabBar navigation={navigation} activeTab="transactions" />

      <Card style={{ gap: spacing.sm }}>
        <Text style={{ color: palette.muted, fontSize: typography.small }}>Total received</Text>
        <Text style={{ color: palette.text, fontSize: typography.h1, fontWeight: "700" }}>{money(grandTotal)}</Text>
        <Text style={{ color: palette.muted, fontSize: typography.small }}>
          {fromDate || toDate ? `Range: ${fromDate || "start"} to ${toDate || "today"}` : "Range: all time"}
        </Text>
      </Card>

      <Card style={{ gap: spacing.sm }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Quick filters</Text>
        <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.xs }}>
          <QuickAmountChip label="Today" active={hasQuickRange(1)} onPress={() => applyQuickRange(1)} />
          <QuickAmountChip label="7 days" active={hasQuickRange(7)} onPress={() => applyQuickRange(7)} />
          <QuickAmountChip label="30 days" active={hasQuickRange(30)} onPress={() => applyQuickRange(30)} />
        </ScrollView>
        <TextField label="From date (YYYY-MM-DD)" value={fromDate} onChangeText={setFromDate} placeholder="2026-02-01" />
        <TextField label="To date (YYYY-MM-DD)" value={toDate} onChangeText={setToDate} placeholder="2026-02-29" />
        <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.xs }}>
          <Pressable
            onPress={() => setFundId("")}
            style={{
              paddingVertical: spacing.xs,
              paddingHorizontal: spacing.md,
              borderRadius: 999,
              backgroundColor: fundId ? palette.focus : palette.primary,
            }}
          >
            <Text style={{ color: fundId ? palette.text : "#fff", fontWeight: "600" }}>All funds</Text>
          </Pressable>
          {funds.map((f) => (
            <Pressable
              key={f.id}
              onPress={() => setFundId(f.id)}
              style={{
                paddingVertical: spacing.xs,
                paddingHorizontal: spacing.md,
                borderRadius: 999,
                backgroundColor: fundId === f.id ? palette.primary : palette.focus,
              }}
            >
              <Text style={{ color: fundId === f.id ? "#fff" : palette.text, fontWeight: "600" }}>{f.name}</Text>
            </Pressable>
          ))}
        </ScrollView>
        <PrimaryButton label="Apply filters" variant="secondary" onPress={applyFilters} />
      </Card>

      {loading ? (
        <LoadingCards count={4} />
      ) : (
        <ScrollView refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />} contentContainerStyle={{ gap: spacing.sm, marginTop: spacing.md }}>
          {txns.map((t) => (
            <Pressable key={t.id} onPress={() => setSelectedTxn(t)}>
              <Card padding={spacing.md} style={{ gap: spacing.xs }}>
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
                  <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "700" }}>{money(t.amount)}</Text>
                  <StatusChip label={String(t.status || "PAID").toUpperCase()} active={String(t.status || "PAID").toUpperCase() === "PAID"} />
                </View>
                <Text style={{ color: palette.text, fontWeight: "600" }}>{t.fundName || t.fundCode || "Fund"}</Text>
                {(() => {
                  const persona = resolveTransactionPersona(t);
                  if (persona.onBehalf) {
                    return (
                      <Text style={{ color: palette.muted }}>
                        Paid for {persona.beneficiaryLabel} • Payer: {persona.payerLabel}
                      </Text>
                    );
                  }
                  if (persona.visitor) {
                    return <Text style={{ color: palette.muted }}>Visitor: {persona.payerLabel}</Text>;
                  }
                  return <Text style={{ color: palette.muted }}>{persona.payerLabel}</Text>;
                })()}
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  {String(t.provider || t.channel || "app").toUpperCase()} • {new Date(t.createdAt).toLocaleString()}
                </Text>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>{t.reference}</Text>
              </Card>
            </Pressable>
          ))}
          {txns.length === 0 ? (
            <EmptyStateCard icon="📥" title="No transactions found" subtitle="Adjust filters or check again later." actionLabel="Clear fund filter" onAction={() => setFundId("")} />
          ) : null}
        </ScrollView>
      )}
      <ErrorBanner message={error} />

      <Modal transparent animationType="fade" visible={!!selectedTxn} onRequestClose={() => setSelectedTxn(null)}>
        <View style={styles.modalBackdrop}>
          <Card style={{ gap: spacing.md, width: "92%" }}>
            <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "700" }}>
              {selectedTxn ? resolveTransactionPersona(selectedTxn).tag : "Transaction details"}
            </Text>
            <Body>Amount: {money(selectedTxn?.amount)}</Body>
            <Body>Fund: {selectedTxn?.fundName || selectedTxn?.fundCode}</Body>
            {selectedTxn && resolveTransactionPersona(selectedTxn).onBehalf ? (
              <>
                <Body>Paid for: {resolveTransactionPersona(selectedTxn).beneficiaryLabel}</Body>
                <Body>Payer: {resolveTransactionPersona(selectedTxn).payerLabel}</Body>
              </>
            ) : selectedTxn && resolveTransactionPersona(selectedTxn).visitor ? (
              <Body>Visitor: {resolveTransactionPersona(selectedTxn).payerLabel}</Body>
            ) : (
              <Body>Member: {resolveTransactionPersona(selectedTxn).payerLabel}</Body>
            )}
            <Body>Provider: {String(selectedTxn?.provider || selectedTxn?.channel || "app").toUpperCase()}</Body>
            <Body>Status: {String(selectedTxn?.status || "PAID").toUpperCase()}</Body>
            <Body>Created: {selectedTxn?.createdAt ? new Date(selectedTxn.createdAt).toLocaleString() : "-"}</Body>
            <Body>Reference: {selectedTxn?.reference || "-"}</Body>
            {selectedTxn && isCashPending(selectedTxn) ? (
              <Card style={{ gap: spacing.sm, borderColor: palette.border }}>
                <Body muted>Cash approval required</Body>
                <Body muted>Confirm after counting the cash, or reject with a note.</Body>
                <View style={{ flexDirection: "row", gap: spacing.xs }}>
                  <View style={{ flex: 1 }}>
                    <PrimaryButton
                      label={cashActionLoading ? "Confirming..." : "Confirm cash"}
                      variant="secondary"
                      onPress={onConfirmCash}
                      disabled={cashActionLoading}
                    />
                  </View>
                  <View style={{ flex: 1 }}>
                    <PrimaryButton
                      label="Reject"
                      variant="ghost"
                      onPress={onOpenRejectCash}
                      disabled={cashActionLoading}
                    />
                  </View>
                </View>
              </Card>
            ) : null}
            <View style={{ flexDirection: "row", gap: spacing.xs }}>
              <View style={{ flex: 1 }}>
                <PrimaryButton label="Copy reference" variant="secondary" onPress={() => copyReference(selectedTxn?.reference)} />
              </View>
              <View style={{ flex: 1 }}>
                <PrimaryButton label="Close" variant="ghost" onPress={() => setSelectedTxn(null)} />
              </View>
            </View>
          </Card>
        </View>
      </Modal>

      <Modal transparent animationType="fade" visible={rejectCashOpen} onRequestClose={() => setRejectCashOpen(false)}>
        <View style={styles.modalBackdrop}>
          <Card style={{ gap: spacing.md, width: "92%" }}>
            <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "700" }}>Reject cash record</Text>
            <Body muted>Provide a short note so the member understands what to fix.</Body>
            <TextField
              label="Rejection note"
              value={rejectCashNote}
              onChangeText={setRejectCashNote}
              placeholder="e.g. Amount does not match counting sheet"
              multiline
            />
            <View style={{ flexDirection: "row", gap: spacing.xs }}>
              <View style={{ flex: 1 }}>
                <PrimaryButton
                  label={cashActionLoading ? "Rejecting..." : "Reject"}
                  variant="secondary"
                  onPress={onRejectCash}
                  disabled={cashActionLoading}
                />
              </View>
              <View style={{ flex: 1 }}>
                <PrimaryButton label="Cancel" variant="ghost" onPress={() => setRejectCashOpen(false)} disabled={cashActionLoading} />
              </View>
            </View>
          </Card>
        </View>
      </Modal>
    </Screen>
  );
}

const styles = StyleSheet.create({
  bodyText: {
    lineHeight: 22,
  },
  hero: {
    alignItems: "center",
    justifyContent: "center",
    paddingTop: 36,
    paddingBottom: 20,
  },
  heroLogo: {
    maxWidth: 500,
    maxHeight: 250,
  },
  heroTagline: {
    marginTop: 6,
    fontSize: 18,
    fontWeight: "600",
    textAlign: "center",
  },
  title: {
    fontWeight: "700",
  },
  subtitle: {
    fontWeight: "400",
  },
  modalBackdrop: {
    flex: 1,
    alignItems: "center",
    justifyContent: "center",
    backgroundColor: "rgba(0,0,0,0.35)",
    padding: 16,
  },
});

function RootNavigator() {
  const { palette, spacing, typography } = useTheme();
  const { token, profile, booting, logout } = useContext(AuthContext);
  const navigationRef = useRef(null);
  const pendingGiveLinkRef = useRef(null);
  const pendingCheckInLinkRef = useRef(null);
  const pendingEventLinkRef = useRef(null);
  const pendingEventTicketLinkRef = useRef(null);
  const inactivityTimerRef = useRef(null);
  const inactivityWarningTimerRef = useRef(null);
  const kioskLockTimerRef = useRef(null);
  const lastActivityRef = useRef(Date.now());
  const backgroundAtRef = useRef(null);
  const autoLogoutInProgressRef = useRef(false);
  const appStateRef = useRef(AppState.currentState || "active");
  const inactivityWatchdogRef = useRef(null);
  const [inactivityMessage, setInactivityMessage] = useState(null);
  const [kioskPinLoading, setKioskPinLoading] = useState(false);
  const [kioskPinConfigured, setKioskPinConfigured] = useState(false);
  const [kioskPinHash, setKioskPinHash] = useState("");
  const [kioskLocked, setKioskLocked] = useState(false);
  const [kioskPinInput, setKioskPinInput] = useState("");
  const [kioskPinDraft, setKioskPinDraft] = useState("");
  const [kioskPinStage, setKioskPinStage] = useState("enter");
  const [kioskPinError, setKioskPinError] = useState("");
  const [googleSignupCompletionPending, setGoogleSignupCompletionPending] = useState(false);
  const isPrivilegedSession = isStaffRole(profile?.role, profile);
  const kioskSession = !!token && isKioskMode(profile);
  const profileCompletionMissing = useMemo(() => getMissingRequiredProfileKeys(profile || {}), [profile]);
  const memberHasChurch = !!(profile?.organizationId || profile?.churchId);
  const requiresGoogleProfileCompletionGate =
    !!token &&
    googleSignupCompletionPending &&
    !kioskSession &&
    !isStaffRole(profile?.role, profile) &&
    profileCompletionMissing.length > 0;
  const kioskPinStorageKey = kioskPinStorageKeyForProfile(profile);
  const IDLE_TIMEOUT_MINUTES = isPrivilegedSession ? 15 : 10;
  const IDLE_TIMEOUT_MS = IDLE_TIMEOUT_MINUTES * 60 * 1000;
  const IDLE_WARNING_BEFORE_MS = 60 * 1000;
  const IDLE_WARNING_MS = Math.max(0, IDLE_TIMEOUT_MS - IDLE_WARNING_BEFORE_MS);

  const navTheme = useMemo(
    () => ({
      ...DefaultTheme,
      colors: {
        ...DefaultTheme.colors,
        background: palette.background,
        card: palette.card,
        text: palette.text,
        border: palette.border,
        primary: palette.primary,
      },
    }),
    [palette]
  );

  useEffect(() => {
    let cancelled = false;
    if (!token) {
      setGoogleSignupCompletionPending(false);
      return () => {
        cancelled = true;
      };
    }
    (async () => {
      try {
        const raw = await AsyncStorage.getItem(GOOGLE_SIGNUP_COMPLETION_PENDING_KEY);
        const marker = String(raw || "").trim();
        const currentMemberId = String(profile?.id || "").trim();
        const appliesToCurrentMember =
          !!marker && (marker === "pending" || !currentMemberId || marker === currentMemberId);
        if (!cancelled) setGoogleSignupCompletionPending(appliesToCurrentMember);
      } catch (_err) {
        if (!cancelled) setGoogleSignupCompletionPending(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [token, profile?.id]);

  const initialRoute = token
    ? kioskSession
      ? "AdminCheckIns"
      : requiresGoogleProfileCompletionGate
      ? memberHasChurch
        ? "Profile"
        : "JoinChurch"
      : isStaffRole(profile?.role, profile)
      ? resolveStaffHomeRoute(profile)
      : memberHasChurch
        ? resolveMemberHomeRoute(profile)
        : "JoinChurch"
    : "Welcome";

  const navKey = token
    ? kioskSession
      ? "kiosk"
      : requiresGoogleProfileCompletionGate
      ? memberHasChurch
        ? "profile_completion"
        : "join_completion"
      : isStaffRole(profile?.role, profile)
      ? "admin"
      : memberHasChurch
        ? "home"
        : "join"
    : "welcome";

  useEffect(() => {
    if (!token) return;
    if (!googleSignupCompletionPending) return;
    if (kioskSession) return;
    if (isStaffRole(profile?.role, profile)) {
      AsyncStorage.removeItem(GOOGLE_SIGNUP_COMPLETION_PENDING_KEY).catch(() => {});
      setGoogleSignupCompletionPending(false);
      return;
    }

    const missing = getMissingRequiredProfileKeys(profile || {});
    if (!missing.length) {
      AsyncStorage.removeItem(GOOGLE_SIGNUP_COMPLETION_PENDING_KEY).catch(() => {});
      setGoogleSignupCompletionPending(false);
      return;
    }

    const currentRouteName = navigationRef.current?.getCurrentRoute?.()?.name;
    if (!memberHasChurch) {
      if (currentRouteName !== "JoinChurch") {
        navigationRef.current?.navigate("JoinChurch", {
          mode: "join",
          requireProfileCompletion: true,
          profileCompletionSource: "google_signup_pending",
        });
      }
      return;
    }

    if (currentRouteName !== "Profile") {
      navigationRef.current?.navigate("Profile", {
        requireCompletion: true,
        completionSource: "google_signup_pending",
        missingKeys: missing,
      });
    }
  }, [
    googleSignupCompletionPending,
    kioskSession,
    memberHasChurch,
    profile,
    profile?.role,
    token,
  ]);

  const applyGiveLink = useCallback((payload) => {
    if (!payload || !navigationRef.current) return false;
    if (kioskSession) return false;

    const joinCode = payload.joinCode ? String(payload.joinCode).trim().toUpperCase() : "";
    const fundCode = payload.fundCode ? String(payload.fundCode).trim() : "";
    const amount = payload.amount;

    if (!token) {
      pendingGiveLinkRef.current = { joinCode, fundCode: fundCode || null, amount: amount || null };
      navigationRef.current.navigate("Login");
      return true;
    }

    if (joinCode) {
      pendingGiveLinkRef.current = null;
      navigationRef.current.navigate("ExternalGiving", {
        joinCode: joinCode || undefined,
        fundCode: fundCode || undefined,
        amount: amount || undefined,
      });
      return true;
    }

    if (!(profile?.organizationId || profile?.churchId)) {
      pendingGiveLinkRef.current = null;
      navigationRef.current.navigate("JoinChurch", { mode: "join" });
      return true;
    }

    pendingGiveLinkRef.current = null;
    navigationRef.current.navigate("Give", {
      joinCode: joinCode || undefined,
      fundCode: fundCode || undefined,
      amount: amount || undefined,
    });
    return true;
  }, [kioskSession, profile?.organizationId || profile?.churchId, token]);

  const applyCheckInLink = useCallback((payload) => {
    if (!payload || !navigationRef.current) return false;
    const serviceId = String(payload.serviceId || "").trim();
    if (!UUID_REGEX.test(serviceId)) return false;

    if (!token) {
      pendingCheckInLinkRef.current = { serviceId };
      navigationRef.current.navigate("Login");
      return true;
    }

    if (!(profile?.organizationId || profile?.churchId)) {
      pendingCheckInLinkRef.current = { serviceId };
      navigationRef.current.navigate("JoinChurch", { mode: "join" });
      return true;
    }

    pendingCheckInLinkRef.current = null;
    navigationRef.current.navigate("ChurchLife", {
      openAction: "checkin",
      serviceId,
      source: "service_checkin_link",
    });
    return true;
  }, [profile?.organizationId || profile?.churchId, token]);

  const applyEventLink = useCallback((payload) => {
    if (!payload || !navigationRef.current) return false;

    const eventId = String(payload.eventId || "").trim();
    if (!UUID_REGEX.test(eventId)) return false;

    if (!token) {
      pendingEventLinkRef.current = { eventId };
      navigationRef.current.navigate("Login");
      return true;
    }

    if (!(profile?.organizationId || profile?.churchId)) {
      pendingEventLinkRef.current = { eventId };
      navigationRef.current.navigate("JoinChurch", { mode: "join" });
      return true;
    }

    pendingEventLinkRef.current = null;
    navigationRef.current.navigate("ChurchLife", {
      openAction: "events",
      eventId,
      source: "event_link",
    });
    return true;
  }, [profile?.organizationId || profile?.churchId, token]);

  const applyEventTicketLink = useCallback((payload) => {
    if (!payload || !navigationRef.current) return false;

    const ticket = extractEventTicketTokenFromValue(payload.ticket || payload.ticketToken || payload.value || "");
    if (!ticket) return false;

    if (!token) {
      pendingEventTicketLinkRef.current = { ticket };
      navigationRef.current.navigate("Login");
      return true;
    }

    if (!(profile?.organizationId || profile?.churchId)) {
      pendingEventTicketLinkRef.current = { ticket };
      navigationRef.current.navigate("JoinChurch", { mode: "join" });
      return true;
    }

    pendingEventTicketLinkRef.current = null;
    if (isStaffRole(profile?.role, profile)) {
      if (isStaffMemberCheckInRole(profile?.role, profile)) {
        navigationRef.current.navigate("AdminCheckIns", {
          mode: "events",
          ticket,
          source: "event_ticket_link",
        });
      } else {
        navigationRef.current.navigate(resolveStaffHomeRoute(profile));
      }
      return true;
    }
    navigationRef.current.navigate("ChurchLife", {
      openAction: "events",
      ticket,
      source: "event_ticket_link",
    });
    return true;
  }, [profile, profile?.organizationId || profile?.churchId, profile?.role, token]);

  const handleIncomingUrl = useCallback((url) => {
    if (!url || !navigationRef.current) return;
    let parsed;
    try {
      parsed = new URL(url);
    } catch (_err) {
      return;
    }

    const host = String(parsed.host || "").toLowerCase();
    const path = String(parsed.pathname || "").toLowerCase();
    const proto = String(parsed.protocol || "").toLowerCase();

    const isPayfastLink =
      host.includes("payfast") ||
      path.includes("/payfast/") ||
      path === "/return" ||
      path === "/cancel";

    if (isPayfastLink) {
      if (!token) return;

      const paymentIntentId = parsed.searchParams.get("pi");
      const mPaymentId = parsed.searchParams.get("mp");
      const isCancel = path.endsWith("/cancel") || path === "/cancel";

      if (isCancel) {
        navigationRef.current.navigate("Give");
        return;
      }

      if (paymentIntentId) {
        navigationRef.current.navigate("Pending", {
          intent: {
            paymentIntentId,
            mPaymentId: mPaymentId || null,
          },
        });
      }
      return;
    }

    const isCustomEventLink = proto === "churpaydemo:" && (host === "event-register" || host === "event" || host === "events");
    const isUniversalEventLink =
      proto === "https:" &&
      APP_EVENT_DEEP_LINK_HOSTS.has(host) &&
      (path === "/event-register.html" || path === "/public/event-register.html");
    const eventId = String(parsed.searchParams.get("eventId") || parsed.searchParams.get("event") || "").trim();
    if ((isCustomEventLink || isUniversalEventLink) && UUID_REGEX.test(eventId)) {
      applyEventLink({ eventId });
      return;
    }

    const isCustomEventTicketLink =
      proto === "churpaydemo:" && (host === "event-ticket" || host === "eventticket" || host === "ticket");
    const isUniversalEventTicketLink =
      proto === "https:" &&
      APP_EVENT_DEEP_LINK_HOSTS.has(host) &&
      (
        path === "/event-ticket.html" ||
        path === "/public/event-ticket.html" ||
        path === "/public/church-life/events/ticket" ||
        path === "/church-life/events/ticket"
      );
    const eventTicketToken = extractEventTicketTokenFromValue(
      parsed.searchParams.get("ticket") ||
        parsed.searchParams.get("ticketToken") ||
        parsed.searchParams.get("qr") ||
        parsed.searchParams.get("value") ||
        parsed.searchParams.get("url")
    );
    if ((isCustomEventTicketLink || isUniversalEventTicketLink) && eventTicketToken) {
      applyEventTicketLink({ ticket: eventTicketToken });
      return;
    }

    const isCustomCheckInLink = proto === "churpaydemo:" && (host === "checkin" || host === "check-in");
    const isUniversalCheckInLink =
      proto === "https:" &&
      APP_EVENT_DEEP_LINK_HOSTS.has(host) &&
      (
        path === "/checkin" ||
        path === "/check-in" ||
        path === "/church-life/check-in" ||
        path === "/public/church-life/check-in"
      );
    const checkInServiceId = String(parsed.searchParams.get("serviceId") || parsed.searchParams.get("service") || "").trim();
    if ((isCustomCheckInLink || isUniversalCheckInLink) && UUID_REGEX.test(checkInServiceId)) {
      applyCheckInLink({ serviceId: checkInServiceId });
      return;
    }

    const isCustomGiveLink = proto === "churpaydemo:" && host === "give";
    const isUniversalGiveLink =
      proto === "https:" &&
      APP_EVENT_DEEP_LINK_HOSTS.has(host) &&
      path.startsWith("/g/");

    if (!isCustomGiveLink && !isUniversalGiveLink) return;

    const joinCode = isUniversalGiveLink
      ? String(path.split("/")[2] || "")
      : String(parsed.searchParams.get("joinCode") || "");

    const fundCode = String(parsed.searchParams.get("fund") || parsed.searchParams.get("fundCode") || "");
    const amountRaw = parsed.searchParams.get("amount");
    const amount = amountRaw ? Number(amountRaw) : null;

    applyGiveLink({
      joinCode: joinCode ? decodeURIComponent(joinCode) : "",
      fundCode: fundCode || null,
      amount: Number.isFinite(amount) && amount > 0 ? amount : null,
    });
  }, [applyCheckInLink, applyEventLink, applyEventTicketLink, applyGiveLink, token]);

  useEffect(() => {
    const processIncomingUrl = (url) => {
      if (!url) return;
      setTimeout(() => handleIncomingUrl(url), 300);
    };

    Linking.getInitialURL()
      .then((url) => processIncomingUrl(url))
      .catch(() => {});

    const sub = Linking.addEventListener("url", ({ url }) => processIncomingUrl(url));
    return () => sub.remove();
  }, [handleIncomingUrl]);

  useEffect(() => {
    if (!token) return;
    if (!pendingGiveLinkRef.current) return;
    const t = setTimeout(() => {
      if (pendingGiveLinkRef.current) {
        applyGiveLink(pendingGiveLinkRef.current);
      }
    }, 350);
    return () => clearTimeout(t);
  }, [applyGiveLink, profile?.organizationId || profile?.churchId, profile?.role, token]);

  useEffect(() => {
    if (!token) return;
    if (!pendingEventLinkRef.current) return;
    const t = setTimeout(() => {
      if (pendingEventLinkRef.current) {
        applyEventLink(pendingEventLinkRef.current);
      }
    }, 350);
    return () => clearTimeout(t);
  }, [applyEventLink, profile?.organizationId || profile?.churchId, profile?.role, token]);

  useEffect(() => {
    if (!token) return;
    if (!pendingCheckInLinkRef.current) return;
    const t = setTimeout(() => {
      if (pendingCheckInLinkRef.current) {
        applyCheckInLink(pendingCheckInLinkRef.current);
      }
    }, 350);
    return () => clearTimeout(t);
  }, [applyCheckInLink, profile?.organizationId || profile?.churchId, profile?.role, token]);

  useEffect(() => {
    if (!token) return;
    if (!pendingEventTicketLinkRef.current) return;
    const t = setTimeout(() => {
      if (pendingEventTicketLinkRef.current) {
        applyEventTicketLink(pendingEventTicketLinkRef.current);
      }
    }, 350);
    return () => clearTimeout(t);
  }, [applyEventTicketLink, profile?.organizationId || profile?.churchId, profile?.role, token]);

  const clearInactivityTimer = useCallback(() => {
    if (!inactivityTimerRef.current) return;
    clearTimeout(inactivityTimerRef.current);
    inactivityTimerRef.current = null;
  }, []);

  const clearInactivityWarningTimer = useCallback(() => {
    if (!inactivityWarningTimerRef.current) return;
    clearTimeout(inactivityWarningTimerRef.current);
    inactivityWarningTimerRef.current = null;
  }, []);

  const clearInactivityWatchdog = useCallback(() => {
    if (!inactivityWatchdogRef.current) return;
    clearInterval(inactivityWatchdogRef.current);
    inactivityWatchdogRef.current = null;
  }, []);

  const clearKioskLockTimer = useCallback(() => {
    if (!kioskLockTimerRef.current) return;
    clearTimeout(kioskLockTimerRef.current);
    kioskLockTimerRef.current = null;
  }, []);

  const lockKioskNow = useCallback(() => {
    if (!kioskSession || !kioskPinConfigured) return;
    setInactivityMessage(null);
    setKioskLocked(true);
    setKioskPinInput("");
    setKioskPinError("");
    clearKioskLockTimer();
  }, [clearKioskLockTimer, kioskPinConfigured, kioskSession]);

  const scheduleKioskLockTimer = useCallback(() => {
    clearKioskLockTimer();
    if (!kioskSession || !kioskPinConfigured || kioskLocked) return;
    kioskLockTimerRef.current = setTimeout(() => {
      lockKioskNow();
    }, KIOSK_IDLE_LOCK_MS);
  }, [clearKioskLockTimer, kioskLocked, kioskPinConfigured, kioskSession, lockKioskNow]);

  useEffect(() => {
    let cancelled = false;
    if (!kioskSession || !kioskPinStorageKey) {
      setKioskPinLoading(false);
      setKioskPinConfigured(false);
      setKioskPinHash("");
      setKioskLocked(false);
      setKioskPinInput("");
      setKioskPinDraft("");
      setKioskPinStage("enter");
      setKioskPinError("");
      clearKioskLockTimer();
      return undefined;
    }

    setKioskPinLoading(true);
    (async () => {
      try {
        const storedHash = String((await AsyncStorage.getItem(kioskPinStorageKey)) || "").trim();
        if (cancelled) return;
        if (storedHash) {
          setKioskPinHash(storedHash);
          setKioskPinConfigured(true);
          setKioskLocked(false);
        } else {
          setKioskPinHash("");
          setKioskPinConfigured(false);
          setKioskLocked(true);
        }
        setKioskPinInput("");
        setKioskPinDraft("");
        setKioskPinStage("enter");
        setKioskPinError("");
      } catch (_err) {
        if (cancelled) return;
        setKioskPinHash("");
        setKioskPinConfigured(false);
        setKioskLocked(true);
        setKioskPinError("Could not load kiosk PIN. Set a new PIN to continue.");
      } finally {
        if (!cancelled) setKioskPinLoading(false);
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [clearKioskLockTimer, kioskPinStorageKey, kioskSession]);

  useEffect(() => {
    if (!kioskSession || !kioskPinConfigured || kioskLocked) return;
    scheduleKioskLockTimer();
    return () => {
      clearKioskLockTimer();
    };
  }, [clearKioskLockTimer, kioskLocked, kioskPinConfigured, kioskSession, scheduleKioskLockTimer]);

  const handleAutoLogout = useCallback(async () => {
    if (!token || autoLogoutInProgressRef.current) return;
    autoLogoutInProgressRef.current = true;
    clearInactivityTimer();
    clearInactivityWarningTimer();
    try {
      await logout();
      setInactivityMessage({
        type: "expired",
        title: "Session expired",
        body: `You were logged out after ${IDLE_TIMEOUT_MINUTES} minutes of inactivity.`,
      });
    } catch (_err) {
      // no-op
    } finally {
      autoLogoutInProgressRef.current = false;
    }
  }, [IDLE_TIMEOUT_MINUTES, clearInactivityTimer, clearInactivityWarningTimer, logout, token]);

  const scheduleInactivityTimer = useCallback(() => {
    clearInactivityTimer();
    clearInactivityWarningTimer();
    if (!token) return;
    if (kioskSession) return;

    if (IDLE_WARNING_MS > 0) {
      inactivityWarningTimerRef.current = setTimeout(() => {
        if (!token) return;
        if (appStateRef.current !== "active") return;
        if (autoLogoutInProgressRef.current) return;
        setInactivityMessage({
          type: "warning",
          title: "Still there?",
          body: "For your security, we’ll sign you out soon due to inactivity.",
        });
      }, IDLE_WARNING_MS);
    }

    inactivityTimerRef.current = setTimeout(() => {
      void handleAutoLogout();
    }, IDLE_TIMEOUT_MS);
  }, [IDLE_TIMEOUT_MS, IDLE_WARNING_MS, clearInactivityTimer, clearInactivityWarningTimer, handleAutoLogout, kioskSession, token]);

  const recordActivity = useCallback(() => {
    if (!token) return;
    const now = Date.now();
    const elapsed = now - lastActivityRef.current;
    if (kioskSession && kioskPinConfigured && !kioskLocked && elapsed >= KIOSK_IDLE_LOCK_MS) {
      lockKioskNow();
      return;
    }
    lastActivityRef.current = Date.now();
    scheduleInactivityTimer();
    if (kioskSession) scheduleKioskLockTimer();
  }, [kioskLocked, kioskPinConfigured, kioskSession, lockKioskNow, scheduleInactivityTimer, scheduleKioskLockTimer, token]);

  useEffect(() => {
    if (!token) {
      backgroundAtRef.current = null;
      appStateRef.current = AppState.currentState || "active";
      setInactivityMessage(null);
      clearInactivityTimer();
      clearInactivityWarningTimer();
      clearInactivityWatchdog();
      clearKioskLockTimer();
      return undefined;
    }

    recordActivity();
    clearInactivityWatchdog();
    inactivityWatchdogRef.current = setInterval(() => {
      if (!token) return;
      if (appStateRef.current !== "active") return;
      const elapsed = Date.now() - lastActivityRef.current;
      if (kioskSession && kioskPinConfigured && !kioskLocked && elapsed >= KIOSK_IDLE_LOCK_MS) {
        lockKioskNow();
        return;
      }
      if (!kioskSession && elapsed >= IDLE_TIMEOUT_MS) {
        void handleAutoLogout();
      }
    }, 5000);

    const subscription = AppState.addEventListener("change", (nextState) => {
      appStateRef.current = nextState;
      if (nextState === "active") {
        if (!kioskSession && backgroundAtRef.current && Date.now() - backgroundAtRef.current >= IDLE_TIMEOUT_MS) {
          backgroundAtRef.current = null;
          void handleAutoLogout();
          return;
        }
        backgroundAtRef.current = null;
        recordActivity();
        if (kioskSession && kioskPinConfigured) scheduleKioskLockTimer();
        return;
      }

      if (nextState === "background" || nextState === "inactive") {
        backgroundAtRef.current = Date.now();
        clearInactivityTimer();
        clearInactivityWarningTimer();
        if (kioskSession) {
          lockKioskNow();
        }
      }
    });

    return () => {
      subscription.remove();
      clearInactivityTimer();
      clearInactivityWarningTimer();
      clearInactivityWatchdog();
      clearKioskLockTimer();
    };
  }, [
    clearInactivityTimer,
    clearInactivityWarningTimer,
    clearInactivityWatchdog,
    clearKioskLockTimer,
    handleAutoLogout,
    kioskLocked,
    kioskPinConfigured,
    kioskSession,
    lockKioskNow,
    recordActivity,
    scheduleKioskLockTimer,
    token,
  ]);

  const kioskPinModalVisible = kioskSession && !kioskPinLoading && (!kioskPinConfigured || kioskLocked);
  const kioskPinHeading = !kioskPinConfigured
    ? kioskPinStage === "confirm"
      ? "Confirm kiosk PIN"
      : "Set kiosk PIN"
    : "Enter kiosk PIN";
  const kioskPinBody = !kioskPinConfigured
    ? kioskPinStage === "confirm"
      ? "Re-enter the 4-digit PIN to confirm this church tablet lock."
      : "Create a 4-digit PIN for this church-owned tablet."
    : "This kiosk is locked due to inactivity. Enter the tablet PIN.";
  const kioskPinCtaLabel = !kioskPinConfigured ? (kioskPinStage === "confirm" ? "Save PIN" : "Continue") : "Unlock";

  const submitKioskPin = useCallback(async () => {
    const value = String(kioskPinInput || "").trim();
    if (!/^\d{4}$/.test(value)) {
      setKioskPinError(`PIN must be exactly ${KIOSK_PIN_LENGTH} digits.`);
      return;
    }

    if (!kioskPinConfigured) {
      if (kioskPinStage === "enter") {
        setKioskPinDraft(value);
        setKioskPinInput("");
        setKioskPinStage("confirm");
        setKioskPinError("");
        return;
      }

      if (value !== kioskPinDraft) {
        setKioskPinInput("");
        setKioskPinDraft("");
        setKioskPinStage("enter");
        setKioskPinError("PINs did not match. Enter a new PIN.");
        return;
      }

      if (!kioskPinStorageKey) {
        setKioskPinError("Could not resolve kiosk profile id.");
        return;
      }

      try {
        const hash = hashKioskPin(value);
        await AsyncStorage.setItem(kioskPinStorageKey, hash);
        setKioskPinHash(hash);
        setKioskPinConfigured(true);
        setKioskLocked(false);
        setKioskPinInput("");
        setKioskPinDraft("");
        setKioskPinStage("enter");
        setKioskPinError("");
        scheduleKioskLockTimer();
      } catch (_err) {
        setKioskPinError("Could not save kiosk PIN. Try again.");
      }
      return;
    }

    if (hashKioskPin(value) !== kioskPinHash) {
      setKioskPinInput("");
      setKioskPinError("Incorrect PIN.");
      return;
    }

    setKioskLocked(false);
    setKioskPinInput("");
    setKioskPinError("");
    recordActivity();
  }, [
    kioskPinConfigured,
    kioskPinDraft,
    kioskPinHash,
    kioskPinInput,
    kioskPinStage,
    kioskPinStorageKey,
    recordActivity,
    scheduleKioskLockTimer,
  ]);

  if (booting) {
    return <BootScreen />;
  }

  return (
    <View
      style={{ flex: 1 }}
      onStartShouldSetResponderCapture={() => {
        recordActivity();
        return false;
      }}
    >
      <NavigationContainer ref={navigationRef} key={navKey} theme={navTheme}>
        <Stack.Navigator initialRouteName={initialRoute} screenOptions={{ headerShown: false }}>
          <Stack.Screen name="Welcome" component={WelcomeScreen} />
          <Stack.Screen name="Login" component={LoginScreen} />
          <Stack.Screen name="PasswordReset" component={PasswordResetScreen} />
          <Stack.Screen name="Register" component={RegisterScreen} />
          <Stack.Screen name="VerifyEmail" component={VerifyEmailScreen} />
          <Stack.Screen
            name="JoinChurch"
            component={JoinChurchScreen}
            initialParams={
              requiresGoogleProfileCompletionGate && !memberHasChurch
                ? {
                    mode: "join",
                    requireProfileCompletion: true,
                    profileCompletionSource: "google_signup_pending",
                  }
                : undefined
            }
          />
          <Stack.Screen name="Give" component={GiveScreen} />
          <Stack.Screen name="ExternalGiving" component={ExternalGivingScreen} />
          <Stack.Screen name="ChurchLife" component={ChurchLifeScreen} />
          <Stack.Screen name="Confirm" component={ConfirmScreen} />
          <Stack.Screen name="GivingLink" component={GivingLinkScreen} />
          <Stack.Screen name="Pending" component={PendingScreen} />
          <Stack.Screen name="Success" component={SuccessScreen} />
          <Stack.Screen name="CashReceipt" component={CashReceiptScreen} />
          <Stack.Screen name="MemberTransactions" component={MemberTransactionsScreen} />
          <Stack.Screen name="RecurringGivings" component={RecurringGivingsScreen} />
          <Stack.Screen name="Notifications" component={NotificationsScreen} />
          <Stack.Screen
            name="Profile"
            component={ProfileScreen}
            initialParams={
              requiresGoogleProfileCompletionGate && memberHasChurch
                ? {
                    requireCompletion: true,
                    completionSource: "google_signup_pending",
                    missingKeys: profileCompletionMissing,
                  }
                : undefined
            }
          />
          <Stack.Screen name="PastorCenter" component={PastorCenterScreen} />
          <Stack.Screen name="AdminChurch" component={AdminChurchScreen} />
          <Stack.Screen name="AdminFunds" component={AdminFundsScreen} />
          <Stack.Screen name="AdminCheckIns" component={AdminCheckInsScreen} />
          <Stack.Screen name="AdminQr" component={AdminQrScreen} />
          <Stack.Screen name="AdminTransactions" component={AdminTransactionsScreen} />
        </Stack.Navigator>
      </NavigationContainer>

      <Modal
        transparent
        animationType="fade"
        visible={!kioskSession && !!inactivityMessage}
        onRequestClose={() => setInactivityMessage(null)}
      >
        <View style={styles.modalBackdrop}>
          <Card style={{ width: "100%", maxWidth: 520, gap: spacing.md }}>
            <View style={{ gap: spacing.xs }}>
              <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>
                {inactivityMessage?.title || "Alert"}
              </Text>
              <Text style={{ color: palette.muted, lineHeight: 22 }}>{inactivityMessage?.body || " "}</Text>
            </View>
            {inactivityMessage?.type === "warning" ? (
              <View style={{ gap: spacing.sm }}>
                <PrimaryButton
                  label="Stay signed in"
                  onPress={() => {
                    setInactivityMessage(null);
                    lastActivityRef.current = Date.now();
                    scheduleInactivityTimer();
                  }}
                />
                <PrimaryButton
                  label="Log out"
                  variant="ghost"
                  onPress={async () => {
                    setInactivityMessage(null);
                    try {
                      await logout();
                    } catch (_err) {
                      // no-op
                    }
                  }}
                />
              </View>
            ) : (
              <PrimaryButton label="OK" onPress={() => setInactivityMessage(null)} />
            )}
          </Card>
        </View>
      </Modal>

      <Modal
        transparent
        animationType="fade"
        visible={kioskPinModalVisible}
        onRequestClose={() => {}}
      >
        <View style={styles.modalBackdrop}>
          <Card style={{ width: "100%", maxWidth: 520, gap: spacing.md }}>
            <View style={{ gap: spacing.xs }}>
              <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>{kioskPinHeading}</Text>
              <Text style={{ color: palette.muted, lineHeight: 22 }}>{kioskPinBody}</Text>
            </View>
            <TextField
              label="PIN"
              value={kioskPinInput}
              onChangeText={(next) => {
                const cleaned = String(next || "").replace(/\D/g, "").slice(0, KIOSK_PIN_LENGTH);
                setKioskPinInput(cleaned);
                if (kioskPinError) setKioskPinError("");
              }}
              placeholder="0000"
              keyboardType="number-pad"
              secureTextEntry
              maxLength={KIOSK_PIN_LENGTH}
            />
            <ErrorBanner message={kioskPinError} />
            <View style={{ gap: spacing.sm }}>
              <PrimaryButton
                label={kioskPinCtaLabel}
                onPress={() => {
                  void submitKioskPin();
                }}
                disabled={kioskPinLoading || String(kioskPinInput || "").trim().length < KIOSK_PIN_LENGTH}
              />
              {kioskPinConfigured && kioskLocked ? (
                <PrimaryButton
                  label="Sign out tablet"
                  variant="ghost"
                  onPress={async () => {
                    try {
                      await logout();
                    } catch (_err) {
                      // no-op
                    }
                  }}
                />
              ) : null}
            </View>
          </Card>
        </View>
      </Modal>
    </View>
  );
}

export default function App() {
  console.log("[boot] App render");

  const [showBoot, setShowBoot] = useState(true);
  const otaSyncRef = useRef({
    running: false,
    lastCheckAt: 0,
    appliedUpdateId: "",
  });

  const runOtaSync = useCallback(async ({ force = false } = {}) => {
    if (__DEV__ || !Updates?.isEnabled) return;

    const now = Date.now();
    const state = otaSyncRef.current;
    if (state.running) return;
    if (!force && now - Number(state.lastCheckAt || 0) < 60 * 1000) return;

    state.running = true;
    state.lastCheckAt = now;
    try {
      const check = await Updates.checkForUpdateAsync();
      if (!check?.isAvailable) return;

      const fetched = await Updates.fetchUpdateAsync();
      const nextUpdateId = String(
        fetched?.manifest?.id ||
          fetched?.manifest?.updateId ||
          check?.manifest?.id ||
          check?.manifest?.updateId ||
          ""
      );
      if (nextUpdateId && nextUpdateId === state.appliedUpdateId) return;

      state.appliedUpdateId = nextUpdateId || String(now);
      await Updates.reloadAsync();
    } catch (err) {
      console.log("[ota] sync skipped", err?.message || err);
    } finally {
      state.running = false;
    }
  }, []);

  useEffect(() => {
    const t = setTimeout(() => setShowBoot(false), 1800);
    return () => clearTimeout(t);
  }, []);

  useEffect(() => {
    void runOtaSync({ force: true });
    const subscription = AppState.addEventListener("change", (nextState) => {
      if (nextState === "active") {
        void runOtaSync();
      }
    });
    return () => {
      subscription?.remove?.();
    };
  }, [runOtaSync]);

  if (showBoot) {
    return <BootScreen />;
  }

  return (
    <View style={{ flex: 1 }}>
      <SafeAreaProvider>
        <AuthProvider>
          <RootNavigator />
        </AuthProvider>
      </SafeAreaProvider>
    </View>
  );
}
