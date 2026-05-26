import "react-native-gesture-handler";
import React, { useCallback, useContext, useEffect, useMemo, useRef, useState } from "react";
import { View, Text as RNText, StyleSheet, ActivityIndicator, Linking, Image, Pressable, Alert, ScrollView, RefreshControl, Share, Modal, useWindowDimensions, AppState, Switch, Platform, TextInput as RNTextInput, Animated, Easing, BackHandler, StatusBar } from "react-native";
import { GestureHandlerRootView } from "react-native-gesture-handler";
import { NavigationContainer, DefaultTheme } from "@react-navigation/native";
import { createBottomTabNavigator } from "@react-navigation/bottom-tabs";
import { SafeAreaProvider } from "react-native-safe-area-context";
import * as AuthSession from "expo-auth-session";
import * as WebBrowser from "expo-web-browser";
import Constants from "expo-constants";
import { useFonts } from "expo-font";
import { Ionicons } from "@expo/vector-icons";
import QRCode from "react-native-qrcode-svg";
import Svg, { Circle, Line, Path, Polyline, Rect, Text as SvgText } from "react-native-svg";
import { createNativeStackNavigator } from "@react-navigation/native-stack";
import AsyncStorage from "@react-native-async-storage/async-storage";
import * as Clipboard from "expo-clipboard";
import * as Updates from "expo-updates";
import BottomSheet, { BottomSheetBackdrop, BottomSheetScrollView, BottomSheetTextInput } from "@gorhom/bottom-sheet";
import { WebView } from "react-native-webview";
import { Screen } from "./src/components/ui/Screen";
import { Card } from "./src/components/ui/Card";
import { PrimaryButton } from "./src/components/ui/PrimaryButton";
import { TextField } from "./src/components/ui/TextField";
import { BrandHeader } from "./src/components/ui/BrandHeader";
import { BrandLogo, BrandMark } from "./src/components/ui/BrandLogo";
import { LinkButton } from "./src/components/ui/LinkButton";
import { useTheme } from "./src/components/ui/theme";
import { withTimeout, safe } from "./src/utils/boot";
import { Brand } from "./brand";
import { API_BASE_URL } from "./config/api";
import {
  getToken,
  setAuthFailureHandler,
  suspendAuthFailureHandler,
  resumeAuthFailureHandler,
  markRecentLogin,
  loadSessionToken,
  setSessionToken,
  registerMember,
  login,
  loginAdmin,
  authenticateGoogleMember,
  verifyAdminTwoFactor,
  resendAdminTwoFactor,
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
  declineChurchLifeVolunteerTerm,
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
  getMyActiveChildrenCheckins,
  listChurchLifeHouseholdMemberCandidates,
  createChurchLifeHouseholdChild,
  updateChurchLifeHouseholdChild,
  deleteChurchLifeHouseholdChild,
  listChurchLifeChildrenCheckIns,
  pickupChurchLifeChildCheckIn,
  listAdminChurchLifeServices,
  getAdminOperationsOverview,
  getAdminOperationsInsights,
  getAdminOperationsAttendance,
  getPastorOverview,
  listAdminChurchLifeFollowups,
  listAdminChurchLifePrayerRequests,
  listAdminChurchLifeBroadcasts,
  listAdminChurchLifeBroadcastSegments,
  createAdminChurchLifeBroadcast,
  createAdminChurchLifeService,
  getAdminChurchLifeVolunteerTermAttention,
  listAdminChurchLifeSchedules,
  createAdminChurchLifeUsherCheckIn,
  registerAdminChurchLifeMember,
  listAdminChurchLifeLiveCheckIns,
  searchAdminChurchLifeCheckInMembers,
  listAdminChurchLifeEvents,
  checkInAdminChurchLifeEvent,
  getAdminChurchLifeChildrenHousehold,
  createAdminChurchLifeChildCheckIn,
  listAdminChurchLifeChildrenCheckIns,
  pickupAdminChurchLifeChildCheckIn,
  verifyAdminChurchLifeChildPickupToken,
  createGivingLink,
  createCashGiving,
  getPaymentIntent,
  createFund,
  updateFund as apiUpdateFund,
  getChurchPaystackStatus,
  listChurchPaystackBanks,
  resolveChurchPaystackAccount,
  connectChurchPaystack,
  disconnectChurchPaystack,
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
  disableBiometricUnlockForSharedDevice,
  verifyMemberEmail,
  resendMemberVerification,
  requestPasswordReset,
  confirmPasswordReset,
  registerPushToken,
  unregisterPushToken,
  getMyPushTokens,
  listChurpayProjects,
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
import {
  discoverPrinters as discoverBrotherPrinters,
  getSavedPrinter,
  printLabel,
  saveSelectedPrinter,
} from "./src/kiosk/brotherPrinter";

import { AuthContext } from "./src/context/AuthContext";
import {
  PastorHomeScreen,
  PastorServicesScreen,
  PastorFinanceScreen,
  PastorCareScreen,
  PastorCommsScreen,
  PastorMoreScreen,
  ServiceComposerScreen,
  BroadcastComposerScreen,
  CareDetailScreen,
} from "./src/screens/PastorScreens";

const Stack = createNativeStackNavigator();
const Tab = createBottomTabNavigator();
const BRAND_FONTS = Brand?.fonts || {};
const normalizeFontWeight = (value) => {
  const normalized = String(value || "").trim().toLowerCase();
  if (!normalized) return 400;
  if (normalized === "normal") return 400;
  if (normalized === "bold") return 700;
  const parsed = Number.parseInt(normalized, 10);
  return Number.isFinite(parsed) ? parsed : 400;
};
const flattenBrandTextValue = (children) => {
  if (Array.isArray(children)) {
    if (children.every((child) => typeof child === "string" || typeof child === "number")) {
      return children.join("");
    }
    return "";
  }
  if (typeof children === "string" || typeof children === "number") return String(children);
  return "";
};
const isDecorativeGlyphOnly = (children) => {
  const value = flattenBrandTextValue(children).trim();
  if (!value) return false;
  return !/[A-Za-z0-9]/.test(value) && value.length <= 4;
};
const resolveBrandFontFamily = (style, children, { input = false } = {}) => {
  const flat = StyleSheet.flatten(style) || {};
  if (flat.fontFamily) return flat.fontFamily;
  if (!input && isDecorativeGlyphOnly(children)) return null;

  const fontSize = Number(flat.fontSize || 0);
  const fontWeight = normalizeFontWeight(flat.fontWeight);
  if (!input && fontSize >= 24 && fontWeight >= 700) return BRAND_FONTS.display;
  if (fontWeight >= 700) return BRAND_FONTS.bodyStrong || BRAND_FONTS.bodyMedium || BRAND_FONTS.body;
  if (fontWeight >= 500) return BRAND_FONTS.bodyMedium || BRAND_FONTS.body;
  return BRAND_FONTS.body;
};
const applyBrandFontFamily = (style, children, options) => {
  const fontFamily = resolveBrandFontFamily(style, children, options);
  if (!fontFamily) return style;
  return [style, { fontFamily }];
};
const Text = React.forwardRef(({ style, children, ...props }, ref) => (
  <RNText ref={ref} {...props} style={applyBrandFontFamily(style, children)}>
    {children}
  </RNText>
));
Text.displayName = "BrandText";
const TextInput = React.forwardRef(({ style, ...props }, ref) => (
  <RNTextInput ref={ref} {...props} style={applyBrandFontFamily(style, null, { input: true })} />
));
TextInput.displayName = "BrandTextInput";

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
const loadExpoImagePickerModule = () => {
  try {
    return require("expo-image-picker");
  } catch (_err) {
    return null;
  }
};
const expoImagePickerModule = loadExpoImagePickerModule();
const launchExpoImageLibraryAsync = expoImagePickerModule?.launchImageLibraryAsync;
const requestExpoMediaLibraryPermissionsAsync = expoImagePickerModule?.requestMediaLibraryPermissionsAsync;
const getExpoMediaLibraryPermissionsAsync = expoImagePickerModule?.getMediaLibraryPermissionsAsync;
const EXPO_IMAGE_PICKER_MEDIA_TYPES =
  expoImagePickerModule?.MediaType?.image
    ? [expoImagePickerModule.MediaType.image]
    : expoImagePickerModule?.MediaTypeOptions?.Images || "images";
const loadExpoImageManipulatorModule = () => {
  try {
    return require("expo-image-manipulator");
  } catch (_err) {
    return null;
  }
};
const expoImageManipulatorModule = loadExpoImageManipulatorModule();
const manipulateExpoImageAsync = expoImageManipulatorModule?.manipulateAsync;
const EXPO_IMAGE_SAVE_FORMAT_JPEG = expoImageManipulatorModule?.SaveFormat?.JPEG || "jpeg";
const PROFILE_PHOTO_DATA_URL_MAX_BYTES = 1024 * 1024;
const PROFILE_PHOTO_ALLOWED_MIME_TYPES = new Set(["image/jpeg", "image/png", "image/webp"]);

const normalizeProfilePhotoMimeType = (value) => {
  const normalized = String(value || "")
    .trim()
    .toLowerCase();
  if (!normalized) return "";
  if (normalized === "image/jpg") return "image/jpeg";
  return PROFILE_PHOTO_ALLOWED_MIME_TYPES.has(normalized) ? normalized : "";
};

const inferProfilePhotoMimeTypeFromUri = (uri) => {
  const match = String(uri || "")
    .trim()
    .toLowerCase()
    .match(/\.([a-z0-9]+)(?:\?|#|$)/);
  const ext = String(match?.[1] || "");
  if (ext === "jpg" || ext === "jpeg") return "image/jpeg";
  if (ext === "png") return "image/png";
  if (ext === "webp") return "image/webp";
  return "";
};

const estimateBase64Bytes = (value) => {
  const base64 = String(value || "").replace(/\s+/g, "");
  if (!base64) return 0;
  const padding = base64.endsWith("==") ? 2 : base64.endsWith("=") ? 1 : 0;
  return Math.max(0, Math.floor((base64.length * 3) / 4) - padding);
};

const buildProfilePhotoDataUrl = (base64Value, mimeTypeValue) => {
  const mimeType =
    normalizeProfilePhotoMimeType(mimeTypeValue) || normalizeProfilePhotoMimeType(inferProfilePhotoMimeTypeFromUri(mimeTypeValue));
  const base64 = String(base64Value || "").replace(/\s+/g, "");
  if (!mimeType || !base64) return null;
  if (estimateBase64Bytes(base64) > PROFILE_PHOTO_DATA_URL_MAX_BYTES) return null;
  return `data:${mimeType};base64,${base64}`;
};

async function pickProfilePhotoDataUrl() {
  if (!launchExpoImageLibraryAsync || !requestExpoMediaLibraryPermissionsAsync) {
    throw new Error("Profile photo upload is not available in this build yet.");
  }

  const currentPermission = await getExpoMediaLibraryPermissionsAsync?.(false).catch(() => null);
  if (currentPermission?.granted !== true) {
    const requestedPermission = await requestExpoMediaLibraryPermissionsAsync(false);
    if (requestedPermission?.granted !== true) {
      throw new Error("Photo library access was denied. Allow Photos access in settings to continue.");
    }
  }

  const result = await launchExpoImageLibraryAsync({
    mediaTypes: EXPO_IMAGE_PICKER_MEDIA_TYPES,
    allowsEditing: true,
    aspect: [1, 1],
    quality: 0.6,
    base64: false,
    selectionLimit: 1,
  });

  if (!result || result.canceled || !Array.isArray(result.assets) || !result.assets[0]) {
    return null;
  }

  const asset = result.assets[0];
  const preferredWidth = Math.min(512, Math.max(1, Number(asset?.width || 512)));
  if (manipulateExpoImageAsync && asset?.uri) {
    try {
      const manipulated = await manipulateExpoImageAsync(
        asset.uri,
        [{ resize: { width: preferredWidth } }],
        {
          compress: 0.58,
          format: EXPO_IMAGE_SAVE_FORMAT_JPEG,
          base64: true,
        }
      );
      const manipulatedDataUrl = buildProfilePhotoDataUrl(manipulated?.base64, "image/jpeg");
      if (manipulatedDataUrl) return manipulatedDataUrl;
    } catch (_err) {
      // Fall through to the lightweight asset fallback below.
    }
  }

  const assetMimeType = normalizeProfilePhotoMimeType(asset?.mimeType) || inferProfilePhotoMimeTypeFromUri(asset?.uri);
  const fallbackDataUrl = buildProfilePhotoDataUrl(asset?.base64, assetMimeType);
  if (fallbackDataUrl) return fallbackDataUrl;

  throw new Error("Use a JPG, PNG, or WebP image under 1MB.");
}

const getProfilePhotoInitials = (value) => {
  const initials = String(value || "")
    .trim()
    .split(/\s+/)
    .filter(Boolean)
    .slice(0, 2)
    .map((part) => part.charAt(0).toUpperCase())
    .join("");
  return initials || "CP";
};

const MEMBER_ROOT_TABS = new Set(["Give", "ChurchLife", "Projects", "Notifications", "PastorHome", "Profile"]);
const GIVING_MODE_ROUTE_ANIMATION = Platform.OS === "android" ? "none" : "fade";

const switchMemberRootTab = (navigation, targetTab, activeTab) => {
  const target = String(targetTab || "").trim();
  if (!target || !MEMBER_ROOT_TABS.has(target) || target === String(activeTab || "").trim()) return;
  const currentRouteNames = Array.isArray(navigation?.getState?.()?.routeNames) ? navigation.getState().routeNames : [];
  if (currentRouteNames.includes(target)) {
    navigation.navigate(target);
    return;
  }
  navigation.navigate("MemberTabs", { screen: target });
};

const findStackNavigationWithRoute = (navigation, routeName) => {
  let current = navigation;
  while (current) {
    const routeNames = Array.isArray(current?.getState?.()?.routeNames) ? current.getState().routeNames : [];
    if (routeNames.includes(routeName)) return current;
    current = current?.getParent?.();
  }
  return null;
};

const switchGivingMode = (navigation, targetMode, params) => {
  const nextMode = String(targetMode || "OWN").trim().toUpperCase() === "EXTERNAL" ? "EXTERNAL" : "OWN";
  const stackNavigation = findStackNavigationWithRoute(navigation, "MemberTabs") || navigation;
  const inputParams = params && typeof params === "object" ? params : {};
  const nextParams = {
    ...inputParams,
    givingMode: nextMode,
    joinCode: nextMode === "EXTERNAL" ? inputParams.joinCode : undefined,
  };
  const localState = navigation?.getState?.();
  const localRoutes = Array.isArray(localState?.routes) ? localState.routes : [];
  const localIndex = Number.isInteger(localState?.index) ? localState.index : 0;
  const localCurrentRoute = localRoutes[localIndex] || null;

  if (String(localCurrentRoute?.name || "") === "Give" && typeof navigation?.setParams === "function") {
    navigation.setParams(nextParams);
    return;
  }

  if (stackNavigation?.getCurrentRoute?.()?.name === "MemberTabs") {
    navigation.navigate("Give", nextParams);
    return;
  }

  stackNavigation?.replace?.("MemberTabs", { screen: "Give", params: nextParams });
};

WebBrowser.maybeCompleteAuthSession();

async function openIntegratedCheckout(checkoutUrl, { provider } = {}) {
  const startUrl = String(checkoutUrl || "").trim();
  if (!startUrl) throw new Error("Checkout link missing");
  const providerKey = "paystack";
  const returnUrl = `churpaydemo://${providerKey}`;
  try {
    const result = await WebBrowser.openAuthSessionAsync(startUrl, returnUrl, {
      showInRecents: true,
      preferEphemeralSession: false,
    });
    return result || { type: "unknown" };
  } catch (error) {
    const normalizedMessage = String(error?.message || "").toLowerCase();
    if (normalizedMessage.includes("not available") || normalizedMessage.includes("not supported")) {
      await Linking.openURL(startUrl);
      return { type: "opened" };
    }
    throw error;
  }
}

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
const PLATFORM_FEE_TIERS = Object.freeze({
  STARTER: { fixed: 2.5, pct: 0.015, label: "Starter" },
  GROWTH: { fixed: 2.5, pct: 0.0125, label: "Growth" },
  CHURCH_PLUS: { fixed: 2.5, pct: 0.01, label: "Church+" },
  ENTERPRISE: { fixed: 2.5, pct: 0.0075, label: "Enterprise" },
});
const DEFAULT_PLATFORM_FEE_TIER = PLATFORM_FEE_TIERS.ENTERPRISE;
const PLATFORM_FEE_FIXED = DEFAULT_PLATFORM_FEE_TIER.fixed;
const PLATFORM_FEE_PCT = DEFAULT_PLATFORM_FEE_TIER.pct;
const PROFILE_CACHE_KEY = "churpay.profile.cache.v1";
const GOOGLE_SIGNUP_COMPLETION_PENDING_KEY = "churpay.google_signup.completion_pending.v1";
const BIOMETRIC_SETUP_ALERT_TITLE = "Enable biometric login";
const CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS = 2500;
const KIOSK_PIN_STORAGE_PREFIX = "churpay.kiosk.pin.v1";
const KIOSK_PIN_LENGTH = 4;
const KIOSK_IDLE_LOCK_MS = 15 * 60 * 1000;
const NOTIFICATION_PERMISSION_PROMPTED_KEY = "churpay.notifications.prompted.v1";
const CHURCH_LIFE_OFFLINE_QUEUE_KEY = "churpay.churchlife.offline.queue.v1";
const ANDROID_NOTIFICATION_CHANNEL_PRIMARY_ID = "churpay-alerts-v3";
const ANDROID_NOTIFICATION_CHANNEL_FALLBACK_ID = "default";
const ANDROID_NOTIFICATION_CHANNEL_IDS = [
  ANDROID_NOTIFICATION_CHANNEL_FALLBACK_ID,
  ANDROID_NOTIFICATION_CHANNEL_PRIMARY_ID,
];
const SERVICE_ACTION_NOTIFICATION_CATEGORY = "SERVICE_ACTIONS";
const SERVICE_NOTIFICATION_ACTION_CHECKIN = "CHECK_IN";
const SERVICE_NOTIFICATION_ACTION_APOLOGY = "SEND_APOLOGY";
const normalizeServiceNotificationAction = (value) => {
  const action = String(value || "").trim().toLowerCase();
  if (["apology", "apologies", "cant_attend", "can't_attend", "cannot_attend"].includes(action)) return "apologies";
  return "checkin";
};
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

async function promptEnableBiometricsIfAvailable(profileLike = null) {
  if (!isBiometricEligibleProfile(profileLike)) return false;

  const alreadyEnabled = await getBiometricEnabled().catch(() => false);
  if (alreadyEnabled) return false;

  const capability = await canUseBiometrics().catch(() => null);
  if (!capability?.ok) return false;

  return new Promise((resolve) => {
    Alert.alert(
      BIOMETRIC_SETUP_ALERT_TITLE,
      "Use your fingerprint or Face ID to protect ChurPay on this device. If it fails later, you can still sign in with your email and password.",
      [
        {
          text: "Not now",
          style: "cancel",
          onPress: () => resolve(false),
        },
        {
          text: "Enable biometric login",
          onPress: async () => {
            try {
              await setBiometricEnabled(true);
              resolve(true);
            } catch (_err) {
              resolve(false);
            }
          },
        },
      ],
      { cancelable: true, onDismiss: () => resolve(false) }
    );
  });
}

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
const extractPickupPayloadFromValue = (value) => {
  const raw = String(value || "").trim();
  if (!raw) return { token: "", collectorMemberPk: "", qrPayload: "" };
  try {
    const parsed = new URL(raw, "https://api.churpay.com");
    const collectorMemberPk = String(parsed.searchParams.get("collector") || "").trim();
    if (String(parsed.protocol || "").toLowerCase() === "churpay:" && parsed.pathname.startsWith("/pickup/")) {
      return {
        token: String(parsed.pathname.split("/").filter(Boolean).pop() || "").trim().toUpperCase(),
        collectorMemberPk,
        qrPayload: raw,
      };
    }
    const fromQuery = parsed.searchParams.get("pickup") || parsed.searchParams.get("token");
    if (fromQuery) return { token: String(fromQuery).trim().toUpperCase(), collectorMemberPk, qrPayload: raw };
  } catch (_err) {
    // Plain codes are valid too.
  }
  const match = raw.match(/pickup\/([A-Za-z0-9]+)/i);
  return {
    token: String(match?.[1] || raw).replace(/[\s-]+/g, "").toUpperCase(),
    collectorMemberPk: "",
    qrPayload: raw,
  };
};
const extractPickupTokenFromValue = (value) => {
  return extractPickupPayloadFromValue(value).token;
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
const isLikelyNetworkError = (error) => {
  const message = String(error?.message || "").trim().toLowerCase();
  if (!message) return false;
  return (
    message.includes("network request failed") ||
    message.includes("network error") ||
    message.includes("request timed out") ||
    message.includes("timeout") ||
    message.includes("internet") ||
    message.includes("offline") ||
    message.includes("failed to fetch")
  );
};
const loadChurchLifeOfflineQueue = async () => {
  try {
    const raw = await AsyncStorage.getItem(CHURCH_LIFE_OFFLINE_QUEUE_KEY);
    const parsed = raw ? JSON.parse(raw) : [];
    return Array.isArray(parsed) ? parsed : [];
  } catch (_err) {
    return [];
  }
};
const saveChurchLifeOfflineQueue = async (queue) => {
  const rows = Array.isArray(queue) ? queue : [];
  await AsyncStorage.setItem(CHURCH_LIFE_OFFLINE_QUEUE_KEY, JSON.stringify(rows));
};
const enqueueChurchLifeOfflineAction = async (item) => {
  const queue = await loadChurchLifeOfflineQueue();
  queue.push({
    id: `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
    createdAt: new Date().toISOString(),
    ...item,
  });
  await saveChurchLifeOfflineQueue(queue);
  return queue.length;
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
  const profilePhotoDataUrl = value.profilePhotoDataUrl || value.profile_photo_data_url || null;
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
    profilePhotoDataUrl,
    profile_photo_data_url: value.profile_photo_data_url || profilePhotoDataUrl || null,
  };
};
const preserveKnownProfilePhoto = (nextProfile, fallbackProfile) => {
  const normalizedNext = normalizeProfileOrganizationAliases(nextProfile);
  if (!normalizedNext || typeof normalizedNext !== "object") return normalizedNext;
  const normalizedFallback = normalizeProfileOrganizationAliases(fallbackProfile);
  if (!normalizedFallback || typeof normalizedFallback !== "object") return normalizedNext;
  const nextId = String(normalizedNext?.id || "").trim();
  const fallbackId = String(normalizedFallback?.id || "").trim();
  if (!nextId || !fallbackId || nextId !== fallbackId) return normalizedNext;
  const nextPhoto = String(normalizedNext?.profilePhotoDataUrl || "").trim();
  const fallbackPhoto = String(normalizedFallback?.profilePhotoDataUrl || "").trim();
  if (nextPhoto || !fallbackPhoto) return normalizedNext;
  return {
    ...normalizedNext,
    profilePhotoDataUrl: fallbackPhoto,
    profile_photo_data_url: fallbackPhoto,
  };
};
const isStaffRole = (role, profile) => {
  const key = normalizeStaffRole(role);
  if (!key) return false;
  if (["volunteer", "usher", "teacher"].includes(key)) return isKioskMode(profile);
  return ["admin", "super", "finance", "pastor"].includes(key);
};
const isBiometricEligibleProfile = (profileLike) => {
  if (!profileLike) return true;
  if (isKioskMode(profileLike)) return false;
  if (!isStaffRole(profileLike?.role, profileLike)) return true;
  return normalizeStaffRole(profileLike?.role) === "pastor";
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
  if (key !== "admin" && key !== "super") return "PastorHome";
  return "AdminCheckIns";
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
const MEMBER_EMAIL_REGEX = /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/i;
const isValidMemberEmail = (raw) => MEMBER_EMAIL_REGEX.test(String(raw || "").trim().toLowerCase());
const normalizeMemberPhone = (raw) => {
  const value = String(raw || "").trim();
  if (!value) return "";
  const hasPlus = value.startsWith("+");
  const digits = value.replace(/[^\d]/g, "");
  if (!digits) return "";
  return hasPlus ? `+${digits}` : digits;
};
const isValidMemberPhone = (raw) => {
  const normalized = normalizeMemberPhone(raw);
  const digits = normalized.replace(/[^\d]/g, "");
  return digits.length >= 9 && digits.length <= 15;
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
  "legalConsent",
];
const GOOGLE_SIGNUP_REQUIRED_PROFILE_LABELS = {
  phone: "Mobile number",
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
const describeSavedPaymentMethod = (method = {}, fallbackIndex = 0) => {
  const rawBrand = String(method?.cardBrand || method?.brand || method?.cardType || "Card").trim();
  const brandKey = rawBrand.toLowerCase();
  const brand = brandKey.includes("master") ? "Mastercard" : brandKey.includes("visa") ? "Visa" : rawBrand || "Card";
  const last4 = String(method?.cardLast4 || method?.last4 || method?.authorizationLast4 || "")
    .replace(/\D/g, "")
    .slice(-4);
  const expMonth = String(method?.cardExpMonth || method?.expMonth || method?.expiryMonth || "").replace(/\D/g, "").padStart(2, "0").slice(-2);
  const expYear = String(method?.cardExpYear || method?.expYear || method?.expiryYear || "").replace(/\D/g, "").slice(-2);
  const expiry = expMonth && expYear ? `${expMonth}/${expYear}` : "";
  const isDefault = method?.isDefault === true || method?.default === true;
  return {
    id: String(method?.id || ""),
    brand,
    last4,
    expiry,
    isDefault,
    label: `${brand}${last4 ? ` ending ${last4}` : ` ${fallbackIndex + 1}`}`,
    meta: [expiry ? `Expires ${expiry}` : "", isDefault ? "Default" : "Saved method"].filter(Boolean).join(" · ") || "Saved method",
  };
};
const recurringStatusMessage = (status) => {
  const normalized = String(status || "").toUpperCase();
  if (normalized === "ACTIVE") return "Automatic giving is enabled.";
  if (normalized === "PENDING_SETUP") return "Finish the setup checkout to activate this plan.";
  if (normalized === "PAUSED") return "This plan is paused.";
  if (normalized === "CANCELLED") return "Future charges have been stopped.";
  if (normalized === "FAILED") return "The last automatic charge needs attention.";
  return "Recurring giving plan.";
};
const normalizePublicGivingLink = (value) => {
  const raw = String(value || "").trim();
  if (!raw) return "";
  try {
    const parsed = new URL(raw);
    if (!parsed.pathname.startsWith("/l/")) return raw;
    const apiOrigin = new URL(String(API_BASE_URL || "https://api.churpay.com/api").replace(/\/api\/?$/i, "")).origin;
    return `${apiOrigin}${parsed.pathname}${parsed.search}${parsed.hash}`;
  } catch (_err) {
    return raw;
  }
};
const appendGivingLinkPrefill = (value, prefill = {}) => {
  const raw = String(value || "").trim();
  if (!raw) return "";
  try {
    const parsed = new URL(raw);
    [
      ["payerName", prefill.payerName],
      ["payerPhone", prefill.payerPhone],
      ["payerEmail", prefill.payerEmail],
      ["notes", prefill.notes],
    ].forEach(([key, candidate]) => {
      const next = String(candidate || "").trim();
      if (next) parsed.searchParams.set(key, next);
    });
    return parsed.toString();
  } catch (_err) {
    return raw;
  }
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
  { key: "apologies", label: "Can't attend" },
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
const MINIMUM_GIFT_AMOUNT = 5;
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
  return (
    CHURCH_LIFE_ACTION_LABELS[key] ||
    String(key || "volunteer")
      .replace(/_/g, " ")
      .toLowerCase()
      .replace(/\b\w/g, (char) => char.toUpperCase())
  );
};
const volunteerAlertScopeLabel = (value) => {
  const key = String(value || "")
    .trim()
    .toUpperCase();
  if (key === "MINISTRY_ONLY") return "Ministry-wide";
  return "Assigned only";
};
const volunteerServiceRatingLabel = (term) => {
  const prettyToken = (value) =>
    String(value || "")
      .trim()
      .replace(/_/g, " ")
      .toLowerCase()
      .replace(/\b\w/g, (char) => char.toUpperCase());
  const parts = [];
  const rating = String(term?.systemRating || term?.loadLevel || "")
    .trim()
    .toUpperCase();
  if (rating) parts.push(prettyToken(rating));
  const attendance = Number(term?.attendanceRate);
  if (Number.isFinite(attendance)) parts.push(`${Math.round(attendance)}% attendance`);
  const reliability = Number(term?.reliabilityRate);
  if (Number.isFinite(reliability)) parts.push(`${Math.round(reliability)}% reliability`);
  const reviewScore = Number(term?.manualReviewScore);
  if (Number.isFinite(reviewScore)) parts.push(`${Math.round(reviewScore)} review`);
  return parts.length ? `Service rating: ${parts.join(" · ")}` : "Service rating: Not rated yet";
};
const CHURCH_FAMILY_RELATIONSHIP_LANES = [
  { key: "spouse", label: "Spouse", icon: "heart-outline", types: new Set(["SPOUSE"]) },
  { key: "parents", label: "Parents", icon: "people-outline", types: new Set(["MOTHER", "FATHER", "PARENT", "STEP_PARENT", "GUARDIAN"]) },
  { key: "children", label: "Children", icon: "person-outline", types: new Set(["CHILD", "STEP_CHILD"]) },
  { key: "siblings", label: "Siblings", icon: "people-outline", types: new Set(["SIBLING", "BROTHER", "SISTER"]) },
  {
    key: "extended",
    label: "Extended Family",
    icon: "git-network-outline",
    types: new Set(["GRANDPARENT", "GRANDCHILD", "AUNT_UNCLE", "NIECE_NEPHEW", "COUSIN", "IN_LAW", "OTHER"]),
  },
];
const formatDateTimeLabel = (value) => {
  if (!value) return "-";
  const dt = new Date(value);
  if (Number.isNaN(dt.getTime())) return "-";
  const day = dt.getDate();
  const mon = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"][dt.getMonth()];
  const h = String(dt.getHours()).padStart(2, "0");
  const m = String(dt.getMinutes()).padStart(2, "0");
  return `${day} ${mon}, ${h}:${m}`;
};
const formatDateLabel = (value) => {
  if (!value) return "-";
  const dt = new Date(value);
  if (Number.isNaN(dt.getTime())) return "-";
  const day = dt.getDate();
  const mon = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"][dt.getMonth()];
  return `${day} ${mon}`;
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
    if (isExpoGoRuntime()) {
      return null;
    }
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
        lightColor: "#09A895",
        lockscreenVisibility: Notifications?.AndroidNotificationVisibility?.PUBLIC,
        showBadge: true,
      });
    }
  } catch (_err) {
    // Non-fatal on older Expo SDK/platform combinations.
  }
}

async function ensureServiceNotificationCategory(Notifications) {
  if (!Notifications?.setNotificationCategoryAsync) return;
  try {
    await Notifications.setNotificationCategoryAsync(SERVICE_ACTION_NOTIFICATION_CATEGORY, [
      {
        identifier: SERVICE_NOTIFICATION_ACTION_CHECKIN,
        buttonTitle: "Check in",
        options: { opensAppToForeground: true },
      },
      {
        identifier: SERVICE_NOTIFICATION_ACTION_APOLOGY,
        buttonTitle: "Can't attend",
        options: { opensAppToForeground: true },
      },
    ]);
  } catch (_err) {
    // Non-fatal on runtimes that do not expose notification categories.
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
  const { palette, spacing, typography, fonts } = useTheme();
  if (!message) return null;
  return (
    <Card
      style={{
        borderColor: palette.danger,
        backgroundColor: palette.card,
        gap: spacing.xs,
      }}
    >
      <Text style={{ color: palette.danger, fontFamily: fonts.bodyMedium || fonts.body, fontSize: typography.small }}>
        Please check this
      </Text>
      <Text style={{ color: palette.danger, fontFamily: fonts.body, fontSize: typography.small }}>{message}</Text>
    </Card>
  );
};

const AppLineIcon = ({ name = "info", color = "#09A895", size = 22 }) => {
  switch (String(name || "").trim().toLowerCase()) {
    case "search":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Circle cx="10.5" cy="10.5" r="5.5" stroke={color} strokeWidth={1.85} />
          <Path d="m15 15 4.5 4.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "church":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M12 3.5v17" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M8.5 7H15.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M5 20.5V11.8L12 7l7 4.8v8.7" stroke={color} strokeWidth={1.85} strokeLinejoin="round" />
          <Path d="M9.5 20.5v-5a2.5 2.5 0 0 1 5 0v5" stroke={color} strokeWidth={1.85} strokeLinejoin="round" />
        </Svg>
      );
    case "calendar":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M5 8.5h14M8 4.5v4M16 4.5v4" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M6.5 6.5h11A2.5 2.5 0 0 1 20 9v8.5A2.5 2.5 0 0 1 17.5 20h-11A2.5 2.5 0 0 1 4 17.5V9A2.5 2.5 0 0 1 6.5 6.5Z" stroke={color} strokeWidth={1.85} strokeLinejoin="round" />
        </Svg>
      );
    case "people":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Circle cx="9" cy="8.5" r="3" stroke={color} strokeWidth={1.85} />
          <Circle cx="16.5" cy="10" r="2.4" stroke={color} strokeWidth={1.85} />
          <Path d="M4 19a5 5 0 0 1 10 0" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M14.5 18.5a4 4 0 0 1 5.5 0" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "handshake":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M7.5 12.5 11 9l2.2 2.2a2 2 0 0 0 2.8 0l.5-.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="m5 14 4.2 4.2a2.4 2.4 0 0 0 3.4 0L19 12" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="M4 10.5 8.5 6h3L13 7.5M20 10.5 15.5 6H13" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
        </Svg>
      );
    case "child":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Circle cx="12" cy="8" r="3" stroke={color} strokeWidth={1.85} />
          <Path d="M7 20v-2a5 5 0 0 1 10 0v2" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M8.5 12.5 6 15M15.5 12.5 18 15" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "funds":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M12 4v16" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M16 8c0-1.4-1.7-2.4-4-2.4S8 6.5 8 8c0 3.7 8 1.5 8 5.4 0 1.6-1.7 2.6-4 2.6s-4-1-4-2.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
        </Svg>
      );
    case "lock":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M7 10V8a5 5 0 0 1 10 0v2" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M6.5 10h11A2.5 2.5 0 0 1 20 12.5v5A2.5 2.5 0 0 1 17.5 20h-11A2.5 2.5 0 0 1 4 17.5v-5A2.5 2.5 0 0 1 6.5 10Z" stroke={color} strokeWidth={1.85} strokeLinejoin="round" />
          <Path d="M12 14v2" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "check":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Circle cx="12" cy="12" r="8" stroke={color} strokeWidth={1.85} />
          <Path d="m8.7 12.2 2.2 2.3 4.6-5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
        </Svg>
      );
    case "phone":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M8.5 3.5h7A2.5 2.5 0 0 1 18 6v12a2.5 2.5 0 0 1-2.5 2.5h-7A2.5 2.5 0 0 1 6 18V6a2.5 2.5 0 0 1 2.5-2.5Z" stroke={color} strokeWidth={1.85} />
          <Path d="M10.5 17.5h3" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "inbox":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M4.5 13.5h4l1.2 2h4.6l1.2-2h4" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="M5.5 5.5h13l2 8v4A2.5 2.5 0 0 1 18 20H6a2.5 2.5 0 0 1-2.5-2.5v-4Z" stroke={color} strokeWidth={1.85} strokeLinejoin="round" />
        </Svg>
      );
    case "cash":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M4.5 7H19.5V17H4.5V7Z" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Circle cx="12" cy="12" r="2.2" stroke={color} strokeWidth={1.85} />
          <Path d="M7.5 10h.1M16.5 14h.1" stroke={color} strokeWidth={2.4} strokeLinecap="round" />
        </Svg>
      );
    case "link":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M9.5 14.5 14.5 9.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M10.5 7.5 12 6a4 4 0 0 1 5.7 5.7l-1.5 1.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="M13.5 16.5 12 18a4 4 0 0 1-5.7-5.7l1.5-1.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
        </Svg>
      );
    case "refresh":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M18.5 9.2A7 7 0 0 0 6.1 7.6L5 9" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="M5 5.3V9h3.7" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="M5.5 14.8a7 7 0 0 0 12.4 1.6L19 15" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="M19 18.7V15h-3.7" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
        </Svg>
      );
    default:
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Circle cx="12" cy="12" r="8" stroke={color} strokeWidth={1.85} />
          <Path d="M12 8v4.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Circle cx="12" cy="16" r="1" fill={color} />
        </Svg>
      );
  }
};

const EmptyStateCard = ({ icon = "info", title, subtitle, actionLabel, onAction }) => {
  const { palette, spacing, typography, radius, fonts } = useTheme();
  const iconNode = React.isValidElement(icon) ? icon : <AppLineIcon name={icon} color={palette.primary} size={22} />;
  return (
    <Card
      style={{
        alignItems: "center",
        gap: spacing.md,
        paddingVertical: spacing.xl,
        borderRadius: radius.lg,
      }}
    >
      <View
        style={{
          width: 48,
          height: 48,
          borderRadius: 14,
          alignItems: "center",
          justifyContent: "center",
          backgroundColor: palette.elevated || palette.card,
          borderWidth: 1,
          borderColor: palette.border,
        }}
      >
        {iconNode}
      </View>
      <Text
        style={{
          color: palette.text,
          fontSize: typography.h2,
          fontFamily: fonts.display,
          textAlign: "center",
          letterSpacing: -0.2,
        }}
      >
        {title}
      </Text>
      {subtitle ? (
        <Text
          style={{
            color: palette.muted,
            textAlign: "center",
            fontSize: typography.body,
            lineHeight: 20,
            maxWidth: 320,
            fontFamily: fonts.body,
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
            height: 84,
            borderRadius: 16,
            borderWidth: 1,
            borderColor: palette.border,
            backgroundColor: palette.elevated || palette.card,
          }}
        />
      ))}
    </View>
  );
};

const SectionTitle = ({ title, subtitle, churchName, align = "left" }) => {
  const { palette, spacing, typography, fonts } = useTheme();
  return (
    <View style={{ gap: 4 }}>
      <Text
        style={{
          color: palette.text,
          fontFamily: fonts.display,
          fontSize: typography.h1,
          lineHeight: 26,
          letterSpacing: -0.66,
          textAlign: align,
        }}
      >
        {title}
      </Text>
      {subtitle ? (
        <Text
          style={{
            color: palette.muted,
            fontFamily: fonts.body,
            fontSize: typography.body,
            lineHeight: 20,
            textAlign: align,
          }}
        >
          {subtitle}
        </Text>
      ) : null}
      {churchName ? (
        <Text
          style={{
            color: palette.primary,
            fontFamily: fonts.bodyMedium || fonts.body,
            fontSize: typography.small,
            lineHeight: 16,
            textAlign: align,
          }}
        >
          {churchName}
        </Text>
      ) : null}
    </View>
  );
};

const AuthHeading = ({ title, subtitle, align = "left" }) => {
  const { palette, fonts } = useTheme();
  return (
    <View style={{ gap: 4, alignItems: align === "center" ? "center" : "flex-start" }}>
      <Text
        style={{
          color: palette.text,
          fontFamily: fonts.display,
          fontSize: 22,
          lineHeight: 24,
          letterSpacing: -0.66,
          textAlign: align,
        }}
      >
        {title}
      </Text>
      {subtitle ? (
        <Text
          style={{
            color: palette.muted,
            fontFamily: fonts.display,
            fontSize: 13,
            lineHeight: 18,
            letterSpacing: -0.18,
            textAlign: align,
          }}
        >
          {subtitle}
        </Text>
      ) : null}
    </View>
  );
};

const AuthField = ({
  label,
  value,
  onChangeText,
  placeholder,
  keyboardType = "default",
  secureTextEntry,
  showPasswordToggle = false,
  editable = true,
  autoCapitalize = "none",
  onFocus,
  maxLength,
  error = "",
}) => {
  const { palette, fonts, radius } = useTheme();
  const [focused, setFocused] = useState(false);
  const [passwordVisible, setPasswordVisible] = useState(false);
  const canTogglePassword = !!secureTextEntry && !!showPasswordToggle;
  const errorText = String(error || "").trim();

  return (
    <View style={{ gap: 6 }}>
      {label ? (
        <Text
          style={{
            color: palette.muted,
            fontFamily: fonts.display,
            fontSize: 12,
            lineHeight: 16,
          }}
        >
          {label}
        </Text>
      ) : null}
      <View style={{ position: "relative" }}>
        <TextInput
          value={value}
          onChangeText={onChangeText}
          placeholder={placeholder}
          keyboardType={keyboardType}
          secureTextEntry={secureTextEntry && !passwordVisible}
          editable={editable}
          autoCapitalize={autoCapitalize}
          autoCorrect={false}
          maxLength={maxLength}
          placeholderTextColor={palette.muted}
          onFocus={(event) => {
            setFocused(true);
            onFocus?.(event);
          }}
          onBlur={() => setFocused(false)}
          style={{
            height: 48,
            borderRadius: radius.md,
            borderWidth: 1,
            borderColor: errorText ? palette.danger : focused ? palette.primary : palette.border,
            backgroundColor: palette.card,
            color: palette.text,
            paddingLeft: 14,
            paddingRight: canTogglePassword ? 48 : 14,
            fontFamily: fonts.body,
            fontSize: 14,
            lineHeight: 18,
          }}
        />
        {canTogglePassword ? (
          <Pressable
            accessibilityRole="button"
            accessibilityLabel={passwordVisible ? "Hide password" : "Show password"}
            onPress={() => setPasswordVisible((prev) => !prev)}
            hitSlop={10}
            style={{
              position: "absolute",
              right: 12,
              top: 0,
              bottom: 0,
              width: 32,
              alignItems: "center",
              justifyContent: "center",
            }}
          >
            <Ionicons name={passwordVisible ? "eye-off-outline" : "eye-outline"} size={20} color={palette.muted} />
          </Pressable>
        ) : null}
      </View>
      {errorText ? (
        <Text style={{ color: palette.danger, fontFamily: fonts.bodyStrong || fonts.body, fontSize: 12, lineHeight: 16 }}>
          {errorText}
        </Text>
      ) : null}
    </View>
  );
};

const AuthActionButton = ({ label, onPress, disabled, variant = "primary", loading = false, icon }) => {
  const { palette, fonts, radius } = useTheme();
  const isPrimary = variant === "primary";
  const backgroundColor = isPrimary ? palette.primary : "rgba(255,255,255,0.04)";
  const borderColor = isPrimary ? "transparent" : palette.border;
  const textColor = isPrimary ? palette.onPrimary : palette.text;

  return (
    <Pressable
      disabled={disabled || loading}
      onPress={onPress}
      style={({ pressed }) => ({
        height: 48,
        borderRadius: radius.pill,
        borderWidth: isPrimary ? 0 : 1,
        borderColor,
        backgroundColor,
        alignItems: "center",
        justifyContent: "center",
        flexDirection: "row",
        gap: icon ? 10 : 0,
        opacity: disabled || loading ? 0.6 : pressed ? 0.88 : 1,
      })}
    >
      {icon}
      <Text
        style={{
          color: textColor,
          fontFamily: fonts.display,
          fontSize: 14,
          lineHeight: 18,
          letterSpacing: -0.18,
        }}
      >
        {label}
      </Text>
    </Pressable>
  );
};

const AuthGoogleButton = ({ label, onPress, disabled, loading = false }) => {
  const { palette, fonts } = useTheme();
  return (
    <AuthActionButton
      label={label}
      onPress={onPress}
      disabled={disabled}
      loading={loading}
      variant="secondary"
      icon={
        <View
          style={{
            width: 18,
            height: 18,
            borderRadius: 999,
            alignItems: "center",
            justifyContent: "center",
            backgroundColor: "rgba(255,255,255,0.08)",
          }}
        >
          <Text
            style={{
              color: palette.primary,
              fontFamily: fonts.display,
              fontSize: 11,
              lineHeight: 11,
              letterSpacing: -0.1,
            }}
          >
            G
          </Text>
        </View>
      }
    />
  );
};

const AuthLink = ({ label, onPress, align = "center", disabled = false }) => {
  const { palette, fonts } = useTheme();
  return (
    <Pressable
      disabled={disabled}
      onPress={onPress}
      style={({ pressed }) => ({
        opacity: disabled ? 0.45 : pressed ? 0.8 : 1,
      })}
    >
      <Text
        style={{
          color: palette.primary,
          textAlign: align,
          fontFamily: fonts.display,
          fontSize: 12,
          lineHeight: 16,
          letterSpacing: -0.12,
        }}
      >
        {label}
      </Text>
    </Pressable>
  );
};

const ProfilePhotoAvatar = ({ profilePhotoDataUrl, fullName, size = 84 }) => {
  const { palette, fonts } = useTheme();
  const initials = getProfilePhotoInitials(fullName);

  return (
    <View
      style={{
        width: size,
        height: size,
        borderRadius: size / 2,
        overflow: "hidden",
        alignItems: "center",
        justifyContent: "center",
        borderWidth: 1,
        borderColor: palette.border,
        backgroundColor: palette.focus,
      }}
    >
      {profilePhotoDataUrl ? (
        <Image
          source={{ uri: profilePhotoDataUrl }}
          style={{ width: "100%", height: "100%" }}
          resizeMode="cover"
        />
      ) : (
        <Text
          style={{
            color: palette.primary,
            fontFamily: fonts.display,
            fontSize: Math.max(18, Math.round(size * 0.28)),
            lineHeight: Math.max(20, Math.round(size * 0.3)),
            letterSpacing: -0.4,
          }}
        >
          {initials}
        </Text>
      )}
    </View>
  );
};

const GIVING_MODE_OPTIONS = [
  { value: "OWN", label: "My church" },
  { value: "EXTERNAL", label: "External" },
];

const CHURPAY_PROJECTS_PREVIEW = [
  {
    id: "church-projects-build",
    title: "Church building projects",
    meta: "Support verified churches raising for buildings, renovations, and equipment.",
    icon: "business-outline",
  },
  {
    id: "church-projects-outreach",
    title: "Outreach and missions",
    meta: "Give into approved feeding, youth, missions, and community projects.",
    icon: "heart-outline",
  },
];

const GivingModeTabs = ({ navigation, mode = "OWN", params }) => {
  const { spacing } = useTheme();
  return (
    <View style={{ marginTop: spacing.xs, marginBottom: spacing.xs }}>
      <ChoicePillRow
        options={GIVING_MODE_OPTIONS}
        value={mode}
        onChange={(next) => {
          const nextMode = String(next || "OWN");
          if (nextMode === mode) return;
          switchGivingMode(navigation, nextMode, params);
        }}
      />
    </View>
  );
};

const memberFacePalette = {
  surface: "#F3F6FB",
  card: "#FFFFFF",
  ink: "#16212A",
  muted: "#737D83",
  line: "rgba(22,33,42,0.08)",
  soft: "rgba(11,168,150,0.10)",
};

const MemberFaceHeader = ({ eyebrow, title, subtitle, right }) => {
  const { spacing, radius, fonts, typography, palette } = useTheme();
  return (
    <View
      style={{
        borderRadius: radius.lg + 8,
        backgroundColor: memberFacePalette.card,
        borderWidth: 1,
        borderColor: memberFacePalette.line,
        padding: spacing.lg,
        overflow: "hidden",
        gap: spacing.md,
      }}
    >
      <View
        pointerEvents="none"
        style={{
          position: "absolute",
          right: -38,
          top: -44,
          width: 132,
          height: 132,
          borderRadius: 999,
          backgroundColor: memberFacePalette.soft,
        }}
      />
      <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
        <View style={{ flex: 1, gap: 4 }}>
          {eyebrow ? (
            <Text
              style={{
                color: palette.primary,
                fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                fontSize: 10,
                letterSpacing: 1.6,
                textTransform: "uppercase",
              }}
            >
              {eyebrow}
            </Text>
          ) : null}
          <Text
            style={{
              color: memberFacePalette.ink,
              fontFamily: fonts.display,
              fontSize: typography.h1,
              lineHeight: Math.round(typography.h1 * 1.1),
              letterSpacing: -0.8,
            }}
          >
            {title}
          </Text>
          {subtitle ? (
            <Text
              numberOfLines={2}
              style={{
                color: memberFacePalette.muted,
                fontFamily: fonts.body,
                fontSize: typography.small,
                lineHeight: 17,
              }}
            >
              {subtitle}
            </Text>
          ) : null}
        </View>
        {right}
      </View>
    </View>
  );
};

const MemberFaceCard = ({ children, style, padding }) => {
  const { spacing, radius } = useTheme();
  return (
    <View
      style={[
        {
          borderRadius: radius.lg + 6,
          backgroundColor: memberFacePalette.card,
          borderWidth: 1,
          borderColor: memberFacePalette.line,
          padding: padding ?? spacing.lg,
        },
        style,
      ]}
    >
      {children}
    </View>
  );
};

const MemberFaceIconFrame = ({ name, active = false, size = 40 }) => {
  const { palette } = useTheme();
  return (
    <View
      style={{
        width: size,
        height: size,
        borderRadius: Math.round(size * 0.34),
        alignItems: "center",
        justifyContent: "center",
        backgroundColor: active ? palette.primary : memberFacePalette.soft,
      }}
    >
      <Ionicons name={name} size={Math.round(size * 0.48)} color={active ? palette.onPrimary : palette.primary} />
    </View>
  );
};

const MemberFaceRow = ({ icon, title, meta, value, unread, onPress }) => {
  const { spacing, fonts, typography, palette } = useTheme();
  const content = (
    <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.md }}>
      {icon ? <MemberFaceIconFrame name={icon} size={38} active={!!unread} /> : null}
      <View style={{ flex: 1, gap: 3 }}>
        <Text
          numberOfLines={1}
          style={{
            color: memberFacePalette.ink,
            fontFamily: fonts.display,
            fontSize: 15,
            lineHeight: 18,
            letterSpacing: -0.25,
          }}
        >
          {title}
        </Text>
        {meta ? (
          <Text
            numberOfLines={2}
            style={{
              color: memberFacePalette.muted,
              fontFamily: fonts.body,
              fontSize: typography.small,
              lineHeight: 16,
            }}
          >
            {meta}
          </Text>
        ) : null}
      </View>
      {value ? (
        <Text
          style={{
            color: palette.primary,
            fontFamily: fonts.display,
            fontSize: 16,
            lineHeight: 20,
            letterSpacing: -0.25,
          }}
        >
          {value}
        </Text>
      ) : null}
      {unread ? <View style={{ width: 8, height: 8, borderRadius: 999, backgroundColor: palette.primary }} /> : null}
    </View>
  );

  if (typeof onPress === "function") {
    return (
      <Pressable onPress={onPress} style={({ pressed }) => ({ opacity: pressed ? 0.86 : 1 })}>
        {content}
      </Pressable>
    );
  }
  return content;
};

const TopHeroHeader = ({ title, subtitle, churchName, badge, tone = "member", actions = [] }) => {
  const { palette, spacing, typography, radius, fonts } = useTheme();
  const { width: viewportWidth } = useWindowDimensions();
  const compact = viewportWidth < 380;
  const backgroundColor = palette.card;
  const borderColor = palette.border;
  const badgeBackground = palette.elevated || palette.card;
  const badgeColor = palette.primary;

  if (tone === "admin") {
    const adminTitleSize = compact ? typography.h2 + 2 : typography.h2 + 4;
    return (
      <View style={{ gap: spacing.xs, paddingVertical: 0 }}>
        {churchName ? (
          <Text
            numberOfLines={1}
            style={{
              color: palette.muted,
              fontSize: typography.small,
              fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
            }}
          >
            {churchName}
          </Text>
        ) : null}
        <Text
          numberOfLines={2}
          style={{
            color: palette.text,
            fontSize: adminTitleSize,
            fontFamily: fonts.display,
            letterSpacing: -0.35,
            lineHeight: Math.round(adminTitleSize * 1.12),
          }}
        >
          {title}
        </Text>
        {subtitle ? (
          <Text
            numberOfLines={2}
            style={{ color: palette.muted, fontSize: typography.small, lineHeight: 17, fontFamily: fonts.body }}
          >
            {subtitle}
          </Text>
        ) : null}
        {actions.length ? (
          <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.xs, paddingTop: spacing.xs }}>
            {actions.map((action) => (
              <Pressable
                key={action.label}
                onPress={action.onPress}
                style={({ pressed }) => ({
                  minHeight: 36,
                  paddingVertical: 8,
                  paddingHorizontal: spacing.md + 2,
                  borderRadius: radius.pill,
                  borderWidth: 1,
                  borderColor: action.highlight ? palette.primary : palette.border,
                  backgroundColor: action.highlight ? palette.primary : palette.card,
                  opacity: pressed ? 0.88 : 1,
                  justifyContent: "center",
                })}
              >
                <Text
                  style={{
                    color: action.highlight ? palette.onPrimary : palette.text,
                    fontSize: typography.small,
                    fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                  }}
                >
                  {action.label}
                </Text>
              </Pressable>
            ))}
          </ScrollView>
        ) : null}
      </View>
    );
  }

  return (
    <Card
      padding={compact ? spacing.lg : spacing.xl}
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
          backgroundColor: "rgba(11,168,150,0.12)",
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
          backgroundColor: "rgba(11,168,150,0.06)",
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
            <Text
              style={{
                color: badgeColor,
                fontSize: typography.small - 1,
                fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                letterSpacing: 0.2,
              }}
            >
              {badge}
            </Text>
          </View>
        ) : null}
        <Text
          style={{
            color: palette.text,
            fontSize: compact ? typography.h1 - 1 : typography.h1,
            fontFamily: fonts.display,
            letterSpacing: -0.66,
            lineHeight: Math.round((compact ? typography.h1 - 1 : typography.h1) * 1.15),
          }}
        >
          {title}
        </Text>
        {subtitle ? (
          <Text style={{ color: palette.muted, fontSize: typography.body, lineHeight: 20, fontFamily: fonts.body }}>
            {subtitle}
          </Text>
        ) : null}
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
            backgroundColor: "rgba(255,255,255,0.06)",
          }}
        >
          <Text
            style={{
              color: palette.primary,
              fontSize: typography.small,
              fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
            }}
          >
            {churchName}
          </Text>
        </View>
      ) : null}

      {actions.length ? (
        <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.xs, paddingBottom: 2 }}>
          {actions.map((action) => (
            <Pressable
              key={action.label}
              onPress={action.onPress}
              style={({ pressed }) => ({
                minHeight: 36,
                paddingVertical: 8,
                paddingHorizontal: spacing.md + 2,
                borderRadius: radius.pill,
                borderWidth: 1,
                borderColor: action.highlight ? palette.primary : borderColor,
                backgroundColor: action.highlight ? palette.primary : palette.elevated || palette.card,
                opacity: pressed ? 0.88 : 1,
                justifyContent: "center",
              })}
            >
              <Text
                style={{
                  color: action.highlight ? palette.onPrimary : palette.text,
                  fontSize: typography.small,
                  fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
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

const RoleIconFrame = ({ children, size = 38 }) => {
  const { palette } = useTheme();
  return (
    <View
      style={{
        width: size,
        height: size,
        borderRadius: 14,
        alignItems: "center",
        justifyContent: "center",
        backgroundColor: "rgba(11,168,150,0.1)",
        borderWidth: 1,
        borderColor: palette.border,
      }}
    >
      {children}
    </View>
  );
};

const RoleStatRow = ({ items = [] }) => {
  const { spacing, palette, typography, fonts } = useTheme();
  return (
    <View style={{ gap: 0 }}>
      {items.map((item, index) => (
        <View
          key={item.label}
          style={{
            minHeight: 58,
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            gap: spacing.md,
            paddingVertical: spacing.md,
            paddingHorizontal: spacing.xs,
            borderTopWidth: index === 0 ? StyleSheet.hairlineWidth : 0,
            borderBottomWidth: StyleSheet.hairlineWidth,
            borderBottomColor: palette.border,
            borderTopColor: palette.border,
          }}
        >
          <Text
            style={{
              color: palette.muted,
              fontFamily: fonts.body,
              fontSize: typography.small,
              lineHeight: 16,
            }}
          >
            {item.label}
          </Text>
          <Text
            style={{
              color: palette.text,
              fontFamily: fonts.display,
              fontSize: typography.h2,
              lineHeight: 24,
              letterSpacing: -0.4,
            }}
          >
            {item.value}
          </Text>
        </View>
      ))}
    </View>
  );
};

const RoleListRow = ({ icon, title, meta, value, onPress }) => {
  const { spacing, palette, typography, fonts } = useTheme();
  const body = (
    <>
      <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.sm, flex: 1 }}>
        <RoleIconFrame>{icon}</RoleIconFrame>
        <View style={{ flex: 1, gap: 2 }}>
          <Text
            style={{
              color: palette.text,
              fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
              fontSize: typography.body,
              lineHeight: 18,
            }}
          >
            {title}
          </Text>
          <Text
            style={{
              color: palette.muted,
              fontFamily: fonts.body,
              fontSize: typography.small,
              lineHeight: 16,
            }}
          >
            {meta}
          </Text>
        </View>
      </View>
      {value ? (
        <Text
          style={{
            color: palette.primary,
            fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
            fontSize: typography.small,
          }}
        >
          {value}
        </Text>
      ) : null}
    </>
  );

  if (typeof onPress === "function") {
    return (
      <Pressable
        onPress={onPress}
        style={({ pressed }) => ({
          flexDirection: "row",
          alignItems: "center",
          justifyContent: "space-between",
          gap: spacing.sm,
          opacity: pressed ? 0.86 : 1,
        })}
      >
        {body}
      </Pressable>
    );
  }

  return <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.sm }}>{body}</View>;
};

const RoleActionRow = ({ actions = [] }) => {
  const { spacing, palette, radius, typography, fonts } = useTheme();
  return (
    <View style={{ gap: 0 }}>
      {actions.map((action, index) => (
        <Pressable
          key={action.label}
          onPress={action.onPress}
          style={({ pressed }) => ({
            minHeight: 58,
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            borderBottomWidth: index === actions.length - 1 ? 0 : StyleSheet.hairlineWidth,
            borderBottomColor: palette.border,
            paddingVertical: spacing.md,
            paddingHorizontal: spacing.md,
            opacity: pressed ? 0.88 : 1,
          })}
        >
          <Text
            style={{
              color: palette.text,
              fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
              fontSize: typography.small,
            }}
          >
            {action.label}
          </Text>
          <View
            style={{
              width: 34,
              height: 34,
              borderRadius: radius.md,
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: palette.focus,
            }}
          >
            <Ionicons name="chevron-forward" size={17} color={palette.primary} />
          </View>
        </Pressable>
      ))}
    </View>
  );
};

const RoleMiniMetricRow = ({ icon, title, meta, value }) => {
  const { spacing, palette, typography, fonts } = useTheme();
  return (
    <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.sm }}>
      <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.sm, flex: 1 }}>
        <RoleIconFrame size={34}>{icon}</RoleIconFrame>
        <View style={{ flex: 1, gap: 2 }}>
          <Text
            style={{
              color: palette.text,
              fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
              fontSize: typography.body,
              lineHeight: 18,
            }}
          >
            {title}
          </Text>
          <Text
            style={{
              color: palette.muted,
              fontFamily: fonts.body,
              fontSize: typography.small,
              lineHeight: 16,
            }}
          >
            {meta}
          </Text>
        </View>
      </View>
      <Text
        style={{
          color: palette.text,
          fontFamily: fonts.display,
          fontSize: typography.h2,
          lineHeight: 24,
          letterSpacing: -0.4,
        }}
      >
        {value}
      </Text>
    </View>
  );
};

const MemberTabIcon = ({ tabKey, color }) => {
  switch (tabKey) {
    case "ChurchLife":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Path d="M3 10.5L12 3l9 7.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="M5.5 9.5V20h13V9.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="M9.5 20v-5h5v5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
        </Svg>
      );
    case "Projects":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Path d="M5 19.5V8.5l7-4 7 4v11" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="M8.5 19.5v-5h7v5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="M9 10.5h6" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "Give":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Path
            d="M12 3v18M16.5 7.5c0-1.5-1.8-2.5-4.5-2.5-2.2 0-4 .9-4 2.5 0 4 8.5 1.7 8.5 6 0 1.7-1.8 2.8-4.5 2.8S7 15.2 7 13.5"
            stroke={color}
            strokeWidth={1.85}
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        </Svg>
      );
    case "PastorHome":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Path d="M12 5v14" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M8 9h8" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M7 19h10" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "Notifications":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Path d="M15 18H9" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M18 16H6l1.3-1.7A3.2 3.2 0 0 0 8 12.38V10a4 4 0 1 1 8 0v2.38c0 .7.23 1.39.7 1.92L18 16Z" stroke={color} strokeWidth={1.85} strokeLinejoin="round" />
          <Path d="M12 4.2v1" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "PastorServices":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Path d="M4.5 8A2.5 2.5 0 0 1 7 5.5h10A2.5 2.5 0 0 1 19.5 8v10A2.5 2.5 0 0 1 17 20.5H7A2.5 2.5 0 0 1 4.5 18Z" stroke={color} strokeWidth={1.85} strokeLinejoin="round" />
          <Path d="M8 3.5v4M16 3.5v4M4.5 10.5h15" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "PastorCare":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Path d="M12 20.5S3.5 15 3.5 8.5A4.5 4.5 0 0 1 12 6.27a4.5 4.5 0 0 1 8.5 2.23c0 6.5-8.5 12-8.5 12Z" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
        </Svg>
      );
    case "PastorComms":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Path d="M3.5 6.5h17A1.5 1.5 0 0 1 22 8v9a1.5 1.5 0 0 1-1.5 1.5h-17A1.5 1.5 0 0 1 2 17V8a1.5 1.5 0 0 1 1.5-1.5Z" stroke={color} strokeWidth={1.85} strokeLinejoin="round" />
          <Path d="M2 8.5l10 6.5 10-6.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
        </Svg>
      );
    case "PastorMore":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Circle cx="5" cy="12" r="1.5" fill={color} />
          <Circle cx="12" cy="12" r="1.5" fill={color} />
          <Circle cx="19" cy="12" r="1.5" fill={color} />
        </Svg>
      );
    case "Profile":
    default:
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Circle cx="12" cy="7.5" r="3.5" stroke={color} strokeWidth={1.85} />
          <Path d="M18 21v-1.5A4.5 4.5 0 0 0 13.5 15h-3A4.5 4.5 0 0 0 6 19.5V21" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
        </Svg>
      );
  }
};

const MemberAlertsButton = ({ navigation, size = 38 }) => {
  const { palette, radius } = useTheme();
  const { unreadNotificationCount } = useContext(AuthContext);
  const count = Number(unreadNotificationCount || 0);
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={count > 0 ? `Alerts, ${count} unread` : "Alerts"}
      onPress={() => navigation.navigate("Notifications")}
      style={({ pressed }) => ({
        width: size,
        height: size,
        borderRadius: Math.min(radius.md, Math.round(size / 2)),
        alignItems: "center",
        justifyContent: "center",
        backgroundColor: palette.card,
        borderWidth: 1,
        borderColor: palette.border,
        opacity: pressed ? 0.72 : 1,
      })}
    >
      <Ionicons name={count > 0 ? "notifications" : "notifications-outline"} size={20} color={palette.text} />
      {count > 0 ? (
        <View
          style={{
            position: "absolute",
            top: 7,
            right: 7,
            width: 8,
            height: 8,
            borderRadius: 4,
            backgroundColor: palette.primary,
            borderWidth: 1.5,
            borderColor: palette.card,
          }}
        />
      ) : null}
    </Pressable>
  );
};

const CalculatorLineIcon = ({ color = "#09A895", size = 16 }) => (
  <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
    <Path d="M8 3.5h8" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
    <Path d="M7 4.5h10a2 2 0 0 1 2 2v11a3 3 0 0 1-3 3H8a3 3 0 0 1-3-3v-11a2 2 0 0 1 2-2Z" stroke={color} strokeWidth={1.85} strokeLinejoin="round" />
    <Path d="M8 9.5h8" stroke={color} strokeWidth={1.6} strokeLinecap="round" />
    <Circle cx="9" cy="13" r="1" fill={color} />
    <Circle cx="12" cy="13" r="1" fill={color} />
    <Circle cx="15" cy="13" r="1" fill={color} />
    <Circle cx="9" cy="16" r="1" fill={color} />
    <Circle cx="12" cy="16" r="1" fill={color} />
    <Circle cx="15" cy="16" r="1" fill={color} />
  </Svg>
);

const ChurchLifeHomeActionIcon = ({ actionKey, color = "#09A895", size = 18 }) => {
  switch (String(actionKey || "").trim().toLowerCase()) {
    case "checkin":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Circle cx="12" cy="12" r="8" stroke={color} strokeWidth={1.85} />
          <Path d="m8.8 12.2 2.2 2.3 4.3-4.8" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
        </Svg>
      );
    case "children":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Circle cx="9" cy="9" r="3" stroke={color} strokeWidth={1.85} />
          <Circle cx="16.5" cy="10.5" r="2.5" stroke={color} strokeWidth={1.85} />
          <Path d="M4.5 18a5.5 5.5 0 0 1 9 0" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M14 18a4.5 4.5 0 0 1 6 0" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "prayer":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M8.5 18.5c0-3.5 1.6-6.8 3.5-9.5 1.9 2.7 3.5 6 3.5 9.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
          <Path d="M8.5 18.5h7" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M10 7.5 12 5l2 2.5" stroke={color} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
        </Svg>
      );
    case "events":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M4.5 8A2.5 2.5 0 0 1 7 5.5h10A2.5 2.5 0 0 1 19.5 8v10A2.5 2.5 0 0 1 17 20.5H7A2.5 2.5 0 0 1 4.5 18Z" stroke={color} strokeWidth={1.85} />
          <Path d="M8 3.5v4M16 3.5v4M4.5 10.5h15" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "volunteer":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M12 5v14M8 9h8M7 19h10" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "family":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M6 18c1.8-3.6 5.2-6 6-6s4.2 2.4 6 6" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Circle cx="12" cy="8.5" r="3.5" stroke={color} strokeWidth={1.85} />
        </Svg>
      );
    case "apologies":
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Path d="M7 17h10M7 13h7" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
          <Path d="M8 4.5h6l4 4V19A1.5 1.5 0 0 1 16.5 20.5h-9A1.5 1.5 0 0 1 6 19V6A1.5 1.5 0 0 1 7.5 4.5z" stroke={color} strokeWidth={1.85} strokeLinejoin="round" />
          <Path d="M14 4.5V9h4" stroke={color} strokeWidth={1.85} strokeLinejoin="round" />
        </Svg>
      );
    default:
      return (
        <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
          <Circle cx="12" cy="12" r="8" stroke={color} strokeWidth={1.85} />
        </Svg>
      );
  }
};

const StatusChip = ({ label, active = true }) => {
  const { palette, spacing, typography, fonts } = useTheme();
  return (
    <View
      style={{
        paddingVertical: 4,
        paddingHorizontal: spacing.md,
        borderRadius: 999,
        backgroundColor: active ? palette.focus : palette.elevated || palette.card,
        borderWidth: 1,
        borderColor: active ? palette.primary : palette.border,
      }}
    >
      <Text
        style={{
          color: active ? palette.primary : palette.muted,
          fontSize: typography.small - 1,
          fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
        }}
      >
        {label}
      </Text>
    </View>
  );
};

const REQUIRED_GIVING_FUND_CODES = new Set(["general", "tithe"]);

function normalizedFundCode(fund) {
  return String(fund?.code || "").trim().toLowerCase();
}

function isTitheFund(fund) {
  const code = normalizedFundCode(fund);
  const name = String(fund?.name || "").trim().toLowerCase();
  return code === "tithe" || name === "tithe" || name.includes("tithe");
}

function sortGivingFunds(funds = []) {
  const rank = (fund) => {
    const code = normalizedFundCode(fund);
    if (code === "general") return 0;
    if (code === "tithe") return 1;
    return 2;
  };

  return [...(Array.isArray(funds) ? funds : [])].sort((a, b) => {
    const rankDelta = rank(a) - rank(b);
    if (rankDelta) return rankDelta;
    return String(a?.name || "").localeCompare(String(b?.name || ""));
  });
}

function getChurchLogoUri(profileLike) {
  const candidates = [
    profileLike?.churchLogoUrl,
    profileLike?.church_logo_url,
    profileLike?.organizationLogoUrl,
    profileLike?.organization_logo_url,
    profileLike?.logoUrl,
    profileLike?.logo_url,
    profileLike?.church?.logoUrl,
    profileLike?.church?.logo_url,
    profileLike?.organization?.logoUrl,
    profileLike?.organization?.logo_url,
  ];
  return String(candidates.find((value) => String(value || "").trim()) || "").trim();
}

const ChurchLogoAvatar = ({ profile: profileLike, size = 48 }) => {
  const { palette, radius, scheme } = useTheme();
  const logoUri = getChurchLogoUri(profileLike);
  const logoPlateColor = scheme === "dark" ? Brand.colors.light.card : palette.focus;
  return (
    <View
      style={{
        width: size,
        height: size,
        borderRadius: radius.lg,
        alignItems: "center",
        justifyContent: "center",
        backgroundColor: logoPlateColor,
        borderWidth: 1,
        borderColor: scheme === "dark" ? "rgba(255,255,255,0.18)" : palette.border,
        overflow: "hidden",
        padding: Math.max(6, Math.round(size * 0.12)),
      }}
    >
      {logoUri ? (
        <Image source={{ uri: logoUri }} style={{ width: "100%", height: "100%" }} resizeMode="contain" />
      ) : (
        <BrandMark size={Math.round(size * 0.58)} />
      )}
    </View>
  );
};

const FundCard = ({ fund, selected, onPress }) => {
  const { palette, spacing, typography, radius, fonts } = useTheme();
  const code = normalizedFundCode(fund);
  const required = REQUIRED_GIVING_FUND_CODES.has(code);
  const tithe = isTitheFund(fund);
  return (
    <Pressable onPress={onPress} style={({ pressed }) => ({ opacity: pressed ? 0.9 : 1 })}>
      <Card
        padding={14}
        style={{
          borderColor: selected ? palette.primary : palette.border,
          borderWidth: 1,
          backgroundColor: selected ? palette.focus : palette.elevated || palette.card,
          gap: spacing.sm,
        }}
      >
        <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.md }}>
          <View
            style={{
              width: 36,
              height: 36,
              borderRadius: 18,
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: palette.focus,
              borderWidth: 1,
              borderColor: palette.border,
            }}
          >
            <Text style={{ color: palette.primary, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body, fontSize: 15, fontWeight: "700" }}>
              {String(fund.name || "F").charAt(0).toUpperCase()}
            </Text>
          </View>
          <View style={{ flex: 1 }}>
            <Text style={{ color: palette.text, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body, fontSize: 14 }}>
              {fund.name}
            </Text>
            {required ? (
              <Text style={{ color: palette.muted, fontSize: typography.small - 1, marginTop: 2 }}>
                {tithe ? "Required fund · includes tithe calculator" : "Required fund"}
              </Text>
            ) : null}
          </View>
          {selected ? (
            <View
              style={{
                paddingVertical: 4,
                paddingHorizontal: 10,
                borderRadius: radius.pill,
                backgroundColor: palette.focus,
                borderWidth: 1,
                borderColor: palette.primary,
              }}
            >
              <Text style={{ color: palette.primary, fontSize: typography.small - 2, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
                Selected
              </Text>
            </View>
          ) : null}
        </View>
      </Card>
    </Pressable>
  );
};

const QuickAmountChip = ({ label, active, onPress }) => {
  const { spacing, palette, fonts, typography } = useTheme();
  return (
    <Pressable
      onPress={onPress}
      style={{
        minWidth: 60,
        alignItems: "center",
        paddingVertical: 8,
        paddingHorizontal: 14,
        borderRadius: 999,
        borderWidth: 1,
        borderColor: active ? palette.primary : palette.border,
        backgroundColor: active ? palette.primary : palette.elevated || palette.card,
      }}
    >
      <Text style={{ color: active ? palette.onPrimary : palette.text, fontSize: typography.body, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
        {label}
      </Text>
    </Pressable>
  );
};

const ChoicePillRow = ({
  options = [],
  value,
  onChange,
  mapLabel = (option) => option.label || option.value || String(option),
  activeFillColor,
  activeBorderColor,
  inactiveFillColor,
  inactiveTextColor,
  inactiveBorderColor,
}) => {
  const { spacing, palette, typography, fonts } = useTheme();
  return (
    <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.lg }}>
      {options.map((option, index) => {
        const rawValue =
          typeof option === "string"
            ? option
            : option?.value ?? option?.key ?? option?.label ?? `option-${index}`;
        const selected = String(value || "") === String(rawValue || "");
        return (
          <Pressable
            key={String(rawValue)}
            onPress={() => onChange(rawValue)}
            style={({ pressed }) => ({
              minHeight: 34,
              paddingVertical: spacing.xs,
              borderBottomWidth: 2,
              borderBottomColor: selected ? activeBorderColor || activeFillColor || palette.primary : "transparent",
              justifyContent: "flex-start",
              opacity: pressed ? 0.88 : 1,
            })}
          >
            <Text
              style={{
                color: selected ? activeBorderColor || activeFillColor || palette.text : inactiveTextColor || palette.muted,
                fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                fontSize: typography.small,
              }}
            >
              {mapLabel(option)}
            </Text>
          </Pressable>
        );
      })}
    </ScrollView>
  );
};

const ActionPill = ({ label, onPress, disabled = false, highlight = false }) => {
  const { spacing, palette, typography, fonts } = useTheme();
  return (
    <Pressable
      disabled={disabled}
      onPress={onPress}
      style={({ pressed }) => ({
        paddingVertical: spacing.xs,
        paddingHorizontal: 0,
        borderBottomWidth: highlight ? 2 : 0,
        borderColor: palette.primary,
        opacity: disabled ? 0.45 : pressed ? 0.88 : 1,
      })}
    >
      <Text
        style={{
          color: highlight ? palette.primary : palette.text,
          fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
          fontSize: typography.small,
        }}
      >
        {label}
      </Text>
    </Pressable>
  );
};

const ProfileSummaryRow = ({ label, value, active = false, last = false, face = true }) => {
  const { spacing, palette, typography, fonts } = useTheme();
  const textColor = palette.text;
  const mutedColor = palette.muted;
  const lineColor = palette.border;
  return (
    <View
      style={{
        flexDirection: "row",
        justifyContent: "space-between",
        alignItems: "center",
        gap: spacing.md,
        paddingVertical: spacing.sm,
        borderBottomWidth: last ? 0 : StyleSheet.hairlineWidth,
        borderBottomColor: lineColor,
      }}
    >
      <Text style={{ color: mutedColor, fontFamily: fonts.body, fontSize: typography.body }}>{label}</Text>
      <Text
        style={{
          color: active ? palette.primary : textColor,
          fontFamily: active ? fonts.bodyStrong || fonts.bodyMedium || fonts.body : fonts.bodyMedium || fonts.body,
          fontSize: typography.body,
          textAlign: "right",
        }}
      >
        {value}
      </Text>
    </View>
  );
};

const ProfileToolButton = ({ title, meta, onPress, face = true }) => {
  const { spacing, palette, radius, typography, fonts } = useTheme();
  const textColor = palette.text;
  const mutedColor = palette.muted;
  const lineColor = palette.border;
  const surfaceColor = face ? "transparent" : palette.elevated || palette.card;
  return (
    <Pressable
      onPress={onPress}
      style={({ pressed }) => ({
        paddingVertical: spacing.md,
        paddingHorizontal: face ? 0 : spacing.md,
        borderRadius: face ? 0 : radius.md,
        borderWidth: face ? 0 : 1,
        borderBottomWidth: face ? StyleSheet.hairlineWidth : 1,
        borderColor: lineColor,
        backgroundColor: surfaceColor,
        opacity: pressed ? 0.88 : 1,
      })}
    >
      <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.md }}>
        <View style={{ flex: 1, gap: 3 }}>
          <Text style={{ color: textColor, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body, fontSize: 14 }}>
            {title}
          </Text>
          {meta ? (
            <Text style={{ color: mutedColor, fontFamily: fonts.body, fontSize: 12, lineHeight: 16 }}>
              {meta}
            </Text>
          ) : null}
        </View>
        <Ionicons name="chevron-forward" size={16} color={mutedColor} />
      </View>
    </Pressable>
  );
};

const AdminTabBar = ({ navigation, activeTab }) => {
  const { palette, spacing, typography, radius, fonts } = useTheme();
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
    <View
      style={{
        paddingVertical: spacing.xs,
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
                backgroundColor: active ? palette.primary : palette.elevated || palette.card,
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
              <Text
                style={{
                  color: active ? palette.onPrimary : palette.text,
                  fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                  fontSize: typography.small,
                }}
              >
                {tab.label}
              </Text>
            </Pressable>
          );
        })}
      </ScrollView>
    </View>
  );
};


const clampAlpha = (value) => Math.max(0, Math.min(1, Number(value || 0)));
const parseColorChannels = (value) => {
  const raw = String(value || "").trim();
  if (!raw) return null;
  if (raw.startsWith("#")) {
    let hex = raw.slice(1);
    if (hex.length === 3 || hex.length === 4) {
      hex = hex
        .split("")
        .slice(0, 3)
        .map((part) => `${part}${part}`)
        .join("");
    } else if (hex.length >= 6) {
      hex = hex.slice(0, 6);
    }
    if (hex.length !== 6) return null;
    return {
      r: Number.parseInt(hex.slice(0, 2), 16),
      g: Number.parseInt(hex.slice(2, 4), 16),
      b: Number.parseInt(hex.slice(4, 6), 16),
    };
  }
  const match = raw.match(/^rgba?\(([^)]+)\)$/i);
  if (!match) return null;
  const parts = match[1].split(",").map((part) => Number.parseFloat(part.trim()));
  if (parts.length < 3 || parts.some((part, index) => index < 3 && !Number.isFinite(part))) return null;
  return { r: parts[0], g: parts[1], b: parts[2] };
};
const withAlpha = (color, alpha) => {
  const channels = parseColorChannels(color);
  if (!channels) return color;
  return `rgba(${Math.round(channels.r)},${Math.round(channels.g)},${Math.round(channels.b)},${clampAlpha(alpha)})`;
};
const isColorDark = (color) => {
  const channels = parseColorChannels(color);
  if (!channels) return false;
  const transform = (channel) => {
    const normalized = Number(channel || 0) / 255;
    return normalized <= 0.03928 ? normalized / 12.92 : ((normalized + 0.055) / 1.055) ** 2.4;
  };
  const luminance =
    0.2126 * transform(channels.r) + 0.7152 * transform(channels.g) + 0.0722 * transform(channels.b);
  return luminance < 0.45;
};
const isPastorAppRole = (profile) => {
  const key = normalizeStaffRole(profile?.role);
  return ["pastor", "volunteer", "usher", "teacher"].includes(key);
};
const getPastorGreeting = () => {
  const hour = new Date().getHours();
  if (hour < 12) return "Good morning";
  if (hour < 18) return "Good afternoon";
  return "Good evening";
};
const getPastorFirstName = (profile) => firstNameFromFullName(profile?.fullName || profile?.name || "Pastor") || "Pastor";
const getPastorAvatarInitials = (profile) => getProfilePhotoInitials(profile?.fullName || profile?.name || "Pastor");
const readPastorScreenData = async (reader, fallback) => {
  try {
    return await reader();
  } catch (err) {
    const statusCode = Number(err?.status || 0);
    if ([403, 404, 429, 503].includes(statusCode)) return fallback;
    throw err;
  }
};
const formatPastorServiceDateTime = (row) => {
  const parts = [];
  if (row?.serviceDate) parts.push(formatDateLabel(row.serviceDate));
  if (row?.startTime) parts.push(String(row.startTime).trim());
  return parts.filter(Boolean).join(" · ");
};
const isTodayIso = (value) => String(value || "") === new Date().toISOString().slice(0, 10);
const excerptText = (value, max = 80) => {
  const normalized = String(value || "").trim().replace(/\s+/g, " ");
  if (!normalized) return "";
  if (normalized.length <= max) return normalized;
  return `${normalized.slice(0, Math.max(0, max - 1)).trim()}…`;
};
const resolveBroadcastChannel = (row) => {
  const raw = [
    row?.channel,
    row?.deliveryChannel,
    row?.deliveryMethod,
    row?.medium,
    row?.segmentKey,
    row?.audience,
  ]
    .map((value) => String(value || "").trim().toLowerCase())
    .filter(Boolean)
    .join(" ");
  return raw.includes("whatsapp") ? "whatsapp" : "push";
};



const MemberTabBar = ({ navigation, activeTab, profile }) => {
  const { palette, spacing, radius, fonts, scheme } = useTheme();
  const { unreadNotificationCount, refreshUnreadNotificationCount } = useContext(AuthContext);
  const showPastorTab = hasPastorDashboardAccess(profile);
  const inactiveColor = scheme === "dark" ? "rgba(255,255,255,0.58)" : palette.muted;
  const tabSurface = scheme === "dark" ? "rgba(255,255,255,0.06)" : palette.focus;
  const tabs = [
    { key: "Give", label: "Give" },
    { key: "ChurchLife", label: "Church" },
    { key: "Projects", label: "Projects" },
    ...(showPastorTab ? [{ key: "PastorHome", label: "Pastor" }] : []),
    { key: "Profile", label: "Profile" },
  ];

  useEffect(() => {
    void refreshUnreadNotificationCount?.();
    const unsubscribe = navigation?.addListener?.("focus", () => {
      void refreshUnreadNotificationCount?.();
    });
    return unsubscribe;
  }, [navigation, refreshUnreadNotificationCount]);

  return (
    <View
      style={{
        flexDirection: "row",
        gap: spacing.xs,
        backgroundColor: palette.card,
        borderRadius: radius.lg + 8,
        padding: spacing.sm,
        borderWidth: 1,
        borderColor: palette.border,
      }}
    >
      {tabs.map((tab) => {
        const active = tab.key === activeTab;
        return (
          <Pressable
            key={tab.key}
            onPress={() => {
              switchMemberRootTab(navigation, tab.key, activeTab);
            }}
            style={({ pressed }) => ({
              flex: 1,
              alignItems: "center",
              justifyContent: "center",
              gap: 4,
              paddingVertical: spacing.sm,
              paddingHorizontal: spacing.xs,
              borderRadius: radius.md,
              backgroundColor: active ? tabSurface : "transparent",
              opacity: pressed ? 0.86 : 1,
            })}
          >
            <View style={{ position: "relative", alignItems: "center", justifyContent: "center" }}>
              <MemberTabIcon tabKey={tab.key} color={active ? palette.primary : inactiveColor} />
              {tab.key === "Notifications" && Number(unreadNotificationCount || 0) > 0 ? (
                <View
                  style={{
                    position: "absolute",
                    top: -2,
                    right: -6,
                    width: 8,
                    height: 8,
                    borderRadius: 999,
                    backgroundColor: palette.primary,
                    borderWidth: 1.5,
                    borderColor: palette.card,
                  }}
                />
              ) : null}
            </View>
            <Text
              style={{
                color: active ? palette.primary : inactiveColor,
                fontFamily: fonts.bodyMedium || fonts.body,
                fontSize: 11,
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

function MemberTabsNavigator({ navigation }) {
  const { profile, token } = useContext(AuthContext);
  const showPastorTab = token ? (!profile ? true : hasPastorDashboardAccess(profile)) : false;

  useEffect(() => {
    if (Platform.OS !== "android") return undefined;
    const subscription = BackHandler.addEventListener("hardwareBackPress", () => {
      if (!navigation?.isFocused?.()) return false;
      const state = navigation.getState?.();
      const routes = Array.isArray(state?.routes) ? state.routes : [];
      const currentRoute = routes[Number.isInteger(state?.index) ? state.index : 0];
      const history = Array.isArray(state?.history) ? state.history : [];
      const previousEntry = [...history]
        .reverse()
        .find((entry) => entry?.type === "route" && entry?.key && entry.key !== currentRoute?.key);
      const previousRoute = previousEntry ? routes.find((route) => route.key === previousEntry.key) : null;

      if (previousRoute?.name && previousRoute.name !== currentRoute?.name) {
        navigation.navigate(previousRoute.name);
        return true;
      }

      if (currentRoute?.name && currentRoute.name !== "Give") {
        navigation.navigate("Give");
        return true;
      }

      return false;
    });
    return () => subscription.remove();
  }, [navigation]);

  return (
    <Tab.Navigator
      initialRouteName="Give"
      backBehavior="history"
      detachInactiveScreens={false}
      screenOptions={{
        headerShown: false,
        lazy: false,
        freezeOnBlur: true,
        unmountOnBlur: false,
      }}
      tabBar={() => null}
    >
      <Tab.Screen name="Give" component={GiveScreen} initialParams={{ __memberTabs: true }} />
      <Tab.Screen name="ChurchLife" component={ChurchLifeScreen} initialParams={{ __memberTabs: true }} />
      <Tab.Screen name="Projects" component={ProjectsScreen} initialParams={{ __memberTabs: true }} />
      <Tab.Screen name="Notifications" component={NotificationsScreen} initialParams={{ __memberTabs: true }} />
      {showPastorTab ? <Tab.Screen name="PastorHome" component={PastorHomeScreen} initialParams={{ __memberTabs: true }} /> : null}
      <Tab.Screen name="Profile" component={ProfileScreen} initialParams={{ __memberTabs: true }} />
    </Tab.Navigator>
  );
}

function BootScreen() {
  const heroOpacity = useRef(new Animated.Value(0)).current;
  const heroScale = useRef(new Animated.Value(0.9)).current;
  const loadingProgress = useRef(new Animated.Value(0)).current;

  useEffect(() => {
    Animated.parallel([
      Animated.timing(heroOpacity, {
        toValue: 1,
        duration: 520,
        easing: Easing.out(Easing.cubic),
        useNativeDriver: true,
      }),
      Animated.timing(heroScale, {
        toValue: 1,
        duration: 640,
        easing: Easing.out(Easing.back(1.15)),
        useNativeDriver: true,
      }),
    ]).start();

    const loop = Animated.loop(
      Animated.sequence([
        Animated.timing(loadingProgress, {
          toValue: 1,
          duration: 1100,
          easing: Easing.inOut(Easing.cubic),
          useNativeDriver: false,
        }),
        Animated.delay(160),
        Animated.timing(loadingProgress, {
          toValue: 0,
          duration: 1,
          useNativeDriver: false,
        }),
      ])
    );

    loop.start();
    return () => {
      loop.stop();
    };
  }, [heroOpacity, heroScale, loadingProgress]);

  const lineWidth = loadingProgress.interpolate({
    inputRange: [0, 1],
    outputRange: ["0%", "100%"],
  });

  return (
    <View style={{ flex: 1, alignItems: "center", justifyContent: "center", backgroundColor: "#FFFFFF" }}>
      <Animated.View
        style={{
          opacity: heroOpacity,
          transform: [{ scale: heroScale }],
          alignItems: "center",
          justifyContent: "center",
              width: 310,
              height: 245,
            }}
          >
            <Image
              source={require("./assets/churpay-logo.png")}
              style={{ width: 260, height: 72 }}
              resizeMode="contain"
              accessible
              accessibilityRole="image"
              accessibilityLabel="ChurPay"
            />
        <View
          style={{
            position: "absolute",
            left: 42,
            right: 42,
            bottom: 0,
            gap: 10,
          }}
        >
          <View
            style={{
              height: 4,
              borderRadius: 999,
              overflow: "hidden",
              backgroundColor: "rgba(10,10,10,0.08)",
            }}
          >
            <Animated.View
              style={{
                width: lineWidth,
                height: "100%",
                borderRadius: 999,
                backgroundColor: Brand.colors.light.primary,
              }}
            />
          </View>
          <RNText
            style={{
              color: "rgba(10,10,10,0.54)",
              fontSize: 13,
              textAlign: "center",
              fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
            }}
          >
            Loading ChurPay
          </RNText>
        </View>
      </Animated.View>
    </View>
  );
}

function AuthProvider({ children }) {
  const [token, setTokenState] = useState(null);
  const [profile, setProfileState] = useState(null);
  const profileRef = useRef(null);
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
  const [unreadNotificationCount, setUnreadNotificationCount] = useState(0);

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

  useEffect(() => {
    profileRef.current = profile;
  }, [profile]);

  useEffect(() => {
    setAuthFailureHandler(async (ctx) => {
      if (__DEV__) console.log("[auth] session cleared by authFailureHandler", ctx?.status, ctx?.path);
      await saveCachedProfile(null);
      setTokenState(null);
      setProfile(null);
      setPushRegistrationStatus("idle");
      setPushRegistrationMessage("Your session expired. Please sign in again.");
      setPushActiveTokenCount(0);
      setPushLastSeenAt(null);
    });
    return () => {
      setAuthFailureHandler(null);
    };
  }, [saveCachedProfile]);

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
    void saveCachedProfile(profile);
  }, [profile, saveCachedProfile]);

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
    const next = preserveKnownProfilePhoto(res?.member || res?.profile || res || null, profileRef.current);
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
        if (__DEV__) console.log("[boot] start");
        await withTimeout(
          (async () => {
            const stored = await safe(loadSessionToken({ authenticateBiometric: false }));
            if (__DEV__) console.log("[boot] token loaded", !!stored);
      if (stored) {
        setTokenState(stored);

              // Load a cached profile immediately for offline/slow-network boots.
              const cached = await loadCachedProfile();
              if (cached && !cancelled) setProfile(cached);

              try {
                const profileRes = await withTimeout(getProfile(), 4000);
                const next = preserveKnownProfilePhoto(
                  profileRes?.member || profileRes?.profile || profileRes || null,
                  cached || profileRef.current
                );
                if (next && !cancelled) {
                  setProfile(next);
                  await saveCachedProfile(next);
                }
              } catch (err) {
                const status = Number(err?.status || 0);
                // Clear only when token is truly invalid/expired.
                if (status === 401) {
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
        if (__DEV__) console.log("[boot] non-fatal", err?.message || err);
      } finally {
        if (!cancelled) {
          if (__DEV__) console.log("[boot] done");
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
        if (__DEV__) console.log("[push] push notifications unavailable in this runtime; skipping push registration");
        setPushRegistrationStatus("unsupported");
        setPushRegistrationMessage("Push notifications are not available in Expo Go. Use a development build to test them.");
        return;
      }

      const { Notifications, Constants } = mods;
      await ensureAndroidNotificationChannel(Notifications);
      await ensureServiceNotificationCategory(Notifications);

      // Foreground behavior: show alerts. Keep this lightweight and non-blocking.
      try {
        Notifications.setNotificationHandler({
          handleNotification: async () => ({
            shouldShowAlert: true,
            shouldPlaySound: true,
            shouldSetBadge: false,
          }),
        });
      } catch (_err) { /* best-effort: some SDK versions throw if handler is set after initialization */ }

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
          if (__DEV__) {
            console.log("[push] continuing registration on Android without runtime notification permission requirement");
          }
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
        if (__DEV__) console.log("[push] register ok", { platform: Platform.OS, hasToken: true, hasDeviceId: !!deviceId });
      } catch (err) {
        const normalizedError = describePushRegistrationError(err);
        if (__DEV__) console.log("[push] registration failed", normalizedError);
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

  const refreshUnreadNotificationCount = useCallback(async () => {
    if (!token) {
      setUnreadNotificationCount(0);
      return 0;
    }
    try {
      const res = await getUnreadNotificationCount();
      const nextCount = Number(res?.count || 0);
      setUnreadNotificationCount(nextCount);
      return nextCount;
    } catch (_err) {
      return 0;
    }
  }, [token]);

  useEffect(() => {
    if (!token) {
      setUnreadNotificationCount(0);
      return;
    }
    void refreshUnreadNotificationCount();
    const interval = setInterval(() => {
      void refreshUnreadNotificationCount();
    }, 60000);
    return () => clearInterval(interval);
  }, [refreshUnreadNotificationCount, token]);

  const setSession = useCallback(
    async (data) => {
      if (data?.token) {
        const authProfile = preserveKnownProfilePhoto(data?.member || data?.profile || null, profileRef.current);
        if (authProfile && !isBiometricEligibleProfile(authProfile)) {
          await safe(disableBiometricUnlockForSharedDevice());
        }
        await setSessionToken(data.token);
        setTokenState(data.token);
        // Mark a recent login so the auth-failure handler ignores transient 401s that fire
        // in the window immediately after sign-in (home-screen API calls that
        // start before the token is fully propagated, or server-side hiccups).
        markRecentLogin();
        // Optimistic profile from auth response, then hydrate from /auth/me so churchName is present.
        if (data?.member) {
          const memberProfile = preserveKnownProfilePhoto(data.member, profileRef.current);
          setProfile(memberProfile);
          await saveCachedProfile(memberProfile);
        } else if (data?.profile) {
          const authResponseProfile = preserveKnownProfilePhoto(data.profile, profileRef.current);
          setProfile(authResponseProfile);
          await saveCachedProfile(authResponseProfile);
        }

        // Non-blocking "best effort" refresh; keep app usable even if offline.
        // Suspend the auth failure handler so a transient 401 on /auth/me cannot undo
        // a login that just succeeded — the token is valid, the profile refresh is best-effort.
        // try/finally guarantees the suspension is always lifted even if getProfile throws.
        suspendAuthFailureHandler();
        let fresh = null;
        try {
          fresh = await safe(getProfile());
        } finally {
          resumeAuthFailureHandler();
        }
        const refreshedProfile = preserveKnownProfilePhoto(
          fresh?.member || fresh?.profile || fresh || null,
          authProfile || profileRef.current
        );
        const next = shouldPreservePrivilegedSessionProfile(authProfile, refreshedProfile) ? authProfile : refreshedProfile;
        if (next) {
          setProfile(next);
          await saveCachedProfile(next);
        }
        await safe(refreshUnreadNotificationCount());
      } else {
        await setSessionToken(null);
        await saveCachedProfile(null);
        setTokenState(null);
        setProfile(null);
        setUnreadNotificationCount(0);
      }
    },
    [refreshProfile, refreshUnreadNotificationCount, saveCachedProfile]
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
    setUnreadNotificationCount(0);
  }, [saveCachedProfile]);

  const updateNotificationsEnabled = useCallback(async (enabled) => {
    const next = !!enabled;

    if (next) {
      const mods = await loadNotificationModules();
      if (!mods?.Notifications) {
        if (__DEV__) console.log("[push] push notifications unavailable in this runtime; cannot enable notifications");
        await apiSetNotificationsEnabled(true);
        setNotificationsEnabledState(true);
        setPushRegistrationStatus("unsupported");
        setPushRegistrationMessage("Push notifications are not available in Expo Go. Use a development build to test them.");
        return true;
      }

      const { Notifications, Constants } = mods;
      await ensureAndroidNotificationChannel(Notifications);
      await ensureServiceNotificationCategory(Notifications);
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
        if (__DEV__) console.log("[push] enabling notifications on Android without runtime permission requirement");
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
        if (__DEV__) console.log("[push] token registration pending", normalizedError);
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
      unreadNotificationCount,
      refreshUnreadNotificationCount,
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
      unreadNotificationCount,
      refreshUnreadNotificationCount,
    ]
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

function WelcomeScreen({ navigation }) {
  const { token, profile, booting } = useContext(AuthContext);
  const sessionToken = token || getToken();

  const continueFlow = () => {
    if (booting) return;
    if (sessionToken && !profile) return;
    if (sessionToken && isStaffRole(profile?.role, profile)) {
      return navigation.replace(resolveStaffHomeRoute(profile));
    }
    if (sessionToken && hasChurchMembership(profile)) return navigation.replace(resolveMemberHomeRoute(profile));
    if (sessionToken) return navigation.replace("JoinChurch");
    return navigation.replace("Login");
  };

  useEffect(() => {
    continueFlow();
  }, [booting, sessionToken, profile]);

  return (
    <BootScreen />
  );
}

function MemberTabRedirectScreen({ navigation, route }) {
  useEffect(() => {
    const params = route?.params || undefined;
    const target = String(route?.name || "").trim();
    if (!MEMBER_ROOT_TABS.has(target)) return;
    const timeoutId = setTimeout(() => {
      navigation.replace("MemberTabs", { screen: target, params });
    }, 0);
    return () => clearTimeout(timeoutId);
  }, [navigation, route?.name, route?.params]);

  return <BootScreen />;
}

function LoginScreen({ navigation, route }) {
  const { spacing, palette, typography } = useTheme();
  const { width: viewportWidth } = useWindowDimensions();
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
  const biometricAutoPromptedRef = useRef(false);

  const toFriendlyLoginError = useCallback((errorLike) => {
    const rawMessage = String(errorLike?.message || errorLike?.data?.error || "").trim();
    const normalized = rawMessage.toLowerCase();
    const status = Number(errorLike?.status || 0);
    if (!normalized) return "Could not sign in right now. Please try again.";
    if (
      status === 401 ||
      normalized.includes("invalid credential") ||
      normalized.includes("invalid login") ||
      normalized.includes("login details") ||
      normalized.includes("invalid password") ||
      normalized.includes("incorrect password")
    ) {
      return "Email or password is incorrect. Try again or reset your password.";
    }
    if (normalized.includes("invalid email") || normalized.includes("user not found") || normalized.includes("account not found")) {
      return "Email or password is incorrect. Try again or reset your password.";
    }
    if (
      normalized.includes("request timed out") ||
      normalized.includes("connection timeout") ||
      normalized.includes("connection terminated") ||
      normalized.includes("network")
    ) {
      return "We could not reach ChurPay right now. Check your connection and try again.";
    }
    if (normalized.includes("too many requests")) {
      return "Too many sign-in attempts. Please wait a moment and try again.";
    }
    if (normalized.includes("unauthorized")) {
      return "Your session has expired. Please sign in again.";
    }
    return rawMessage;
  }, []);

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
      await promptEnableBiometricsIfAvailable(nextMember);
      if (isStaffRole(nextMember?.role, nextMember)) {
        // For staff, the navKey changes from "auth" → "admin" when setSession sets the token,
        // which remounts Stack.Navigator with the correct initialRouteName automatically.
        // Calling navigation.replace() here races with that remount and causes the
        // "screen removed natively but not from JS state" error. Let the navKey system handle it.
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
      setError(toFriendlyLoginError(e));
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

  const onBiometricUnlock = useCallback(async ({ silentFallback = false } = {}) => {
    try {
      setBiometricUnlocking(true);
      setError("");
      const token = await loadSessionToken();
      if (!token) {
        if (silentFallback) return;
        throw new Error("No saved biometric session found. Sign in once with password, then enable biometric unlock in Profile.");
      }
      let me = null;
      try {
        suspendAuthFailureHandler();
        me = await getProfile();
      } catch (profileErr) {
        const status = Number(profileErr?.status || 0);
        if (status === 401) {
          await new Promise((resolve) => setTimeout(resolve, 350));
          try {
            me = await getProfile();
          } catch (_retryErr) {
            throw new Error("Biometric session expired. Sign in once to re-enable.");
          }
        } else {
          throw profileErr;
        }
      } finally {
        resumeAuthFailureHandler();
      }
      const member = normalizeProfileOrganizationAliases(me?.member || me?.profile || me || null);
      if (!isBiometricEligibleProfile(member)) {
        await safe(disableBiometricUnlockForSharedDevice());
        if (silentFallback) return;
        throw new Error("Biometric unlock is only available for member and pastor accounts on this device.");
      }
      await completeSignIn({ token, member });
    } catch (e) {
      const message = String(e?.message || "").trim();
      const normalized = message.toLowerCase();
      const isCancelled = normalized.includes("cancel");
      const isTransient =
        normalized.includes("network") ||
        normalized.includes("request timed out") ||
        normalized.includes("connection") ||
        normalized.includes("could not reach");
      if (silentFallback && isCancelled) return;
      setError(
        isTransient
          ? "We could not verify your biometric session right now. Try again when your connection is stable."
          : message || "Biometric unlock failed"
      );
    } finally {
      setBiometricUnlocking(false);
    }
  }, [completeSignIn]);

  useEffect(() => {
    if (!biometricReady || biometricAutoPromptedRef.current || biometricUnlocking || loading || googleLoading || adminTwoFactor?.challengeId) return;
    biometricAutoPromptedRef.current = true;
    const timer = setTimeout(() => {
      void onBiometricUnlock({ silentFallback: true });
    }, 250);
    return () => clearTimeout(timer);
  }, [adminTwoFactor?.challengeId, biometricReady, biometricUnlocking, googleLoading, loading, onBiometricUnlock]);

  const onForgotPassword = () => {
    navigation.navigate("PasswordReset", { identifier });
  };

  const authMaxWidth = viewportWidth >= 1024 ? 460 : viewportWidth >= 768 ? 420 : 360;
  const authBlockGap = viewportWidth >= 768 ? 18 : 14;
  const authHeadingTopGap = viewportWidth >= 768 ? 34 : 28;
  const authActionsTopGap = viewportWidth >= 768 ? 18 : 14;

  const closeAdminOtp = () => {
    setAdminTwoFactor(null);
    setAdminOtp("");
    setAdminOtpError("");
    setAdminOtpLoading(false);
  };

  const resendAdminOtp = async () => {
    try {
      const challengeId = adminTwoFactor?.challengeId;
      if (!challengeId) throw new Error("Missing sign-in challenge. Please try again.");
      setAdminOtpLoading(true);
      setAdminOtpError("");
      const data = await resendAdminTwoFactor({ challengeId });
      if (data?.requiresTwoFactor && data?.twoFactor?.challengeId) {
        setAdminTwoFactor(data.twoFactor);
        setAdminOtp("");
        return;
      }
      throw new Error("Could not resend verification code. Please try signing in again.");
    } catch (e) {
      setAdminOtpError(toFriendlyLoginError(e));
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
      setAdminOtpError(toFriendlyLoginError(e));
    } finally {
      setAdminOtpLoading(false);
    }
  };

  return (
    <Screen
      disableScroll
      horizontalPadding={16}
      verticalPadding={22}
      sectionGap={0}
      maxWidth={authMaxWidth}
      contentContainerStyle={{
        flex: 1,
        paddingBottom: 26,
        gap: 0,
      }}
    >
      <View style={{ flex: 1, justifyContent: "center" }}>
        <View style={{ gap: authBlockGap }}>
          <BrandHeader showLogo auth surfaceColor={palette.background} />
          <View style={{ gap: 12, marginTop: authHeadingTopGap }}>
            <View style={{ marginBottom: 2 }}>
              <AuthHeading title="Sign in" subtitle="Welcome back to your church." align="center" />
            </View>
            <View style={{ gap: 12 }}>
              <AuthField
                label="Email"
                value={identifier}
                onChangeText={setIdentifier}
                placeholder="you@church.org"
                keyboardType="email-address"
              />
              <AuthField
                label="Password"
                value={password}
                onChangeText={setPassword}
                placeholder="Your password"
                secureTextEntry
                showPasswordToggle
              />
            </View>
          </View>
          <ErrorBanner message={error} />
          <View style={{ gap: 10, marginTop: authActionsTopGap }}>
            <AuthActionButton
              label={loading ? "Signing in..." : "Sign in"}
              onPress={onSubmit}
              disabled={!identifier || !password || loading || googleLoading || biometricUnlocking}
            />
            <AuthGoogleButton
              label={googleLoading ? "Opening Google..." : "Sign in with Google"}
              onPress={onGoogleSubmit}
              disabled={loading || googleLoading || biometricUnlocking}
              loading={googleLoading}
            />
            <AuthActionButton
              label="Create account"
              variant="secondary"
              onPress={() => navigation.navigate("Register")}
              disabled={loading || googleLoading || biometricUnlocking}
            />
            <AuthLink label="Forgot password?" onPress={onForgotPassword} />
          </View>
        </View>
      </View>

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
  const { width: viewportWidth } = useWindowDimensions();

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

  const authMaxWidth = viewportWidth >= 1024 ? 460 : viewportWidth >= 768 ? 420 : 360;
  const authBlockGap = viewportWidth >= 768 ? 18 : 14;
  const authActionsTopGap = viewportWidth >= 768 ? 18 : 14;

  return (
    <Screen
      disableScroll={step === "request"}
      horizontalPadding={16}
      verticalPadding={step === "request" ? 22 : 14}
      sectionGap={step === "request" ? 0 : 10}
      maxWidth={authMaxWidth}
      contentContainerStyle={{
        flex: 1,
        paddingBottom: step === "request" ? 26 : 14,
        gap: step === "request" ? 0 : 10,
      }}
    >
      {step === "request" ? (
        <View style={{ flex: 1, justifyContent: "center" }}>
          <View style={{ gap: authBlockGap }}>
            <BrandHeader showLogo auth surfaceColor={palette.background} />
            <View style={{ marginBottom: 2 }}>
              <AuthHeading
                title="Forgot password"
                subtitle="We’ll email you a code to reset your password."
              />
            </View>
            <View style={{ gap: 12 }}>
              <AuthField
                label="Email"
                value={identifier}
                onChangeText={setIdentifier}
                placeholder="you@church.org"
                editable={!loading}
                keyboardType="email-address"
              />
            </View>
            <ErrorBanner message={error} />
            <View style={{ gap: 10, marginTop: authActionsTopGap }}>
              <AuthActionButton label={loading ? "Sending..." : "Send reset code"} onPress={onRequest} disabled={!identifier || loading} />
              <AuthActionButton label="Back to sign in" variant="secondary" onPress={() => navigation.replace("Login")} />
            </View>
          </View>
        </View>
      ) : (
        <View style={{ gap: 10 }}>
          <BrandHeader showLogo auth surfaceColor={palette.background} />
          <View style={{ marginBottom: 2 }}>
            <AuthHeading
              title="Reset password"
              subtitle="Enter the code from your email and choose a new password."
            />
          </View>

          <View style={{ gap: 12 }}>
            <AuthField
              label="Email"
              value={identifier}
              onChangeText={setIdentifier}
              placeholder="you@church.org"
              editable={!loading}
              keyboardType="email-address"
            />
            <AuthField
              label="Reset code"
              value={code}
              onChangeText={setCode}
              placeholder="6-digit code"
              editable={!loading}
              keyboardType="number-pad"
            />
            <AuthField
              label="New password"
              value={newPassword}
              onChangeText={setNewPassword}
              placeholder="Enter a new password"
              secureTextEntry
              showPasswordToggle
              editable={!loading}
            />
            <AuthField
              label="Confirm new password"
              value={newPasswordConfirm}
              onChangeText={setNewPasswordConfirm}
              placeholder="Confirm your new password"
              secureTextEntry
              showPasswordToggle
              editable={!loading}
            />
            <AuthLink
              label={loading ? "Resend disabled..." : "Resend code"}
              align="left"
              onPress={onRequest}
              disabled={loading || !identifier}
            />
          </View>

          {status ? (
            <Card style={{ backgroundColor: palette.focus, borderColor: palette.border, padding: spacing.md }}>
              <Text style={{ color: palette.muted }}>{status}</Text>
            </Card>
          ) : null}

          <ErrorBanner message={error} />
          <View style={{ gap: 10 }}>
            <AuthActionButton
              label={loading ? "Updating..." : "Reset password"}
              onPress={onConfirm}
              disabled={!identifier || !code || !newPassword || !newPasswordConfirm || loading}
            />
            <AuthActionButton label="Back to sign in" variant="secondary" onPress={() => navigation.replace("Login")} />
          </View>
        </View>
      )}
    </Screen>
  );
}

function RegisterScreen({ navigation, route }) {
  const { spacing, palette, typography } = useTheme();
  const { setSession, setProfile, refreshProfile } = useContext(AuthContext);
  const registerScrollRef = useRef(null);
  const [registerStep, setRegisterStep] = useState(1);
  const [fullName, setFullName] = useState("");
  const [profilePhotoDataUrl, setProfilePhotoDataUrl] = useState("");
  const [birthDate, setBirthDate] = useState("");
  const [phone, setPhone] = useState("");
  const [email, setEmail] = useState("");
  const [emailConfirm, setEmailConfirm] = useState("");
  const [password, setPassword] = useState("");
  const [passwordConfirm, setPasswordConfirm] = useState("");
  const [joinCode, setJoinCode] = useState("");
  const [churchQuery, setChurchQuery] = useState("");
  const [churchMatches, setChurchMatches] = useState([]);
  const [churchSearching, setChurchSearching] = useState(false);
  const [selectedRegisterChurch, setSelectedRegisterChurch] = useState(null);
  const [addressLine1, setAddressLine1] = useState("");
  const [suburb, setSuburb] = useState("");
  const [city, setCity] = useState("");
  const [province, setProvince] = useState("");
  const [postalCode, setPostalCode] = useState("");
  const [country, setCountry] = useState("");
  const [emergencyContactName, setEmergencyContactName] = useState("");
  const [emergencyContactPhone, setEmergencyContactPhone] = useState("");
  const [emergencyContactRelation, setEmergencyContactRelation] = useState("");
  const [whatsappNumber, setWhatsappNumber] = useState("");
  const [alternatePhone, setAlternatePhone] = useState("");
  const [occupation, setOccupation] = useState("");
  const [baptismStatus, setBaptismStatus] = useState("UNKNOWN");
  const [acceptTerms, setAcceptTerms] = useState(false);
  const [acceptCookies, setAcceptCookies] = useState(false);
  const [loading, setLoading] = useState(false);
  const [googleLoading, setGoogleLoading] = useState(false);
  const [profilePhotoLoading, setProfilePhotoLoading] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    const bootstrap = route?.params?.googleBootstrap === true;
    const prefillEmail = String(route?.params?.email || "").trim();
    if (bootstrap && prefillEmail) {
      setEmail(prefillEmail);
      setEmailConfirm(prefillEmail);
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

  const normalizedEmailInput = String(email || "").trim().toLowerCase();
  const normalizedEmailConfirmInput = String(emailConfirm || "").trim().toLowerCase();
  const normalizedPhoneInput = normalizeMemberPhone(phone);
  const normalizedBirthDateInput = normalizeBirthDateInput(birthDate);
  const passwordStrength = useMemo(() => {
    const value = String(password || "");
    if (!value) return 0;
    let score = 0;
    if (value.length >= 8) score += 1;
    if (/[A-Z]/.test(value) && /[a-z]/.test(value)) score += 1;
    if (/\d/.test(value)) score += 1;
    if (/[^A-Za-z0-9]/.test(value)) score += 1;
    return Math.max(0, Math.min(4, score));
  }, [password]);
  const passwordStrengthLabel = ["Too weak", "Weak", "Fair", "Good", "Strong"][passwordStrength];
  const passwordMismatch =
    !!String(password || "") &&
    !!String(passwordConfirm || "") &&
    String(password || "") !== String(passwordConfirm || "");
  const accountStepReady =
    String(fullName || "").trim().length > 0 &&
    normalizedEmailInput.length > 0 &&
    isValidMemberEmail(normalizedEmailInput) &&
    normalizedEmailConfirmInput.length > 0 &&
    normalizedEmailInput === normalizedEmailConfirmInput &&
    isValidMemberPhone(normalizedPhoneInput) &&
    String(password || "").trim().length >= 8 &&
    String(password || "") === String(passwordConfirm || "");
  const detailsStepReady =
    String(joinCode || "").trim().length > 0 &&
    !!normalizedBirthDateInput &&
    acceptTerms &&
    acceptCookies;
  const registerReady = accountStepReady && detailsStepReady;
  const currentStepTitle =
    registerStep === 1
      ? "Account"
      : registerStep === 2
      ? "Church"
      : "Profile";

  const scrollRegisterFieldIntoView = useCallback(
    (key) => {
      const offsets = {
        churchQuery: 190,
        joinCode: 360,
        birthDate: 520,
        addressLine1: 120,
        suburb: 220,
        city: 320,
        province: 420,
        postalCode: 520,
        country: 620,
        emergencyContactName: 720,
        emergencyContactPhone: 820,
        emergencyContactRelation: 920,
        whatsappNumber: 1020,
        alternatePhone: 1120,
        occupation: 1220,
      };
      const offset = offsets[key];
      if (typeof offset !== "number") return;
      requestAnimationFrame(() => {
        setTimeout(() => {
          registerScrollRef.current?.scrollTo?.({
            y: Math.max(0, offset),
            animated: true,
          });
        }, 80);
      });
    },
    []
  );

  const validateRegisterAccountStep = useCallback(() => {
    if (!String(fullName || "").trim()) return "Full name is required.";
    if (!normalizedEmailInput) return "Email is required.";
    if (!isValidMemberEmail(normalizedEmailInput)) return "Enter a valid email address.";
    if (!normalizedEmailConfirmInput) return "Confirm your email address.";
    if (normalizedEmailInput !== normalizedEmailConfirmInput) return "Email and confirm email must match.";
    if (!normalizedPhoneInput) return "Phone is required.";
    if (!isValidMemberPhone(normalizedPhoneInput)) return "Enter a valid phone number.";
    if (String(password || "").trim().length < 8) return "Password must be at least 8 characters.";
    if (String(password || "") !== String(passwordConfirm || "")) return "Password and confirm password must match.";
    return "";
  }, [
    fullName,
    normalizedEmailConfirmInput,
    normalizedEmailInput,
    normalizedPhoneInput,
    password,
    passwordConfirm,
  ]);

  const validateRegisterChurchStep = useCallback(() => {
    if (!String(joinCode || "").trim()) return "Select your church or enter a join code.";
    if (!normalizedBirthDateInput) return "Date of birth is required (DD-MM-YYYY).";
    return "";
  }, [joinCode, normalizedBirthDateInput]);

  const goToNextRegisterStep = () => {
    if (registerStep === 1) {
      const stepError = validateRegisterAccountStep();
      if (stepError) {
        setError(stepError);
        return;
      }
    }
    if (registerStep === 2) {
      const stepError = validateRegisterChurchStep();
      if (stepError) {
        setError(stepError);
        return;
      }
    }
    if (registerStep === 1 && !accountStepReady) {
      setError("Complete your account details first.");
      return;
    }
    setError("");
    setRegisterStep((current) => Math.min(3, current + 1));
  };

  const goToPreviousRegisterStep = () => {
    setError("");
    setRegisterStep((current) => Math.max(1, current - 1));
  };

  const onPickProfilePhoto = async () => {
    try {
      setProfilePhotoLoading(true);
      setError("");
      const nextValue = await pickProfilePhotoDataUrl();
      if (nextValue) setProfilePhotoDataUrl(nextValue);
    } catch (e) {
      setError(e?.message || "Could not load the selected photo.");
    } finally {
      setProfilePhotoLoading(false);
    }
  };

  const buildRegisterPayload = ({ requireManualCredentials = true } = {}) => {
    const normalizedEmail = String(email || "").trim().toLowerCase();
    const requestedJoinCode = String(joinCode || "").trim().toUpperCase();
    const normalizedBirthDate = normalizeBirthDateInput(birthDate);
    const normalizedPhone = normalizeMemberPhone(phone);
    const resolvedFullName = String(fullName || "").trim();
    const normalizedAddressLine1 = String(addressLine1 || "").trim();
    const normalizedSuburb = String(suburb || "").trim();
    const normalizedCity = String(city || "").trim();
    const normalizedProvince = String(province || "").trim();
    const normalizedPostalCode = String(postalCode || "").trim();
    const normalizedCountry = String(country || "").trim();
    const normalizedEmergencyContactName = String(emergencyContactName || "").trim();
    const normalizedEmergencyContactPhone = String(emergencyContactPhone || "").trim();
    const normalizedEmergencyContactRelation = String(emergencyContactRelation || "").trim();
    const normalizedWhatsappNumber = String(whatsappNumber || "").trim();
    const normalizedAlternatePhone = String(alternatePhone || "").trim();
    const normalizedOccupation = String(occupation || "").trim();
    const normalizedBaptismStatus = normalizeBaptismStatus(baptismStatus, "UNKNOWN");

    if (!normalizedEmail) {
      setError("Email is required");
      return null;
    }
    if (!isValidMemberEmail(normalizedEmail)) {
      setError("Enter a valid email address.");
      return null;
    }
    if (!String(password || "").trim()) {
      setError("Password is required");
      return null;
    }
    if (normalizedEmail !== normalizedEmailConfirmInput) {
      setError("Email and confirm email must match.");
      return null;
    }
    if (String(password || "") !== String(passwordConfirm || "")) {
      setError("Password and confirm password must match.");
      return null;
    }
    if (!normalizedPhone) {
      setError("Phone is required");
      return null;
    }
    if (!isValidMemberPhone(normalizedPhone)) {
      setError("Enter a valid phone number.");
      return null;
    }
    if (!resolvedFullName) {
      setError("Full name is required");
      return null;
    }
    if (!requestedJoinCode) {
      setError("Join code is required");
      return null;
    }
    if (!normalizedBirthDate) {
      setError("Date of birth is required (DD-MM-YYYY).");
      return null;
    }
    if (!acceptTerms || !acceptCookies) {
      setError("You must accept the Terms and Privacy to continue.");
      return null;
    }

    return {
      normalizedEmail,
      normalizedBirthDate,
      requestedJoinCode,
      payload: {
        fullName: resolvedFullName,
        dateOfBirth: normalizedBirthDate || undefined,
        phone: normalizedPhone,
        joinCode: requestedJoinCode,
        addressLine1: normalizedAddressLine1 || undefined,
        suburb: normalizedSuburb || undefined,
        city: normalizedCity || undefined,
        province: normalizedProvince || undefined,
        postalCode: normalizedPostalCode || undefined,
        country: normalizedCountry || undefined,
        whatsappNumber: normalizedWhatsappNumber || normalizedPhone || undefined,
        alternatePhone: normalizedAlternatePhone || undefined,
        occupation: normalizedOccupation || undefined,
        baptismStatus: normalizedBaptismStatus || undefined,
        emergencyContactName: normalizedEmergencyContactName || undefined,
        emergencyContactPhone: normalizedEmergencyContactPhone || undefined,
        emergencyContactRelation: normalizedEmergencyContactRelation || undefined,
        profilePhotoDataUrl: profilePhotoDataUrl || undefined,
        acceptTerms: true,
        acceptCookies: true,
      },
    };
  };

  const onSubmit = async () => {
    const registerInput = buildRegisterPayload({ requireManualCredentials: true });
    if (!registerInput) return;

    const { normalizedEmail, requestedJoinCode, payload } = registerInput;

    try {
      setLoading(true);
      setError("");
      const data = await registerMember({
        ...payload,
        email: normalizedEmail,
        emailConfirm: normalizedEmail,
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

      const nextProfile = normalizeProfileOrganizationAliases(data?.member || data?.profile || null);
      await setSession(data);
      await promptEnableBiometricsIfAvailable(nextProfile);
      if (requestedJoinCode) {
        try {
          const res = await joinChurch(requestedJoinCode);
          if (res?.token) await setSession(res);
          else if (res?.member) setProfile((current) => preserveKnownProfilePhoto(res.member, current));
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
    try {
      setGoogleLoading(true);
      setError("");
      const idToken = await requestGoogleIdentityToken();
      const data = await authenticateGoogleMember({
        mode: "register",
        idToken,
        fullName: String(fullName || "").trim() || undefined,
        phone: String(phone || "").trim() || undefined,
        email: normalizedEmailInput || undefined,
        dateOfBirth: normalizeBirthDateInput(birthDate) || undefined,
        joinCode: String(joinCode || "").trim().toUpperCase() || undefined,
        addressLine1: String(addressLine1 || "").trim() || undefined,
        suburb: String(suburb || "").trim() || undefined,
        city: String(city || "").trim() || undefined,
        province: String(province || "").trim() || undefined,
        postalCode: String(postalCode || "").trim() || undefined,
        country: String(country || "").trim() || undefined,
        whatsappNumber: String(whatsappNumber || "").trim() || String(phone || "").trim() || undefined,
        alternatePhone: String(alternatePhone || "").trim() || undefined,
        occupation: String(occupation || "").trim() || undefined,
        baptismStatus: normalizeBaptismStatus(baptismStatus, "UNKNOWN") || undefined,
        emergencyContactName: String(emergencyContactName || "").trim() || undefined,
        emergencyContactPhone: String(emergencyContactPhone || "").trim() || undefined,
        emergencyContactRelation: String(emergencyContactRelation || "").trim() || undefined,
        profilePhotoDataUrl: profilePhotoDataUrl || undefined,
        acceptTerms: acceptTerms || undefined,
        acceptCookies: acceptCookies || undefined,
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
      await promptEnableBiometricsIfAvailable(nextProfile);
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
      scrollViewRef={registerScrollRef}
      horizontalPadding={16}
      verticalPadding={22}
      sectionGap={10}
      maxWidth={360}
      contentContainerStyle={{
        gap: 10,
        paddingBottom: 26,
      }}
    >
      <View style={{ gap: 14 }}>
        <BrandHeader showLogo auth surfaceColor={palette.background} />
        <View style={{ marginBottom: 2 }}>
          <AuthHeading
            title="Create account"
            subtitle="We’ll keep your details safe."
            align="center"
          />
        </View>
        <Card style={{ gap: spacing.sm }}>
          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
            <Text style={{ color: palette.text, fontFamily: Brand.fonts.display, fontSize: typography.h2 }}>
              Step {registerStep} of 3
            </Text>
            <Text style={{ color: palette.primary, fontWeight: "700" }}>{currentStepTitle}</Text>
          </View>
          <View style={{ flexDirection: "row", gap: spacing.xs }}>
            {[1, 2, 3].map((step) => (
              <View
                key={step}
                style={{
                  flex: 1,
                  height: 6,
                  borderRadius: 999,
                  backgroundColor: step <= registerStep ? palette.primary : palette.border,
                }}
              />
            ))}
          </View>
        </Card>
        <ErrorBanner message={error} />
        <View style={{ gap: 12 }}>
          {registerStep === 1 ? (
            <>
              <AuthField label="Full name" value={fullName} onChangeText={setFullName} placeholder="Thabo Mkhize" autoCapitalize="words" />
              <AuthField label="Email" value={email} onChangeText={setEmail} placeholder="thabo@gmail.com" keyboardType="email-address" />
              <AuthField label="Confirm email" value={emailConfirm} onChangeText={setEmailConfirm} placeholder="Repeat your email" keyboardType="email-address" />
              <AuthField label="Phone" value={phone} onChangeText={setPhone} placeholder="063 000 0000" keyboardType="phone-pad" />
              <AuthField
                label="Password"
                value={password}
                onChangeText={setPassword}
                placeholder="Min 8 characters"
                secureTextEntry
                showPasswordToggle
              />
              {password ? (
                <View style={{ gap: spacing.xs }}>
                  <View style={{ flexDirection: "row", gap: spacing.xs }}>
                    {[1, 2, 3, 4].map((index) => {
                      const active = passwordStrength >= index;
                      const fillColor =
                        passwordStrength <= 1
                          ? palette.danger
                          : passwordStrength === 2
                            ? "#E89C1D"
                            : palette.primary;
                      return (
                        <View
                          key={index}
                          style={{
                            flex: 1,
                            height: 6,
                            borderRadius: 999,
                            backgroundColor: active ? fillColor : palette.border,
                          }}
                        />
                      );
                    })}
                  </View>
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>
                    Password strength: {passwordStrengthLabel}
                  </Text>
                </View>
              ) : null}
              <AuthField
                label="Confirm password"
                value={passwordConfirm}
                onChangeText={setPasswordConfirm}
                placeholder="Repeat your password"
                secureTextEntry
                showPasswordToggle
                error={passwordMismatch ? "Passwords do not match." : ""}
              />
            </>
          ) : null}
          {registerStep === 2 ? (
            <>
              <View style={{ gap: 10, alignItems: "center", paddingBottom: 2 }}>
                <ProfilePhotoAvatar profilePhotoDataUrl={profilePhotoDataUrl} fullName={fullName} size={92} />
                <View style={{ gap: 4, alignItems: "center" }}>
                  <Text style={{ color: palette.text, fontFamily: Brand.fonts.display, fontSize: 13, lineHeight: 16 }}>
                    Profile photo
                  </Text>
                </View>
                <View style={{ gap: 8, width: "100%" }}>
                  <AuthActionButton
                    label={profilePhotoLoading ? "Opening photos..." : profilePhotoDataUrl ? "Change photo" : "Add photo"}
                    onPress={onPickProfilePhoto}
                    disabled={profilePhotoLoading || loading || googleLoading}
                    variant="secondary"
                  />
                  {profilePhotoDataUrl ? (
                    <AuthLink
                      label="Remove photo"
                      onPress={() => setProfilePhotoDataUrl("")}
                      disabled={profilePhotoLoading || loading || googleLoading}
                    />
                  ) : null}
                </View>
              </View>
              <AuthField
                label="Search church name"
                value={churchQuery}
                onChangeText={setChurchQuery}
                placeholder="Start typing your church name..."
                autoCapitalize="words"
                onFocus={() => scrollRegisterFieldIntoView("churchQuery")}
              />
              {churchSearching ? <Text style={{ color: palette.muted, fontSize: typography.small }}>Searching…</Text> : null}
              {churchMatches?.length ? (
                <View style={{ gap: spacing.xs }}>
                  {churchMatches.map((c) => {
                    const churchJoinCode = String(c.joinCode || "").trim().toUpperCase();
                    const isSelected =
                      churchJoinCode &&
                      churchJoinCode === String(selectedRegisterChurch?.joinCode || "").trim().toUpperCase();
                    return (
                    <Pressable
                      key={c.id || c.joinCode || c.name}
                      onPress={() => {
                        setSelectedRegisterChurch(c);
                        setJoinCode(churchJoinCode);
                        setChurchQuery(String(c.name || ""));
                      }}
                      style={{
                        paddingVertical: spacing.sm,
                        paddingHorizontal: spacing.md,
                        borderRadius: 12,
                        borderWidth: 1,
                        borderColor: isSelected ? palette.primary : palette.border,
                        backgroundColor: isSelected ? palette.focus : palette.card,
                      }}
                    >
                      <Text style={{ color: palette.text, fontFamily: Brand.fonts.display, fontSize: 14 }}>{c.name}</Text>
                      <Text style={{ color: palette.muted, marginTop: 2, fontFamily: Brand.fonts.body, fontSize: 12 }}>
                        {churchJoinCode}
                      </Text>
                      {isSelected ? (
                        <Text style={{ color: palette.primary, marginTop: 6, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.body, fontSize: 12 }}>
                          Selected
                        </Text>
                      ) : null}
                    </Pressable>
                  );
                  })}
                </View>
              ) : null}
              <AuthField
                label="Join code"
                value={joinCode}
                onChangeText={(value) => {
                  const nextValue = String(value || "").toUpperCase();
                  setJoinCode(nextValue);
                  if (selectedRegisterChurch && String(selectedRegisterChurch?.joinCode || "").trim().toUpperCase() !== nextValue.trim()) {
                    setSelectedRegisterChurch(null);
                  }
                }}
                placeholder="GCCOC-1234"
                autoCapitalize="characters"
                onFocus={() => scrollRegisterFieldIntoView("joinCode")}
              />
              <AuthField
                label="Date of birth"
                value={birthDate}
                onChangeText={setBirthDate}
                placeholder="DD-MM-YYYY"
                keyboardType="numbers-and-punctuation"
                maxLength={10}
                onFocus={() => scrollRegisterFieldIntoView("birthDate")}
              />
            </>
          ) : null}
          {registerStep === 3 ? (
            <>
              <AuthField
                label="Address line 1"
                value={addressLine1}
                onChangeText={setAddressLine1}
                placeholder="Street address"
                autoCapitalize="words"
                onFocus={() => scrollRegisterFieldIntoView("addressLine1")}
              />
              <AuthField
                label="Suburb"
                value={suburb}
                onChangeText={setSuburb}
                placeholder="Suburb"
                autoCapitalize="words"
                onFocus={() => scrollRegisterFieldIntoView("suburb")}
              />
              <AuthField
                label="City"
                value={city}
                onChangeText={setCity}
                placeholder="City"
                autoCapitalize="words"
                onFocus={() => scrollRegisterFieldIntoView("city")}
              />
              <AuthField
                label="Province"
                value={province}
                onChangeText={setProvince}
                placeholder="Province"
                autoCapitalize="words"
                onFocus={() => scrollRegisterFieldIntoView("province")}
              />
              <AuthField
                label="Postal code"
                value={postalCode}
                onChangeText={setPostalCode}
                placeholder="Postal code"
                keyboardType="numbers-and-punctuation"
                onFocus={() => scrollRegisterFieldIntoView("postalCode")}
              />
              <AuthField
                label="Country"
                value={country}
                onChangeText={setCountry}
                placeholder="e.g. South Africa"
                autoCapitalize="words"
                onFocus={() => scrollRegisterFieldIntoView("country")}
              />
              <AuthField
                label="Emergency contact name"
                value={emergencyContactName}
                onChangeText={setEmergencyContactName}
                placeholder="e.g. Nomusa Dlamini"
                autoCapitalize="words"
                onFocus={() => scrollRegisterFieldIntoView("emergencyContactName")}
              />
              <AuthField
                label="Emergency contact phone"
                value={emergencyContactPhone}
                onChangeText={setEmergencyContactPhone}
                placeholder="e.g. 0712345678"
                keyboardType="phone-pad"
                onFocus={() => scrollRegisterFieldIntoView("emergencyContactPhone")}
              />
              <AuthField
                label="Emergency contact relationship"
                value={emergencyContactRelation}
                onChangeText={setEmergencyContactRelation}
                placeholder="e.g. Sister"
                autoCapitalize="words"
                onFocus={() => scrollRegisterFieldIntoView("emergencyContactRelation")}
              />
              <AuthField
                label="WhatsApp number"
                value={whatsappNumber}
                onChangeText={setWhatsappNumber}
                placeholder="Defaults to mobile number if empty"
                keyboardType="phone-pad"
                onFocus={() => scrollRegisterFieldIntoView("whatsappNumber")}
              />
              <AuthField
                label="Alternate phone"
                value={alternatePhone}
                onChangeText={setAlternatePhone}
                placeholder="Optional"
                keyboardType="phone-pad"
                onFocus={() => scrollRegisterFieldIntoView("alternatePhone")}
              />
              <AuthField
                label="Occupation"
                value={occupation}
                onChangeText={setOccupation}
                placeholder="e.g. Teacher"
                autoCapitalize="words"
                onFocus={() => scrollRegisterFieldIntoView("occupation")}
              />
              <View style={{ gap: spacing.xs }}>
                <Text style={{ color: palette.muted, fontSize: typography.small, fontWeight: "700" }}>
                  Have you been baptized?
                </Text>
                <ChoicePillRow
                  options={BAPTISM_STATUS_OPTIONS}
                  value={baptismStatus}
                  onChange={(next) => setBaptismStatus(normalizeBaptismStatus(next, "UNKNOWN"))}
                />
              </View>
            </>
          ) : null}
        </View>
      </View>
      {registerStep === 3 ? (
      <Card style={{ gap: spacing.sm }}>
        <Text style={{ color: palette.text, fontFamily: Brand.fonts.display, fontSize: typography.h2 }}>Terms & Privacy</Text>
        <Pressable
          onPress={() => Linking.openURL("https://churpay.com/legal/terms")}
          style={({ pressed }) => ({
            paddingVertical: spacing.sm,
            opacity: pressed ? 0.7 : 1,
          })}
        >
          <Text style={{ color: palette.primary, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body }}>View Terms and Conditions</Text>
        </Pressable>
        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
          <Text style={{ color: palette.text, flex: 1, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body }}>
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
          <Text style={{ color: palette.primary, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body }}>View Privacy Policy</Text>
        </Pressable>
        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
          <Text style={{ color: palette.text, flex: 1, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body }}>
            I agree to cookie consent and the Privacy Policy
          </Text>
          <Switch value={acceptCookies} onValueChange={(value) => setAcceptCookies(!!value)} />
        </View>
      </Card>
      ) : null}
      <View style={{ gap: 10 }}>
        {registerStep < 3 ? (
          <AuthActionButton
            label="Next"
            onPress={goToNextRegisterStep}
            disabled={
              loading ||
              googleLoading ||
              (registerStep === 1 ? !accountStepReady : !String(joinCode || "").trim())
            }
          />
        ) : (
          <AuthActionButton label={loading ? "Creating..." : "Create account"} onPress={onSubmit} disabled={!registerReady || loading || googleLoading} />
        )}
        {registerStep > 1 ? (
          <AuthActionButton
            label="Back"
            variant="secondary"
            onPress={goToPreviousRegisterStep}
            disabled={loading || googleLoading}
          />
        ) : (
          <AuthGoogleButton
            label={googleLoading ? "Opening Google..." : "Sign up with Google"}
            onPress={onGoogleRegister}
            disabled={loading || googleLoading}
            loading={googleLoading}
          />
        )}
      </View>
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
      const nextProfile = normalizeProfileOrganizationAliases(data?.member || data?.profile || null);
      await setSession(data); // should include token now
      await promptEnableBiometricsIfAvailable(nextProfile);

      const requestedJoinCode = joinCode;
      if (requestedJoinCode) {
        try {
          const res = await joinChurch(requestedJoinCode);
          if (res?.token) await setSession(res);
          else if (res?.member) setProfile((current) => preserveKnownProfilePhoto(res.member, current));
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
    <Screen>
      <BrandHeader showLogo />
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
      <View style={{ gap: spacing.sm }}>
        <PrimaryButton label={loading ? "Verifying..." : "Verify email"} onPress={onVerify} disabled={!code || loading} />
        <PrimaryButton label={resending ? "Resending..." : "Resend code"} variant="secondary" onPress={onResend} disabled={resending || loading} />
        <PrimaryButton label="Back to login" variant="ghost" onPress={() => navigation.replace("Login", { mode: "member" })} />
      </View>

    </Screen>
  );
}

function JoinChurchScreen({ navigation, route }) {
  const { spacing, palette, typography } = useTheme();
  const { profile, refreshProfile, setProfile, setSession, token, booting, logout } = useContext(AuthContext);
  const sessionToken = token || getToken();
  const [joinCode, setJoinCode] = useState("");
  const [churchQuery, setChurchQuery] = useState("");
  const [churchMatches, setChurchMatches] = useState([]);
  const [selectedChurch, setSelectedChurch] = useState(null);
  const [churchSearching, setChurchSearching] = useState(false);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const isSwitchMode = route?.params?.mode === "switch";
  const requireProfileCompletion = route?.params?.requireProfileCompletion === true;

  useEffect(() => {
    const prefill = route?.params?.joinCode;
    if (prefill) {
      setJoinCode(String(prefill).toUpperCase());
      setSelectedChurch(null);
    }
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
    if (booting) return;
    if (!sessionToken) {
      navigation.replace("Login");
      return;
    }
    if (!profile) return;
    if (isStaffRole(profile?.role, profile) && !isSwitchMode) {
      navigation.replace(resolveStaffHomeRoute(profile));
      return;
    }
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
      navigation.replace(resolveMemberHomeRoute(profile));
    }
  }, [
    isSwitchMode,
    navigation,
    profile,
    profile?.organizationId || profile?.churchId,
    profile?.role,
    requireProfileCompletion,
    route?.params?.profileCompletionSource,
    sessionToken,
    booting,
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
      const responseProfile = normalizeProfileOrganizationAliases(res?.member || res?.profile || null);
      if (res?.token) {
        await setSession({
          ...res,
          member: responseProfile || res?.member || null,
          profile: responseProfile || res?.profile || null,
        });
      } else if (responseProfile) {
        setProfile((current) => preserveKnownProfilePhoto(responseProfile, current));
      }
      const refreshed = await safe(refreshProfile());
      const nextProfile = normalizeProfileOrganizationAliases(refreshed || responseProfile || profile);
      if (!(nextProfile?.organizationId || nextProfile?.churchId)) {
        throw new Error("Church switch did not apply. Please try again.");
      }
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
  return (
    <Screen footer={<PrimaryButton label={loading ? "Saving..." : isSwitchMode ? "Switch church" : "Join church"} onPress={onSubmit} disabled={!joinCode || loading} />}>
      <BrandHeader showLogo />
      <SectionTitle title={title} />
      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Find your church</Text>
        <TextField
          label="Search church name"
          value={churchQuery}
          onChangeText={setChurchQuery}
          placeholder="Start typing your church name..."
        />
        {churchSearching ? <Text style={{ color: palette.muted, fontSize: typography.small }}>Searching…</Text> : null}
        {churchMatches?.length ? (
          <View style={{ gap: spacing.xs }}>
            {churchMatches.map((c) => {
              const churchJoinCode = String(c.joinCode || "").trim().toUpperCase();
              const isSelected =
                churchJoinCode && churchJoinCode === String(selectedChurch?.joinCode || "").trim().toUpperCase();
              return (
              <Pressable
                key={c.id || c.joinCode || c.name}
                onPress={() => {
                  setJoinCode(churchJoinCode);
                  setChurchQuery(String(c.name || ""));
                  setSelectedChurch(c);
                }}
                style={{
                  paddingVertical: spacing.sm,
                  paddingHorizontal: spacing.md,
                  borderRadius: 12,
                  borderWidth: 1,
                  borderColor: isSelected ? palette.primary : palette.border,
                  backgroundColor: isSelected ? palette.focus : palette.card,
                }}
              >
                <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.sm }}>
                  <View style={{ flex: 1, gap: 2 }}>
                    <Text style={{ color: palette.text, fontWeight: "700" }}>{c.name}</Text>
                    <Text style={{ color: palette.muted }}>{churchJoinCode}</Text>
                  </View>
                  <View
                    style={{
                      paddingVertical: 6,
                      paddingHorizontal: 10,
                      borderRadius: 999,
                      backgroundColor: isSelected ? palette.primary : palette.focus,
                    }}
                  >
                    <Text
                      style={{
                        color: isSelected ? palette.onPrimary : palette.primary,
                        fontSize: typography.small,
                        fontWeight: "700",
                      }}
                    >
                      {isSelected ? "Selected" : "Select"}
                    </Text>
                  </View>
                </View>
              </Pressable>
              );
            })}
          </View>
        ) : null}
        {selectedChurch ? (
          <View
            style={{
              paddingVertical: spacing.sm,
              paddingHorizontal: spacing.md,
              borderRadius: 12,
              borderWidth: 1,
              borderColor: palette.primary,
              backgroundColor: palette.focus,
              gap: 4,
            }}
          >
            <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>Selected church</Text>
            <Text style={{ color: palette.text, fontWeight: "700" }}>{selectedChurch?.name || "Church"}</Text>
            <Text style={{ color: palette.muted }}>{String(selectedChurch?.joinCode || "").trim().toUpperCase()}</Text>
          </View>
        ) : null}
      </Card>
      <Card style={{ gap: spacing.md }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Use join code</Text>
        <TextField
          label="Join code"
          value={joinCode}
          onChangeText={(value) => {
            const nextValue = String(value || "").toUpperCase();
            setJoinCode(nextValue);
            if (
              selectedChurch &&
              String(selectedChurch?.joinCode || "").trim().toUpperCase() !== nextValue.trim()
            ) {
              setSelectedChurch(null);
            }
          }}
          placeholder="e.g. GCCOC-1234"
          autoCapitalize="characters"
        />
      </Card>
      <ErrorBanner message={error} />
    </Screen>
  );
}

function GiveScreen({ navigation, route }) {
  const { spacing, palette, typography, radius, scheme } = useTheme();
  const { profile, token, refreshProfile } = useContext(AuthContext);
  const showMemberTabs = !isKioskMode(profile);
  const activeGivingMode = String(route?.params?.givingMode || "OWN").trim().toUpperCase() === "EXTERNAL" ? "EXTERNAL" : "OWN";
  const [funds, setFunds] = useState([]);
  const [loading, setLoading] = useState(true);
  const [selected, setSelected] = useState(null);
  const [amount, setAmount] = useState("");
  const [titheIncome, setTitheIncome] = useState("");
  const [showTitheCalculator, setShowTitheCalculator] = useState(false);
  const [givingFrequency, setGivingFrequency] = useState("once");
  const [givingComposerOpen, setGivingComposerOpen] = useState(false);
  const [fundPickerOpen, setFundPickerOpen] = useState(false);
  const [givingProfile, setGivingProfile] = useState({
    totalAmount: 0,
    totalCount: 0,
    monthlyAmount: 0,
    monthlyCount: 0,
    pledgedCashAmount: 0,
    pledgedCashCount: 0,
    recurringCount: 0,
    feesAmount: 0,
    paidOutAmount: 0,
    expectedSettlementAmount: 0,
  });
  const [recentGifts, setRecentGifts] = useState([]);
  const [error, setError] = useState("");
  const lastPrefillKeyRef = useRef("");
  const fundSheetRef = useRef(null);
  const routeFundCode = String(route?.params?.fundCode || "").trim().toLowerCase();
  const fundSheetSnapPoints = useMemo(() => ["68%", "90%"], []);
  const memberPalette = palette;
  const churchName =
    profile?.churchName ||
    profile?.organizationName ||
    profile?.church?.name ||
    profile?.organization?.name ||
    "Your church";

  useEffect(() => {
    if (activeGivingMode !== "OWN") return;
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
  }, [activeGivingMode, funds, route?.params?.amount, routeFundCode]);

  const loadFunds = useCallback(async ({ silent = false } = {}) => {
    if (activeGivingMode !== "OWN") return;
    if (!token) {
      navigation.replace("Login");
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
      if (!silent) setLoading(true);
      setError("");
      const [ownFundsRes, txRes] = await Promise.all([
        listFunds(),
        safe(listTransactions({ limit: 100 })),
      ]);
      const nextFunds = sortGivingFunds(ownFundsRes?.funds || []);
      setFunds(nextFunds);
      setSelected((prev) => {
        if (prev && nextFunds.some((f) => f.id === prev.id)) return prev;
        return (
          nextFunds.find((fund) => normalizedFundCode(fund) === "general") ||
          nextFunds.find((fund) => normalizedFundCode(fund) === "tithe") ||
          nextFunds[0] ||
          null
        );
      });

      const now = new Date();
      const monthStart = new Date(now.getFullYear(), now.getMonth(), 1).getTime();
      const transactions = Array.isArray(txRes?.transactions) ? txRes.transactions : [];
      const monthlyRows = transactions.filter((tx) => {
        const createdAt = Date.parse(tx?.createdAt || "");
        return Number.isFinite(createdAt) && createdAt >= monthStart;
      });
      const paidStatuses = new Set(["PAID", "CONFIRMED", "COMPLETED"]);
      const cashPledgeStatuses = new Set(["PREPARED", "RECORDED"]);
      const paidRows = monthlyRows.filter((tx) => paidStatuses.has(String(tx?.status || "").trim().toUpperCase()));
      const recentRows = transactions
        .filter((tx) => paidStatuses.has(String(tx?.status || "").trim().toUpperCase()))
        .slice(0, 3);
      const cashRows = monthlyRows.filter((tx) => {
        const provider = String(tx?.provider || "").trim().toLowerCase();
        const source = String(tx?.paymentSource || tx?.source || "").trim().toUpperCase();
        const status = String(tx?.status || "").trim().toUpperCase();
        return (provider === "cash" || source === "CASH") && cashPledgeStatuses.has(status);
      });
      const feesAmount = roundCurrency(
        monthlyRows.reduce(
          (sum, tx) =>
            sum +
            Number(tx?.platformFeeAmount || 0) +
            Number(tx?.payfastFeeAmount || 0),
          0
        )
      );
      const paidOutAmount = roundCurrency(paidRows.reduce((sum, tx) => sum + Number(tx?.churchNetAmount || tx?.amount || 0), 0));
      const expectedSettlementAmount = roundCurrency(
        monthlyRows
          .filter((tx) => ["PENDING", "PREPARED", "RECORDED"].includes(String(tx?.status || "").trim().toUpperCase()))
          .reduce((sum, tx) => sum + Number(tx?.churchNetAmount || tx?.amount || 0), 0)
      );
      setGivingProfile({
        totalAmount: roundCurrency(transactions.filter((tx) => paidStatuses.has(String(tx?.status || "").trim().toUpperCase())).reduce((sum, tx) => sum + Number(tx?.amount || 0), 0)),
        totalCount: transactions.filter((tx) => paidStatuses.has(String(tx?.status || "").trim().toUpperCase())).length,
        monthlyAmount: roundCurrency(paidRows.reduce((sum, tx) => sum + Number(tx?.amount || 0), 0)),
        monthlyCount: paidRows.length,
        pledgedCashAmount: roundCurrency(cashRows.reduce((sum, tx) => sum + Number(tx?.amount || 0), 0)),
        pledgedCashCount: cashRows.length,
        recurringCount: 0,
        feesAmount,
        paidOutAmount,
        expectedSettlementAmount,
      });
      setRecentGifts(recentRows);
    } catch (e) {
      setError(e?.message || "We could not load giving right now. Please try again.");
    } finally {
      if (!silent) setLoading(false);
    }
  }, [activeGivingMode, navigation, profile?.organizationId || profile?.churchId, refreshProfile, token]);

  useEffect(() => {
    if (activeGivingMode !== "OWN") return;
    loadFunds();
    const unsubscribe = navigation.addListener("focus", () => {
      loadFunds({ silent: true });
    });
    return unsubscribe;
  }, [activeGivingMode, navigation, loadFunds]);

  const quickAmounts = [50, 100, 200, 500];

  const onChangeAmount = (raw) => {
    setAmount(normalizeCurrencyInput(raw));
  };
  const appendAmountDigit = useCallback((digit) => {
    setError("");
    setAmount((current) => {
      const raw = String(current || "").replace(/\D/g, "");
      const next = `${raw}${digit}`.replace(/^0+(?=\d)/, "");
      return normalizeCurrencyInput(next || "0");
    });
  }, []);
  const deleteAmountDigit = useCallback(() => {
    setError("");
    setAmount((current) => {
      const raw = String(current || "").replace(/\D/g, "");
      const next = raw.slice(0, -1);
      return normalizeCurrencyInput(next);
    });
  }, []);

  const isTitheFundSelected = useMemo(() => {
    return isTitheFund(selected);
  }, [selected]);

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
    if (!selected) return setError("Choose a fund first.");
    if (!Number.isFinite(amt) || amt <= 0) return setError("Enter an amount to continue.");
    if (amt < MINIMUM_GIFT_AMOUNT) return setError(`Minimum gift amount is R${MINIMUM_GIFT_AMOUNT}.`);
    setError("");
    closeFundSheet();
    navigation.navigate("Confirm", {
      fund: selected,
      amount: amt,
      givingFrequency,
    });
  };

  const openFundSheet = useCallback(() => {
    setGivingComposerOpen(true);
    setFundPickerOpen(false);
  }, []);
  const closeFundSheet = useCallback(() => {
    if (givingComposerOpen) {
      setGivingComposerOpen(false);
      setFundPickerOpen(false);
      return;
    }
    fundSheetRef.current?.close?.();
  }, [givingComposerOpen]);
  const renderFundSheetBackdrop = useCallback(
    (props) => <BottomSheetBackdrop {...props} appearsOnIndex={0} disappearsOnIndex={-1} opacity={0.38} />,
    []
  );
  const currentAmount = Number.parseFloat(String(amount || ""));
  const canConfirmGift = !!selected && Number.isFinite(currentAmount) && currentAmount >= MINIMUM_GIFT_AMOUNT;
  const amountDisplay = amount && Number(amount) > 0 ? money(Number(amount)).replace("R", "").trim() : "0";
  const frequencyOptions = [
    { key: "once", label: "Once" },
    { key: "weekly", label: "Weekly" },
    { key: "monthly", label: "Monthly" },
  ];
  const numpadKeys = ["1", "2", "3", "4", "5", "6", "7", "8", "9", "", "0", "delete"];
  const giveOverlay = (
    <BottomSheet
      ref={fundSheetRef}
      index={-1}
      snapPoints={fundSheetSnapPoints}
      enablePanDownToClose
      keyboardBehavior="interactive"
      keyboardBlurBehavior="restore"
      android_keyboardInputMode="adjustResize"
      backdropComponent={renderFundSheetBackdrop}
      backgroundStyle={{ backgroundColor: palette.card }}
      handleIndicatorStyle={{ backgroundColor: palette.border }}
    >
      <BottomSheetScrollView
        keyboardShouldPersistTaps="handled"
        nestedScrollEnabled
        showsVerticalScrollIndicator
        contentContainerStyle={{
          paddingHorizontal: spacing.lg,
          paddingTop: spacing.sm,
          paddingBottom: spacing.xl + (showMemberTabs ? 72 : 0),
          gap: 14,
        }}
      >
        <View
          style={{
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            minHeight: 36,
          }}
        >
          <View style={{ width: 36 }} />
          <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.display, fontSize: 16, lineHeight: 20 }}>
            Give
          </Text>
          <Pressable
            onPress={closeFundSheet}
            style={({ pressed }) => ({
              width: 36,
              height: 36,
              borderRadius: 18,
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: memberPalette.card,
              opacity: pressed ? 0.7 : 1,
            })}
          >
            <Ionicons name="close" size={18} color={memberPalette.muted} />
          </Pressable>
        </View>
        {funds.length ? (
          <>
            <View
              style={{
                borderRadius: radius.md,
                backgroundColor: memberPalette.card,
                borderWidth: 1,
                borderColor: memberPalette.border,
                paddingHorizontal: spacing.lg,
                paddingVertical: spacing.md,
                gap: spacing.sm,
              }}
            >
              <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
                <View style={{ flex: 1, gap: 2 }}>
                  <Text
                    style={{
                      color: memberPalette.muted,
                      fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                      fontSize: 10,
                      letterSpacing: 1.4,
                      textTransform: "uppercase",
                    }}
                  >
                    Fund
                  </Text>
                  <Text
                    numberOfLines={1}
                    style={{
                      color: memberPalette.text,
                      fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                      fontSize: 15,
                    }}
                  >
                    {selected?.name || "Choose fund"}
                  </Text>
                </View>
                <Ionicons name="chevron-down" size={16} color={memberPalette.muted} />
              </View>
              <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                {funds.map((fund) => {
                  const active = selected?.id === fund.id;
                  return (
                    <Pressable
                      key={fund.id}
                      onPress={() => {
                        setSelected(fund);
                        setError("");
                      }}
                      style={({ pressed }) => ({
                        minHeight: 34,
                        borderRadius: radius.pill,
                        borderWidth: 1,
                        borderColor: active ? memberPalette.primary : memberPalette.border,
                        backgroundColor: active ? memberPalette.focus : memberPalette.background,
                        paddingHorizontal: spacing.md,
                        alignItems: "center",
                        justifyContent: "center",
                        opacity: pressed ? 0.72 : 1,
                      })}
                    >
                      <Text
                        numberOfLines={1}
                        style={{
                          color: active ? memberPalette.primary : memberPalette.muted,
                          fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                          fontSize: 12,
                        }}
                      >
                        {fund.name || fund.code || "Fund"}
                      </Text>
                    </Pressable>
                  );
                })}
              </View>
            </View>

            <View
              style={{
                minHeight: 132,
                alignItems: "center",
                justifyContent: "center",
                paddingVertical: spacing.lg,
              }}
            >
              <Text
                style={{
                  color: memberPalette.muted,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: 11,
                  letterSpacing: 1.4,
                  textTransform: "uppercase",
                  marginBottom: 10,
                }}
              >
                Amount
              </Text>
              <Text
                style={{
                  color: memberPalette.text,
                  fontFamily: Brand.fonts.display,
                  fontSize: 54,
                  lineHeight: 58,
                  letterSpacing: -2.2,
                  textAlign: "center",
                }}
              >
                <Text style={{ fontSize: 24, lineHeight: 30 }}>R </Text>
                {amountDisplay}
              </Text>
              {amount && Number.parseFloat(String(amount || "")) < MINIMUM_GIFT_AMOUNT ? (
                <Text style={{ color: memberPalette.danger, fontSize: typography.small, marginTop: spacing.sm }}>
                  Minimum gift amount is R{MINIMUM_GIFT_AMOUNT}
                </Text>
              ) : null}
            </View>

            <View
              style={{
                minHeight: 48,
                borderRadius: radius.pill,
                backgroundColor: memberPalette.card,
                borderWidth: 1,
                borderColor: memberPalette.border,
                padding: 4,
                flexDirection: "row",
                gap: 4,
              }}
            >
              {frequencyOptions.map((option) => {
                const active = givingFrequency === option.key;
                return (
                  <Pressable
                    key={option.key}
                    onPress={() => setGivingFrequency(option.key)}
                    style={({ pressed }) => ({
                      flex: 1,
                      borderRadius: radius.pill,
                      alignItems: "center",
                      justifyContent: "center",
                      backgroundColor: active ? memberPalette.text : "transparent",
                      opacity: pressed ? 0.78 : 1,
                    })}
                  >
                    <Text
                      style={{
                        color: active ? memberPalette.card : memberPalette.muted,
                        fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                        fontSize: 13,
                      }}
                    >
                      {option.label}
                    </Text>
                  </Pressable>
                );
              })}
            </View>

            <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
              {numpadKeys.map((key, index) => {
                if (!key) return <View key={`empty-${index}`} style={{ width: "31.7%", height: 76 }} />;
                const isDelete = key === "delete";
                return (
                  <Pressable
                    key={key}
                    onPress={() => (isDelete ? deleteAmountDigit() : appendAmountDigit(key))}
                    style={({ pressed }) => ({
                      width: "31.7%",
                      height: 76,
                      borderRadius: radius.md,
                      alignItems: "center",
                      justifyContent: "center",
                      backgroundColor: isDelete ? "transparent" : memberPalette.card,
                      borderWidth: isDelete ? 0 : 1,
                      borderColor: memberPalette.border,
                      opacity: pressed ? 0.62 : 1,
                    })}
                  >
                    {isDelete ? (
                      <Ionicons name="backspace-outline" size={22} color={memberPalette.text} />
                    ) : (
                      <Text
                        style={{
                          color: memberPalette.text,
                          fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
                          fontSize: 26,
                        }}
                      >
                        {key}
                      </Text>
                    )}
                  </Pressable>
                );
              })}
            </View>

            {isTitheFundSelected ? (
              <Pressable
                onPress={() => setShowTitheCalculator((current) => !current)}
                style={({ pressed }) => ({
                  minHeight: 44,
                  borderRadius: radius.pill,
                  borderWidth: 1,
                  borderColor: memberPalette.border,
                  backgroundColor: memberPalette.card,
                  paddingHorizontal: spacing.md,
                  flexDirection: "row",
                  alignItems: "center",
                  justifyContent: "space-between",
                  opacity: pressed ? 0.72 : 1,
                })}
              >
                <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>
                  Tithe calculator
                </Text>
                <Ionicons name={showTitheCalculator ? "chevron-up" : "chevron-down"} size={16} color={memberPalette.primary} />
              </Pressable>
            ) : null}

            {isTitheFundSelected && showTitheCalculator ? (
              <Card style={{ gap: spacing.sm, backgroundColor: memberPalette.card, borderColor: memberPalette.border }} padding={spacing.md}>
                <TextField
                  label="Income amount"
                  value={titheIncome}
                  onChangeText={(raw) => setTitheIncome(normalizeCurrencyInput(raw))}
                  placeholder="R 5000.00"
                  keyboardType="decimal-pad"
                  InputComponent={BottomSheetTextInput}
                />
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
                  <Text style={{ color: memberPalette.muted }}>Suggested tithe</Text>
                  <Text style={{ color: memberPalette.text, fontWeight: "800" }}>{money(titheAmount)}</Text>
                </View>
                <PrimaryButton
                  label={`Use ${money(titheAmount)}`}
                  variant="secondary"
                  onPress={applyTitheAmount}
                  disabled={!titheAmount}
                />
              </Card>
            ) : null}

            <Pressable
              onPress={onContinue}
              disabled={!canConfirmGift}
              style={({ pressed }) => ({
                minHeight: 52,
                borderRadius: radius.pill,
                backgroundColor: memberPalette.primary,
                paddingHorizontal: spacing.lg,
                flexDirection: "row",
                alignItems: "center",
                justifyContent: "space-between",
                opacity: !canConfirmGift ? 0.45 : pressed ? 0.84 : 1,
              })}
            >
              <Text
                style={{
                  color: memberPalette.onPrimary,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: 15,
                }}
              >
                {givingFrequency === "once" ? "Confirm Gift" : `Set Up ${givingFrequency === "weekly" ? "Weekly" : "Monthly"}`}
              </Text>
              <View
                style={{
                  minWidth: 72,
                  minHeight: 30,
                  borderRadius: radius.pill,
                  backgroundColor: memberPalette.focus,
                  alignItems: "center",
                  justifyContent: "center",
                  paddingHorizontal: spacing.sm,
                }}
              >
                <Text
                  style={{ color: memberPalette.onPrimary, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 12 }}
                >
                  {money(Number(amount || 0))}
                </Text>
              </View>
            </Pressable>

            <Text style={{ color: memberPalette.muted, fontSize: 11, textAlign: "center", fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body }}>
              Receipt by SMS after confirmation
            </Text>
          </>
        ) : (
          <Card style={{ alignItems: "center", gap: spacing.md, borderWidth: 1, borderColor: memberPalette.border, backgroundColor: memberPalette.card }}>
            <Text style={{ color: memberPalette.text, fontSize: typography.h2, fontWeight: "700", textAlign: "center" }}>
              No active funds
            </Text>
          </Card>
        )}
      </BottomSheetScrollView>
    </BottomSheet>
  );
  const recentGiftRows = recentGifts.length
    ? recentGifts
    : [
        { id: "empty-tithe", fundName: "Tithe", reference: "No gift yet", amount: 0, createdAt: null },
        { id: "empty-general", fundName: "General Offering", reference: "No gift yet", amount: 0, createdAt: null },
      ].slice(0, 3);
  const highlightSurface = Brand.colors.light.card;
  const highlightText = Brand.colors.light.text;
  const highlightMuted = Brand.colors.light.muted;
  const givingSummarySurface = memberPalette.text;
  const givingSummaryText = scheme === "dark" ? Brand.colors.light.text : Brand.colors.dark.text;
  const givingSummaryMuted = scheme === "dark" ? Brand.colors.light.muted : "rgba(250,250,249,0.72)";
  const givingSummarySubtle = scheme === "dark" ? "rgba(0,0,0,0.50)" : "rgba(250,250,249,0.58)";
  if (activeGivingMode === "EXTERNAL") {
    return <ExternalGivingScreen navigation={navigation} route={route} />;
  }

  if (givingComposerOpen) {
    return (
      <Screen
        bottomBar={null}
        backgroundColor={memberPalette.background}
        horizontalPadding={16}
        verticalPadding={12}
        sectionGap={14}
      >
        <View style={{ minHeight: 36, flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}>
          <Pressable
            onPress={closeFundSheet}
            style={({ pressed }) => ({
              width: 36,
              height: 36,
              borderRadius: 18,
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: memberPalette.card,
              opacity: pressed ? 0.7 : 1,
            })}
          >
            <Ionicons name="chevron-back" size={18} color={memberPalette.muted} />
          </Pressable>
          <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.display, fontSize: 16, lineHeight: 20 }}>
            Give
          </Text>
          <View style={{ width: 36 }} />
        </View>

        <View style={{ gap: spacing.sm }}>
          <Pressable
            onPress={() => setFundPickerOpen((current) => !current)}
            style={({ pressed }) => ({
              minHeight: 68,
              borderRadius: radius.md,
              backgroundColor: memberPalette.card,
              borderWidth: 1,
              borderColor: memberPalette.border,
              paddingHorizontal: spacing.lg,
              paddingVertical: spacing.md,
              flexDirection: "row",
              alignItems: "center",
              justifyContent: "space-between",
              opacity: pressed ? 0.74 : 1,
            })}
          >
            <View style={{ flex: 1, gap: 2 }}>
              <Text
                style={{
                  color: memberPalette.muted,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: 10,
                  letterSpacing: 1.4,
                  textTransform: "uppercase",
                }}
              >
                Fund
              </Text>
              <Text
                numberOfLines={1}
                style={{
                  color: memberPalette.text,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: 15,
                }}
              >
                {selected?.name || "Choose fund"}
              </Text>
            </View>
            <Ionicons name={fundPickerOpen ? "chevron-up" : "chevron-down"} size={16} color={memberPalette.muted} />
          </Pressable>

          {fundPickerOpen ? (
            <View
              style={{
                borderRadius: radius.md,
                backgroundColor: memberPalette.card,
                borderWidth: 1,
                borderColor: memberPalette.border,
                overflow: "hidden",
              }}
            >
              {funds.map((fund, index) => {
                const active = selected?.id === fund.id;
                return (
                  <Pressable
                    key={fund.id}
                    onPress={() => {
                      setSelected(fund);
                      setFundPickerOpen(false);
                      setError("");
                    }}
                    style={({ pressed }) => ({
                      minHeight: 48,
                      paddingHorizontal: spacing.lg,
                      flexDirection: "row",
                      alignItems: "center",
                      justifyContent: "space-between",
                      borderBottomWidth: index === funds.length - 1 ? 0 : StyleSheet.hairlineWidth,
                      borderBottomColor: memberPalette.border,
                      opacity: pressed ? 0.7 : 1,
                    })}
                  >
                    <Text style={{ color: active ? memberPalette.primary : memberPalette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 14 }}>
                      {fund.name || fund.code || "Fund"}
                    </Text>
                    {active ? <Ionicons name="checkmark" size={16} color={memberPalette.primary} /> : null}
                  </Pressable>
                );
              })}
            </View>
          ) : null}
        </View>

        <View style={{ flex: 1, justifyContent: "center", alignItems: "center", minHeight: 156 }}>
          <Text
            style={{
              color: memberPalette.muted,
              fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
              fontSize: 11,
              letterSpacing: 1.4,
              textTransform: "uppercase",
              marginBottom: 10,
            }}
          >
            Amount
          </Text>
              <View
                style={{
                  flexDirection: "row",
                  alignItems: "flex-end",
                  justifyContent: "center",
                  width: "100%",
                  paddingHorizontal: spacing.md,
                }}
              >
                <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 20, lineHeight: 32 }}>
                  R
                </Text>
                <Text
                  adjustsFontSizeToFit
                  minimumFontScale={0.42}
                  numberOfLines={1}
                  style={{
                    color: memberPalette.text,
                    fontFamily: Brand.fonts.display,
                    fontSize: 42,
                    lineHeight: 48,
                    letterSpacing: -1.1,
                    textAlign: "center",
                    maxWidth: "92%",
                    flexShrink: 1,
                  }}
                >
                  {amountDisplay}
                </Text>
              </View>
          {amount && Number.parseFloat(String(amount || "")) < MINIMUM_GIFT_AMOUNT ? (
            <Text style={{ color: memberPalette.danger, fontSize: typography.small, marginTop: spacing.sm }}>
              Minimum gift amount is R{MINIMUM_GIFT_AMOUNT}
            </Text>
          ) : null}
        </View>

        <View
          style={{
            minHeight: 48,
            borderRadius: radius.pill,
            backgroundColor: memberPalette.card,
            borderWidth: 1,
            borderColor: memberPalette.border,
            padding: 4,
            flexDirection: "row",
            gap: 4,
          }}
        >
          {frequencyOptions.map((option) => {
            const active = givingFrequency === option.key;
            return (
              <Pressable
                key={option.key}
                onPress={() => setGivingFrequency(option.key)}
                style={({ pressed }) => ({
                  flex: 1,
                  borderRadius: radius.pill,
                  alignItems: "center",
                  justifyContent: "center",
                  backgroundColor: active ? memberPalette.text : "transparent",
                  opacity: pressed ? 0.78 : 1,
                })}
              >
                <Text
                  style={{
                    color: active ? memberPalette.card : memberPalette.muted,
                    fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                    fontSize: 13,
                  }}
                >
                  {option.label}
                </Text>
              </Pressable>
            );
          })}
        </View>

        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
          {numpadKeys.map((key, index) => {
            if (!key) return <View key={`empty-${index}`} style={{ width: "31.7%", height: 64 }} />;
            const isDelete = key === "delete";
            return (
              <Pressable
                key={key}
                onPress={() => (isDelete ? deleteAmountDigit() : appendAmountDigit(key))}
                style={({ pressed }) => ({
                  width: "31.7%",
                  height: 64,
                  borderRadius: radius.md,
                  alignItems: "center",
                  justifyContent: "center",
                  backgroundColor: isDelete ? "transparent" : memberPalette.card,
                  borderWidth: isDelete ? 0 : 1,
                  borderColor: memberPalette.border,
                  opacity: pressed ? 0.62 : 1,
                })}
              >
                {isDelete ? (
                  <Ionicons name="backspace-outline" size={22} color={memberPalette.text} />
                ) : (
                  <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 24 }}>
                    {key}
                  </Text>
                )}
              </Pressable>
            );
          })}
        </View>

        {isTitheFundSelected ? (
          <Pressable
            onPress={() => setShowTitheCalculator((current) => !current)}
            style={({ pressed }) => ({
              minHeight: 44,
              borderRadius: radius.pill,
              borderWidth: 1,
              borderColor: memberPalette.border,
              backgroundColor: memberPalette.card,
              paddingHorizontal: spacing.md,
              flexDirection: "row",
              alignItems: "center",
              justifyContent: "space-between",
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>
              Tithe calculator
            </Text>
            <Ionicons name={showTitheCalculator ? "chevron-up" : "chevron-down"} size={16} color={memberPalette.primary} />
          </Pressable>
        ) : null}

        {isTitheFundSelected && showTitheCalculator ? (
          <Card style={{ gap: spacing.sm, backgroundColor: memberPalette.card, borderColor: memberPalette.border }} padding={spacing.md}>
            <TextField
              label="Income amount"
              value={titheIncome}
              onChangeText={(raw) => setTitheIncome(normalizeCurrencyInput(raw))}
              placeholder="R 5000.00"
              keyboardType="decimal-pad"
            />
            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
              <Text style={{ color: memberPalette.muted }}>Suggested tithe</Text>
              <Text style={{ color: memberPalette.text, fontWeight: "800" }}>{money(titheAmount)}</Text>
            </View>
            <PrimaryButton label={`Use ${money(titheAmount)}`} variant="secondary" onPress={applyTitheAmount} disabled={!titheAmount} />
          </Card>
        ) : null}

        <Pressable
          onPress={onContinue}
          disabled={!canConfirmGift}
          style={({ pressed }) => ({
            minHeight: 52,
            borderRadius: radius.pill,
            backgroundColor: memberPalette.primary,
            paddingHorizontal: spacing.lg,
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            opacity: !canConfirmGift ? 0.45 : pressed ? 0.84 : 1,
          })}
        >
          <Text style={{ color: memberPalette.onPrimary, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 15 }}>
            {givingFrequency === "once" ? "Confirm Gift" : `Set Up ${givingFrequency === "weekly" ? "Weekly" : "Monthly"}`}
          </Text>
          <View
            style={{
              minWidth: 72,
              minHeight: 30,
              borderRadius: radius.pill,
              backgroundColor: "rgba(250,250,249,0.18)",
              alignItems: "center",
              justifyContent: "center",
              paddingHorizontal: spacing.sm,
            }}
          >
            <Text style={{ color: memberPalette.onPrimary, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 12 }}>
              {money(Number(amount || 0))}
            </Text>
          </View>
        </Pressable>

        <ErrorBanner message={error} />
      </Screen>
    );
  }

  return (
    <Screen
      overlay={null}
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="Give" profile={profile} /> : null}
      backgroundColor={memberPalette.background}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={14}
    >
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", paddingTop: spacing.xs }}>
        <View style={{ gap: 3 }}>
          <Text style={{ color: memberPalette.muted, fontSize: 14, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body }}>
            {getPastorGreeting()}
          </Text>
          <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.display, fontSize: 24, lineHeight: 28, letterSpacing: -0.7 }}>
            {String(profile?.firstName || profile?.fullName || "Member").split(/\s+/)[0] || "Member"}
          </Text>
        </View>
        <MemberAlertsButton navigation={navigation} />
      </View>

      {loading ? <LoadingCards count={2} /> : null}

      {!loading ? (
        <>
          <View
            style={{
              minHeight: 224,
              borderRadius: radius.lg + 8,
              backgroundColor: givingSummarySurface,
              paddingHorizontal: spacing.xl,
              paddingVertical: spacing.lg,
              justifyContent: "space-between",
              gap: spacing.md,
            }}
          >
            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "flex-start" }}>
              <Text
                style={{
                  color: givingSummaryMuted,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: 12,
                  letterSpacing: 1.7,
                  textTransform: "uppercase",
                }}
              >
                Total given
              </Text>
              <Text
                style={{
                  color: givingSummaryMuted,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: 12,
                }}
              >
                {new Date().getFullYear()}
              </Text>
            </View>
            <View style={{ gap: spacing.md, width: "100%" }}>
              <View style={{ flexDirection: "row", alignItems: "flex-end", width: "100%", minHeight: 68 }}>
                <Text style={{ color: givingSummaryText, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 20, lineHeight: 36 }}>
                  R
                </Text>
                <Text
                  adjustsFontSizeToFit
                  minimumFontScale={0.38}
                  numberOfLines={1}
                  style={{
                    color: givingSummaryText,
                    fontFamily: Brand.fonts.display,
                    fontSize: 50,
                    lineHeight: 58,
                    letterSpacing: -1.4,
                    maxWidth: "92%",
                    flexShrink: 1,
                  }}
                >
                  {money(givingProfile.totalAmount || givingProfile.monthlyAmount).replace("R", "").trim()}
                </Text>
              </View>
              <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.sm, flexWrap: "wrap", minHeight: 34 }}>
                <View
                  style={{
                    minHeight: 32,
                    borderRadius: radius.pill,
                    backgroundColor: "rgba(10,168,150,0.18)",
                    paddingHorizontal: spacing.md,
                    alignItems: "center",
                    justifyContent: "center",
                  }}
                >
                  <Text
                    style={{
                      color: memberPalette.primary,
                      fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                      fontSize: 13,
                    }}
                  >
                    {money(givingProfile.monthlyAmount)} this month
                  </Text>
                </View>
                <Text style={{ color: givingSummarySubtle, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>
                  {givingProfile.totalCount || givingProfile.monthlyCount} gifts
                </Text>
              </View>
            </View>
          </View>

          <View style={{ gap: spacing.xs }}>
            <Pressable
              onPress={openFundSheet}
              style={({ pressed }) => ({
                minHeight: 84,
                flexDirection: "row",
                alignItems: "center",
                justifyContent: "space-between",
                paddingHorizontal: spacing.lg,
                opacity: pressed ? 0.76 : 1,
              })}
            >
              <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.display, fontSize: 20, lineHeight: 24 }}>
                Give Now
              </Text>
              <View
                style={{
                  width: 58,
                  height: 58,
                  borderRadius: 29,
                  backgroundColor: memberPalette.primary,
                  alignItems: "center",
                  justifyContent: "center",
                }}
              >
                <Ionicons name="arrow-forward" size={24} color={memberPalette.onPrimary} />
              </View>
            </Pressable>

            <Pressable
              onPress={() =>
                switchGivingMode(navigation, "EXTERNAL", {
                  amount: Number.isFinite(Number(amount)) && Number(amount) > 0 ? Number(amount) : undefined,
                })
              }
              style={({ pressed }) => ({
                minHeight: 56,
                paddingHorizontal: spacing.lg,
                flexDirection: "row",
                alignItems: "center",
                justifyContent: "space-between",
                opacity: pressed ? 0.72 : 1,
              })}
            >
              <View style={{ flex: 1, gap: 2 }}>
                <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 14 }}>
                  Give to another church
                </Text>
                <Text numberOfLines={1} style={{ color: memberPalette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 12 }}>
                  Search and support an external church
                </Text>
              </View>
              <Ionicons name="chevron-forward" size={16} color={memberPalette.muted} />
            </Pressable>
          </View>

          <View style={{ gap: spacing.md }}>
            <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", paddingHorizontal: spacing.lg }}>
              <Text
                style={{
                  color: memberPalette.muted,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: 12,
                  letterSpacing: 1.6,
                  textTransform: "uppercase",
                }}
              >
                Recent Giving
              </Text>
              <Pressable onPress={() => navigation.navigate("MemberTransactions")}>
                <Text style={{ color: memberPalette.primary, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>
                  All
                </Text>
              </Pressable>
            </View>
            <View style={{ gap: spacing.sm }}>
              {recentGiftRows.slice(0, 3).map((tx, index) => {
                const giftAmount = Number(tx?.amount || 0);
                return (
                  <View
                    key={String(tx?.id || tx?.reference || index)}
                    style={{
                      minHeight: 58,
                      flexDirection: "row",
                      alignItems: "center",
                      gap: spacing.md,
                      paddingHorizontal: spacing.lg,
                    }}
                  >
                    <View style={{ width: 8, height: 8, borderRadius: 4, backgroundColor: memberPalette.primary }} />
                    <View style={{ flex: 1 }}>
                      <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 15 }}>
                        {tx?.fundName || tx?.fundCode || "Giving"}
                      </Text>
                      <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 12 }}>
                        {tx?.createdAt ? formatDateLabel(tx.createdAt) : "No gift yet"} · {tx?.provider || "Card"}
                      </Text>
                    </View>
                    <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 15 }}>
                      {giftAmount > 0 ? money(giftAmount) : "R 0"}
                    </Text>
                  </View>
                );
              })}
            </View>
          </View>
        </>
      ) : null}

      <ErrorBanner message={error} />
    </Screen>
  );
}

function ExternalGivingScreen({ navigation, route, embedded = false }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { profile, token } = useContext(AuthContext);
  const memberPalette = palette;
  const [funds, setFunds] = useState([]);
  const [loading, setLoading] = useState(false);
  const [selected, setSelected] = useState(null);
  const [amount, setAmount] = useState("");
  const [titheIncome, setTitheIncome] = useState("");
  const [showTitheCalculator, setShowTitheCalculator] = useState(false);
  const [givingFrequency, setGivingFrequency] = useState("once");
  const [givingComposerOpen, setGivingComposerOpen] = useState(false);
  const [fundPickerOpen, setFundPickerOpen] = useState(false);
  const [error, setError] = useState("");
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

  const loadExternalFunds = useCallback(async ({ joinCodeOverride, silent = false } = {}) => {
    if (!token) {
      navigation.replace("Login");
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
      if (!silent) setLoading(true);
      setError("");
      const externalRes = await getPublicGiveContext({
        joinCode: requestedJoinCode,
        fundCode: routeFundCode || undefined,
        amount: route?.params?.amount,
      });
      const data = externalRes?.data || {};
      const church = data?.church || null;
      const contextFunds = sortGivingFunds(Array.isArray(data?.funds) ? data.funds : []);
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
      if (!silent) setLoading(false);
    }
  }, [loadedJoinCode, navigation, profile?.organizationId || profile?.churchId, route?.params?.amount, routeFundCode, token]);

  useEffect(() => {
    if (loadedJoinCode) {
      loadExternalFunds({ joinCodeOverride: loadedJoinCode });
    }
    const unsubscribe = navigation.addListener("focus", () => {
      if (loadedJoinCode) {
        loadExternalFunds({ joinCodeOverride: loadedJoinCode, silent: true });
      }
    });
    return unsubscribe;
  }, [loadedJoinCode, loadExternalFunds, navigation]);

  const appendAmountDigit = useCallback((digit) => {
    setError("");
    setAmount((current) => {
      const raw = String(current || "").replace(/\D/g, "");
      const next = `${raw}${digit}`.replace(/^0+(?=\d)/, "");
      return normalizeCurrencyInput(next || "0");
    });
  }, []);
  const deleteAmountDigit = useCallback(() => {
    setError("");
    setAmount((current) => {
      const raw = String(current || "").replace(/\D/g, "");
      const next = raw.slice(0, -1);
      return normalizeCurrencyInput(next);
    });
  }, []);

  const isExternalChurch = Boolean(
    externalContext?.church?.id &&
    (!(profile?.organizationId || profile?.churchId) || String(externalContext.church.id) !== String((profile.organizationId || profile.churchId)))
  );

  const isOwnChurchTarget = Boolean(
    externalContext?.church?.id &&
    (profile?.organizationId || profile?.churchId) &&
    String(externalContext.church.id) === String((profile.organizationId || profile.churchId))
  );

  const isTitheFundSelected = useMemo(() => isTitheFund(selected), [selected]);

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
    if (!selected) return setError("Choose a fund first.");
    if (!Number.isFinite(amt) || amt <= 0) return setError("Enter an amount to continue.");
    if (amt < MINIMUM_GIFT_AMOUNT) return setError(`Minimum gift amount is R${MINIMUM_GIFT_AMOUNT}.`);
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

  const openExternalComposer = useCallback((fund) => {
    if (fund) setSelected(fund);
    setFundPickerOpen(false);
    setGivingComposerOpen(true);
    setError("");
  }, []);

  const closeExternalComposer = useCallback(() => {
    setGivingComposerOpen(false);
    setFundPickerOpen(false);
  }, []);

  const loadExternalByJoinCode = async (joinCodeRaw) => {
    const requestedJoinCode = String(joinCodeRaw || "").trim().toUpperCase();
    if (!requestedJoinCode) {
      setError("Join code is required for external giving.");
      return;
    }
    setLoadedJoinCode(requestedJoinCode);
    await loadExternalFunds({ joinCodeOverride: requestedJoinCode });
  };

  const currentAmount = Number.parseFloat(String(amount || ""));
  const canConfirmGift =
    !!selected && Number.isFinite(currentAmount) && currentAmount >= MINIMUM_GIFT_AMOUNT && isExternalChurch;
  const amountDisplay = amount && Number(amount) > 0 ? money(Number(amount)).replace("R", "").trim() : "0";
  const frequencyOptions = [
    { key: "once", label: "Once" },
    { key: "weekly", label: "Weekly" },
    { key: "monthly", label: "Monthly" },
  ];
  const numpadKeys = ["1", "2", "3", "4", "5", "6", "7", "8", "9", "", "0", "delete"];

  if (givingComposerOpen) {
    return (
      <Screen
        bottomBar={null}
        backgroundColor={memberPalette.background}
        horizontalPadding={16}
        verticalPadding={12}
        sectionGap={14}
      >
        <View style={{ minHeight: 36, flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}>
          <Pressable
            onPress={closeExternalComposer}
            style={({ pressed }) => ({
              width: 36,
              height: 36,
              borderRadius: 18,
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: memberPalette.card,
              opacity: pressed ? 0.7 : 1,
            })}
          >
            <Ionicons name="chevron-back" size={18} color={memberPalette.muted} />
          </Pressable>
          <Text
            numberOfLines={1}
            style={{ color: memberPalette.text, fontFamily: Brand.fonts.display, fontSize: 16, lineHeight: 20, maxWidth: "72%" }}
          >
            {externalContext?.church?.name || "Give externally"}
          </Text>
          <View style={{ width: 36 }} />
        </View>

        <View style={{ gap: spacing.sm }}>
          <Pressable
            onPress={() => setFundPickerOpen((current) => !current)}
            style={({ pressed }) => ({
              minHeight: 68,
              borderRadius: radius.md,
              backgroundColor: memberPalette.card,
              borderWidth: 1,
              borderColor: memberPalette.border,
              paddingHorizontal: spacing.lg,
              paddingVertical: spacing.md,
              flexDirection: "row",
              alignItems: "center",
              justifyContent: "space-between",
              opacity: pressed ? 0.74 : 1,
            })}
          >
            <View style={{ flex: 1, gap: 2 }}>
              <Text
                style={{
                  color: memberPalette.muted,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: 10,
                  letterSpacing: 1.4,
                  textTransform: "uppercase",
                }}
              >
                Fund
              </Text>
              <Text
                numberOfLines={1}
                style={{
                  color: memberPalette.text,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: 15,
                }}
              >
                {selected?.name || "Choose fund"}
              </Text>
            </View>
            <Ionicons name={fundPickerOpen ? "chevron-up" : "chevron-down"} size={16} color={memberPalette.muted} />
          </Pressable>

          {fundPickerOpen ? (
            <View
              style={{
                borderRadius: radius.md,
                backgroundColor: memberPalette.card,
                borderWidth: 1,
                borderColor: memberPalette.border,
                overflow: "hidden",
              }}
            >
              {funds.map((fund, index) => {
                const active = selected?.id === fund.id;
                return (
                  <Pressable
                    key={fund.id}
                    onPress={() => {
                      setSelected(fund);
                      setFundPickerOpen(false);
                      setError("");
                    }}
                    style={({ pressed }) => ({
                      minHeight: 48,
                      paddingHorizontal: spacing.lg,
                      flexDirection: "row",
                      alignItems: "center",
                      justifyContent: "space-between",
                      borderBottomWidth: index === funds.length - 1 ? 0 : StyleSheet.hairlineWidth,
                      borderBottomColor: memberPalette.border,
                      opacity: pressed ? 0.7 : 1,
                    })}
                  >
                    <Text style={{ color: active ? memberPalette.primary : memberPalette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 14 }}>
                      {fund.name || fund.code || "Fund"}
                    </Text>
                    {active ? <Ionicons name="checkmark" size={16} color={memberPalette.primary} /> : null}
                  </Pressable>
                );
              })}
            </View>
          ) : null}
        </View>

        <View style={{ flex: 1, justifyContent: "center", alignItems: "center", minHeight: 156 }}>
          <Text
            style={{
              color: memberPalette.muted,
              fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
              fontSize: 11,
              letterSpacing: 1.4,
              textTransform: "uppercase",
              marginBottom: 10,
            }}
          >
            Amount
          </Text>
          <View style={{ flexDirection: "row", alignItems: "flex-end", justifyContent: "center", width: "100%", paddingHorizontal: spacing.md }}>
            <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 20, lineHeight: 32 }}>
              R
            </Text>
            <Text
              adjustsFontSizeToFit
              minimumFontScale={0.42}
              numberOfLines={1}
              style={{
                color: memberPalette.text,
                fontFamily: Brand.fonts.display,
                fontSize: 42,
                lineHeight: 48,
                letterSpacing: -1.1,
                textAlign: "center",
                maxWidth: "92%",
                flexShrink: 1,
              }}
            >
              {amountDisplay}
            </Text>
          </View>
          {amount && Number.parseFloat(String(amount || "")) < MINIMUM_GIFT_AMOUNT ? (
            <Text style={{ color: memberPalette.danger, fontSize: typography.small, marginTop: spacing.sm }}>
              Minimum gift amount is R{MINIMUM_GIFT_AMOUNT}
            </Text>
          ) : null}
        </View>

        <View
          style={{
            minHeight: 48,
            borderRadius: radius.pill,
            backgroundColor: memberPalette.card,
            borderWidth: 1,
            borderColor: memberPalette.border,
            padding: 4,
            flexDirection: "row",
            gap: 4,
          }}
        >
          {frequencyOptions.map((option) => {
            const active = givingFrequency === option.key;
            return (
              <Pressable
                key={option.key}
                onPress={() => setGivingFrequency(option.key)}
                style={({ pressed }) => ({
                  flex: 1,
                  borderRadius: radius.pill,
                  alignItems: "center",
                  justifyContent: "center",
                  backgroundColor: active ? memberPalette.text : "transparent",
                  opacity: pressed ? 0.78 : 1,
                })}
              >
                <Text style={{ color: active ? memberPalette.card : memberPalette.muted, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>
                  {option.label}
                </Text>
              </Pressable>
            );
          })}
        </View>

        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
          {numpadKeys.map((key, index) => {
            if (!key) return <View key={`empty-${index}`} style={{ width: "31.7%", height: 64 }} />;
            const isDelete = key === "delete";
            return (
              <Pressable
                key={key}
                onPress={() => (isDelete ? deleteAmountDigit() : appendAmountDigit(key))}
                style={({ pressed }) => ({
                  width: "31.7%",
                  height: 64,
                  borderRadius: radius.md,
                  alignItems: "center",
                  justifyContent: "center",
                  backgroundColor: isDelete ? "transparent" : memberPalette.card,
                  borderWidth: isDelete ? 0 : 1,
                  borderColor: memberPalette.border,
                  opacity: pressed ? 0.62 : 1,
                })}
              >
                {isDelete ? (
                  <Ionicons name="backspace-outline" size={22} color={memberPalette.text} />
                ) : (
                  <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 24 }}>
                    {key}
                  </Text>
                )}
              </Pressable>
            );
          })}
        </View>

        {isTitheFundSelected ? (
          <Pressable
            onPress={() => setShowTitheCalculator((current) => !current)}
            style={({ pressed }) => ({
              minHeight: 44,
              borderRadius: radius.pill,
              borderWidth: 1,
              borderColor: memberPalette.border,
              backgroundColor: memberPalette.card,
              paddingHorizontal: spacing.md,
              flexDirection: "row",
              alignItems: "center",
              justifyContent: "space-between",
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>
              Tithe calculator
            </Text>
            <Ionicons name={showTitheCalculator ? "chevron-up" : "chevron-down"} size={16} color={memberPalette.primary} />
          </Pressable>
        ) : null}

        {isTitheFundSelected && showTitheCalculator ? (
          <Card style={{ gap: spacing.sm, backgroundColor: memberPalette.card, borderColor: memberPalette.border }} padding={spacing.md}>
            <TextField
              label="Income amount"
              value={titheIncome}
              onChangeText={(raw) => setTitheIncome(normalizeCurrencyInput(raw))}
              placeholder="R 5000.00"
              keyboardType="decimal-pad"
            />
            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
              <Text style={{ color: memberPalette.muted }}>Suggested tithe</Text>
              <Text style={{ color: memberPalette.text, fontWeight: "800" }}>{money(titheAmount)}</Text>
            </View>
            <PrimaryButton label={`Use ${money(titheAmount)}`} variant="secondary" onPress={applyTitheAmount} disabled={!titheAmount} />
          </Card>
        ) : null}

        <Pressable
          onPress={onContinue}
          disabled={!canConfirmGift}
          style={({ pressed }) => ({
            minHeight: 52,
            borderRadius: radius.pill,
            backgroundColor: memberPalette.primary,
            paddingHorizontal: spacing.lg,
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            opacity: !canConfirmGift ? 0.45 : pressed ? 0.84 : 1,
          })}
        >
          <Text style={{ color: memberPalette.onPrimary, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 15 }}>
            Confirm Gift
          </Text>
          <View
            style={{
              minWidth: 72,
              minHeight: 30,
              borderRadius: radius.pill,
              backgroundColor: "rgba(250,250,249,0.18)",
              alignItems: "center",
              justifyContent: "center",
              paddingHorizontal: spacing.sm,
            }}
          >
            <Text style={{ color: memberPalette.onPrimary, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 12 }}>
              {money(Number(amount || 0))}
            </Text>
          </View>
        </Pressable>

        <ErrorBanner message={error} />
      </Screen>
    );
  }

  const content = (
    <>
      <View style={{ minHeight: 36, flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}>
        <Pressable
          onPress={() =>
            switchGivingMode(navigation, "OWN", {
              fundCode: selected?.code || undefined,
              amount: Number.isFinite(Number(amount)) && Number(amount) > 0 ? Number(amount) : undefined,
            })
          }
          style={({ pressed }) => ({
            width: 36,
            height: 36,
            borderRadius: 18,
            alignItems: "center",
            justifyContent: "center",
            backgroundColor: palette.card,
            opacity: pressed ? 0.7 : 1,
          })}
        >
          <Ionicons name="chevron-back" size={18} color={palette.muted} />
        </Pressable>
        <Text style={{ color: palette.text, fontFamily: Brand.fonts.display, fontSize: 16, lineHeight: 20 }}>
          Give externally
        </Text>
        <MemberAlertsButton navigation={navigation} size={36} />
      </View>

      <View style={{ gap: spacing.md }}>
        <Text
          style={{
            color: palette.muted,
            fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
            fontSize: 10,
            letterSpacing: 1.6,
            textTransform: "uppercase",
            paddingHorizontal: spacing.lg,
          }}
        >
          Recipient church
        </Text>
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
                  paddingVertical: spacing.md,
                  borderBottomWidth: StyleSheet.hairlineWidth,
                  borderBottomColor: palette.border,
                }}
              >
                <Text style={{ color: palette.text, fontWeight: "700" }}>{c.name}</Text>
                <Text style={{ color: palette.muted, marginTop: 2 }}>{String(c.joinCode || "").toUpperCase()}</Text>
              </Pressable>
            ))}
          </View>
        ) : null}
        <TextField
          label="Join code"
          value={externalJoinCode}
          onChangeText={(value) => setExternalJoinCode(String(value || "").toUpperCase())}
          onBlur={() => {
            const code = String(externalJoinCode || "").trim().toUpperCase();
            if (code && code !== String(loadedJoinCode || "").trim().toUpperCase() && !loading) {
              loadExternalByJoinCode(code);
            }
          }}
          onSubmitEditing={() => {
            const code = String(externalJoinCode || "").trim().toUpperCase();
            if (code && !loading) {
              loadExternalByJoinCode(code);
            }
          }}
          placeholder="e.g. GCCOC-1234"
          autoCapitalize="characters"
        />
      </View>

      {externalContext?.church ? (
        <View style={{ gap: spacing.xs, paddingHorizontal: spacing.lg, paddingVertical: spacing.md }}>
          <Text
            style={{
              color: palette.text,
              fontFamily: Brand.fonts.display,
              fontSize: 16,
              lineHeight: 20,
              letterSpacing: -0.32,
            }}
          >
            {externalContext.church.name || "Recipient church"}
          </Text>
          <Text style={{ color: palette.muted, fontSize: typography.small }}>
            Join code: {String(externalContext.church.joinCode || "").toUpperCase()}
          </Text>
          {isOwnChurchTarget ? (
            <Text style={{ color: palette.muted, fontSize: typography.small, marginTop: spacing.xs }}>Your church</Text>
          ) : null}
        </View>
      ) : null}

      <View style={{ gap: spacing.md }}>
        {loading ? (
          <LoadingCards count={1} />
        ) : !loadedJoinCode ? (
          <Text style={{ color: palette.muted, paddingHorizontal: spacing.lg, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>
            Search a church or enter a join code to start.
          </Text>
        ) : funds.length ? (
          <Pressable
            onPress={() => {
              const preferredFund =
                selected ||
                funds.find((fund) => normalizedFundCode(fund) === "general") ||
                funds.find((fund) => normalizedFundCode(fund) === "tithe") ||
                funds[0] ||
                null;
              openExternalComposer(preferredFund);
            }}
            style={({ pressed }) => ({
              minHeight: 84,
              flexDirection: "row",
              alignItems: "center",
              justifyContent: "space-between",
              paddingHorizontal: spacing.lg,
              opacity: pressed ? 0.76 : 1,
            })}
          >
            <Text style={{ color: palette.text, fontFamily: Brand.fonts.display, fontSize: 20, lineHeight: 24 }}>
              Give now
            </Text>
            <View
              style={{
                width: 58,
                height: 58,
                borderRadius: 29,
                backgroundColor: palette.primary,
                alignItems: "center",
                justifyContent: "center",
              }}
            >
              <Ionicons name="arrow-forward" size={24} color={palette.onPrimary} />
            </View>
          </Pressable>
        ) : (
          <Text style={{ color: palette.muted, paddingHorizontal: spacing.lg, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>
            No funds available yet.
          </Text>
        )}
      </View>

      <ErrorBanner message={error} />
    </>
  );

  if (embedded) {
    return (
      <>
        {content}
      </>
    );
  }

  return (
    <Screen
      overlay={null}
      bottomBar={<MemberTabBar navigation={navigation} activeTab="Give" profile={profile} />}
      backgroundColor={memberPalette.background}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={14}
    >
      {content}
    </Screen>
  );
}

function ChurchLifeScreen({ navigation, route }) {
  const { spacing, palette, typography, radius } = useTheme();
  const memberPalette = palette;
  const { width: viewportWidth, height: viewportHeight } = useWindowDimensions();
  const { token, profile, booting } = useContext(AuthContext);
  const sessionToken = token || getToken();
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
  const [churchLifeActionOpen, setChurchLifeActionOpen] = useState(false);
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
  const [activeChildrenPickupItems, setActiveChildrenPickupItems] = useState([]);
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
  const [apologyCustomReason, setApologyCustomReason] = useState("");
  const [apologyMessage, setApologyMessage] = useState("");
  const [prayerUrgency, setPrayerUrgency] = useState("NORMAL");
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
  const churchLifeQueueFlushingRef = useRef(false);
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
      const hasChildrenAccess = childrenCheckIns.length > 0 || activeChildrenPickupItems.length > 0 || hasHouseholdChildren;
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
    activeChildrenPickupItems.length,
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

  const churchLifeHomeActions = useMemo(() => {
    const desired = [
      { key: "checkin", label: "Check in", meta: "Mark yourself present" },
      { key: "apologies", label: "Can't attend", meta: "Send an apology" },
      { key: "prayer", label: "Prayer", meta: "Share a request" },
      {
        key: "children",
        label: "Children",
        meta: activeChildrenPickupItems.length
          ? `${activeChildrenPickupItems.length} child${activeChildrenPickupItems.length === 1 ? "" : "ren"} checked in now`
          : "Family check-in",
      },
      { key: "events", label: "Events", meta: "Register or view tickets" },
      { key: "volunteer", label: "Volunteer", meta: "Serving availability" },
      { key: "family", label: "Family", meta: "Household and family" },
    ];
    return desired.filter((item) => visibleChurchLifeActionKeys.has(item.key));
  }, [activeChildrenPickupItems.length, visibleChurchLifeActionKeys]);
  const churchLifeLogoUri = getChurchLogoUri(profile);
  const churchLifeSecondaryActions = useMemo(
    () =>
      churchLifeHomeActions
        .filter((item) => item.key !== "checkin")
        .map((item) => ({
          ...item,
          icon:
            item.key === "apologies"
              ? "time-outline"
              : item.key === "prayer"
                ? "heart-outline"
                : item.key === "children"
                  ? "people-outline"
                  : item.key === "events"
                    ? "calendar-outline"
                    : item.key === "volunteer"
                      ? "list-outline"
                      : item.key === "family"
                        ? "people-circle-outline"
                        : "ellipse-outline",
        })),
    [churchLifeHomeActions]
  );
  const canCheckInFromHome = visibleChurchLifeActionKeys.has("checkin");

  const activeActionLabel = useMemo(() => {
    const match = CHURCH_LIFE_ACTIONS.find((item) => String(item?.key || "") === String(activeAction || ""));
    return match?.label || "Church Life";
  }, [activeAction]);
  const shouldShowChurchLifeDetails = false;
  const openChurchLifeAction = useCallback((nextAction) => {
    const normalizedAction = String(nextAction || "checkin");
    setActiveAction(normalizedAction);
    setChurchLifeActionOpen(true);
  }, []);
  const closeChurchLifeSheet = useCallback(() => {
    setChurchLifeActionOpen(false);
  }, []);
  const sundayCardLabel = useMemo(() => {
    if (!selectedService) return "No published service yet";
    return formatServiceLabel(selectedService);
  }, [selectedService]);

  const sundayStatus = useMemo(() => {
    if (!selectedService) {
      return { label: "Waiting", active: false };
    }
    if (activeServiceStatus?.checkedInAt) {
      return { label: "Checked in", active: true };
    }
    if (activeServiceStatus?.apologyStatus) {
      return { label: "Apology sent", active: false };
    }
    return { label: "Planned", active: false };
  }, [activeServiceStatus?.apologyStatus, activeServiceStatus?.checkedInAt, selectedService]);

  const shouldIgnoreChurchLifeModuleError = useCallback((err) => {
    const statusCode = Number(err?.status || 0);
    return statusCode === 403 || statusCode === 404 || statusCode === 429 || statusCode === 503 || statusCode >= 500;
  }, []);
  const flushChurchLifeOfflineQueue = useCallback(async () => {
    if (churchLifeQueueFlushingRef.current) return { flushed: 0, pending: 0 };
    const queued = await loadChurchLifeOfflineQueue();
    if (!queued.length) return { flushed: 0, pending: 0 };

    churchLifeQueueFlushingRef.current = true;
    const pending = [];
    let flushed = 0;

    try {
      for (const item of queued) {
        try {
          if (item?.type === "checkin") {
            await createChurchLifeCheckIn(item.payload || {});
            flushed += 1;
            continue;
          }
          if (item?.type === "apology") {
            await createChurchLifeApology(item.payload || {});
            flushed += 1;
            continue;
          }
          if (item?.type === "prayer") {
            await createChurchLifePrayerRequest(item.payload || {});
            flushed += 1;
            continue;
          }
          flushed += 1;
        } catch (err) {
          if (isLikelyNetworkError(err)) {
            pending.push(item);
          } else {
            flushed += 1;
          }
        }
      }
      await saveChurchLifeOfflineQueue(pending);
      return { flushed, pending: pending.length };
    } finally {
      churchLifeQueueFlushingRef.current = false;
    }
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
    const targetAction = normalizeServiceNotificationAction(requestedAction || "checkin");
    const wantsServiceAction =
      requestedAction === "checkin" ||
      requestedAction === "apology" ||
      requestedAction === "apologies" ||
      !!deepLinkServiceId;
    if (!wantsServiceAction) return;
    if (deepLinkServiceId && !services.length) return;

    const marker = `${targetAction}:${deepLinkServiceId || "-"}`;
    if (handledCheckInDeepLinkRef.current === marker) return;
    handledCheckInDeepLinkRef.current = marker;

    const hasTargetAction = visibleChurchLifeActions.some(
      (action) => String(action?.key || "").trim().toLowerCase() === targetAction
    );
    if (hasTargetAction) {
      openChurchLifeAction(targetAction);
      if (deepLinkServiceId && services.some((service) => String(service?.id || "").trim() === deepLinkServiceId)) {
        setSelectedServiceId(deepLinkServiceId);
      }
      setFeedback(targetAction === "apologies" ? "Opened from service apology reminder." : "Opened from service check-in reminder.");
    } else {
      setFeedback(
        targetAction === "apologies"
          ? "This account does not currently have Apology access."
          : "This account does not currently have Check In access."
      );
    }

    if (typeof navigation?.setParams === "function") {
      navigation.setParams({ openAction: undefined, serviceId: undefined, source: undefined });
    }
  }, [navigation, openChurchLifeAction, route?.params?.openAction, route?.params?.serviceId, services, visibleChurchLifeActions]);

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
      openChurchLifeAction("events");
      const linkedEvent = (events || []).find((row) => String(row?.id || "").trim() === deepLinkEventId);
      const linkedEventTitle = String(linkedEvent?.title || "").trim();
      setFeedback(linkedEventTitle ? `Opened from shared event link: ${linkedEventTitle}.` : "Opened from shared event link.");
    } else {
      setFeedback("This account does not currently have Events access.");
    }

    if (typeof navigation?.setParams === "function") {
      navigation.setParams({ openAction: undefined, eventId: undefined, source: undefined });
    }
  }, [events, navigation, openChurchLifeAction, route?.params?.eventId, route?.params?.openAction, visibleChurchLifeActions]);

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

    openChurchLifeAction("events");
    setFeedback("Opened from shared ticket link.");
    openMemberEventTicketModal({ ticketValue: ticketToken }).catch((err) => {
      setError(err?.message || "Could not open ticket.");
    });

    if (typeof navigation?.setParams === "function") {
      navigation.setParams({ ticket: undefined, ticketToken: undefined, source: undefined });
    }
  }, [navigation, openChurchLifeAction, openMemberEventTicketModal, route?.params?.ticket, route?.params?.ticketToken, visibleChurchLifeActions]);

  useEffect(() => {
    if (!activeVolunteerTerms.length || !hasPendingVolunteerTerms) {
      pendingVolunteerTermsPromptedRef.current = false;
      return;
    }
    if (pendingVolunteerTermsPromptedRef.current) return;
    pendingVolunteerTermsPromptedRef.current = true;
    if (activeAction !== "volunteer") {
      openChurchLifeAction("volunteer");
    } else {
      setChurchLifeActionOpen(true);
    }
    setFeedback("Accept your department terms to unlock volunteer actions.");
  }, [activeAction, activeVolunteerTerms.length, hasPendingVolunteerTerms, openChurchLifeAction]);

  useEffect(() => {
    if (prayerUrgency !== "URGENT") return;
    if (!CHURCH_LIFE_PRAYER_URGENT_CATEGORIES.has(prayerCategory)) {
      setPrayerCategory("HEALTH");
    }
    if (prayerVisibility !== "RESTRICTED") {
      setPrayerVisibility("RESTRICTED");
    }
  }, [prayerUrgency, prayerCategory, prayerVisibility]);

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
      .catch(() => { /* best-effort prefetch — user sees empty list, not an error */ })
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
    if (booting) return;
    if (!sessionToken) {
      navigation.replace("Login");
      return;
    }

    if (!silent) setLoading(true);
    setError("");

    try {
      const queuedSync = await flushChurchLifeOfflineQueue();
      const statusRes = await getChurchLifeStatus();
      setStatus(statusRes || { active: false, memberId: null, subscription: null });
      if (queuedSync.flushed > 0) {
        setFeedback(`Synced ${queuedSync.flushed} saved Church Life action${queuedSync.flushed === 1 ? "" : "s"}.`);
      }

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
        setActiveChildrenPickupItems([]);
        setHouseholdChildren([]);
        setHouseholdCandidates([]);
        householdCandidatesPrefetchedRef.current = false;
        setEditingHouseholdChildId("");
        setEditingHouseholdChildName("");
        setFamilyRelationships([]);
        setFamilyCandidates([]);
        return;
      }

      const [
        servicesRes,
        eventsRes,
        groupsRes,
        volunteerTermsRes,
        volunteerSchedulesRes,
        prayersRes,
        childrenRes,
        householdRes,
        familyRes,
        activeChildrenPickupRes,
      ] =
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
        getMyActiveChildrenCheckins().catch((err) => {
          if (shouldIgnoreChurchLifeModuleError(err)) {
            return { items: [], unavailable: true };
          }
          throw err;
        }),
      ]);
      const todayServiceIso = new Date().toISOString().slice(0, 10);
      const serviceRows = Array.isArray(servicesRes?.services) ? servicesRes.services : [];
      const visibleServiceRows = sortChurchLifeServicesAscending(
        serviceRows.filter((service) => {
          const serviceDateKey = getChurchLifeServiceDateKey(service);
          return !serviceDateKey || serviceDateKey >= todayServiceIso;
        })
      );
      setServices(visibleServiceRows);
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
      setActiveChildrenPickupItems(Array.isArray(activeChildrenPickupRes?.items) ? activeChildrenPickupRes.items : []);
    } catch (err) {
      setError(err?.message || "Could not load Home.");
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  }, [booting, flushChurchLifeOfflineQueue, navigation, profile?.organizationId || profile?.churchId, sessionToken, shouldIgnoreChurchLifeModuleError]);

  useEffect(() => {
    loadChurchLife();
    const unsubscribe = navigation.addListener("focus", () => {
      loadChurchLife({ silent: true });
    });
    return unsubscribe;
  }, [navigation, loadChurchLife]);

  useEffect(() => {
    if (!status?.active || kioskMode) return undefined;
    let cancelled = false;
    const refreshActiveChildren = async () => {
      try {
        const res = await getMyActiveChildrenCheckins();
        if (!cancelled) {
          setActiveChildrenPickupItems(Array.isArray(res?.items) ? res.items : []);
        }
      } catch (_err) {
        // Best-effort refresh; the full Church Life loader owns visible errors.
      }
    };
    const timer = setInterval(refreshActiveChildren, 30000);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [kioskMode, status?.active]);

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

  const submitVolunteerTermsDecline = async (term) => {
    const termId = String(term?.id || "").trim();
    if (!termId) throw new Error("Volunteer term reference is missing.");
    setAcceptingVolunteerTermId(termId);
    setError("");
    try {
      await declineChurchLifeVolunteerTerm(termId);
      setFeedback("Department terms declined.");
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
      if (isLikelyNetworkError(err)) {
        await enqueueChurchLifeOfflineAction({
          type: "checkin",
          payload: {
            serviceId,
            method: checkInMethod,
            notes: String(checkInNotes || "").trim() || undefined,
          },
        });
        setCheckInNotes("");
        setFeedback("No connection. Check-in saved and will sync automatically.");
        return;
      }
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
    const reason = String(apologyReason === "Other" ? apologyCustomReason : apologyReason || "").trim();
    const message = String(apologyMessage || "").trim();
    if (!reason && !message) throw new Error("Add a reason or short message.");
    try {
      const response = await createChurchLifeApology({
        serviceId,
        reason: reason || undefined,
        message: message || undefined,
      });
      setApologyReason("");
      setApologyCustomReason("");
      setApologyMessage("");
      setFeedback(`Apology submitted for ${response?.service?.serviceName || "service"}.`);
      await loadChurchLife({ silent: true });
    } catch (err) {
      if (isLikelyNetworkError(err)) {
        await enqueueChurchLifeOfflineAction({
          type: "apology",
          payload: {
            serviceId,
            reason: reason || undefined,
            message: message || undefined,
          },
        });
        setApologyReason("");
        setApologyCustomReason("");
        setApologyMessage("");
        setFeedback("No connection. Apology saved and will sync automatically.");
        return;
      }
      throw err;
    }
  };

  const submitPrayer = async () => {
    const message = String(prayerMessage || "").trim();
    if (!message) throw new Error("Prayer message is required.");
    const subject = String(prayerSubject || "").trim();
    try {
      await createChurchLifePrayerRequest({
        category: prayerCategory,
        visibility: prayerVisibility,
        subject: prayerUrgency === "URGENT" && subject ? `URGENT • ${subject}` : subject || undefined,
        message,
      });
      setPrayerSubject("");
      setPrayerMessage("");
      setPrayerUrgency("NORMAL");
      setFeedback("Prayer request sent to your church team.");
      await loadChurchLife({ silent: true });
    } catch (err) {
      if (isLikelyNetworkError(err)) {
        await enqueueChurchLifeOfflineAction({
          type: "prayer",
          payload: {
            category: prayerCategory,
            visibility: prayerVisibility,
            subject: prayerUrgency === "URGENT" && subject ? `URGENT • ${subject}` : subject || undefined,
            message,
          },
        });
        setPrayerSubject("");
        setPrayerMessage("");
        setPrayerUrgency("NORMAL");
        setFeedback("No connection. Prayer request saved and will sync automatically.");
        return;
      }
      throw err;
    }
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
          provider: checkout?.provider || null,
          recipientChurchName: profile?.churchName || null,
        },
      });
      await openIntegratedCheckout(checkoutUrl, { provider: checkout?.provider });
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
    setFeedback(reused ? `Registration already cancelled for ${title}.` : `Registration cancelled for ${title}.`);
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
  const getChurchLifeServiceDateKey = (service) => {
    const raw = String(service?.serviceDate || service?.startsAt || "").trim();
    return raw ? raw.slice(0, 10) : "";
  };
  const sortChurchLifeServicesAscending = (rows) =>
    [...(Array.isArray(rows) ? rows : [])].sort((left, right) => {
      const leftStartsAt = Date.parse(String(left?.startsAt || left?.serviceDate || ""));
      const rightStartsAt = Date.parse(String(right?.startsAt || right?.serviceDate || ""));
      if (Number.isFinite(leftStartsAt) && Number.isFinite(rightStartsAt) && leftStartsAt !== rightStartsAt) {
        return leftStartsAt - rightStartsAt;
      }
      return getChurchLifeServiceDateKey(left).localeCompare(getChurchLifeServiceDateKey(right));
    });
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
  const churchLifePrimaryHeadingStyle = {
    color: palette.text,
    fontFamily: Brand.fonts.display,
    fontSize: typography.h2,
    lineHeight: 20,
    letterSpacing: -0.32,
  };
  const churchLifeCardHeadingStyle = {
    color: palette.text,
    fontFamily: Brand.fonts.display,
    fontSize: 15,
    lineHeight: 18,
    letterSpacing: -0.24,
  };
  const renderSheetTextAreaStyle = (minimumHeight = 96) => ({
    borderWidth: 1,
    borderColor: palette.border,
    borderRadius: radius.md,
    backgroundColor: palette.card,
    color: palette.text,
    paddingHorizontal: spacing.md,
    paddingVertical: spacing.sm,
    minHeight: minimumHeight,
    textAlignVertical: "top",
    fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
    fontSize: 14,
  });
  const renderActiveChildrenPickupCards = () => {
    if (!activeChildrenPickupItems.length) return null;
    return (
      <Card style={{ gap: spacing.md }} padding={spacing.lg}>
        <SectionTitle title="Children to pick up" subtitle="Show this QR at the kids desk." />
        <View style={{ gap: spacing.md }}>
          {activeChildrenPickupItems.map((item, index) => {
            const pickup = item?.pickup || {};
            const qrPayload = String(pickup?.qrPayload || "").trim();
            const tokenValue = String(pickup?.token || "").trim();
            const cardKey = String(item?.checkinId || tokenValue || item?.checkedInAt || `pickup-${index}`);
            return (
              <Card
                key={cardKey}
                padding={spacing.md}
                style={{ gap: spacing.sm, alignItems: "center", borderWidth: 1, borderColor: palette.border }}
              >
                <Text style={{ color: palette.text, fontFamily: Brand.fonts.display, fontSize: 20, lineHeight: 24, textAlign: "center" }}>
                  {item?.childName || "Child"}
                </Text>
                <Text style={{ color: palette.muted, fontSize: typography.small, textAlign: "center" }}>
                  {[item?.serviceName, item?.roomName, formatDateTimeLabel(item?.checkedInAt)].filter(Boolean).join(" • ")}
                </Text>
                {qrPayload ? (
                  <View
                    style={{
                      padding: spacing.sm,
                      borderRadius: radius.md,
                      borderWidth: 1,
                      borderColor: palette.border,
                      backgroundColor: "#ffffff",
                    }}
                  >
                    <QRCode value={qrPayload} size={170} />
                  </View>
                ) : null}
                {tokenValue ? (
                  <Text
                    style={{
                      color: palette.text,
                      fontFamily: Brand.fonts.display,
                      fontSize: 22,
                      lineHeight: 26,
                      letterSpacing: 1.2,
                      textAlign: "center",
                    }}
                  >
                    {tokenValue}
                  </Text>
                ) : null}
                <Text style={{ color: palette.muted, fontSize: typography.small, textAlign: "center" }}>
                  {pickup?.instructions || "Show this to the kids' desk volunteer."}
                </Text>
              </Card>
            );
          })}
        </View>
      </Card>
    );
  };
  if (!loading && status?.active && churchLifeActionOpen) {
    return (
      <Screen
        backgroundColor={memberPalette.background}
        horizontalPadding={16}
        verticalPadding={12}
        sectionGap={16}
        contentContainerStyle={{ paddingBottom: spacing.xl }}
      >
        <View
          style={{
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            gap: spacing.md,
            minHeight: 42,
            marginBottom: spacing.md,
          }}
        >
          <Pressable
            onPress={closeChurchLifeSheet}
            style={({ pressed }) => ({
              width: 38,
              height: 38,
              borderRadius: 19,
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: memberPalette.card,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Ionicons name="chevron-back" size={19} color={memberPalette.muted} />
          </Pressable>
          <Text
            style={{
              color: memberPalette.text,
              fontFamily: Brand.fonts.display,
              fontSize: 18,
              lineHeight: 22,
              letterSpacing: -0.54,
              textAlign: "center",
            }}
          >
            {activeActionLabel}
          </Text>
          <View style={{ width: 38 }} />
        </View>

        {hasPendingVolunteerTerms && activeAction !== "volunteer" ? (
          <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.focus }} padding={spacing.md}>
            <Text style={churchLifeCardHeadingStyle}>Volunteer terms pending</Text>
            <PrimaryButton label="Open volunteer" onPress={() => openChurchLifeAction("volunteer")} disabled={busy} />
          </Card>
        ) : null}

        {(activeAction === "checkin" || activeAction === "apologies") ? (
          <Card style={{ gap: spacing.md }} padding={spacing.lg}>
            <View style={{ gap: spacing.xs }}>
              <Text style={churchLifePrimaryHeadingStyle}>Select service</Text>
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
                  {activeServiceStatus?.apologyPastoralReply ? (
                    <View
                      style={{
                        borderRadius: radius.md,
                        backgroundColor: palette.focus,
                        padding: spacing.sm,
                        gap: 2,
                      }}
                    >
                      <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.small }}>
                        Pastor replied
                      </Text>
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>
                        {activeServiceStatus.apologyPastoralReply}
                      </Text>
                    </View>
                  ) : null}
                </Card>
              </>
            ) : (
              <EmptyStateCard icon="church" title="No published services" />
            )}
          </Card>
        ) : null}

        {activeAction === "checkin" ? (
          <Card style={{ gap: spacing.md }} padding={spacing.lg}>
            <SectionTitle title="Check in" />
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
            <SectionTitle title="Submit apology" />
            <ChoicePillRow
              options={CHURCH_LIFE_APOLOGY_REASONS.map((reason) => ({ value: reason, label: reason }))}
              value={apologyReason || ""}
              onChange={(next) => {
                const nextReason = String(next || "");
                setApologyReason(nextReason);
                if (nextReason !== "Other") setApologyCustomReason("");
              }}
            />
            {apologyReason === "Other" ? (
              <TextField
                label="Other reason"
                value={apologyCustomReason}
                onChangeText={setApologyCustomReason}
                placeholder="Type your reason"
              />
            ) : null}
            <View style={{ gap: spacing.xs }}>
              <Text style={{ color: palette.muted, fontSize: typography.small, fontWeight: "600" }}>Message (optional)</Text>
              <TextInput
                value={apologyMessage}
                onChangeText={setApologyMessage}
                multiline
                numberOfLines={4}
                placeholder="Add a short message"
                placeholderTextColor={palette.muted}
                style={renderSheetTextAreaStyle(96)}
              />
            </View>
            <PrimaryButton label={busy ? "Submitting..." : "Submit apology"} onPress={() => performAction(submitApology)} disabled={busy || !selectedService} />
          </Card>
        ) : null}

        {activeAction === "prayer" ? (
          <Card style={{ gap: spacing.md }} padding={spacing.lg}>
            <SectionTitle title="Prayer request" />
            <ChoicePillRow
              options={[
                { value: "NORMAL", label: "Normal" },
                { value: "URGENT", label: "Urgent" },
              ]}
              value={prayerUrgency}
              onChange={(next) => setPrayerUrgency(String(next || "NORMAL"))}
            />
            {prayerUrgency === "URGENT" ? (
              <Text style={{ color: palette.primary, fontSize: typography.small, lineHeight: 18 }}>Urgent</Text>
            ) : null}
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
                style={renderSheetTextAreaStyle(120)}
              />
            </View>
            <PrimaryButton label={busy ? "Sending..." : "Send prayer request"} onPress={() => performAction(submitPrayer)} disabled={busy} />
          </Card>
        ) : null}

        {activeAction === "events" ? (
          <Card style={{ gap: spacing.md }} padding={spacing.lg}>
            <SectionTitle title="Upcoming events" />
            {events.length ? (
              <View style={{ gap: spacing.md }}>
                {events.map((event) => {
                  const posterUri = String(event?.posterUrl || event?.posterDataUrl || "").trim();
                  const registrationStatus = String(event?.myRegistrationStatus || "").trim().toUpperCase();
                  const isRegistered = registrationStatus === "REGISTERED";
                  const isCheckedIn = registrationStatus === "CHECKED_IN";
                  const isTicketed = event?.isTicketed === true && Number(event?.price || 0) > 0;
                  const capacityRaw = Number(event?.capacity || 0);
                  const hasCapacity = Number.isFinite(capacityRaw) && capacityRaw > 0;
                  const registrationsCount = Math.max(0, Number(event?.registrationsCount || 0));
                  const availableSpots = hasCapacity
                    ? Math.max(Number.isFinite(Number(event?.availableSpots)) ? Number(event?.availableSpots) : capacityRaw - registrationsCount, 0)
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
                          <Image source={{ uri: posterUri }} style={{ width: "100%", height: 240, backgroundColor: palette.card }} resizeMode="contain" />
                        </Pressable>
                      ) : null}
                      <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "800" }}>{event?.title || "Event"}</Text>
                      <Body>{formatDateTimeLabel(event?.startsAt)}</Body>
                      {event?.venue ? <Body>{event.venue}</Body> : null}
                      {event?.isTicketed && Number.isFinite(Number(event?.price)) ? <Body>Ticket: {money(event?.price)}</Body> : null}
                      {hasCapacity ? (
                        <Body>Seats: {registrationsCount}/{Math.trunc(capacityRaw)}{isFull ? " (Full)" : ""}</Body>
                      ) : (
                        <Body>Registrations: {registrationsCount}</Body>
                      )}
                      {registrationStatus ? (
                        <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                          Your status: {registrationStatus.replace(/_/g, " ")}
                        </Text>
                      ) : null}
                      {event?.description ? <Text style={{ color: palette.muted }}>{event.description}</Text> : null}
                      {(isRegistered || isCheckedIn) ? (
                        <View style={{ gap: spacing.xs }}>
                          <PrimaryButton
                            label={busy || eventTicketLoading ? "Loading..." : "View ticket"}
                            variant="secondary"
                            onPress={() => performAction(() => openMemberEventTicketModal({ eventId: event?.id }))}
                            disabled={busy || eventTicketLoading}
                          />
                          {isRegistered ? (
                            <PrimaryButton
                              label={busy ? "Saving..." : "Cancel registration"}
                              variant="ghost"
                              onPress={() => performAction(() => submitEventRegistrationCancel(event))}
                              disabled={busy}
                            />
                          ) : null}
                        </View>
                      ) : (
                        <View style={{ gap: spacing.xs }}>
                          <PrimaryButton
                            label={busy ? "Saving..." : isTicketed ? "Buy ticket" : "Register"}
                            onPress={() => performAction(() => submitEventRegistration(event))}
                            disabled={busy || !canRegister}
                          />
                        </View>
                      )}
                    </Card>
                  );
                })}
              </View>
            ) : (
              <EmptyStateCard icon="calendar" title="No events right now" />
            )}
          </Card>
        ) : null}

        {activeAction === "volunteer" ? (
          <Card style={{ gap: spacing.md }} padding={spacing.lg}>
            <SectionTitle title="Volunteer ministry" />
            {volunteerTerms.length ? (
              <View style={{ gap: spacing.sm }}>
                {volunteerTerms.map((term) => {
                  const ministryName = String(term?.ministryName || "Ministry").trim() || "Ministry";
                  const roleName = String(term?.ministryRoleName || "Role").trim() || "Role";
                  const statusText = String(term?.status || "ACTIVE").trim().toUpperCase();
                  const joinedLabel = term?.startDate ? formatDateLabel(term.startDate) : "Not set";
                  const endDateLabel = term?.endDate ? formatDateLabel(term.endDate) : "Open-ended";
                  const termMonths = Number(term?.termLengthMonths || 0);
                  const roleType = formatTokenLabel(term?.roleType || "MEMBER");
                  const responsibilities = Array.isArray(term?.departmentPolicy?.responsibilitiesTemplate)
                    ? term.departmentPolicy.responsibilitiesTemplate
                    : [];
                  const jobDescription = String(term?.departmentPolicy?.jobDescription || responsibilities.join("\n") || "").trim();
                  return (
                    <Card key={String(term?.id || `${ministryName}-${roleName}`)} style={{ gap: spacing.xs }} padding={spacing.md}>
                      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                        <Text style={churchLifeCardHeadingStyle}>{`${ministryName} (${roleName})`}</Text>
                        <StatusChip label={statusText} active={statusText === "ACTIVE" || statusText === "REVIEW_DUE"} />
                      </View>
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>
                        {`Position: ${roleType} · Joined: ${joinedLabel}`}
                      </Text>
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>
                        {`Serving term: ${termMonths || 12} months · Ends: ${endDateLabel}`}
                      </Text>
                      <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                        {volunteerServiceRatingLabel(term)}
                      </Text>
                      {jobDescription ? (
                        <Text style={{ color: palette.text, fontSize: typography.small }}>
                          {jobDescription}
                        </Text>
                      ) : null}
                      {term?.termsAcceptancePending ? (
                        <Card style={{ gap: spacing.xs, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.background }} padding={spacing.sm}>
                          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.small }}>
                            {String(term?.departmentPolicy?.memberTermsTitle || "Volunteer terms")}
                          </Text>
                          {term?.memberTermsStatus === "DECLINED" ? (
                            <Text style={{ color: palette.danger || palette.error || palette.muted, fontSize: typography.small, fontWeight: "700" }}>
                              You previously selected: I do not agree
                            </Text>
                          ) : null}
                          {term?.departmentPolicy?.memberTermsText ? (
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>
                              {String(term.departmentPolicy.memberTermsText)}
                            </Text>
                          ) : null}
                          <PrimaryButton
                            label={acceptingVolunteerTermId === String(term?.id || "") && busy ? "Saving..." : "I agree"}
                            onPress={() => performAction(() => submitVolunteerTermsAcceptance(term))}
                            disabled={busy || acceptingVolunteerTermId === String(term?.id || "")}
                          />
                          <PrimaryButton
                            label={acceptingVolunteerTermId === String(term?.id || "") && busy ? "Saving..." : "I do not agree"}
                            variant="secondary"
                            onPress={() => performAction(() => submitVolunteerTermsDecline(term))}
                            disabled={busy || acceptingVolunteerTermId === String(term?.id || "")}
                          />
                        </Card>
                      ) : term?.memberTermsStatus === "ACCEPTED" ? (
                        <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                          {`Terms accepted${term?.memberTermsAcceptedAt ? ` · ${formatDateLabel(term.memberTermsAcceptedAt)}` : ""}`}
                        </Text>
                      ) : term?.memberTermsStatus === "DECLINED" ? (
                        <Text style={{ color: palette.danger || palette.error || palette.muted, fontSize: typography.small, fontWeight: "700" }}>
                          Terms declined
                        </Text>
                      ) : null}
                    </Card>
                  );
                })}
              </View>
            ) : (
              <EmptyStateCard icon="handshake" title="No volunteer roles yet" />
            )}
          </Card>
        ) : null}

        {activeAction === "children" ? (
          <>
            {renderActiveChildrenPickupCards()}
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Children pickup" />
              {childrenCheckIns.length ? (
                <View style={{ gap: spacing.sm }}>
                  {childrenCheckIns.map((row) => {
                    const checkedOut = String(row?.status || "").toUpperCase() === "CHECKED_OUT";
                    const childLabel = row?.childName || row?.childMemberId || "Child";
                    return (
                      <Card key={String(row?.id || `${row?.childMemberId || "child"}-${row?.checkedInAt || ""}`)} style={{ gap: spacing.xs }} padding={spacing.md}>
                        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                          <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>{childLabel}</Text>
                          <StatusChip label={checkedOut ? "CHECKED OUT" : "CHECKED IN"} active={!checkedOut} />
                        </View>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          Checked in: {formatDateTimeLabel(row?.checkedInAt)}
                        </Text>
                        {!checkedOut ? (
                          <PrimaryButton
                            label={busy ? "Confirming..." : "Confirm pickup"}
                            onPress={() => performAction(() => submitChildPickup(row?.id, childLabel))}
                            disabled={busy || !row?.id}
                          />
                        ) : null}
                      </Card>
                    );
                  })}
                </View>
              ) : (
                <EmptyStateCard icon="child" title="No children to collect" />
              )}
            </Card>
          </>
        ) : null}

        {activeAction === "family" ? (
          <Card style={{ gap: spacing.md }} padding={spacing.lg}>
            <SectionTitle title="Family Tree" />
            <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
              <Text style={churchLifeCardHeadingStyle}>Current family network</Text>
              {familyRelationships.length ? (
                <ScrollView
                  nestedScrollEnabled
                  keyboardShouldPersistTaps="handled"
                  showsVerticalScrollIndicator
                  style={{ maxHeight: Math.min(320, viewportHeight * 0.32) }}
                  contentContainerStyle={{ gap: spacing.sm, paddingRight: spacing.xs }}
                >
                  {familyRelationships.map((relationship) => {
                    const related = relationship?.relatedMember || {};
                    const relatedName = String(related?.fullName || related?.memberId || "").trim() || "Family member";
                    return (
                      <Card key={String(relationship?.id || relatedName)} style={{ gap: spacing.xs, borderWidth: 1, borderColor: palette.border }} padding={spacing.sm}>
                        <Text style={{ color: palette.text, fontWeight: "700" }}>{relatedName}</Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {formatTokenLabel(relationship?.relationshipType || "OTHER")}
                        </Text>
                        <PrimaryButton
                          label={busy ? "Updating..." : "Remove from tree"}
                          variant="secondary"
                          onPress={() => performAction(() => submitFamilyRelationshipRemove(relationship))}
                          disabled={busy || !relationship?.id}
                        />
                      </Card>
                    );
                  })}
                </ScrollView>
              ) : (
                <Body muted>No family members linked yet.</Body>
              )}
            </Card>
            <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
              <Text style={churchLifeCardHeadingStyle}>Add member from CRM</Text>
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
                <ScrollView
                  nestedScrollEnabled
                  keyboardShouldPersistTaps="handled"
                  showsVerticalScrollIndicator
                  style={{ maxHeight: Math.min(280, viewportHeight * 0.28) }}
                  contentContainerStyle={{ gap: spacing.sm, paddingRight: spacing.xs }}
                >
                  {familyCandidates.map((member) => {
                    const memberPk = String(member?.memberPk || "").trim();
                    const memberLabel = String(member?.fullName || member?.memberId || "").trim() || "Member";
                    return (
                      <Card key={memberPk || memberLabel} style={{ gap: spacing.xs }} padding={spacing.sm}>
                        <Text style={{ color: palette.text, fontWeight: "700" }}>{memberLabel}</Text>
                        <PrimaryButton
                          label={busy ? "Saving..." : "Add to family tree"}
                          onPress={() => performAction(() => submitFamilyRelationshipAdd(member))}
                          disabled={busy || !memberPk || member?.alreadyRelated === true}
                        />
                      </Card>
                    );
                  })}
                </ScrollView>
              ) : null}
            </Card>
          </Card>
        ) : null}

        {activeAction === "household" ? (
          <Card style={{ gap: spacing.md }} padding={spacing.lg}>
            <SectionTitle title="Household from CRM" />
            <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
              <Text style={churchLifeCardHeadingStyle}>Current household members</Text>
              {householdChildren.length ? (
                <View style={{ gap: spacing.sm }}>
                  {householdChildren.map((child) => {
                    const childId = String(child?.id || "").trim();
                    const isEditingChild = childId && childId === editingHouseholdChildId;
                    const childLabel = String(child?.childName || child?.childMemberName || child?.childMemberId || "").trim() || "Household member";
                    return (
                      <Card key={String(child?.id || childLabel)} style={{ gap: spacing.xs }} padding={spacing.sm}>
                        <Text style={{ color: palette.text, fontWeight: "700" }}>{childLabel}</Text>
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
                              <PrimaryButton label="Cancel" variant="ghost" onPress={cancelHouseholdChildEdit} disabled={busy} style={{ flex: 1 }} />
                            </View>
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
              <Text style={churchLifeCardHeadingStyle}>Add from CRM</Text>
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
                  searchHouseholdMembers({ allowEmpty: true }).catch((err) => setError(err?.message || "Could not load CRM members."));
                }}
                disabled={householdSearching || busy}
              />
              {householdCandidates.length ? (
                <View style={{ gap: spacing.sm }}>
                  {householdCandidates.map((member) => {
                    const memberPk = String(member?.memberPk || "").trim();
                    const memberLabel = String(member?.fullName || member?.memberId || "").trim() || "Member";
                    return (
                      <Card key={memberPk || memberLabel} style={{ gap: spacing.xs }} padding={spacing.sm}>
                        <Text style={{ color: palette.text, fontWeight: "700" }}>{memberLabel}</Text>
                        <PrimaryButton
                          label={busy ? "Saving..." : "Add to household"}
                          onPress={() => performAction(() => submitHouseholdMemberAdd(member))}
                          disabled={busy || !memberPk || member?.alreadyLinked === true}
                        />
                      </Card>
                    );
                  })}
                </View>
              ) : null}
            </Card>
          </Card>
        ) : null}

        {activeAction === "groups" ? (
          <Card style={{ gap: spacing.md }} padding={spacing.lg}>
            <SectionTitle title="My groups" />
            {groups.length ? (
              <View style={{ gap: spacing.md }}>
                <ChoicePillRow
                  options={groups.map((group) => ({ value: group.id, label: group.name || "Group" }))}
                  value={selectedGroup?.id || ""}
                  onChange={setSelectedGroupId}
                  mapLabel={(option) => option.label}
                />
                {groupMeetings.length ? (
                  <View style={{ gap: spacing.sm }}>
                    {groupMeetings.slice(0, 8).map((meeting) => (
                      <Card key={String(meeting?.id || `${meeting?.meetingDate || ""}-${meeting?.status || ""}`)} style={{ gap: spacing.xs }} padding={spacing.md}>
                        <Text style={{ color: palette.text, fontWeight: "700" }}>{formatDateLabel(meeting?.meetingDate || meeting?.startsAt)}</Text>
                        {meeting?.location ? <Text style={{ color: palette.muted, fontSize: typography.small }}>{meeting.location}</Text> : null}
                      </Card>
                    ))}
                  </View>
                ) : (
                  <EmptyStateCard icon="people" title="No group meetings yet" />
                )}
              </View>
            ) : (
              <EmptyStateCard icon="people" title="No group assignment yet" />
            )}
          </Card>
        ) : null}
      </Screen>
    );
  }

  return (
    <Screen
      contentContainerStyle={{ paddingBottom: spacing.xl, flexGrow: 1 }}
      footerContainerStyle={{ paddingTop: spacing.sm }}
      disableKeyboardAvoiding
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="ChurchLife" profile={profile} /> : null}
      backgroundColor={memberPalette.background}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={16}
    >
      <View
        style={{
          minHeight: 36,
          flexDirection: "row",
          alignItems: "center",
          justifyContent: "space-between",
          marginBottom: spacing.sm,
        }}
      >
        <Pressable
          onPress={() => navigation.goBack?.()}
          style={({ pressed }) => ({
            width: 36,
            height: 36,
            borderRadius: 18,
            alignItems: "center",
            justifyContent: "center",
            backgroundColor: memberPalette.card,
            opacity: pressed ? 0.7 : 1,
          })}
        >
          <Ionicons name="chevron-back" size={18} color={memberPalette.muted} />
        </Pressable>
        <View style={{ flex: 1, alignItems: "center", gap: 2, paddingHorizontal: spacing.sm }}>
          <Text
            style={{
              color: memberPalette.text,
              fontFamily: Brand.fonts.display,
              fontSize: 16,
              lineHeight: 20,
              letterSpacing: -0.48,
            }}
          >
            Church Life
          </Text>
          {profile?.churchName ? (
            <Text
              numberOfLines={1}
              style={{
                color: memberPalette.muted,
                fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
                fontSize: 11,
                lineHeight: 14,
                maxWidth: "100%",
              }}
            >
              {profile.churchName}
            </Text>
          ) : null}
        </View>
        <MemberAlertsButton navigation={navigation} size={36} />
      </View>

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
          icon="lock"
          title="Church Life is locked"
          actionLabel="Go to giving"
          onAction={() => navigation.navigate("Give")}
        />
      ) : null}

      {!loading && status?.active ? (
        <View
          style={{
            minHeight: Math.max(520, viewportHeight - (showMemberTabs ? 220 : 150)),
            justifyContent: "center",
            gap: spacing.xl + spacing.md,
            paddingTop: spacing.lg,
            paddingBottom: spacing.xl,
          }}
        >
          <View style={{ gap: spacing.xl + spacing.sm }}>
          <View
            style={{
              alignItems: "center",
              justifyContent: "center",
              gap: spacing.sm,
              paddingHorizontal: spacing.lg,
            }}
          >
            <ChurchLogoAvatar profile={profile} size={88} />
            <Text
              numberOfLines={1}
              style={{
                color: memberPalette.text,
                fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                fontSize: 18,
                lineHeight: 24,
                maxWidth: "100%",
                textAlign: "center",
              }}
            >
              {profile?.churchName || "Your church"}
            </Text>
            {!churchLifeLogoUri ? (
              <Text
                style={{
                  color: memberPalette.muted,
                  fontFamily: Brand.fonts.body,
                  fontSize: 12,
                  lineHeight: 16,
                  textAlign: "center",
                }}
              >
                Ask an admin to add the church logo in Church settings.
              </Text>
            ) : null}
          </View>
	          <View style={{ gap: spacing.md }}>
            <Text
              style={{
                color: memberPalette.muted,
                fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                fontSize: 10,
                letterSpacing: 1.6,
                textTransform: "uppercase",
                paddingHorizontal: spacing.lg,
              }}
            >
              This Sunday
            </Text>
            <View
              style={{
                borderRadius: radius.md,
                borderWidth: 1,
                borderColor: memberPalette.border,
                backgroundColor: memberPalette.card,
                minHeight: 112,
                paddingVertical: spacing.lg,
                paddingHorizontal: spacing.lg,
                gap: spacing.md,
              }}
            >
              <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.md }}>
                <View style={{ flex: 1, gap: 3 }}>
                  <Text
                    style={{
                      color: memberPalette.text,
                      fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                      fontSize: 15,
                    }}
                  >
                    {sundayCardLabel}
                  </Text>
                  {selectedService?.startsAt ? (
                    <Text style={{ color: memberPalette.muted, fontSize: 12, fontFamily: Brand.fonts.body }}>
                      {formatDateTimeLabel(selectedService.startsAt)}
                    </Text>
                  ) : null}
                </View>
                <StatusChip label={sundayStatus.label} active={sundayStatus.active} />
              </View>
              {canCheckInFromHome ? (
                <Pressable
                  onPress={() => openChurchLifeAction("checkin")}
                  style={({ pressed }) => ({
                    minHeight: 50,
                    borderRadius: radius.pill,
                    backgroundColor: memberPalette.primary,
                    paddingHorizontal: spacing.lg,
                    flexDirection: "row",
                    alignItems: "center",
                    justifyContent: "space-between",
                    opacity: pressed ? 0.86 : 1,
                  })}
                >
                  <Text
                    style={{
                      color: memberPalette.onPrimary,
                      fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                      fontSize: 15,
                    }}
                  >
                    Check in now
                  </Text>
                  <Ionicons name="arrow-forward" size={18} color={memberPalette.onPrimary} />
                </Pressable>
              ) : null}
            </View>
          </View>

          <View style={{ gap: spacing.md }}>
            <Text
              style={{
                color: memberPalette.muted,
                fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                fontSize: 10,
                letterSpacing: 1.6,
                textTransform: "uppercase",
                paddingHorizontal: spacing.lg,
              }}
            >
              Church tools
            </Text>
            <Card style={{ gap: 0, borderColor: memberPalette.border, backgroundColor: memberPalette.card }} padding={0}>
              {churchLifeSecondaryActions.map((item, index, rows) => (
                <Pressable
                  key={item.key}
                  onPress={() => openChurchLifeAction(item.key)}
                  style={({ pressed }) => ({
                    minHeight: 68,
                    paddingVertical: spacing.md,
                    paddingHorizontal: spacing.lg,
                    flexDirection: "row",
                    alignItems: "center",
                    gap: spacing.md,
                    borderBottomWidth: index === rows.length - 1 ? 0 : StyleSheet.hairlineWidth,
                    borderBottomColor: memberPalette.border,
                    backgroundColor: pressed ? memberPalette.focus : "transparent",
                    opacity: pressed ? 0.88 : 1,
                  })}
                >
                  <View
                    style={{
                      width: 38,
                      height: 38,
                      borderRadius: radius.md,
                      alignItems: "center",
                      justifyContent: "center",
                      backgroundColor: memberPalette.focus,
                    }}
                  >
                    <Ionicons name={item.icon} size={18} color={memberPalette.primary} />
                  </View>
                  <View style={{ flex: 1, gap: 2 }}>
                    <Text
                      numberOfLines={1}
                      style={{
                        color: memberPalette.text,
                        fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                        fontSize: 15,
                      }}
                    >
                      {item.label}
                    </Text>
                    <Text
                      numberOfLines={2}
                      style={{
                        color: memberPalette.muted,
                        fontFamily: Brand.fonts.body,
                        fontSize: 12,
                        lineHeight: 16,
                      }}
                    >
                      {item.meta}
                    </Text>
                  </View>
                  <Ionicons name="chevron-forward" size={18} color={memberPalette.muted} />
                </Pressable>
              ))}
              {!churchLifeSecondaryActions.length ? (
                <View style={{ padding: spacing.lg }}>
                  <Body muted>No extra tools are enabled for this church yet.</Body>
                </View>
                ) : null}
            </Card>
          </View>

          </View>

          {false && hasPendingVolunteerTerms && activeAction !== "volunteer" ? (
            <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.focus }} padding={spacing.md}>
              <Text style={churchLifeCardHeadingStyle}>
                Volunteer terms pending
              </Text>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Open Volunteer and accept department terms before serving workflows continue.
              </Text>
              <PrimaryButton label="Open volunteer" onPress={() => setActiveAction("volunteer")} disabled={busy} />
            </Card>
          ) : null}

          {shouldShowChurchLifeDetails && activeAction === "events" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Upcoming events" />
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
                            Ticketed event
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
                <EmptyStateCard icon="calendar" title="No events right now" />
              )}
            </Card>
          ) : null}

          {shouldShowChurchLifeDetails && activeAction === "groups" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="My groups" />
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
                      <Text style={churchLifeCardHeadingStyle}>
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
                    <EmptyStateCard icon="people" title="No group meetings yet" />
                  )}
                </View>
              ) : (
                <EmptyStateCard icon="people" title="No group assignment yet" />
              )}
            </Card>
          ) : null}

          {shouldShowChurchLifeDetails && activeAction === "volunteer" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Volunteer ministry" />

              {hasPendingVolunteerTerms ? (
                <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.focus }} padding={spacing.md}>
                  <Text style={churchLifeCardHeadingStyle}>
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
                    const joinedLabel = term?.startDate ? formatDateLabel(term.startDate) : "Not set";
                    const termMonths = Number(term?.termLengthMonths || 0);
                    const roleType = formatTokenLabel(term?.roleType || "MEMBER");
                    const policySections = Array.isArray(term?.departmentPolicy?.appSections) ? term.departmentPolicy.appSections : [];
                    const policySectionsLabel = policySections.length
                      ? policySections.map((section) => volunteerAppSectionLabel(section)).join(", ")
                      : "Volunteer";
                    const responsibilities = Array.isArray(term?.departmentPolicy?.responsibilitiesTemplate)
                      ? term.departmentPolicy.responsibilitiesTemplate
                      : [];
                    const jobDescription = String(term?.departmentPolicy?.jobDescription || responsibilities.join("\n") || "").trim();
                    const alertScopeLabel = volunteerAlertScopeLabel(term?.departmentPolicy?.alertScope);
                    const alertLocationLabel = term?.departmentPolicy?.alertIncludeLocation === false ? "no location" : "with location";
                    return (
                      <Card
                        key={String(term?.id || `${ministryName}-${roleName}-${term?.startDate || ""}`)}
                        style={{ gap: spacing.xs }}
                        padding={spacing.md}
                      >
                        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                          <Text style={churchLifeCardHeadingStyle}>
                            {`${ministryName} (${roleName})`}
                          </Text>
                          <StatusChip label={statusText} active={statusText === "ACTIVE" || statusText === "REVIEW_DUE"} />
                        </View>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {`Position: ${roleType} · Joined: ${joinedLabel}`}
                        </Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {`Serving term: ${termMonths || 12} months · Ends: ${endDateLabel}`}
                        </Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {`Load: ${String(term?.loadLevel || "NORMAL")} · Active roles: ${Number(term?.activeRolesCount || 0)}`}
                        </Text>
                        <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                          {volunteerServiceRatingLabel(term)}
                        </Text>
                        {jobDescription ? (
                          <Card style={{ gap: spacing.xs, borderWidth: 1, borderColor: palette.border, backgroundColor: palette.background }} padding={spacing.sm}>
                            <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.small }}>
                              Job description
                            </Text>
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>
                              {jobDescription}
                            </Text>
                          </Card>
                        ) : null}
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
                            {term?.memberTermsStatus === "DECLINED" ? (
                              <Text style={{ color: palette.danger || palette.error || palette.muted, fontSize: typography.small, fontWeight: "700" }}>
                                You previously selected: I do not agree
                              </Text>
                            ) : null}
                            {term?.departmentPolicy?.memberTermsText ? (
                              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                                {String(term.departmentPolicy.memberTermsText)}
                              </Text>
                            ) : null}
                            <PrimaryButton
                              label={acceptingVolunteerTermId === String(term?.id || "") && busy ? "Saving..." : "I agree"}
                              onPress={() => performAction(() => submitVolunteerTermsAcceptance(term))}
                              disabled={busy || acceptingVolunteerTermId === String(term?.id || "")}
                            />
                            <PrimaryButton
                              label={acceptingVolunteerTermId === String(term?.id || "") && busy ? "Saving..." : "I do not agree"}
                              variant="secondary"
                              onPress={() => performAction(() => submitVolunteerTermsDecline(term))}
                              disabled={busy || acceptingVolunteerTermId === String(term?.id || "")}
                            />
                          </Card>
                        ) : term?.memberTermsStatus === "ACCEPTED" ? (
                          <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                            {`Terms accepted${term?.memberTermsAcceptedAt ? ` · ${formatDateLabel(term.memberTermsAcceptedAt)}` : ""}`}
                          </Text>
                        ) : term?.memberTermsStatus === "DECLINED" ? (
                          <Text style={{ color: palette.danger || palette.error || palette.muted, fontSize: typography.small, fontWeight: "700" }}>
                            Terms declined
                          </Text>
                        ) : null}
                      </Card>
                    );
                  })}
                </View>
              ) : (
                <EmptyStateCard
                  icon="handshake"
                  title="No volunteer roles yet"
                />
              )}

              {volunteerLocationSummary.length ? (
                <Card style={{ gap: spacing.xs, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
                  <Text style={churchLifeCardHeadingStyle}>Where you are serving</Text>
                  {volunteerLocationSummary.map((item) => (
                    <Text key={item} style={{ color: palette.muted, fontSize: typography.small }}>
                      {`• ${item}`}
                    </Text>
                  ))}
                </Card>
              ) : null}

            </Card>
          ) : null}

          {shouldShowChurchLifeDetails && (activeAction === "checkin" || activeAction === "apologies") ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <View style={{ gap: spacing.xs }}>
                <Text style={churchLifePrimaryHeadingStyle}>Select service</Text>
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
                    {activeServiceStatus?.apologyPastoralReply ? (
                      <View
                        style={{
                          borderRadius: radius.md,
                          backgroundColor: palette.focus,
                          padding: spacing.sm,
                          gap: 2,
                        }}
                      >
                        <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.small }}>
                          Pastor replied
                        </Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {activeServiceStatus.apologyPastoralReply}
                        </Text>
                      </View>
                    ) : null}
                  </Card>
                </>
              ) : (
                <EmptyStateCard icon="church" title="No published services" />
              )}
            </Card>
          ) : null}

          {shouldShowChurchLifeDetails && activeAction === "children" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Children pickup" />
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
                  icon="child"
                  title="No children to collect"
                />
              )}
            </Card>
          ) : null}

          {shouldShowChurchLifeDetails && activeAction === "family" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Family Tree" />

              <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
                  <Text style={churchLifeCardHeadingStyle}>Current family network</Text>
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
                          <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.xs, flex: 1 }}>
                            <Ionicons name={lane.icon} size={15} color={palette.primary} />
                            <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.small }}>
                              {lane.label}
                            </Text>
                          </View>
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
                <Text style={churchLifeCardHeadingStyle}>Add member from CRM</Text>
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
                  <Body muted>No matches yet.</Body>
                )}
              </Card>
            </Card>
          ) : null}

          {shouldShowChurchLifeDetails && activeAction === "household" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Household from CRM" />

              <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
                <Text style={churchLifeCardHeadingStyle}>Current household members</Text>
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
                <Text style={churchLifeCardHeadingStyle}>Add from CRM</Text>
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
                  <Body muted>No matches yet.</Body>
                )}
              </Card>
            </Card>
          ) : null}

          {shouldShowChurchLifeDetails && activeAction === "checkin" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Check in" />
              <TextField
                label="Notes (optional)"
                value={checkInNotes}
                onChangeText={setCheckInNotes}
                placeholder="Optional check-in note"
              />
              <PrimaryButton label={busy ? "Checking in..." : "Check in now"} onPress={() => performAction(submitCheckIn)} disabled={busy || !selectedService} />
            </Card>
          ) : null}

          {shouldShowChurchLifeDetails && activeAction === "apologies" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Submit apology" />
              <ChoicePillRow
                options={CHURCH_LIFE_APOLOGY_REASONS.map((reason) => ({ value: reason, label: reason }))}
                value={apologyReason || ""}
                onChange={(next) => {
                  const nextReason = String(next || "");
                  setApologyReason(nextReason);
                  if (nextReason !== "Other") setApologyCustomReason("");
                }}
              />
              {apologyReason === "Other" ? (
                <TextField
                  label="Other reason"
                  value={apologyCustomReason}
                  onChangeText={setApologyCustomReason}
                  placeholder="Type your reason"
                />
              ) : null}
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

          {shouldShowChurchLifeDetails && activeAction === "prayer" ? (
            <Card style={{ gap: spacing.md }} padding={spacing.lg}>
              <SectionTitle title="Prayer request" />
              <ChoicePillRow
                options={[
                  { value: "NORMAL", label: "Normal" },
                  { value: "URGENT", label: "Urgent" },
                ]}
                value={prayerUrgency}
                onChange={(next) => setPrayerUrgency(String(next || "NORMAL"))}
              />
              {prayerUrgency === "URGENT" ? (
                <Text style={{ color: palette.primary, fontSize: typography.small, lineHeight: 18 }}>Urgent</Text>
              ) : null}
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
                <Text style={churchLifeCardHeadingStyle}>My recent requests</Text>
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
                        {item?.pastoralReply ? (
                          <View
                            style={{
                              borderRadius: radius.md,
                              backgroundColor: palette.focus,
                              padding: spacing.sm,
                              gap: 2,
                            }}
                          >
                            <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.small }}>
                              Pastor replied
                            </Text>
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>{item.pastoralReply}</Text>
                            {item?.pastoralRepliedAt ? (
                              <Text style={{ color: palette.muted, fontSize: 11 }}>
                                {formatDateTimeLabel(item.pastoralRepliedAt)}
                              </Text>
                            ) : null}
                          </View>
                        ) : null}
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
        </View>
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
                <Pressable
                  onPress={closeEventTicketModal}
                  style={({ pressed }) => ({
                    alignSelf: "center",
                    width: 32,
                    height: 32,
                    borderRadius: 8,
                    alignItems: "center",
                    justifyContent: "center",
                    backgroundColor: pressed ? palette.border : "transparent",
                  })}
                >
                  <Text style={{ color: palette.muted, fontSize: 18, lineHeight: 20 }}>✕</Text>
                </Pressable>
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
                <Pressable
                  onPress={closeEventTicketModal}
                  disabled={eventTicketSubmitting}
                  style={({ pressed }) => ({
                    alignSelf: "center",
                    width: 32,
                    height: 32,
                    borderRadius: 8,
                    alignItems: "center",
                    justifyContent: "center",
                    backgroundColor: pressed ? palette.border : "transparent",
                    opacity: eventTicketSubmitting ? 0.4 : 1,
                  })}
                >
                  <Text style={{ color: palette.muted, fontSize: 18, lineHeight: 20 }}>✕</Text>
                </Pressable>
              </View>
            ) : (
              <View style={{ gap: spacing.sm }}>
                <Text style={{ color: palette.muted }}>No ticket data yet.</Text>
                <Pressable
                  onPress={closeEventTicketModal}
                  style={({ pressed }) => ({
                    alignSelf: "center",
                    width: 32,
                    height: 32,
                    borderRadius: 8,
                    alignItems: "center",
                    justifyContent: "center",
                    backgroundColor: pressed ? palette.border : "transparent",
                  })}
                >
                  <Text style={{ color: palette.muted, fontSize: 18, lineHeight: 20 }}>✕</Text>
                </Pressable>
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
            <Pressable
              onPress={closeEventPosterPreview}
              style={({ pressed }) => ({
                alignSelf: "center",
                width: 32,
                height: 32,
                borderRadius: 8,
                alignItems: "center",
                justifyContent: "center",
                backgroundColor: pressed ? palette.border : "transparent",
              })}
            >
              <Text style={{ color: palette.muted, fontSize: 18, lineHeight: 20 }}>✕</Text>
            </Pressable>
          </Card>
        </View>
      </Modal>
    </Screen>
  );
}

function ConfirmScreen({ navigation, route }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { profile } = useContext(AuthContext);
  const requestedGivingFrequency = String(route?.params?.givingFrequency || "once").trim().toLowerCase();
  const requestedRecurringFrequency = requestedGivingFrequency === "weekly" ? "weekly" : requestedGivingFrequency === "monthly" ? "monthly" : "";
  const [submitting, setSubmitting] = useState(false);
  const [cashSubmitting, setCashSubmitting] = useState(false);
  const [recurringSubmitting, setRecurringSubmitting] = useState(false);
  const [error, setError] = useState("");
  const [otherOptionsOpen, setOtherOptionsOpen] = useState(!!requestedRecurringFrequency);
  const [activeOptionTab, setActiveOptionTab] = useState(requestedRecurringFrequency ? "recurring" : "card");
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
  const [selectedSavedMethodId, setSelectedSavedMethodId] = useState("");
  const [recurringFrequency, setRecurringFrequency] = useState(requestedRecurringFrequency || "monthly");
  const [recurringCycles, setRecurringCycles] = useState("0");
  const [recurringBillingDate, setRecurringBillingDate] = useState(formatDateInput(new Date()));
  const canSaveCard = Boolean(profile?.email) && !isExternalGiving;
  const savedPaymentMethods = useMemo(
    () => (Array.isArray(profile?.savedPaymentMethods) ? profile.savedPaymentMethods : Array.isArray(profile?.savedCards) ? profile.savedCards : []),
    [profile?.savedCards, profile?.savedPaymentMethods]
  );
  const savedPaymentMethodDetails = useMemo(
    () => savedPaymentMethods.map((method, index) => describeSavedPaymentMethod(method, index)),
    [savedPaymentMethods]
  );
  const selectedSavedMethod = useMemo(
    () =>
      savedPaymentMethodDetails.find((method) => method.id && method.id === selectedSavedMethodId) ||
      savedPaymentMethodDetails.find((method) => method.isDefault) ||
      savedPaymentMethodDetails[0] ||
      null,
    [savedPaymentMethodDetails, selectedSavedMethodId]
  );
  const hasSavedCard = (savedPaymentMethods.length > 0 || Boolean(profile?.hasSavedCard)) && !isExternalGiving;
  const preferredPaymentProvider = String(process.env.EXPO_PUBLIC_PAYMENT_PROVIDER || "paystack").trim().toLowerCase();
  const paymentProviderLabel = preferredPaymentProvider === "paystack" ? "Paystack" : "secure checkout";
  const primaryPaymentLabel = preferredPaymentProvider === "paystack" ? "Pay with Paystack" : "Pay securely";
  const openingPaymentLabel = preferredPaymentProvider === "paystack" ? "Opening Paystack..." : "Opening payment...";
  const savedMethodProviderLabel = preferredPaymentProvider === "paystack" ? "Paystack" : "payment provider";
  const savedMethodBrandRaw =
    profile?.savedCardBrand ||
    profile?.cardBrand ||
    profile?.paymentCardBrand ||
    profile?.paystackCardBrand ||
    profile?.payfastCardBrand ||
    "";
  const savedMethodLast4 = String(
    profile?.savedCardLast4 ||
      profile?.cardLast4 ||
      profile?.paymentCardLast4 ||
      profile?.paystackCardLast4 ||
      profile?.payfastCardLast4 ||
      ""
  )
    .replace(/\D/g, "")
    .slice(-4);
  const savedMethodBrand = (() => {
    const normalized = String(savedMethodBrandRaw || "").trim().toLowerCase();
    if (normalized.includes("master")) return "Mastercard";
    if (normalized.includes("visa")) return "Visa";
    return hasSavedCard ? "Card" : "Card";
  })();
  const savedMethodLabel = hasSavedCard
    ? savedPaymentMethods.length > 1
      ? `${savedPaymentMethods.length} saved Paystack methods`
      : selectedSavedMethod?.label || `${savedMethodBrand}${savedMethodLast4 ? ` ending ${savedMethodLast4}` : ""}`
    : canSaveCard
      ? `Save a ${savedMethodProviderLabel} method during checkout`
      : "No saved method";
  const optionTabs = useMemo(
    () => [
      ...(hasSavedCard || canSaveCard
        ? [{ key: "card", label: "Saved\nmethod", icon: "card-outline", iconActive: "card" }]
        : []),
      ...(!isExternalGiving
        ? [{ key: "recurring", label: "Recurring", icon: "sync-outline", iconActive: "sync" }]
        : []),
      { key: "cash", label: "Record\ncash", icon: "cash-outline", iconActive: "cash" },
      ...(!isExternalGiving
        ? [{ key: "link", label: "Share\nlink", icon: "share-social-outline", iconActive: "share-social" }]
        : []),
    ],
    [canSaveCard, hasSavedCard, isExternalGiving]
  );

  useEffect(() => {
    if (!otherOptionsOpen) return;
    if (optionTabs.some((tab) => tab.key === activeOptionTab)) return;
    setActiveOptionTab(optionTabs[0]?.key || "cash");
  }, [activeOptionTab, optionTabs, otherOptionsOpen]);

  useEffect(() => {
    if (!savedPaymentMethods.length) {
      setSelectedSavedMethodId("");
      return;
    }
    if (savedPaymentMethods.some((method) => String(method?.id || "") === selectedSavedMethodId)) return;
    const preferred = savedPaymentMethods.find((method) => method?.isDefault === true || method?.default === true) || savedPaymentMethods[0];
    setSelectedSavedMethodId(String(preferred?.id || ""));
  }, [savedPaymentMethods, selectedSavedMethodId]);

  const createIntent = async ({ useSavedCard = false, savedPaymentMethodId = "" } = {}) => {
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
            savedPaymentMethodId,
          });
      const payload = res?.data || res || {};
      const checkoutUrl = payload?.checkoutUrl || payload?.paymentUrl;
      if (checkoutUrl) {
        const intent = {
          ...payload,
          provider: payload?.provider || payload?.meta?.provider || preferredPaymentProvider || null,
          mode: payload?.mode || payload?.meta?.mode || null,
          credentialSource: payload?.credentialSource || payload?.meta?.credentialSource || null,
          paymentIntentId: payload?.paymentIntentId || payload?.id || null,
          mPaymentId: payload?.mPaymentId || payload?.m_payment_id || null,
          fundName: payload?.fund?.name || fund?.name || null,
          recipientChurchName: payload?.church?.name || recipientChurchName || null,
          pricing: payload?.pricing || {
            donationAmount: Number(payload?.amount || pricing.donationAmount),
            churpayFee: Number(payload?.processingFee || pricing.churpayFee),
            totalCharged: Number(payload?.totalCharged || pricing.totalCharged),
          },
        };
        navigation.navigate("PaymentCheckout", {
          checkoutUrl,
          provider: intent.provider,
          intent,
        });
      } else if (payload?.paymentIntentId || payload?.id) {
        navigation.navigate("Pending", {
          intent: {
            paymentIntentId: payload?.paymentIntentId || payload?.id,
            mPaymentId: payload?.mPaymentId || payload?.m_payment_id || null,
            provider: payload?.provider || preferredPaymentProvider || null,
            pricing: payload?.pricing || pricing,
            amount: Number(amount),
          },
        });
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
      const checkoutProvider = data?.provider || data?.meta?.provider || res?.provider || preferredPaymentProvider || null;

      setOtherOptionsOpen(false);

      if (setupPaymentIntentId || mPaymentId) {
        navigation.navigate("Pending", {
          intent: {
            paymentIntentId: setupPaymentIntentId,
            mPaymentId,
            provider: checkoutProvider,
            pricing: data?.pricing || pricing,
            amount: Number(amount),
          },
        });
      }

      if (checkoutUrl) {
        await openIntegratedCheckout(checkoutUrl, { provider: checkoutProvider });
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
      setOtherOptionsOpen(false);
      navigation.replace("CashReceipt", { cash: res });
    } catch (e) {
      setError(e?.message || "Could not save cash giving");
    } finally {
      setCashSubmitting(false);
    }
  };

  if (otherOptionsOpen) {
    const activeOption = optionTabs.find((tab) => tab.key === activeOptionTab) || optionTabs[0] || null;
    return (
      <Screen
        horizontalPadding={28}
        verticalPadding={18}
        sectionGap={spacing.lg}
        backgroundColor={palette.background}
      >
        <View style={{ minHeight: 36, flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}>
          <Pressable
            onPress={() => setOtherOptionsOpen(false)}
            style={({ pressed }) => ({
              width: 36,
              height: 36,
              borderRadius: 18,
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: palette.card,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Ionicons name="chevron-back" size={18} color={palette.muted} />
          </Pressable>
          <Text
            style={{
              color: palette.text,
              fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
              fontSize: 16,
              lineHeight: 20,
            }}
          >
            Other options
          </Text>
          <View style={{ width: 36 }} />
        </View>

        <View style={{ gap: spacing.sm }}>
          <Text
            style={{
              color: palette.muted,
              fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
              fontSize: 10,
              letterSpacing: 1.7,
              textTransform: "uppercase",
            }}
          >
            {fund?.name || "Giving"}
          </Text>
          <Text
            style={{
              color: palette.text,
              fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
              fontSize: 28,
              lineHeight: 32,
              letterSpacing: -0.8,
            }}
          >
            {money(Number(amount || 0))}
          </Text>
        </View>

        <View style={{ flexDirection: "row", gap: spacing.sm }}>
          {optionTabs.map((tab) => {
            const isActive = activeOptionTab === tab.key;
            return (
              <Pressable
                key={tab.key}
                onPress={() => setActiveOptionTab(tab.key)}
                style={({ pressed }) => ({
                  flex: 1,
                  minHeight: 58,
                  borderRadius: radius.lg,
                  alignItems: "center",
                  justifyContent: "center",
                  gap: 5,
                  backgroundColor: isActive ? palette.text : palette.card,
                  borderWidth: 1,
                  borderColor: isActive ? palette.text : palette.border,
                  opacity: pressed ? 0.76 : 1,
                })}
              >
                <Ionicons
                  name={isActive ? tab.iconActive : tab.icon}
                  size={18}
                  color={isActive ? palette.background : palette.primary}
                />
                <Text
                  numberOfLines={2}
                  style={{
                    color: isActive ? palette.background : palette.muted,
                    fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                    fontSize: 10.5,
                    lineHeight: 13,
                    textAlign: "center",
                  }}
                >
                  {String(tab.label || "").replace("\n", " ")}
                </Text>
              </Pressable>
            );
          })}
        </View>

        <ErrorBanner message={error} />

        {activeOption?.key === "card" && (hasSavedCard || canSaveCard) ? (
          <View style={{ gap: spacing.md, paddingVertical: spacing.lg, borderBottomWidth: StyleSheet.hairlineWidth, borderBottomColor: palette.border }}>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 10, letterSpacing: 1.7, textTransform: "uppercase" }}>
              Saved method
            </Text>
            {canSaveCard ? (
              <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.md }}>
                <View style={{ flex: 1 }}>
                  <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 14 }}>
                    Save {savedMethodProviderLabel} method
                  </Text>
                </View>
                <Switch
                  value={!!saveCard}
                  onValueChange={setSaveCard}
                  disabled={submitting || cashSubmitting || recurringSubmitting}
                  trackColor={{ false: palette.border, true: palette.primary }}
                  thumbColor={saveCard ? palette.card : palette.muted}
                />
              </View>
            ) : null}
            {hasSavedCard ? (
              <PrimaryButton
                label={submitting ? "Charging saved card..." : selectedSavedMethod ? `Pay with ${selectedSavedMethod.brand}` : "Pay with saved method"}
                onPress={() => createIntent({ useSavedCard: true, savedPaymentMethodId: selectedSavedMethod?.id || selectedSavedMethodId })}
                disabled={submitting || cashSubmitting || recurringSubmitting}
              />
            ) : null}
          </View>
        ) : null}

        {activeOption?.key === "recurring" && !isExternalGiving ? (
          <View style={{ gap: spacing.md, paddingVertical: spacing.lg, borderBottomWidth: StyleSheet.hairlineWidth, borderBottomColor: palette.border }}>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 10, letterSpacing: 1.7, textTransform: "uppercase" }}>
              Recurring gift
            </Text>
            <ChoicePillRow
              options={RECURRING_FREQUENCY_OPTIONS.map((option) => ({ value: option.code, label: option.label }))}
              value={recurringFrequency}
              onChange={setRecurringFrequency}
              activeFillColor={palette.text}
              activeTextColor={palette.background}
              activeBorderColor={palette.text}
              inactiveFillColor={palette.card}
              inactiveTextColor={palette.text}
              inactiveBorderColor={palette.border}
            />
            <TextField label="Start date" value={recurringBillingDate} onChangeText={setRecurringBillingDate} placeholder={formatDateInput(new Date())} autoCapitalize="none" />
            <TextField label="Cycles (0 = ongoing)" value={recurringCycles} onChangeText={(raw) => setRecurringCycles(String(raw || "").replace(/[^0-9]/g, ""))} placeholder="0" keyboardType="number-pad" />
            <PrimaryButton label={recurringSubmitting ? "Opening recurring setup..." : "Set up recurring"} onPress={createRecurring} disabled={submitting || cashSubmitting || recurringSubmitting} />
          </View>
        ) : null}

        {activeOption?.key === "cash" ? (
          <View style={{ gap: spacing.md, paddingVertical: spacing.lg, borderBottomWidth: StyleSheet.hairlineWidth, borderBottomColor: palette.border }}>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 10, letterSpacing: 1.7, textTransform: "uppercase" }}>
              Cash giving
            </Text>
            <TextField label="Service date" value={serviceDate} onChangeText={setServiceDate} placeholder={nextSundayIso()} autoCapitalize="none" />
            <TextField label="Notes (optional)" value={notes} onChangeText={setNotes} placeholder="Notes" />
            <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
              <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>Amount</Text>
              <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>{money(cashPricing.donationAmount)}</Text>
            </View>
            <PrimaryButton label={cashSubmitting ? "Saving cash record..." : "Record cash"} onPress={() => saveCash("recorded")} disabled={submitting || cashSubmitting || recurringSubmitting} />
            <PrimaryButton label={cashSubmitting ? "Saving..." : "Prepare for service"} variant="secondary" onPress={() => saveCash("prepared")} disabled={submitting || cashSubmitting || recurringSubmitting} />
          </View>
        ) : null}

        {activeOption?.key === "link" && !isExternalGiving ? (
          <View style={{ gap: spacing.md, paddingVertical: spacing.lg, borderBottomWidth: StyleSheet.hairlineWidth, borderBottomColor: palette.border }}>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 10, letterSpacing: 1.7, textTransform: "uppercase" }}>
              Giving link
            </Text>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 18 }}>
              Create a link that someone can use to give this amount.
            </Text>
            <PrimaryButton
              label="Create giving link"
              onPress={() => {
                setOtherOptionsOpen(false);
                navigation.navigate("GivingLink", { fund, amount: Number(amount) });
              }}
              disabled={submitting || cashSubmitting || recurringSubmitting}
            />
          </View>
        ) : null}
      </Screen>
    );
  }

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={14} backgroundColor={palette.background}>
      <View style={{ gap: 4 }}>
        <Text
          style={{
            color: palette.text,
            fontFamily: Brand.fonts.display,
            fontSize: 22,
            lineHeight: 24,
            letterSpacing: -0.66,
          }}
        >
          Confirm giving
        </Text>
        <Text
          style={{
            color: palette.primary,
            fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
            fontSize: 12,
            lineHeight: 16,
            marginTop: 4,
          }}
        >
          {recipientChurchName}
        </Text>
      </View>
      <Card
        style={{ alignItems: "center", gap: spacing.sm }}
        padding={16}
      >
        <Text
          style={{
            color: palette.muted,
            fontSize: 11,
            textTransform: "uppercase",
            letterSpacing: 1.1,
            fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
          }}
        >
          You're giving
        </Text>
        <Text
          style={{
            color: palette.primary,
            fontFamily: Brand.fonts.display,
            fontSize: 42,
            lineHeight: 44,
            letterSpacing: -1.2,
          }}
        >
          {money(pricing.donationAmount)}
        </Text>
        <Text
          style={{
            color: palette.muted,
            fontFamily: Brand.fonts.body,
            fontSize: 13,
            lineHeight: 18,
          }}
        >
          to {fund?.name || "-"}
        </Text>
      </Card>

      <Card style={{ gap: spacing.sm }} padding={16}>
        <Text
          style={{
            color: palette.text,
            fontFamily: Brand.fonts.display,
            fontSize: 16,
            lineHeight: 20,
            letterSpacing: -0.32,
          }}
        >
          Payment breakdown
        </Text>
        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: 13, lineHeight: 18 }}>Donation amount</Text>
          <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 18 }}>{money(pricing.donationAmount)}</Text>
        </View>
        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: 13, lineHeight: 18 }}>Processing fee</Text>
          <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 18 }}>{money(pricing.churpayFee)}</Text>
        </View>
        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: 13, lineHeight: 18 }}>Church receives</Text>
          <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 18 }}>
            {money(pricing.donationAmount)}
          </Text>
        </View>
        <View style={{ height: 1, backgroundColor: palette.border, marginTop: 4 }} />
        <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
          <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 18 }}>Total charged</Text>
          <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 18 }}>{money(pricing.totalCharged)}</Text>
        </View>
      </Card>

      <Card style={{ gap: spacing.xs, backgroundColor: palette.elevated || palette.card }} padding={16}>
        <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.sm }}>
          <View
            style={{
              width: 18,
              height: 18,
              alignItems: "center",
              justifyContent: "center",
            }}
          >
            <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
              <Path d="M5.5 11h13v9h-13z" stroke={palette.primary} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
              <Path d="M8.5 11V8.5a3.5 3.5 0 1 1 7 0V11" stroke={palette.primary} strokeWidth={1.85} strokeLinecap="round" strokeLinejoin="round" />
            </Svg>
          </View>
          <Text
            style={{
              color: palette.text,
              fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
              fontSize: 12,
              lineHeight: 16,
            }}
          >
            {preferredPaymentProvider === "paystack" ? "Secure Paystack payment" : "Secure payment"}
          </Text>
        </View>
        {preferredPaymentProvider === "paystack" ? (
          <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: 11, lineHeight: 16 }}>
            Card, Apple Pay, Google Pay where available, Capitec Pay, EFT, bank transfer, QR, USSD, and mobile money are handled by Paystack.
          </Text>
        ) : null}
        {!isExternalGiving ? (
          <View
            style={{
              marginTop: spacing.sm,
              paddingTop: spacing.sm,
              borderTopWidth: StyleSheet.hairlineWidth,
              borderTopColor: palette.border,
              gap: spacing.sm,
            }}
          >
            <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
              <View style={{ flex: 1, gap: 2 }}>
                <Text
                  style={{
                    color: palette.text,
                    fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                    fontSize: 13,
                    lineHeight: 17,
                  }}
                >
                  Saved Paystack methods
                </Text>
                <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: 11, lineHeight: 16 }}>
                  {savedMethodLabel}
                </Text>
              </View>
              {hasSavedCard ? (
                <View
                  style={{
                    paddingVertical: 6,
                    paddingHorizontal: 10,
                    borderRadius: 10,
                    backgroundColor: palette.text,
                  }}
                >
                  <Text style={{ color: palette.background, fontSize: 10, fontWeight: "900" }}>{selectedSavedMethod?.brand || savedMethodBrand}</Text>
                </View>
              ) : null}
            </View>
            {canSaveCard ? (
              <View
                style={{
                  flexDirection: "row",
                  alignItems: "center",
                  justifyContent: "space-between",
                  gap: spacing.md,
                  paddingVertical: spacing.xs,
                }}
              >
                <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: 11, lineHeight: 16, flex: 1 }}>
                  {hasSavedCard ? "Save another card from the next checkout" : "Save this card for one-tap giving next time"}
                </Text>
                <Switch
                  value={!!saveCard}
                  onValueChange={setSaveCard}
                  disabled={submitting || cashSubmitting || recurringSubmitting}
                  trackColor={{ false: palette.border, true: palette.primary }}
                  thumbColor={saveCard ? palette.card : palette.muted}
                />
              </View>
            ) : null}
          </View>
        ) : null}
        {hasSavedCard ? (
          <View style={{ gap: spacing.sm }}>
            {savedPaymentMethods.length > 0 ? (
              savedPaymentMethodDetails.map((method, index) => {
                const methodId = method.id;
                const active = methodId && methodId === (selectedSavedMethod?.id || selectedSavedMethodId);
                return (
                  <Pressable
                    key={methodId || `${method.brand}-${method.last4}-${index}`}
                    onPress={() => {
                      if (methodId) setSelectedSavedMethodId(methodId);
                    }}
                    style={({ pressed }) => ({
                      flexDirection: "row",
                      alignItems: "center",
                      justifyContent: "space-between",
                      gap: spacing.md,
                      paddingVertical: spacing.sm,
                      paddingHorizontal: spacing.md,
                      borderRadius: radius.md,
                      borderWidth: 1,
                      borderColor: active ? palette.primary : palette.border,
                      backgroundColor: active ? palette.focus : palette.card,
                      opacity: pressed ? 0.72 : 1,
                    })}
                  >
                    <View
                      style={{
                        width: 34,
                        height: 34,
                        borderRadius: radius.sm,
                        alignItems: "center",
                        justifyContent: "center",
                        backgroundColor: active ? palette.primary : palette.focus,
                      }}
                    >
                      <Ionicons name="card" size={17} color={active ? palette.background : palette.primary} />
                    </View>
                    <View style={{ flex: 1, gap: 2 }}>
                      <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 12 }}>
                        {method.label}
                      </Text>
                      <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: 11 }}>
                        {method.meta}
                      </Text>
                    </View>
                    <Ionicons name={active ? "checkmark-circle" : "ellipse-outline"} size={20} color={active ? palette.primary : palette.muted} />
                  </Pressable>
                );
              })
            ) : null}
            <PrimaryButton
              label={submitting ? "Charging saved card..." : selectedSavedMethod ? `Pay with ${selectedSavedMethod.brand}` : "Pay with saved card"}
              onPress={() => createIntent({ useSavedCard: true, savedPaymentMethodId: selectedSavedMethod?.id || selectedSavedMethodId })}
              disabled={submitting || cashSubmitting || recurringSubmitting}
            />
          </View>
        ) : null}
      </Card>
      <ErrorBanner message={error} />
      <PrimaryButton
        label={submitting ? openingPaymentLabel : saveCard && canSaveCard ? `${primaryPaymentLabel} + save card` : primaryPaymentLabel}
        onPress={() => createIntent({ useSavedCard: false })}
        disabled={submitting || cashSubmitting || recurringSubmitting}
      />
      <PrimaryButton
        label="Other options"
        variant="ghost"
        onPress={() => setOtherOptionsOpen(true)}
        disabled={submitting || cashSubmitting || recurringSubmitting}
      />
      <PrimaryButton label="Cancel" variant="ghost" onPress={() => navigation.goBack()} disabled={submitting || cashSubmitting || recurringSubmitting} />

      <Modal
        visible={otherOptionsOpen}
        transparent
        animationType="slide"
        onRequestClose={() => setOtherOptionsOpen(false)}
      >
        <Pressable
          onPress={() => setOtherOptionsOpen(false)}
          style={{
            flex: 1,
            justifyContent: "flex-end",
            backgroundColor: "rgba(0,0,0,0.48)",
          }}
        >
          <Pressable
            onPress={() => {}}
            style={{
              borderTopLeftRadius: 28,
              borderTopRightRadius: 28,
              borderWidth: 1,
              borderColor: palette.border,
              backgroundColor: palette.card,
              paddingHorizontal: 16,
              paddingTop: 18,
              paddingBottom: 20,
              maxHeight: "86%",
            }}
          >
            <View
              style={{
                width: 44,
                height: 4,
                alignSelf: "center",
                borderRadius: 999,
                backgroundColor: palette.border,
                marginBottom: 14,
              }}
            />
            <ScrollView showsVerticalScrollIndicator={false} contentContainerStyle={{ gap: spacing.md, paddingBottom: spacing.sm }}>
              <View style={{ gap: 4 }}>
                <Text
                  style={{
                    color: palette.text,
                    fontFamily: Brand.fonts.display,
                    fontSize: 18,
                    lineHeight: 20,
                    letterSpacing: -0.4,
                  }}
                >
                  Other options
                </Text>
              </View>

              {/* Quick-action icon grid */}
              <View style={{ flexDirection: "row", gap: 10 }}>
                {optionTabs.map((tab) => {
                  const isActive = activeOptionTab === tab.key;
                  return (
                    <Pressable
                      key={tab.key}
                      onPress={() => setActiveOptionTab(tab.key)}
                      style={{
                        flex: 1,
                        alignItems: "center",
                        gap: 8,
                        paddingVertical: 14,
                        paddingHorizontal: 8,
                        borderRadius: 14,
                        borderWidth: 1,
                        borderColor: isActive ? palette.primary : palette.border,
                        backgroundColor: isActive ? (palette.focus || "rgba(11,168,150,0.06)") : "transparent",
                      }}
                    >
                      <View
                        style={{
                          width: 36,
                          height: 36,
                          borderRadius: 10,
                          backgroundColor: isActive ? (palette.focus || "rgba(11,168,150,0.12)") : "rgba(11,168,150,0.1)",
                          alignItems: "center",
                          justifyContent: "center",
                        }}
                      >
                        <Ionicons
                          name={isActive ? tab.iconActive : tab.icon}
                          size={18}
                          color={isActive ? palette.primary : palette.muted}
                        />
                      </View>
                      <Text
                        style={{
                          fontSize: 11,
                          color: isActive ? palette.primary : palette.muted,
                          fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
                          fontWeight: isActive ? "600" : "500",
                          textAlign: "center",
                          lineHeight: 14,
                        }}
                      >
                        {tab.label}
                      </Text>
                    </Pressable>
                  );
                })}
              </View>

              {/* Saved card tab */}
              {activeOptionTab === "card" && (hasSavedCard || canSaveCard) ? (
                <Card style={{ gap: spacing.sm, backgroundColor: palette.elevated || palette.card }} padding={16}>
                  {canSaveCard ? (
                    <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.md }}>
                      <View style={{ flex: 1, gap: 2 }}>
                        <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>
                          Save {savedMethodProviderLabel} method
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
                  ) : null}
                  {hasSavedCard ? (
                    <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: 12, lineHeight: 17 }}>
                      Your saved method is now available on the main payment screen.
                    </Text>
                  ) : null}
                </Card>
              ) : null}

              {/* Recurring tab */}
              {activeOptionTab === "recurring" && !isExternalGiving ? (
                <Card style={{ gap: spacing.sm }} padding={16}>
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
                          <Text
                            style={{
                              color: active ? palette.primary : palette.text,
                              fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                              fontSize: typography.small,
                            }}
                          >
                            {option.label}
                          </Text>
                        </Pressable>
                      );
                    })}
                  </View>
                  <TextField
                    label="Start date"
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
                  <PrimaryButton
                    label={recurringSubmitting ? "Opening recurring setup..." : "Set up recurring"}
                    variant="secondary"
                    onPress={createRecurring}
                    disabled={submitting || cashSubmitting || recurringSubmitting}
                  />
                </Card>
              ) : null}

              {/* Cash tab */}
              {activeOptionTab === "cash" ? (
                <Card style={{ gap: spacing.sm }} padding={16}>
                  <TextField
                    label="Service date"
                    value={serviceDate}
                    onChangeText={setServiceDate}
                    placeholder={nextSundayIso()}
                    autoCapitalize="none"
                  />
                  <TextField
                    label="Notes (optional)"
                    value={notes}
                    onChangeText={setNotes}
                    placeholder="Notes"
                  />
                  <View style={{ height: 1, backgroundColor: palette.border }} />
                  <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
                    <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: 13 }}>Amount</Text>
                    <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>
                      {money(cashPricing.donationAmount)}
                    </Text>
                  </View>
                  <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
                    <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: 13 }}>Record fee</Text>
                    <Text style={{ color: cashPricing.churpayFee === 0 ? palette.primary : palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>
                      {cashPricing.churpayFee === 0 ? "Free" : money(cashPricing.churpayFee)}
                    </Text>
                  </View>
                  <View style={{ height: 1, backgroundColor: palette.border }} />
                  <PrimaryButton
                    label={cashSubmitting ? "Saving cash record..." : "Record cash"}
                    variant="secondary"
                    onPress={() => saveCash("recorded")}
                    disabled={submitting || cashSubmitting || recurringSubmitting}
                  />
                  <Pressable
                    onPress={() => saveCash("prepared")}
                    disabled={submitting || cashSubmitting || recurringSubmitting}
                    style={{ alignItems: "center", paddingVertical: 8 }}
                  >
                    <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: 12 }}>
                      {cashSubmitting ? "Saving..." : "Prepare for service"}
                    </Text>
                  </Pressable>
                </Card>
              ) : null}

              {/* Share link tab */}
              {activeOptionTab === "link" && !isExternalGiving ? (
                <Card style={{ gap: spacing.sm, alignItems: "center", paddingVertical: 24 }} padding={16}>
                  <View
                    style={{
                      width: 48,
                      height: 48,
                      borderRadius: 14,
                      backgroundColor: "rgba(11,168,150,0.1)",
                      alignItems: "center",
                      justifyContent: "center",
                    }}
                  >
                    <AppLineIcon name="link" color={palette.primary} size={22} />
                  </View>
                  <PrimaryButton
                    label="Create giving link"
                    onPress={() => {
                      setOtherOptionsOpen(false);
                      navigation.navigate("GivingLink", {
                        fund,
                        amount: Number(amount),
                      });
                    }}
                    disabled={submitting || cashSubmitting || recurringSubmitting}
                    style={{ marginTop: 4 }}
                  />
                </Card>
              ) : null}

              <Pressable
                onPress={() => setOtherOptionsOpen(false)}
                style={({ pressed }) => ({
                  alignSelf: "center",
                  width: 32,
                  height: 32,
                  borderRadius: 8,
                  alignItems: "center",
                  justifyContent: "center",
                  backgroundColor: pressed ? palette.border : "transparent",
                  marginTop: spacing.sm,
                })}
              >
                <Text style={{ color: palette.muted, fontSize: 18, lineHeight: 20 }}>✕</Text>
              </Pressable>
            </ScrollView>
          </Pressable>
        </Pressable>
      </Modal>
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
      const share = normalizePublicGivingLink(res?.data?.shareUrl || "");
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

      </Card>

      {result ? (
        <Card style={{ alignItems: "center", gap: spacing.md }}>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Scan QR to pay</Text>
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

function PaymentCheckoutScreen({ navigation, route }) {
  const { spacing, palette, typography, radius, scheme } = useTheme();
  const checkoutUrl = String(route?.params?.checkoutUrl || "").trim();
  const intent = route?.params?.intent || {};
  const provider = String(route?.params?.provider || intent?.provider || "").trim().toLowerCase();
  const providerLabel = provider === "paystack" ? "Paystack" : provider === "payfast" ? "Legacy provider" : "payment";
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const handledRef = useRef(false);
  const webViewThemeScript = useMemo(() => {
    if (scheme !== "dark") return "true;";
    const background = palette.background || "#000000";
    const surface = palette.card || "#000000";
    const elevated = palette.elevated || surface;
    const text = palette.text || "#FFFFFF";
    const muted = palette.muted || "rgba(255,255,255,0.62)";
    const border = palette.border || "rgba(255,255,255,0.14)";
    const primary = palette.primary || "#09A895";
    return `
      (function () {
        try {
          var style = document.getElementById("churpay-paystack-dark-mode");
          if (!style) {
            style = document.createElement("style");
            style.id = "churpay-paystack-dark-mode";
            document.head.appendChild(style);
          }
          style.textContent = [
            "html, body { background: ${background} !important; color: ${text} !important; color-scheme: dark !important; }",
            "body, main, section, article, div { border-color: ${border} !important; }",
            ".container, .card, .checkout, .payment-methods, .payment-method, .payment-page, .modal, .sheet, form { background: ${surface} !important; color: ${text} !important; }",
            "header, footer, .summary, .panel, .content, .box { background: ${elevated} !important; color: ${text} !important; }",
            "p, span, small, label, li, h1, h2, h3, h4, h5, h6, strong { color: inherit !important; }",
            ".muted, .subtitle, .description, .amount-description { color: ${muted} !important; }",
            "input, select, textarea { background: ${surface} !important; color: ${text} !important; border-color: ${border} !important; }",
            "button, a[role='button'] { border-color: ${border} !important; }",
            "a, .link, .accent, .brand, .paystack, [class*='green'], [class*='primary'] { color: ${primary} !important; }"
          ].join("\\n");
        } catch (e) {}
        true;
      })();
    `;
  }, [palette.background, palette.border, palette.card, palette.elevated, palette.muted, palette.primary, palette.text, scheme]);

  const goPending = useCallback(
    (reason = "return") => {
      if (handledRef.current) return;
      handledRef.current = true;
      navigation.replace("Pending", {
        intent: {
          ...intent,
          checkoutReturnReason: reason,
        },
      });
    },
    [intent, navigation]
  );

  const shouldHandleUrl = useCallback(
    (rawUrl) => {
      const value = String(rawUrl || "").trim();
      if (!value) return true;
      if (value.startsWith("churpaydemo://")) {
        goPending(value.includes("/cancel") ? "cancel" : "return");
        return false;
      }
      try {
        const parsed = new URL(value);
        const path = String(parsed.pathname || "").toLowerCase();
        if (path.includes("/payfast/return") || path.includes("/paystack/return")) {
          goPending("return");
          return false;
        }
        if (path.includes("/payfast/cancel") || path.includes("/paystack/cancel")) {
          goPending("cancel");
          return false;
        }
      } catch (_err) {
        // Let normal checkout resources load.
      }
      return true;
    },
    [goPending]
  );

  if (!checkoutUrl) {
    return (
      <Screen horizontalPadding={16} verticalPadding={12} sectionGap={14} backgroundColor={palette.background}>
        <SectionTitle title="Payment unavailable" align="center" />
        <PrimaryButton label="Back" variant="secondary" onPress={() => navigation.goBack()} />
      </Screen>
    );
  }

  return (
    <Screen
      disableScroll
      disableKeyboardAvoiding
      horizontalPadding={0}
      verticalPadding={0}
      contentContainerStyle={{ paddingTop: 0, paddingBottom: 0, gap: 0 }}
    >
      <View
        style={{
          paddingHorizontal: spacing.lg,
          paddingVertical: spacing.md,
          borderBottomWidth: 1,
          borderBottomColor: palette.border,
          backgroundColor: palette.background,
          gap: spacing.xs,
        }}
      >
        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
          <View style={{ flex: 1 }}>
            <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "800" }}>
              Pay with {providerLabel}
            </Text>
          </View>
          <Pressable
            onPress={() => goPending("closed")}
            style={({ pressed }) => ({
              paddingVertical: spacing.xs,
              paddingHorizontal: spacing.md,
              borderRadius: radius.pill,
              backgroundColor: pressed ? palette.focus : palette.card,
              borderWidth: 1,
              borderColor: palette.border,
            })}
          >
            <Text style={{ color: palette.primary, fontWeight: "800" }}>Close</Text>
          </Pressable>
        </View>
      </View>
      <View style={{ flex: 1, backgroundColor: palette.background }}>
        <WebView
          source={{ uri: checkoutUrl }}
          originWhitelist={["*"]}
          javaScriptEnabled
          domStorageEnabled
          forceDarkOn={scheme === "dark"}
          injectedJavaScriptBeforeContentLoaded={webViewThemeScript}
          injectedJavaScript={webViewThemeScript}
          startInLoadingState
          onLoadStart={() => setLoading(true)}
          onLoadEnd={() => setLoading(false)}
          onError={(event) => setError(event?.nativeEvent?.description || "Could not load payment page.")}
          onShouldStartLoadWithRequest={(request) => shouldHandleUrl(request?.url)}
          onNavigationStateChange={(navState) => {
            shouldHandleUrl(navState?.url);
          }}
          style={{ flex: 1, backgroundColor: palette.background }}
        />
        {loading ? (
          <View
            pointerEvents="none"
            style={{
              position: "absolute",
              top: 0,
              left: 0,
              right: 0,
              paddingTop: spacing.lg,
              alignItems: "center",
            }}
          >
            <ActivityIndicator color={palette.primary} />
          </View>
        ) : null}
        {error ? (
          <View style={{ position: "absolute", left: spacing.lg, right: spacing.lg, bottom: spacing.lg }}>
            <ErrorBanner message={error} />
          </View>
        ) : null}
      </View>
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
  const [intentContext, setIntentContext] = useState(null);
  const fundName = String(intentContext?.fundName || intentContext?.fund?.name || intent?.fundName || intent?.fund?.name || "").trim();
  const providerName = String(intentContext?.provider || intent?.provider || "").trim().toLowerCase();
  const providerLabel = providerName === "paystack" ? "Paystack" : providerName === "payfast" ? "Legacy provider" : "payment";
  const [status, setStatus] = useState("PENDING");
  const [checking, setChecking] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [secondsWaiting, setSecondsWaiting] = useState(0);

  const checkStatus = useCallback(async () => {
    if (!paymentIntentId) return;
    try {
      setChecking(true);
      const latest = await getPaymentIntent(paymentIntentId);
      setIntentContext(latest || null);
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

  useEffect(() => {
    if (status !== "PENDING") return undefined;
    const timer = setInterval(() => {
      setSecondsWaiting((current) => current + 1);
    }, 1000);
    return () => clearInterval(timer);
  }, [status]);

  const onCopyReference = async () => {
    if (!fallbackRef) return;
    await Clipboard.setStringAsync(fallbackRef);
    setNotice("Payment reference copied.");
  };

  const onCancelAndReturn = () => {
    navigation.navigate("Give");
  };

  return (
    <Screen horizontalPadding={28} verticalPadding={18} sectionGap={spacing.lg} backgroundColor={palette.background}>
      <View style={{ minHeight: 36, flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}>
        <Pressable
          onPress={onCancelAndReturn}
          style={({ pressed }) => ({
            width: 36,
            height: 36,
            borderRadius: 18,
            alignItems: "center",
            justifyContent: "center",
            backgroundColor: palette.card,
            opacity: pressed ? 0.72 : 1,
          })}
        >
          <Ionicons name="chevron-back" size={18} color={palette.muted} />
        </Pressable>
        <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 16 }}>
          Payment
        </Text>
        <View style={{ width: 36 }} />
      </View>
      <View style={{ flex: 1, justifyContent: "center", gap: spacing.lg }}>
        <View
          style={{
            width: 86,
            height: 86,
            borderRadius: 43,
            alignItems: "center",
            justifyContent: "center",
            alignSelf: "center",
            backgroundColor: palette.card,
            borderWidth: 1,
            borderColor: palette.border,
          }}
        >
          <Svg width={36} height={36} viewBox="0 0 24 24" fill="none">
            <Circle cx="12" cy="12" r="8" stroke={palette.primary} strokeWidth={1.85} />
            <Line x1="12" y1="12" x2="12" y2="8" stroke={palette.primary} strokeWidth={1.85} strokeLinecap="round" />
            <Line x1="12" y1="12" x2="15" y2="14" stroke={palette.primary} strokeWidth={1.85} strokeLinecap="round" />
          </Svg>
        </View>
        <View style={{ alignItems: "center", gap: spacing.sm }}>
          <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 26, lineHeight: 30, letterSpacing: -0.7, textAlign: "center" }}>
            {status === "PENDING" ? `Confirming ${providerLabel}` : `Payment ${status.toLowerCase()}`}
          </Text>
          <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 19, textAlign: "center" }}>
            {recipientChurchName || "ChurPay"}
          </Text>
        </View>
        {fundName ? (
          <View style={{ paddingVertical: spacing.lg, borderTopWidth: StyleSheet.hairlineWidth, borderBottomWidth: StyleSheet.hairlineWidth, borderColor: palette.border, gap: spacing.sm }}>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 10, letterSpacing: 1.7, textTransform: "uppercase" }}>
              Fund
            </Text>
            <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 16 }}>
              {fundName}
            </Text>
          </View>
        ) : null}
        {fallbackRef ? (
          <Pressable
            onPress={onCopyReference}
            style={({ pressed }) => ({
              paddingVertical: spacing.lg,
              borderBottomWidth: StyleSheet.hairlineWidth,
              borderColor: palette.border,
              gap: spacing.sm,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 10, letterSpacing: 1.7, textTransform: "uppercase" }}>
              Reference
            </Text>
            <View style={{ flexDirection: "row", justifyContent: "space-between", gap: spacing.md, alignItems: "center" }}>
              <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 14, flex: 1 }}>
                {fallbackRef}
              </Text>
              <Text style={{ color: palette.primary, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 12 }}>
                Copy
              </Text>
            </View>
          </Pressable>
        ) : null}
        <ErrorBanner message={error} />
        {notice ? (
          <View
            style={{
              borderRadius: radius.lg,
              backgroundColor: palette.card,
              borderWidth: 1,
              borderColor: palette.border,
              paddingVertical: spacing.md,
              paddingHorizontal: spacing.lg,
              flexDirection: "row",
              alignItems: "center",
              gap: spacing.sm,
            }}
          >
            <View style={{ width: 8, height: 8, borderRadius: 4, backgroundColor: palette.primary }} />
            <Text style={{ flex: 1, color: palette.text, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 18 }}>
              {notice}
            </Text>
          </View>
        ) : null}
        {status === "PENDING" && secondsWaiting >= 30 ? (
          <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 18, textAlign: "center" }}>
            Still waiting for payment confirmation.
          </Text>
        ) : null}
      </View>
      <View style={{ gap: spacing.sm }}>
        <PrimaryButton label={checking ? "Checking..." : "Refresh status"} onPress={checkStatus} disabled={checking || !paymentIntentId} />
      </View>
    </Screen>
  );
}

function SuccessScreen({ navigation, route }) {
  const { spacing, palette, radius, typography } = useTheme();
  const { profile } = useContext(AuthContext);
  const intent = route.params?.intent || {};
  const recipientChurchName = intent?.recipientChurchName || intent?.churchName || intent?.church?.name || profile?.churchName;
  const fundName = intent?.fundName || intent?.fund?.name || "";
  const isPaid = String(intent?.status || "").toUpperCase() === "PAID";
  const paymentRef = intent?.mPaymentId || intent?.m_payment_id || intent?.reference || intent?.provider_intent_ref || null;
  const isEventTicket = String(intent?.receiptKind || intent?.purpose || intent?.source || "").trim().toUpperCase() === "EVENT_TICKET";
  const eventTitle = String(intent?.eventTitle || intent?.event?.title || "").trim() || "Event";
  const onShareReceipt = async () => {
    const message = [
      isEventTicket ? "Churpay event ticket receipt" : "Churpay receipt",
      `Amount: ${money(intent?.amount || 0)}`,
      isEventTicket ? `Event: ${eventTitle}` : fundName ? `Fund: ${fundName}` : null,
      paymentRef ? `Reference: ${paymentRef}` : null,
      recipientChurchName ? `Church: ${recipientChurchName}` : null,
    ]
      .filter(Boolean)
      .join("\n");
    await Share.share({ title: "Churpay receipt", message });
  };

  return (
    <Screen
      horizontalPadding={28}
      verticalPadding={18}
      sectionGap={spacing.lg}
      backgroundColor={palette.background}
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label="Back to giving" onPress={() => navigation.navigate("Give")} />
          <PrimaryButton
            label="View transactions"
            variant="secondary"
            onPress={() => {
              if (isStaffRole(profile?.role, profile)) {
                navigation.navigate("AdminTransactions");
              } else {
                navigation.navigate("MemberTransactions");
              }
            }}
          />
          <PrimaryButton label="Share receipt" variant="ghost" onPress={onShareReceipt} />
        </View>
      }
    >
      <View style={{ minHeight: 36, flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}>
        <View style={{ width: 36 }} />
        <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 16 }}>
          Receipt
        </Text>
        <View style={{ width: 36 }} />
      </View>
      <View style={{ flex: 1, justifyContent: "center", gap: spacing.lg }}>
        <View
          style={{
            width: 86,
            height: 86,
            borderRadius: 43,
            alignItems: "center",
            justifyContent: "center",
            alignSelf: "center",
            backgroundColor: palette.card,
            borderWidth: 1,
            borderColor: palette.border,
          }}
        >
          <BrandMark size={38} />
        </View>
        <View style={{ alignItems: "center", gap: spacing.sm }}>
          <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 28, lineHeight: 32, letterSpacing: -0.8, textAlign: "center" }}>
            {isEventTicket ? "Ticket complete" : "Thank you for giving"}
          </Text>
          <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 19, textAlign: "center" }}>
            {isPaid ? (isEventTicket ? "Ticket and registration confirmed" : "Payment confirmed") : "Payment created"}
          </Text>
        </View>
        <View style={{ paddingVertical: spacing.lg, borderTopWidth: StyleSheet.hairlineWidth, borderBottomWidth: StyleSheet.hairlineWidth, borderColor: palette.border, gap: spacing.md }}>
          <View style={{ flexDirection: "row", justifyContent: "space-between", gap: spacing.lg }}>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>Amount</Text>
            <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 15 }}>{money(intent?.amount || 0)}</Text>
          </View>
          <View style={{ flexDirection: "row", justifyContent: "space-between", gap: spacing.lg }}>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>{isEventTicket ? "Event" : "Fund"}</Text>
            <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 15, maxWidth: "62%", textAlign: "right" }}>
              {isEventTicket ? eventTitle : fundName || "-"}
            </Text>
          </View>
          {!isEventTicket ? (
            <View style={{ flexDirection: "row", justifyContent: "space-between", gap: spacing.lg }}>
              <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13 }}>Fee</Text>
              <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 15 }}>
                {money(intent?.pricing?.churpayFee || intent?.processingFee || 0)}
              </Text>
            </View>
          ) : null}
          <View style={{ flexDirection: "row", justifyContent: "space-between", gap: spacing.lg }}>
            <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 14 }}>
              {isEventTicket ? "Total paid" : "Total charged"}
            </Text>
            <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 16 }}>
              {money(intent?.pricing?.totalCharged || intent?.totalCharged || intent?.amount || 0)}
            </Text>
          </View>
        </View>
        {paymentRef ? (
          <View style={{ gap: spacing.xs }}>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 10, letterSpacing: 1.7, textTransform: "uppercase" }}>
              Reference
            </Text>
            <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 18 }}>
              {paymentRef}
            </Text>
          </View>
        ) : null}
        {recipientChurchName ? (
          <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 13, lineHeight: 18, textAlign: "center" }}>
            {recipientChurchName}
          </Text>
        ) : null}
      </View>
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
          <AppLineIcon name="cash" color={palette.primary} size={44} />
        </View>
        <StatusChip label={statusLabel} active={status !== "REJECTED"} />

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
  const { spacing, palette } = useTheme();
  const historyFontStrong = Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body;
  const historyFontMedium = Brand.fonts.bodyMedium || Brand.fonts.body;
  const { profile, token, logout } = useContext(AuthContext);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [txns, setTxns] = useState([]);

  const load = useCallback(async () => {
    if (!token) {
      navigation.replace("Login");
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
      horizontalPadding={28}
      verticalPadding={18}
      sectionGap={spacing.lg}
      backgroundColor={palette.background}
      bottomBar={<MemberTabBar navigation={navigation} activeTab="Profile" profile={profile} />}
    >
      <View style={{ minHeight: 36, flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}>
        <Pressable
          onPress={() => navigation.goBack()}
          style={({ pressed }) => ({
            width: 36,
            height: 36,
            borderRadius: 18,
            alignItems: "center",
            justifyContent: "center",
            backgroundColor: palette.card,
            opacity: pressed ? 0.72 : 1,
          })}
        >
          <Ionicons name="chevron-back" size={18} color={palette.muted} />
        </Pressable>
        <Text style={{ color: palette.text, fontFamily: historyFontStrong, fontSize: 16 }}>
          Giving
        </Text>
        <View style={{ width: 36 }} />
      </View>
      <View style={{ gap: spacing.sm }}>
        <Text style={{ color: palette.muted, fontFamily: historyFontStrong, fontSize: 10, letterSpacing: 1.7, textTransform: "uppercase" }}>
          {profile?.churchName || "ChurPay"}
        </Text>
        <Text style={{ color: palette.text, fontFamily: historyFontStrong, fontSize: 28, lineHeight: 32, letterSpacing: -0.8 }}>
          Giving history
        </Text>
      </View>
      {loading ? <LoadingCards count={3} /> : null}
      {!loading && txns.length ? (
        <View style={{ gap: 0 }}>
          {txns.map((t, index) => {
            const status = String(t.status || "").toUpperCase();
            const provider = String(t.provider || "").toLowerCase();
            const isCash = provider === "cash";
            const statusToneActive = ["PAID", "CONFIRMED", "COMPLETED"].includes(status);
            const persona = resolveTransactionPersona(t);
            const title = isCash
              ? status === "PREPARED"
                ? "Cash (Prepared)"
                : status === "CONFIRMED"
                  ? "Cash (Confirmed)"
                  : status === "REJECTED"
                    ? "Cash (Rejected)"
                    : "Cash (Recorded)"
              : status === "PENDING"
                ? `${t.fundName || t.fundCode || "Fund"} (Pending)`
                : t.fundName || t.fundCode || "Fund";
            const when = t.serviceDate || t.createdAt;
            const providerLabel = isCash ? "Cash" : provider === "paystack" ? "Paystack" : provider === "payfast" ? "Legacy provider" : provider ? provider.toUpperCase() : "Payment";
            const dateLabel = formatDateLabel(when);
            const reference = String(t.reference || t.mPaymentId || t.m_payment_id || t.providerIntentRef || t.provider_intent_ref || "").trim();
            const meta = [];
            if (String(t.paymentSource || "").toUpperCase() === "EXTERNAL_GIVE" && t.churchName) {
              meta.push(`Given to ${t.churchName}`);
            }
            if (persona.onBehalf) {
              meta.push(`Paid for ${persona.beneficiaryLabel}`);
            } else if (persona.visitor) {
              meta.push(`Visitor ${persona.payerLabel}`);
            }
            if (reference) {
              meta.push(`Ref ${reference}`);
            }

            return (
              <View
                key={t.id}
                style={{
                  flexDirection: "row",
                  alignItems: "center",
                  gap: spacing.md,
                  paddingVertical: 18,
                  borderBottomWidth: index === txns.length - 1 ? 0 : StyleSheet.hairlineWidth,
                  borderBottomColor: palette.border,
                }}
              >
                <View
                  style={{
                    width: 8,
                    height: 8,
                    borderRadius: 4,
                    alignItems: "center",
                    justifyContent: "center",
                    backgroundColor: statusToneActive ? palette.primary : palette.border,
                  }}
                />
                <View style={{ flex: 1, gap: 2 }}>
                  <View style={{ gap: 3 }}>
                    <Text
                      style={{
                        color: palette.text,
                        fontFamily: historyFontStrong,
                        fontSize: 15,
                        lineHeight: 20,
                        letterSpacing: -0.2,
                      }}
                    >
                      {title}
                    </Text>
                  </View>
                  {meta.length ? (
                    <Text
                      style={{
                        color: palette.muted,
                        fontFamily: historyFontMedium,
                        fontSize: 12,
                        lineHeight: 16,
                      }}
                    >
                      {dateLabel} · {providerLabel} · {meta.join(" · ")}
                    </Text>
                  ) : (
                    <Text style={{ color: palette.muted, fontFamily: historyFontMedium, fontSize: 12, lineHeight: 16 }}>
                      {dateLabel} · {providerLabel}
                    </Text>
                  )}
                </View>
                <Text
                  style={{
                    color: palette.text,
                    fontFamily: historyFontStrong,
                    fontSize: 17,
                    lineHeight: 20,
                    letterSpacing: -0.34,
                  }}
                >
                  {money(t.amount || 0)}
                </Text>
              </View>
            );
          })}
        </View>
      ) : null}
      {!loading && !txns.length ? (
        <View style={{ gap: spacing.sm, paddingVertical: spacing.lg, borderTopWidth: StyleSheet.hairlineWidth, borderBottomWidth: StyleSheet.hairlineWidth, borderColor: palette.border }}>
          <Text
            style={{
              color: palette.text,
              fontFamily: historyFontStrong,
              fontSize: 16,
              lineHeight: 20,
              letterSpacing: -0.32,
            }}
          >
            No records yet
          </Text>
          <View style={{ paddingTop: spacing.xs }}>
            <ActionPill label={loading ? "Refreshing..." : "Refresh"} onPress={load} disabled={loading} />
          </View>
        </View>
      ) : null}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function RecurringGivingsScreen({ navigation }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { profile, token, logout } = useContext(AuthContext);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [items, setItems] = useState([]);
  const [filter, setFilter] = useState("all");
  const [cancelingId, setCancelingId] = useState("");

  const load = useCallback(async () => {
    if (!token) {
      navigation.replace("Login");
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

  const recurringSummary = useMemo(() => {
    const active = items.filter((row) => String(row?.status || "").toUpperCase() === "ACTIVE").length;
    const setup = items.filter((row) => String(row?.status || "").toUpperCase() === "PENDING_SETUP").length;
    const attention = items.filter((row) => {
      const status = String(row?.status || "").toUpperCase();
      return status === "FAILED" || status === "PAUSED";
    }).length;
    return { active, setup, attention };
  }, [items]);

  const visibleItems = useMemo(() => {
    const filtered = items.filter((row) => {
      const status = String(row?.status || "").toUpperCase();
      if (filter === "active") return status === "ACTIVE";
      if (filter === "setup") return status === "PENDING_SETUP";
      if (filter === "ended") return status === "CANCELLED" || status === "FAILED";
      return true;
    });
    const rank = (row) => {
      const status = String(row?.status || "").toUpperCase();
      if (status === "PENDING_SETUP") return 0;
      if (status === "FAILED") return 1;
      if (status === "ACTIVE") return 2;
      if (status === "PAUSED") return 3;
      return 4;
    };
    return [...filtered].sort((a, b) => {
      const byStatus = rank(a) - rank(b);
      if (byStatus) return byStatus;
      return String(a?.nextBillingDate || a?.billingDate || "").localeCompare(String(b?.nextBillingDate || b?.billingDate || ""));
    });
  }, [filter, items]);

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
      bottomBar={<MemberTabBar navigation={navigation} activeTab="Profile" profile={profile} />}
      footer={
        <View style={{ gap: spacing.sm }}>
          <PrimaryButton label={loading ? "Refreshing..." : "Refresh"} onPress={load} disabled={loading || !!cancelingId} />
          <PrimaryButton label="Back to profile" variant="ghost" onPress={() => navigation.navigate("Profile")} />
        </View>
      }
    >
      <BrandHeader />
      <SectionTitle
        title="Recurring plans"
        churchName={profile?.churchName}
      />
      <View style={{ flexDirection: "row", gap: spacing.sm }}>
        {[
          { label: "Active", value: recurringSummary.active, tone: palette.primary },
          { label: "Setup", value: recurringSummary.setup, tone: palette.warning || palette.primary },
          { label: "Needs attention", value: recurringSummary.attention, tone: palette.danger },
        ].map((item) => (
          <View
            key={item.label}
            style={{
              flex: 1,
              padding: spacing.md,
              borderRadius: radius.lg,
              backgroundColor: palette.focus,
              gap: 3,
            }}
          >
            <Text style={{ color: item.tone, fontFamily: Brand.fonts.display, fontSize: 20, lineHeight: 24 }}>
              {item.value}
            </Text>
            <Text style={{ color: palette.muted, fontSize: typography.small, lineHeight: 16 }}>
              {item.label}
            </Text>
          </View>
        ))}
      </View>
      <ChoicePillRow
        options={[
          { value: "all", label: "All" },
          { value: "active", label: "Active" },
          { value: "setup", label: "Setup" },
          { value: "ended", label: "Ended" },
        ]}
        value={filter}
        onChange={setFilter}
        activeFillColor={palette.primary}
        activeBorderColor={palette.primary}
        inactiveTextColor={palette.muted}
      />
      {loading ? <LoadingCards count={3} /> : null}
      {!loading && visibleItems.length ? (
        <View style={{ gap: spacing.sm }}>
          {visibleItems.map((row) => {
            const status = String(row?.status || "").toUpperCase();
            const cycles = Number(row?.cycles || 0);
            const cyclesCompleted = Number(row?.cyclesCompleted || 0);
            const canCancel = status === "ACTIVE" || status === "PENDING_SETUP" || status === "PAUSED";
            const nextChargeDate = row?.nextBillingDate || row?.billingDate;
            const cycleLabel = cycles > 0 ? `${cyclesCompleted}/${cycles} cycles` : `${cyclesCompleted} cycles`;
            const provider = String(row?.provider || row?.paymentProvider || "Paystack").trim();

            return (
              <Card key={row.id} style={{ gap: spacing.sm }}>
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.md }}>
                  <Text
                    style={{
                      color: palette.text,
                      fontFamily: Brand.fonts.display,
                      fontSize: 16,
                      lineHeight: 20,
                      letterSpacing: -0.32,
                      flex: 1,
                    }}
                  >
                    {row?.fundName || row?.fundCode || "Fund"}
                  </Text>
                  <StatusChip label={status || "UNKNOWN"} active={isRecurringStatusActive(status)} />
                </View>
                <Text style={{ color: palette.text, fontSize: typography.small, lineHeight: 18 }}>
                  {recurringStatusMessage(status)}
                </Text>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  {recurringFrequencyLabel(row?.frequency)} • Start: {row?.billingDate ? String(row.billingDate).slice(0, 10) : "-"}
                </Text>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  Next charge: {nextChargeDate ? String(nextChargeDate).slice(0, 10) : "-"} • {cycleLabel}
                </Text>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  Method: {provider}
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
                <View style={{ flexDirection: "row", gap: spacing.sm }}>
                  {status === "PENDING_SETUP" ? (
                    <PrimaryButton
                      label="Create new setup"
                      variant="secondary"
                      onPress={() => navigation.navigate("Give")}
                      disabled={!!cancelingId}
                      style={{ flex: 1 }}
                    />
                  ) : null}
                  {canCancel ? (
                    <PrimaryButton
                      label={cancelingId === row.id ? "Cancelling..." : "Cancel plan"}
                      variant="ghost"
                      onPress={() => onCancel(row)}
                      disabled={!!cancelingId}
                      style={{ flex: 1 }}
                    />
                  ) : null}
                </View>
              </Card>
            );
          })}
        </View>
      ) : null}
      {!loading && !visibleItems.length ? (
        <EmptyStateCard
          icon="refresh"
          title={items.length ? "No plans in this view" : "No recurring plans yet"}
          actionLabel="Set up recurring giving"
          onAction={() => navigation.navigate("Give")}
        />
      ) : null}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function ProjectsScreen({ navigation, route }) {
  const { spacing, palette, radius } = useTheme();
  const { width: windowWidth } = useWindowDimensions();
  const { token, logout, profile } = useContext(AuthContext);
  const linkedProjectKey = String(
    route?.params?.projectSlug ||
      route?.params?.projectId ||
      route?.params?.project ||
      ""
  )
    .trim()
    .toLowerCase();
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [projects, setProjects] = useState([]);
  const [galleryViewer, setGalleryViewer] = useState(null);
  const galleryScrollRef = useRef(null);
  const galleryImages = Array.isArray(galleryViewer?.images) ? galleryViewer.images : [];
  const galleryIndex = Math.max(0, Math.min(Number(galleryViewer?.index || 0), Math.max(0, galleryImages.length - 1)));
  const galleryPageWidth = Math.max(1, windowWidth - 32);

  const openGallery = useCallback((images, index = 0) => {
    const cleanImages = Array.isArray(images) ? images.filter(Boolean).slice(0, 8) : [];
    if (!cleanImages.length) return;
    setGalleryViewer({ images: cleanImages, index: Math.max(0, Math.min(index, cleanImages.length - 1)) });
  }, []);

  const closeGallery = useCallback(() => setGalleryViewer(null), []);

  const buildProjectShareUrl = useCallback((project) => {
    const joinCode = String(project?.joinCode || "").trim().toUpperCase();
    if (!joinCode) return "";
    const params = new URLSearchParams();
    const fundCode = String(project?.fundCode || "").trim();
    const slug = String(project?.slug || "").trim();
    if (fundCode) params.set("fund", fundCode);
    if (slug) params.set("project", slug);
    const qs = params.toString();
    return `https://churpay.com/g/${encodeURIComponent(joinCode)}${qs ? `?${qs}` : ""}`;
  }, []);

  const shareProject = useCallback(async (project) => {
    const url = buildProjectShareUrl(project);
    if (!url) {
      Alert.alert("Project link unavailable", "This project does not have a public share link yet.");
      return;
    }
    const message = [
      project?.title || "ChurPay project",
      project?.churchName ? `Church: ${project.churchName}` : null,
      project?.summary || null,
      `Link: ${url}`,
    ].filter(Boolean).join("\n");
    try {
      await Share.share({ title: project?.title || "ChurPay project", message });
    } catch (_err) {
      await Clipboard.setStringAsync(url);
      Alert.alert("Copied", "Project link copied.");
    }
  }, [buildProjectShareUrl]);

  useEffect(() => {
    if (!galleryViewer || !galleryScrollRef.current || !galleryImages.length) return;
    const scrollTimer = setTimeout(() => {
      galleryScrollRef.current?.scrollTo({
        x: galleryIndex * galleryPageWidth,
        animated: false,
      });
    }, 0);
    return () => clearTimeout(scrollTimer);
  }, [galleryIndex, galleryImages.length, galleryPageWidth, galleryViewer]);

  const onGalleryMomentumEnd = useCallback((event) => {
    const pageWidth = Number(event?.nativeEvent?.layoutMeasurement?.width || galleryPageWidth);
    const offsetX = Number(event?.nativeEvent?.contentOffset?.x || 0);
    const nextIndex = Math.round(offsetX / Math.max(1, pageWidth));
    setGalleryViewer((current) => {
      const items = Array.isArray(current?.images) ? current.images : [];
      if (!items.length) return current;
      const boundedIndex = Math.max(0, Math.min(items.length - 1, nextIndex));
      if (boundedIndex === Number(current?.index || 0)) return current;
      return { ...current, index: boundedIndex };
    });
  }, [galleryPageWidth]);

  const projectItems = useMemo(() => {
    const source = projects.length
      ? projects
      : CHURPAY_PROJECTS_PREVIEW.map((project) => ({
          ...project,
          churchName: "Verified churches",
          progressLabel: "Pilot",
          fallback: true,
        }));
    if (!linkedProjectKey) return source;
    const matchesLinkedProject = (project) => {
      const keys = [
        project?.id,
        project?.slug,
        project?.projectSlug,
        project?.code,
      ].map((value) => String(value || "").trim().toLowerCase());
      return keys.includes(linkedProjectKey);
    };
    return [...source].sort((a, b) => Number(matchesLinkedProject(b)) - Number(matchesLinkedProject(a)));
  }, [linkedProjectKey, projects]);

  const load = useCallback(async ({ silent = false } = {}) => {
    if (!token) {
      navigation.replace("Login");
      return;
    }
    try {
      if (!silent) setLoading(true);
      setError("");
      const res = await listChurpayProjects({ limit: 30 });
      setProjects(Array.isArray(res?.projects) ? res.projects : []);
    } catch (e) {
      const message = e?.message || "Could not load projects";
      if (String(message).toLowerCase().includes("unauthorized")) {
        await logout();
        navigation.replace("Login");
        return;
      }
      setError(message);
    } finally {
      if (!silent) setLoading(false);
    }
  }, [logout, navigation, token]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    try {
      await load();
    } finally {
      setRefreshing(false);
    }
  }, [load]);

  useEffect(() => {
    load();
    const unsub = navigation.addListener("focus", () => load({ silent: true }));
    return unsub;
  }, [load, navigation]);

  return (
    <Screen
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<MemberTabBar navigation={navigation} activeTab="Projects" profile={profile} />}
      backgroundColor={palette.background}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={16}
      contentContainerStyle={{ paddingBottom: spacing.xl }}
    >
      <View
        style={{
          flexDirection: "row",
          alignItems: "center",
          justifyContent: "space-between",
          gap: spacing.md,
          minHeight: 42,
          paddingVertical: spacing.xs,
        }}
      >
        <View style={{ width: 38 }} />
        <View style={{ flex: 1, alignItems: "center", gap: 2 }}>
          <Text
            style={{
              color: palette.text,
              fontFamily: Brand.fonts.display,
              fontSize: 18,
              lineHeight: 22,
              letterSpacing: -0.54,
            }}
          >
            Projects
          </Text>
          <Text
            numberOfLines={1}
            style={{
              color: palette.muted,
              fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
              fontSize: 11,
              lineHeight: 14,
              maxWidth: "100%",
            }}
          >
            Support verified church projects
          </Text>
        </View>
        <MemberAlertsButton navigation={navigation} />
      </View>

      {loading ? <LoadingCards count={3} /> : null}

      {!loading ? (
        <View style={{ gap: spacing.md }}>
          <Card
            style={{
              gap: spacing.sm,
              backgroundColor: palette.card,
              borderColor: palette.border,
            }}
            padding={spacing.lg}
          >
            <Text
              style={{
                color: palette.text,
                fontFamily: Brand.fonts.display,
                fontSize: 22,
                lineHeight: 26,
                letterSpacing: -0.65,
              }}
            >
              ChurPay Projects
            </Text>
            <Text
              style={{
                color: palette.muted,
                fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
                fontSize: 13,
                lineHeight: 19,
              }}
            >
              Verified church projects you can support. Gifts settle through each church Paystack account and are tracked against the chosen project fund.
            </Text>
          </Card>

          {projectItems.map((project) => {
            const projectJoinCode = String(project?.joinCode || "").trim().toUpperCase();
            const projectFundCode = String(project?.fundCode || "").trim().toLowerCase();
            const raised = Number(project?.raisedAmount || 0);
            const target = Number(project?.targetAmount || 0);
            const progressPct = target > 0 ? Math.max(0, Math.min(100, Math.round((raised / target) * 100))) : 0;
            const projectImages = Array.isArray(project?.imageUrls)
              ? project.imageUrls.filter(Boolean).slice(0, 6)
              : [];
            const galleryImages = projectImages.length
              ? projectImages
              : String(project?.coverImageUrl || "").trim()
                ? [String(project.coverImageUrl).trim()]
                : [];
            const projectMeta = project?.fallback
              ? project.meta
              : [
                  project?.churchName,
                  target > 0 ? `${money(raised)} raised of ${money(target)}` : project?.summary,
                ]
                  .filter(Boolean)
                  .join(" · ");
            return (
              <Card
                key={String(project.id || project.title)}
                style={{
                  gap: spacing.md,
                  backgroundColor: palette.card,
                  borderColor: palette.border,
                }}
                padding={spacing.lg}
              >
                {galleryImages.length ? (
                  <View style={{ gap: spacing.sm }}>
                    <Pressable onPress={() => openGallery(galleryImages, 0)}>
                      <Image
                        source={{ uri: galleryImages[0] }}
                        style={{
                          width: "100%",
                          height: 150,
                          borderRadius: radius.lg,
                          backgroundColor: palette.focus,
                        }}
                        resizeMode="cover"
                      />
                      <View
                        style={{
                          position: "absolute",
                          right: 10,
                          bottom: 10,
                          borderRadius: radius.pill,
                          paddingHorizontal: 10,
                          paddingVertical: 6,
                          backgroundColor: "rgba(0,0,0,0.58)",
                        }}
                      >
                        <Text style={{ color: "#fff", fontFamily: Brand.fonts.bodyBold || Brand.fonts.body, fontSize: 11 }}>
                          View pictures
                        </Text>
                      </View>
                    </Pressable>
                    {galleryImages.length > 1 ? (
                      <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.sm }}>
                        {galleryImages.slice(1).map((uri, index) => (
                          <Pressable
                            key={`${String(project.id || project.title)}-${index}-${uri}`}
                            onPress={() => openGallery(galleryImages, index + 1)}
                          >
                            <Image
                              source={{ uri }}
                              style={{
                                width: 74,
                                height: 54,
                                borderRadius: radius.md,
                                backgroundColor: palette.focus,
                              }}
                              resizeMode="cover"
                            />
                          </Pressable>
                        ))}
                      </ScrollView>
                    ) : null}
                  </View>
                ) : null}
                <View style={{ flexDirection: "row", gap: spacing.md, alignItems: "flex-start" }}>
                  <View
                    style={{
                      width: 44,
                      height: 44,
                      borderRadius: radius.md,
                      alignItems: "center",
                      justifyContent: "center",
                      backgroundColor: palette.focus,
                    }}
                  >
                    <Ionicons name={project?.fallback ? project.icon : "business-outline"} size={21} color={palette.primary} />
                  </View>
                  <View style={{ flex: 1, gap: 5 }}>
                    <Text
                      style={{
                        color: palette.text,
                        fontFamily: Brand.fonts.display,
                        fontSize: 17,
                        lineHeight: 21,
                        letterSpacing: -0.35,
                      }}
                    >
                      {project.title}
                    </Text>
                    <Text
                      style={{
                        color: palette.muted,
                        fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
                        fontSize: 12.5,
                        lineHeight: 18,
                      }}
                    >
                      {projectMeta}
                    </Text>
                    {!project?.fallback && target > 0 ? (
                      <View style={{ gap: 6, paddingTop: 4 }}>
                        <View
                          style={{
                            height: 6,
                            borderRadius: radius.pill,
                            backgroundColor: palette.focus,
                            overflow: "hidden",
                          }}
                        >
                          <View
                            style={{
                              width: `${progressPct}%`,
                              height: "100%",
                              borderRadius: radius.pill,
                              backgroundColor: palette.primary,
                            }}
                          />
                        </View>
                        <Text style={{ color: palette.muted, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 11 }}>
                          {progressPct}% funded
                        </Text>
                      </View>
                    ) : null}
                  </View>
                </View>
                <PrimaryButton
                  label="Support a project"
                  variant="secondary"
                  onPress={() => {
                    const stackNavigation = findStackNavigationWithRoute(navigation, "ExternalGiving") || navigation;
                    stackNavigation.navigate("ExternalGiving", {
                      joinCode: projectJoinCode || undefined,
                      fundCode: projectFundCode || undefined,
                    });
                  }}
                />
                {!project?.fallback ? (
                  <PrimaryButton
                    label="Share project"
                    variant="secondary"
                    onPress={() => shareProject(project)}
                  />
                ) : null}
              </Card>
            );
          })}
        </View>
      ) : null}

      <ErrorBanner message={error} />
      <Modal visible={!!galleryViewer} transparent animationType="fade" onRequestClose={closeGallery}>
        <View style={{ flex: 1, backgroundColor: "rgba(0,0,0,0.94)", paddingTop: 52, paddingHorizontal: 16, paddingBottom: 28 }}>
          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", marginBottom: 18 }}>
            <Text style={{ color: "#fff", fontFamily: Brand.fonts.bodyBold || Brand.fonts.body, fontSize: 14 }}>
              {galleryImages.length ? `${galleryIndex + 1} of ${galleryImages.length}` : "Pictures"}
            </Text>
            <Pressable
              onPress={closeGallery}
              style={{ borderRadius: radius.pill, borderWidth: 1, borderColor: "rgba(255,255,255,0.28)", paddingHorizontal: 16, paddingVertical: 9 }}
            >
              <Text style={{ color: "#fff", fontFamily: Brand.fonts.bodyBold || Brand.fonts.body, fontSize: 13 }}>Close</Text>
            </Pressable>
          </View>
          <ScrollView
            ref={galleryScrollRef}
            horizontal
            pagingEnabled
            showsHorizontalScrollIndicator={false}
            onMomentumScrollEnd={onGalleryMomentumEnd}
            scrollEventThrottle={16}
            style={{ flex: 1 }}
            contentContainerStyle={{ alignItems: "center" }}
          >
            {galleryImages.map((uri, index) => (
              <View
                key={`${uri}-${index}`}
                style={{
                  width: galleryPageWidth,
                  height: "100%",
                  justifyContent: "center",
                  alignItems: "center",
                }}
              >
                <Image
                  source={{ uri }}
                  style={{
                    width: galleryPageWidth,
                    height: "76%",
                    borderRadius: radius.lg,
                  }}
                  resizeMode="contain"
                />
              </View>
            ))}
          </ScrollView>
          {galleryImages.length > 1 ? (
            <View style={{ flexDirection: "row", gap: 7, alignItems: "center", justifyContent: "center", paddingTop: 14 }}>
              {galleryImages.map((uri, index) => (
                <View
                  key={`dot-${uri}-${index}`}
                  style={{
                    width: index === galleryIndex ? 18 : 7,
                    height: 7,
                    borderRadius: radius.pill,
                    backgroundColor: index === galleryIndex ? "#fff" : "rgba(255,255,255,0.38)",
                  }}
                />
              ))}
            </View>
          ) : null}
        </View>
      </Modal>
    </Screen>
  );
}

function NotificationsScreen({ navigation }) {
  const { spacing, palette, typography, radius } = useTheme();
  const memberPalette = palette;
  const {
    token,
    logout,
    profile,
    notificationsEnabled,
    notificationsSettingsLoading,
    pushActiveTokenCount,
    refreshUnreadNotificationCount,
  } = useContext(AuthContext);
  const showMemberTabs = !isKioskMode(profile);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [items, setItems] = useState([]);
  const [unreadCount, setUnreadCount] = useState(0);
  const [openedNotification, setOpenedNotification] = useState(null);
  const liveDotPulse = useRef(new Animated.Value(1)).current;

  const load = useCallback(async ({ silent = false } = {}) => {
    if (notificationsSettingsLoading) {
      if (!silent) setLoading(true);
      return;
    }
    if (!token) {
      navigation.replace("Login");
      return;
    }
    try {
      if (!silent) setLoading(true);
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
      if (!silent) setLoading(false);
    }
  }, [logout, navigation, notificationsEnabled, notificationsSettingsLoading, token]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    try {
      await load();
    } finally {
      setRefreshing(false);
    }
  }, [load]);

  useEffect(() => {
    load();
    const unsub = navigation.addListener("focus", () => load({ silent: true }));
    return unsub;
  }, [load, navigation]);

  useEffect(() => {
    const loop = Animated.loop(
      Animated.sequence([
        Animated.timing(liveDotPulse, {
          toValue: 0.32,
          duration: 900,
          easing: Easing.inOut(Easing.ease),
          useNativeDriver: true,
        }),
        Animated.timing(liveDotPulse, {
          toValue: 1,
          duration: 900,
          easing: Easing.inOut(Easing.ease),
          useNativeDriver: true,
        }),
      ])
    );
    loop.start();
    return () => loop.stop();
  }, [liveDotPulse]);

  const onMarkAllRead = async () => {
    try {
      setError("");
      await markAllNotificationsRead();
      await safe(refreshUnreadNotificationCount?.());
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
        await safe(refreshUnreadNotificationCount?.());
      }
      const title = n?.title || "Alert";
      const body = n?.body || "";
      setOpenedNotification({
        id: n?.id || null,
        type: n?.type || null,
        title,
        body: body || " ",
        data: notificationDataFor(n),
        createdAt: n?.createdAt || null,
        readAt: n?.readAt || null,
      });
    } catch (e) {
      setError(e?.message || "Could not open alert");
    }
  };

  const notificationStatusCard = useMemo(() => {
    if (!notificationsEnabled) {
      return {
        title: "Push alerts are off",
      };
    }
    if (Number(pushActiveTokenCount || 0) === 0) {
      return {
        title: "Push setup pending",
      };
    }
    return null;
  }, [notificationsEnabled, pushActiveTokenCount]);

  const notificationDataFor = useCallback((notification) => {
    const raw = notification?.data;
    if (raw && typeof raw === "object" && !Array.isArray(raw)) return raw;
    if (typeof raw === "string") {
      try {
        const parsed = JSON.parse(raw);
        return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
      } catch (_err) {
        return {};
      }
    }
    return {};
  }, []);

  const serviceActionForNotification = useCallback(
    (notification) => {
      const data = notificationDataFor(notification);
      const serviceId = String(data?.serviceId || "").trim();
      if (!UUID_REGEX.test(serviceId)) return null;

      const type = String(notification?.type || data?.type || "").trim().toUpperCase();
      const kind = String(data?.kind || "").trim().toLowerCase();
      const category = String(data?.categoryIdentifier || data?.categoryId || "").trim();
      const isServiceAction =
        category === SERVICE_ACTION_NOTIFICATION_CATEGORY ||
        [
          "SUNDAY_SERVICE_REMINDER",
          "CHECKIN_APOLOGY_REMINDER",
          "SERVICE_LIVE_CHECKIN",
        ].includes(type) ||
        [
          "sunday_service_reminder",
          "checkin_apology_reminder",
          "service_live_checkin",
        ].includes(kind);

      if (!isServiceAction) return null;
      return {
        serviceId,
        serviceDate: data?.serviceDate || null,
        startsAt: data?.startsAt || null,
      };
    },
    [notificationDataFor]
  );

  const serviceActionLabelsForNotification = useCallback(
    (notification) => {
      const data = notificationDataFor(notification);
      const labels = data?.actionLabels && typeof data.actionLabels === "object" && !Array.isArray(data.actionLabels)
        ? data.actionLabels
        : {};
      return {
        checkin: String(labels.checkin || labels.checkIn || "Check in").trim() || "Check in",
        apologies: String(labels.apologies || labels.apology || labels.cantAttend || "Can't attend").trim() || "Can't attend",
      };
    },
    [notificationDataFor]
  );

  const notificationRelativeTime = useCallback((value) => {
    const ts = Date.parse(value || "");
    if (!Number.isFinite(ts)) return "";
    const diffMs = Date.now() - ts;
    const minute = 60 * 1000;
    const hour = 60 * minute;
    const day = 24 * hour;
    if (diffMs < minute) return "just now";
    if (diffMs < hour) return `${Math.max(1, Math.floor(diffMs / minute))}m ago`;
    if (diffMs < day) return `${Math.max(1, Math.floor(diffMs / hour))}h ago`;
    if (diffMs < 7 * day) return `${Math.max(1, Math.floor(diffMs / day))}d ago`;
    return formatDateLabel(value);
  }, []);

  const notificationBuckets = useMemo(() => {
    const now = Date.now();
    const day = 24 * 60 * 60 * 1000;
    const buckets = [
      { key: "today", label: "TODAY", rows: [] },
      { key: "week", label: "THIS WEEK", rows: [] },
      { key: "earlier", label: "EARLIER", rows: [] },
    ];
    (items || []).forEach((notification) => {
      const ts = Date.parse(notification?.createdAt || "");
      const age = Number.isFinite(ts) ? now - ts : Number.POSITIVE_INFINITY;
      if (age <= day) buckets[0].rows.push(notification);
      else if (age <= 7 * day) buckets[1].rows.push(notification);
      else buckets[2].rows.push(notification);
    });
    return buckets.filter((bucket) => bucket.rows.length > 0);
  }, [items]);

  const senderDetailsForNotification = useCallback(
    (notification) => {
      const data = notificationDataFor(notification);
      const senderType = String(notification?.senderType || data?.senderType || "").trim().toLowerCase();
      const systemTypes = new Set(["system", "churpay", "receipt", "tax", "payment"]);
      const isSystem =
        systemTypes.has(senderType) ||
        String(notification?.type || data?.type || "")
          .trim()
          .toLowerCase()
          .includes("receipt");
      if (isSystem) {
        return { label: "ChurPay", initial: "C", system: true };
      }
      const churchName = String(notification?.senderName || data?.senderName || profile?.churchName || "Church").trim();
      return {
        label: churchName,
        initial: churchName.slice(0, 1).toUpperCase() || "C",
        system: false,
      };
    },
    [notificationDataFor, profile?.churchName]
  );

  const markNotificationReadLocally = useCallback(
    async (notification) => {
      if (!notification?.id || notification?.readAt) return;
      await markNotificationRead(notification.id);
      const readAt = new Date().toISOString();
      setItems((prev) => prev.map((it) => (it.id === notification.id ? { ...it, readAt } : it)));
      setUnreadCount((c) => Math.max(0, Number(c || 0) - 1));
      await safe(refreshUnreadNotificationCount?.());
    },
    [refreshUnreadNotificationCount]
  );

  const openServiceNotificationAction = useCallback(
    async (notification, action) => {
      try {
        setError("");
        const serviceAction = serviceActionForNotification(notification);
        if (!serviceAction?.serviceId) return;
        await markNotificationReadLocally(notification);
        setOpenedNotification(null);
        const openAction = normalizeServiceNotificationAction(action);
        navigation.navigate("ChurchLife", {
          openAction,
          serviceId: serviceAction.serviceId,
          source: openAction === "apologies" ? "notification_apology_action" : "notification_checkin_action",
        });
      } catch (e) {
        setError(e?.message || "Could not open service action");
      }
    },
    [markNotificationReadLocally, navigation, serviceActionForNotification]
  );

  if (openedNotification) {
    const openedSender = senderDetailsForNotification(openedNotification);
    const openedServiceAction = serviceActionForNotification(openedNotification);
    const openedActionLabels = openedServiceAction ? serviceActionLabelsForNotification(openedNotification) : null;
    return (
      <Screen
        backgroundColor={memberPalette.background}
        horizontalPadding={16}
        verticalPadding={12}
        sectionGap={16}
        contentContainerStyle={{ paddingBottom: spacing.xl, flexGrow: 1 }}
      >
        <View
          style={{
            minHeight: 42,
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            gap: spacing.md,
            marginBottom: spacing.lg,
          }}
        >
          <Pressable
            onPress={() => setOpenedNotification(null)}
            style={({ pressed }) => ({
              width: 38,
              height: 38,
              borderRadius: 19,
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: memberPalette.card,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Ionicons name="chevron-back" size={19} color={memberPalette.muted} />
          </Pressable>
          <View style={{ flex: 1, alignItems: "center", gap: 2 }}>
            <Text
              style={{
                color: memberPalette.text,
                fontFamily: Brand.fonts.display,
                fontSize: 18,
                lineHeight: 22,
                letterSpacing: -0.54,
              }}
            >
              Alert
            </Text>
            <Text
              numberOfLines={1}
              style={{
                color: memberPalette.muted,
                fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
                fontSize: 11,
                lineHeight: 14,
                maxWidth: "100%",
              }}
            >
              {openedSender.label}
            </Text>
          </View>
          <View style={{ width: 38 }} />
        </View>

        <View style={{ flex: 1, justifyContent: "center", gap: spacing.xl, paddingBottom: spacing.xl }}>
          <View style={{ alignItems: "center", gap: spacing.md }}>
            <View
              style={{
                width: 58,
                height: 58,
                borderRadius: 29,
                alignItems: "center",
                justifyContent: "center",
                backgroundColor: openedSender.system ? memberPalette.text : memberPalette.card,
                borderWidth: openedSender.system ? 0 : 1,
                borderColor: memberPalette.border,
              }}
            >
              <Text
                style={{
                  color: openedSender.system ? memberPalette.card : memberPalette.text,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: 18,
                }}
              >
                {openedSender.initial}
              </Text>
            </View>
            <View style={{ gap: spacing.xs, alignItems: "center" }}>
              <Text
                style={{
                  color: memberPalette.muted,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: 10,
                  letterSpacing: 1.6,
                  textTransform: "uppercase",
                }}
              >
                {notificationRelativeTime(openedNotification.createdAt)}
              </Text>
              <Text
                style={{
                  color: memberPalette.text,
                  fontFamily: Brand.fonts.display,
                  fontSize: 28,
                  lineHeight: 32,
                  letterSpacing: -1.12,
                  textAlign: "center",
                }}
              >
                {openedNotification?.title || "Alert"}
              </Text>
            </View>
          </View>

          {openedNotification?.body ? (
            <Text
              style={{
                color: memberPalette.muted,
                fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
                fontSize: 16,
                lineHeight: 24,
                textAlign: "center",
              }}
            >
              {openedNotification.body}
            </Text>
          ) : null}

          {openedServiceAction ? (
            <View style={{ gap: spacing.sm }}>
              <Pressable
                onPress={() => openServiceNotificationAction(openedNotification, "checkin")}
                style={({ pressed }) => ({
                  minHeight: 58,
                  borderRadius: radius.pill,
                  backgroundColor: memberPalette.primary,
                  paddingHorizontal: spacing.lg,
                  alignItems: "center",
                  justifyContent: "center",
                  opacity: pressed ? 0.82 : 1,
                })}
              >
                <Text
                  style={{
                    color: memberPalette.onPrimary,
                    fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                    fontSize: 15,
                  }}
                >
                  {openedActionLabels.checkin}
                </Text>
              </Pressable>
              <Pressable
                onPress={() => openServiceNotificationAction(openedNotification, "apologies")}
                style={({ pressed }) => ({
                  minHeight: 54,
                  borderRadius: radius.pill,
                  backgroundColor: memberPalette.card,
                  borderWidth: 1,
                  borderColor: memberPalette.border,
                  paddingHorizontal: spacing.lg,
                  alignItems: "center",
                  justifyContent: "center",
                  opacity: pressed ? 0.72 : 1,
                })}
              >
                <Text
                  style={{
                    color: memberPalette.text,
                    fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                    fontSize: 15,
                  }}
                >
                  {openedActionLabels.apologies}
                </Text>
              </Pressable>
            </View>
          ) : null}
        </View>
      </Screen>
    );
  }

  return (
    <Screen
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="Notifications" profile={profile} /> : null}
      backgroundColor={memberPalette.background}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={16}
      contentContainerStyle={{ paddingBottom: spacing.xl }}
    >
      <View
        style={{
          flexDirection: "row",
          alignItems: "center",
          justifyContent: "space-between",
          gap: spacing.md,
          minHeight: 42,
          paddingVertical: spacing.xs,
        }}
      >
        <View style={{ width: 52 }} />
        <View style={{ flex: 1, alignItems: "center", gap: 2 }}>
          <Text
            style={{
              color: memberPalette.text,
              fontFamily: Brand.fonts.display,
              fontSize: 18,
              lineHeight: 22,
              letterSpacing: -0.54,
            }}
          >
            Alerts
          </Text>
          {profile?.churchName ? (
            <Text
              numberOfLines={1}
              style={{
                color: memberPalette.muted,
                fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
                fontSize: 11,
                lineHeight: 14,
                maxWidth: "100%",
              }}
            >
              {profile.churchName}
            </Text>
          ) : null}
        </View>
        <Pressable onPress={onMarkAllRead} disabled={loading || !items.length}>
          <Text
            style={{
              color: memberPalette.primary,
              fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
              fontSize: 12,
              opacity: loading || !items.length ? 0.45 : 1,
            }}
          >
            Read all
          </Text>
        </Pressable>
      </View>

      {loading ? <LoadingCards count={3} /> : null}

      {!loading && notificationStatusCard ? (
        <Card style={{ gap: spacing.sm, backgroundColor: memberPalette.card, borderColor: memberPalette.border }} padding={spacing.md}>
          <Text
            style={{
              color: memberPalette.text,
              fontFamily: Brand.fonts.display,
              fontSize: 16,
              lineHeight: 20,
              letterSpacing: -0.32,
            }}
          >
            {notificationStatusCard.title}
          </Text>
          <PrimaryButton
            label="Open profile"
            onPress={() => navigation.navigate("Profile")}
            variant="secondary"
          />
        </Card>
      ) : null}

      {!loading && items?.length ? (
        <View>
          {notificationBuckets.map((bucket) => (
            <View key={bucket.key}>
	              <Text
	                style={{
	                  color: memberPalette.muted,
	                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
	                  fontSize: 10,
	                  letterSpacing: 1.7,
	                  textTransform: "uppercase",
	                  paddingTop: spacing.lg,
	                  paddingBottom: spacing.sm,
	                }}
	              >
                {bucket.label}
              </Text>
              {bucket.rows.map((n, index) => {
                const isUnread = !n.readAt && n.read !== true;
                const serviceAction = serviceActionForNotification(n);
                const serviceActionLabels = serviceAction ? serviceActionLabelsForNotification(n) : null;
                const data = notificationDataFor(n);
                const typeKey = String(n?.type || data?.type || data?.kind || "").trim().toLowerCase();
                const isLiveService = Boolean(serviceAction) && typeKey.includes("live");
                const isLast = index === bucket.rows.length - 1;
                const previewText = String(n.body || "").trim();
                return (
                  <Pressable
                    key={String(n.id || `${bucket.key}-${index}`)}
                    onPress={() => openNotification(n)}
                    style={({ pressed }) => ({
	                      flexDirection: "row",
	                      gap: spacing.md,
	                      paddingTop: 20,
	                      paddingBottom: 20,
	                      borderBottomWidth: isLast ? 0 : StyleSheet.hairlineWidth,
	                      borderBottomColor: memberPalette.border,
	                      opacity: pressed ? 0.68 : 1,
	                    })}
	                  >
	                    <View style={{ width: 10, alignItems: "center", paddingTop: 7 }}>
	                      {isUnread ? (
	                        <Animated.View
	                          style={{
	                            width: 8,
	                            height: 8,
	                            borderRadius: 4,
	                            backgroundColor: memberPalette.text,
	                            opacity: isLiveService ? liveDotPulse : 1,
	                          }}
	                        />
	                      ) : (
	                        <View style={{ width: 8, height: 8, borderRadius: 4, backgroundColor: "rgba(5,5,5,0.16)" }} />
	                      )}
	                    </View>
	                    <View style={{ flex: 1, gap: 6 }}>
	                      <View style={{ flexDirection: "row", alignItems: "flex-start", gap: spacing.sm }}>
	                        <View style={{ flex: 1, gap: 5 }}>
	                          <Text
	                            numberOfLines={2}
	                            style={{
	                              color: isUnread ? memberPalette.text : memberPalette.muted,
	                              fontFamily: isUnread ? Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body : Brand.fonts.bodyMedium || Brand.fonts.body,
	                              fontSize: 15.5,
	                              lineHeight: 20,
	                              letterSpacing: -0.25,
	                            }}
	                          >
	                            {n.title || "Notification"}
	                          </Text>
	                          {previewText ? (
	                            <Text
	                              numberOfLines={2}
	                              style={{
	                                color: memberPalette.muted,
	                                opacity: isUnread ? 0.82 : 0.58,
	                                fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
	                                fontSize: 12.5,
	                                lineHeight: 17,
	                              }}
	                            >
	                              {previewText}
	                            </Text>
	                          ) : null}
	                        </View>
	                        <Text
	                          numberOfLines={1}
	                          style={{
	                            color: memberPalette.muted,
	                            fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
	                            fontSize: 11.5,
	                            lineHeight: 16,
	                            paddingTop: 2,
	                          }}
	                        >
	                          {notificationRelativeTime(n.createdAt)}
	                        </Text>
	                      </View>
                      {serviceAction ? (
	                        <View style={{ flexDirection: "row", gap: spacing.sm, marginTop: spacing.md }}>
	                          <Pressable
	                            onPress={() => openServiceNotificationAction(n, "checkin")}
	                            style={({ pressed }) => ({
	                              minHeight: 42,
	                              borderRadius: radius.pill,
	                              backgroundColor: memberPalette.primary,
	                              paddingVertical: 9,
	                              paddingHorizontal: 16,
	                              alignItems: "center",
	                              justifyContent: "center",
	                              opacity: pressed ? 0.82 : 1,
                            })}
                          >
                            <Text
                              style={{
                                color: memberPalette.onPrimary,
                                fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
	                                fontSize: 13,
	                              }}
	                            >
                              {serviceActionLabels.checkin}
                            </Text>
                          </Pressable>
	                          <Pressable
	                            onPress={() => openServiceNotificationAction(n, "apologies")}
	                            style={({ pressed }) => ({
	                              minHeight: 42,
	                              borderRadius: radius.pill,
	                              backgroundColor: memberPalette.card,
	                              borderWidth: 1,
	                              borderColor: memberPalette.border,
	                              paddingVertical: 9,
	                              paddingHorizontal: 16,
	                              alignItems: "center",
	                              justifyContent: "center",
	                              opacity: pressed ? 0.72 : 1,
                            })}
                          >
                            <Text
                              style={{
	                                color: memberPalette.text,
	                                fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
	                                fontSize: 13,
	                              }}
                            >
                              Send apology
                            </Text>
                          </Pressable>
                        </View>
                      ) : null}
                    </View>
                  </Pressable>
                );
              })}
            </View>
          ))}
        </View>
      ) : null}

      {!loading && !items?.length ? (
        <Card style={{ gap: spacing.sm, alignItems: "flex-start", backgroundColor: memberPalette.card, borderColor: memberPalette.border }} padding={spacing.lg}>
          <Text
            style={{
              color: memberPalette.text,
              fontFamily: Brand.fonts.display,
              fontSize: 16,
              lineHeight: 20,
              letterSpacing: -0.32,
            }}
          >
            No alerts yet
          </Text>
          <PrimaryButton label="Refresh" onPress={load} variant="secondary" />
        </Card>
      ) : null}

      <ErrorBanner message={error} />

    </Screen>
  );
}

function ProfileScreen({ navigation, route }) {
  const { spacing, palette, typography, radius } = useTheme();
  const {
    profile,
    refreshProfile,
    setProfile,
    logout,
    token,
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
  } = useContext(AuthContext);
  const sessionToken = token || getToken();
  const initialNameParts = useMemo(() => splitNameParts(profile?.fullName || ""), [profile?.fullName]);
  const [firstName, setFirstName] = useState(initialNameParts.firstName);
  const [lastName, setLastName] = useState(initialNameParts.lastName);
  const [profilePhotoDataUrl, setProfilePhotoDataUrl] = useState(profile?.profilePhotoDataUrl || "");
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
  const [biometricSupportReason, setBiometricSupportReason] = useState("");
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
  const [profilePhotoLoading, setProfilePhotoLoading] = useState(false);
  const [error, setError] = useState("");
  const [profileNotice, setProfileNotice] = useState("");
  const [deleteAccountConfirmOpen, setDeleteAccountConfirmOpen] = useState(false);
  const requireCompletion = route?.params?.requireCompletion === true;
  const [completionAcceptTerms, setCompletionAcceptTerms] = useState(profile?.termsAcceptedAt ? true : false);
  const [completionAcceptCookies, setCompletionAcceptCookies] = useState(profile?.cookieConsentAt ? true : false);
  const [profileWorkspace, setProfileWorkspace] = useState(() => (route?.params?.requireCompletion === true ? "details" : "overview"));
  const isStaff = isStaffRole(profile?.role, profile);
  const isChurchAdmin = isAdminRole(profile?.role);
  const canOpenStaffDesk = isStaffMemberCheckInRole(profile?.role, profile) || isStaffChildrenCheckInRole(profile?.role, profile);
  const canOpenMemberHome = !!(profile?.organizationId || profile?.churchId);
  const memberHomeRoute = resolveMemberHomeRoute(profile);
  const showMemberTabs = !requireCompletion && !isKioskMode(profile);
  const biometricAllowed = isBiometricEligibleProfile(profile);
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
    if (booting) return;
    if (!sessionToken) {
      navigation.replace("Login");
      return;
    }
    if (!profile) return;
  }, [navigation, profile, sessionToken, booting]);

  useEffect(() => {
    const nextParts = splitNameParts(profile?.fullName || "");
    setFirstName(nextParts.firstName);
    setLastName(nextParts.lastName);
    setProfilePhotoDataUrl(profile?.profilePhotoDataUrl || "");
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
    if (requireCompletion && profileWorkspace === "overview") {
      setProfileWorkspace("details");
    }
  }, [profileWorkspace, requireCompletion]);

  const onPickProfilePhoto = async () => {
    try {
      setProfilePhotoLoading(true);
      setError("");
      const nextValue = await pickProfilePhotoDataUrl();
      if (nextValue) setProfilePhotoDataUrl(nextValue);
    } catch (e) {
      setError(e?.message || "Could not load the selected photo.");
    } finally {
      setProfilePhotoLoading(false);
    }
  };

  useEffect(() => {
    let cancelled = false;
    (async () => {
      try {
        setBiometricLoading(true);
        if (!biometricAllowed) {
          await safe(disableBiometricUnlockForSharedDevice());
          if (!cancelled) {
            setBiometricSupported(false);
            setBiometricSupportReason(
              isKioskMode(profile)
                ? "Biometric unlock is disabled for kiosk devices."
                : "Biometric unlock is available for member and pastor accounts."
            );
            setBiometricEnabledState(false);
          }
          return;
        }
        const capability = await canUseBiometrics();
        const enabled = await getBiometricEnabled().catch(() => false);
        if (!cancelled) {
          setBiometricSupported(!!capability?.ok);
          setBiometricSupportReason(capability?.ok ? "" : String(capability?.reason || "").trim());
          setBiometricEnabledState(!!enabled);
        }
      } finally {
        if (!cancelled) setBiometricLoading(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [biometricAllowed, profile]);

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
      setProfileNotice("");
      if (!biometricAllowed) {
        await safe(disableBiometricUnlockForSharedDevice());
        setBiometricEnabledState(false);
        setProfileNotice(
          isKioskMode(profile)
            ? "Biometric unlock is disabled for kiosk devices."
            : "Biometric unlock is available for member and pastor accounts."
        );
        return;
      }
      setBiometricLoading(true);
      const next = !!nextValue;
      const updated = await setBiometricEnabled(next);
      setBiometricEnabledState(!!updated);
      setProfileNotice(next ? "Biometric unlock enabled." : "Biometric unlock disabled.");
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
      setProfileNotice("");
      setNotificationsSaving(true);
      const next = !!nextValue;
      await updateNotificationsEnabled(next);
      setProfileNotice(next ? "Alerts enabled." : "Alerts disabled.");
    } catch (e) {
      setError(e?.message || "Could not update notification settings");
    } finally {
      setNotificationsSaving(false);
    }
  };

  const onRetryPushSetup = async () => {
    try {
      setError("");
      setProfileNotice("");
      retryPushRegistration?.();
      setPushStatusRefreshing(true);
      await safe(new Promise((resolve) => setTimeout(resolve, 800)));
      await safe(refreshPushTokenState?.());
      setProfileNotice("Push setup retry started.");
    } catch (e) {
      setError(e?.message || "Could not retry push setup");
    } finally {
      setPushStatusRefreshing(false);
    }
  };

  const onRefreshPushStatus = async () => {
    try {
      setError("");
      setProfileNotice("");
      setPushStatusRefreshing(true);
      await refreshPushTokenState?.();
      setProfileNotice("Push status refreshed.");
    } catch (e) {
      setError(e?.message || "Could not refresh push status");
    } finally {
      setPushStatusRefreshing(false);
    }
  };

  const onSaveWhatsAppConsent = async () => {
    try {
      setError("");
      setProfileNotice("");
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
        setProfileNotice("WhatsApp consent updated.");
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
      setProfileNotice("");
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
      const nextProfilePhotoDataUrl = String(profilePhotoDataUrl || "").trim();
      const currentProfilePhotoDataUrl = String(profile?.profilePhotoDataUrl || "").trim();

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
      if (nextProfilePhotoDataUrl !== currentProfilePhotoDataUrl) {
        updates.profilePhotoDataUrl = nextProfilePhotoDataUrl || null;
      }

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
            setProfileNotice("Profile completed.");
            navigation.replace(memberHomeRoute);
            return;
          }
          throw new Error("Complete all required fields before continuing.");
        }
        setProfileNotice("No changes to save.");
        return;
      }

      const res = await updateProfile(updates);
      const responseProfile = res?.member || res?.profile || null;
      const hasExplicitProfilePhotoChange = nextProfilePhotoDataUrl !== currentProfilePhotoDataUrl;
      if (responseProfile) {
        const normalizedResponseProfile = normalizeProfileOrganizationAliases(responseProfile);
        const nextProfileState = hasExplicitProfilePhotoChange
          ? {
              ...normalizedResponseProfile,
              profilePhotoDataUrl: nextProfilePhotoDataUrl || null,
              profile_photo_data_url: nextProfilePhotoDataUrl || null,
            }
          : preserveKnownProfilePhoto(normalizedResponseProfile, profile);
        setProfile(nextProfileState);
      } else if (hasExplicitProfilePhotoChange) {
        setProfile((current) =>
          current
            ? {
                ...current,
                profilePhotoDataUrl: nextProfilePhotoDataUrl || null,
                profile_photo_data_url: nextProfilePhotoDataUrl || null,
              }
            : current
        );
      }
      const refreshedProfile = await refreshProfile();
      if (requireCompletion) {
        const missingAfterSave = getMissingRequiredProfileKeys(refreshedProfile || res?.member || res?.profile || {});
        if (missingAfterSave.length) {
          const fieldLabel = GOOGLE_SIGNUP_REQUIRED_PROFILE_LABELS[missingAfterSave[0]] || missingAfterSave[0];
          throw new Error(`${fieldLabel} is still missing.`);
        }
        await AsyncStorage.removeItem(GOOGLE_SIGNUP_COMPLETION_PENDING_KEY).catch(() => {});
        setProfileNotice("Profile completed.");
        navigation.replace(memberHomeRoute);
        return;
      }
      setProfileNotice("Profile updated.");
    } catch (e) {
      setError(e?.message || "Could not update profile");
    } finally {
      setLoading(false);
    }
  };

  const onLogout = async () => {
    await logout();
    navigation.reset({ index: 0, routes: [{ name: "Login" }] });
  };

  const onOpenPasswordReset = () => {
    navigation.navigate("PasswordReset", {
      identifier: String(email || phone || profile?.email || profile?.phone || "").trim(),
    });
  };

  const onOpenDeleteAccount = () => {
    setDeleteAccountConfirmOpen(true);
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
    return formatDateTimeLabel(pushLastSeenAt);
  }, [pushLastSeenAt]);

  const needsPushRetry =
    !!notificationsEnabled &&
    !notificationsSettingsLoading &&
    (pushRegistrationStatus !== "registered" || Number(pushActiveTokenCount || 0) === 0);

  const profileDisplayName = combineNameParts(firstName, lastName) || profile?.fullName || "Member";
  const profileRoleLabel = isChurchAdmin ? "Admin" : isStaff ? "Volunteer" : "Member";
  const profileSummaryRows = [
    { label: "Phone", value: profile?.phone || phone || "Not set", active: false },
    { label: "Church", value: profile?.churchName || "Not joined", active: !!(profile?.churchName || profile?.organizationId || profile?.churchId) },
    { label: "Alerts", value: notificationsEnabled ? "On" : "Off", active: !!notificationsEnabled },
    {
      label: "Biometrics",
      value: biometricSupported ? (biometricEnabled ? "Enabled" : "Off") : "Unavailable",
      active: biometricSupported && biometricEnabled,
    },
  ];
  const profileAccountTools = [
    {
      key: "details",
      title: "Edit details",
      onPress: () => setProfileWorkspace("details"),
    },
    {
      key: "history",
      title: "Giving history",
      onPress: () => navigation.navigate("MemberTransactions"),
    },
    {
      key: "recurring",
      title: "Recurring",
      onPress: () => navigation.navigate("RecurringGivings"),
    },
    {
      key: "notifications",
      title: "Notifications",
      onPress: () => setProfileWorkspace("communications"),
    },
    {
      key: "security",
      title: "Security",
      onPress: () => setProfileWorkspace("security"),
    },
  ];
  const profileWorkspaceTools = [
    ...(isChurchAdmin
      ? [{ key: "church-settings", title: "Church settings", onPress: () => navigation.navigate("AdminChurch") }]
      : []),
    ...(isChurchAdmin
      ? [{ key: "admin-transactions", title: "Admin transactions", onPress: () => navigation.navigate("AdminTransactions") }]
      : []),
    ...(!isChurchAdmin && canOpenStaffDesk
      ? [{ key: "checkins-desk", title: "Check-ins desk", onPress: () => navigation.navigate("AdminCheckIns") }]
      : []),
    ...(!isChurchAdmin
      ? [
          {
            key: "church-access",
            title: profile?.organizationId || profile?.churchId ? "Switch church" : "Join church",
            onPress: () =>
              navigation.navigate("JoinChurch", {
                mode: profile?.organizationId || profile?.churchId ? "switch" : "join",
              }),
          },
        ]
      : []),
  ];
  const profileFooter = requireCompletion ? (
    <View style={{ gap: spacing.sm }}>
      <PrimaryButton
        label={loading ? "Saving..." : "Complete profile"}
        onPress={onSave}
        disabled={loading}
      />
      <PrimaryButton label="Log out" variant="ghost" onPress={onLogout} />
    </View>
  ) : profileWorkspace === "details" ? (
    <View style={{ gap: spacing.sm }}>
      <PrimaryButton
        label={loading ? "Saving..." : "Save changes"}
        onPress={onSave}
        disabled={loading}
      />
      <PrimaryButton label="Back to profile" variant="secondary" onPress={() => setProfileWorkspace("overview")} />
    </View>
  ) : profileWorkspace === "communications" || profileWorkspace === "security" ? (
    <View style={{ gap: spacing.sm }}>
      <PrimaryButton label="Back to profile" variant="secondary" onPress={() => setProfileWorkspace("overview")} />
    </View>
  ) : null;
  const ProfileSurface = isChurchAdmin ? Card : View;
  const profileInk = palette.text;
  const profileMuted = palette.muted;
  const profileBorder = palette.border;
  const profileCard = palette.card;
  const profileBackground = palette.background;
  const profileFontStrong = Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body;
  const profileFontMedium = Brand.fonts.bodyMedium || Brand.fonts.body;
  const ProfilePanel = ({ children, style }) =>
    isChurchAdmin ? (
      <Card style={style}>{children}</Card>
    ) : (
      <View
        style={[
          {
            gap: spacing.md,
            paddingVertical: spacing.lg,
            borderBottomWidth: StyleSheet.hairlineWidth,
            borderBottomColor: profileBorder,
          },
          style,
        ]}
      >
        {children}
      </View>
    );
  const profileSectionLabelStyle = {
    color: profileMuted,
    fontFamily: profileFontStrong,
    fontSize: 10,
    letterSpacing: 1.7,
    textTransform: "uppercase",
  };
  const profileWorkspaceTitle = {
    color: profileInk,
    fontFamily: profileFontStrong,
    fontSize: 18,
    lineHeight: 22,
    letterSpacing: -0.35,
  };
  const ProfileWorkspaceHeader = ({ title, meta }) => (
    <View style={{ gap: spacing.sm, paddingTop: spacing.xs, paddingBottom: spacing.md }}>
      {!requireCompletion ? (
        <Pressable
          onPress={() => setProfileWorkspace("overview")}
          style={({ pressed }) => ({
            width: 36,
            height: 36,
            borderRadius: 18,
            alignItems: "center",
            justifyContent: "center",
            backgroundColor: profileCard,
            opacity: pressed ? 0.72 : 1,
          })}
        >
          <Ionicons name="chevron-back" size={18} color={profileMuted} />
        </Pressable>
      ) : null}
      <Text style={profileWorkspaceTitle}>{title}</Text>
      {meta ? (
        <Text style={{ color: profileMuted, fontFamily: profileFontMedium, fontSize: 13, lineHeight: 18 }}>
          {meta}
        </Text>
      ) : null}
    </View>
  );
  const ProfileNotice = () =>
    profileNotice ? (
      <View
        style={{
          borderRadius: radius.lg,
          backgroundColor: profileCard,
          borderWidth: 1,
          borderColor: profileBorder,
          paddingVertical: spacing.md,
          paddingHorizontal: spacing.lg,
          flexDirection: "row",
          alignItems: "center",
          gap: spacing.sm,
        }}
      >
        <View style={{ width: 8, height: 8, borderRadius: 4, backgroundColor: palette.primary }} />
        <Text style={{ flex: 1, color: profileInk, fontFamily: profileFontMedium, fontSize: 13, lineHeight: 18 }}>
          {profileNotice}
        </Text>
      </View>
    ) : null;

  if (deleteAccountConfirmOpen) {
    return (
      <Screen
        horizontalPadding={28}
        verticalPadding={18}
        sectionGap={spacing.lg}
        backgroundColor={profileBackground}
      >
        <View style={{ minHeight: 36, flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}>
          <Pressable
            onPress={() => setDeleteAccountConfirmOpen(false)}
            style={({ pressed }) => ({
              width: 36,
              height: 36,
              borderRadius: 18,
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: profileCard,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Ionicons name="chevron-back" size={18} color={profileMuted} />
          </Pressable>
          <Text style={{ color: profileInk, fontFamily: profileFontStrong, fontSize: 16, lineHeight: 20 }}>
            Account
          </Text>
          <View style={{ width: 36 }} />
        </View>
        <View style={{ flex: 1, justifyContent: "center", gap: spacing.lg }}>
          <View style={{ alignItems: "center", gap: spacing.md }}>
            <View
              style={{
                width: 76,
                height: 76,
                borderRadius: 38,
                backgroundColor: profileCard,
                alignItems: "center",
                justifyContent: "center",
                borderWidth: 1,
                borderColor: profileBorder,
              }}
            >
              <Ionicons name="trash-outline" size={28} color={palette.danger || "#EF4444"} />
            </View>
            <Text style={{ color: profileInk, fontFamily: profileFontStrong, fontSize: 24, lineHeight: 28, textAlign: "center" }}>
              Delete account
            </Text>
            <Text style={{ color: profileMuted, fontFamily: profileFontMedium, fontSize: 14, lineHeight: 20, textAlign: "center" }}>
              This opens the secure account deletion request page in your browser.
            </Text>
          </View>
          <View style={{ gap: spacing.sm }}>
            <PrimaryButton
              label="Continue"
              onPress={() => {
                setDeleteAccountConfirmOpen(false);
                void Linking.openURL("https://churpay.com/delete-account");
              }}
            />
            <PrimaryButton label="Cancel" variant="secondary" onPress={() => setDeleteAccountConfirmOpen(false)} />
          </View>
        </View>
      </Screen>
    );
  }

  return (
    <Screen
      footer={profileFooter}
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="Profile" profile={profile} /> : null}
      backgroundColor={!isChurchAdmin ? profileBackground : undefined}
    >
      {isChurchAdmin ? (
        <TopHeroHeader
          tone="admin"
          badge={requireCompletion ? "Complete profile" : "Profile"}
          title={requireCompletion ? "Complete your profile" : "Profile"}
          churchName={profile?.churchName}
          actions={[]}
        />
      ) : (
        <View style={{ minHeight: 36, flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}>
          <View style={{ width: 36 }} />
          <Text style={{ color: profileInk, fontFamily: profileFontStrong, fontSize: 18, lineHeight: 22 }}>
            {requireCompletion ? "Complete profile" : "Profile"}
          </Text>
          <View style={{ width: 36 }} />
        </View>
      )}
      {isChurchAdmin ? <AdminTabBar navigation={navigation} activeTab="profile" /> : null}
      <ErrorBanner message={error} />
      <ProfileNotice />
      {!requireCompletion && profileWorkspace === "overview" ? (
        <>
          <ProfileSurface style={{ gap: spacing.md, alignItems: "center", paddingVertical: spacing.lg }}>
            <ProfilePhotoAvatar profilePhotoDataUrl={profilePhotoDataUrl || profile?.profilePhotoDataUrl} fullName={profileDisplayName} size={88} />
            <View style={{ gap: 4, alignItems: "center" }}>
              <Text style={{ color: profileInk, fontFamily: profileFontStrong, fontSize: 22, lineHeight: 26, letterSpacing: -0.35 }}>
                {profileDisplayName}
              </Text>
              <Text style={{ color: profileMuted, fontFamily: profileFontMedium, fontSize: typography.body, textAlign: "center" }}>
                {profile?.churchName || profile?.organizationName || "No church linked"}
              </Text>
            </View>
            <Text
              style={{
                color: profileMuted,
                fontFamily: profileFontStrong,
                fontSize: 11,
                letterSpacing: 1.4,
                textTransform: "uppercase",
              }}
            >
              {profileRoleLabel}
            </Text>
          </ProfileSurface>

          <ProfileSurface style={{ gap: 0, paddingTop: spacing.md }}>
            {profileSummaryRows.map((item, index) => (
              <View key={item.label}>
                <ProfileSummaryRow
                  label={item.label}
                  value={item.value}
                  active={item.active}
                  last={index === profileSummaryRows.length - 1}
                  face={!isChurchAdmin}
                />
              </View>
            ))}
          </ProfileSurface>

          <ProfileSurface style={{ gap: spacing.sm, paddingTop: spacing.lg }}>
            <Text style={profileSectionLabelStyle}>Account</Text>
            <View style={{ gap: spacing.sm }}>
              {profileAccountTools.map((tool) => (
                <ProfileToolButton key={tool.key} title={tool.title} meta={tool.meta} onPress={tool.onPress} face={!isChurchAdmin} />
              ))}
            </View>
          </ProfileSurface>

          {profileWorkspaceTools.length ? (
            <ProfileSurface style={{ gap: spacing.sm, paddingTop: spacing.lg }}>
              <Text style={profileSectionLabelStyle}>Church</Text>
              <View style={{ gap: spacing.sm }}>
                {profileWorkspaceTools.map((tool) => (
                  <ProfileToolButton key={tool.key} title={tool.title} meta={tool.meta} onPress={tool.onPress} face={!isChurchAdmin} />
                ))}
              </View>
            </ProfileSurface>
          ) : null}

          <View style={{ gap: spacing.sm }}>
            <PrimaryButton label="Log out" variant="ghost" onPress={onLogout} />
          </View>
        </>
      ) : null}
      {profileWorkspace === "details" ? (
        <>
      {!requireCompletion ? (
        <ProfileWorkspaceHeader title="Personal details" meta="Update the information your church keeps on your profile." />
      ) : null}
      {requireCompletion ? (
        <ProfilePanel style={{ gap: spacing.sm }}>
          {completionMissingLabels.length ? (
            <Text style={{ color: profileMuted, fontFamily: profileFontMedium, fontSize: 13, lineHeight: 18 }}>{completionMissingLabels.join(", ")}</Text>
          ) : (
            <Text style={{ color: profileMuted, fontFamily: profileFontMedium, fontSize: 13, lineHeight: 18 }}>Ready to save</Text>
          )}
        </ProfilePanel>
      ) : null}
      <ProfilePanel style={{ gap: spacing.md }}>
        <Text style={profileSectionLabelStyle}>Photo optional</Text>
        <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.md }}>
          <ProfilePhotoAvatar profilePhotoDataUrl={profilePhotoDataUrl} fullName={`${firstName} ${lastName}`.trim() || profile?.fullName} size={84} />
          <View style={{ flex: 1, gap: spacing.sm }}>
            <PrimaryButton
              label={profilePhotoLoading ? "Opening photos..." : profilePhotoDataUrl ? "Change photo" : "Add photo"}
              onPress={onPickProfilePhoto}
              disabled={profilePhotoLoading || loading}
              variant="secondary"
            />
            {profilePhotoDataUrl ? (
              <Pressable
                onPress={() => setProfilePhotoDataUrl("")}
                style={({ pressed }) => ({ opacity: pressed ? 0.75 : 1, alignSelf: "flex-start" })}
              >
                <Text style={{ color: palette.primary, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: typography.small }}>
                  Remove photo
                </Text>
              </Pressable>
            ) : null}
          </View>
        </View>
      </ProfilePanel>
      <ProfilePanel style={{ gap: spacing.md }}>
        <Text style={profileSectionLabelStyle}>Basics</Text>
        <TextField label="Name" value={firstName} onChangeText={setFirstName} />
        <TextField label="Surname" value={lastName} onChangeText={setLastName} />
        <TextField
          label="Date of birth"
          value={dateOfBirth}
          onChangeText={setDateOfBirth}
          placeholder="YYYY-MM-DD (or DD-MM-YYYY)"
        />
        <TextField label="Mobile number" value={phone} onChangeText={setPhone} keyboardType="phone-pad" />
        <TextField label="Email" value={email} onChangeText={setEmail} keyboardType="email-address" />
      </ProfilePanel>
      <ProfilePanel style={{ gap: spacing.md }}>
        <Text style={profileSectionLabelStyle}>Address</Text>
        <TextField
          label="Address line 1"
          value={addressLine1}
          onChangeText={setAddressLine1}
          placeholder="Street and number"
        />
        <TextField label="Address line 2" value={addressLine2} onChangeText={setAddressLine2} placeholder="Apartment, unit, building" />
        <TextField
          label="Suburb"
          value={suburb}
          onChangeText={setSuburb}
          placeholder="e.g. Morningside"
        />
        <TextField label="City" value={city} onChangeText={setCity} placeholder="e.g. Johannesburg" />
        <TextField
          label="Province"
          value={province}
          onChangeText={setProvince}
          placeholder="e.g. Gauteng"
        />
        <TextField
          label="Postal code"
          value={postalCode}
          onChangeText={setPostalCode}
          keyboardType="numbers-and-punctuation"
          placeholder="e.g. 2000"
        />
        <TextField
          label="Country"
          value={country}
          onChangeText={setCountry}
          placeholder="e.g. South Africa"
        />
      </ProfilePanel>
      <ProfilePanel style={{ gap: spacing.md }}>
        <Text style={profileSectionLabelStyle}>Contact and care</Text>
        <TextField label="WhatsApp number" value={whatsappNumber} onChangeText={setWhatsappNumber} keyboardType="phone-pad" />
        <TextField label="Alternate phone" value={alternatePhone} onChangeText={setAlternatePhone} keyboardType="phone-pad" />
        <TextField
          label="Occupation"
          value={occupation}
          onChangeText={setOccupation}
          placeholder="e.g. Teacher"
        />
        <TextField
          label="Emergency contact name"
          value={emergencyContactName}
          onChangeText={setEmergencyContactName}
          placeholder="e.g. Nomusa Dlamini"
        />
        <TextField
          label="Emergency contact phone"
          value={emergencyContactPhone}
          onChangeText={setEmergencyContactPhone}
          placeholder="e.g. 0712345678"
          keyboardType="phone-pad"
        />
        <TextField
          label="Emergency contact relationship"
          value={emergencyContactRelation}
          onChangeText={setEmergencyContactRelation}
          placeholder="e.g. Sister"
        />
      </ProfilePanel>
      <ProfilePanel style={{ gap: spacing.md }}>
        <Text style={profileSectionLabelStyle}>Church life</Text>
        <View style={{ gap: spacing.xs }}>
          <Text style={{ color: profileMuted, fontFamily: profileFontStrong, fontSize: typography.small }}>Have you been baptized?</Text>
          <ChoicePillRow
            options={BAPTISM_STATUS_OPTIONS}
            value={baptismStatus}
            onChange={(next) => setBaptismStatus(normalizeBaptismStatus(next, "UNKNOWN"))}
          />
        </View>
      </ProfilePanel>
        </>
      ) : null}
      {profileWorkspace === "communications" ? (
        <>
      {!requireCompletion ? (
        <ProfileWorkspaceHeader title="Notifications" meta="Manage alerts, push status, and WhatsApp consent." />
      ) : null}
      {requireCompletion ? (
        <ProfilePanel style={{ gap: spacing.sm }}>
          <Text style={profileSectionLabelStyle}>Terms and privacy</Text>
          <Pressable
            onPress={() => Linking.openURL("https://churpay.com/legal/terms")}
            style={({ pressed }) => ({
              paddingVertical: spacing.sm,
              opacity: pressed ? 0.7 : 1,
            })}
          >
            <Text style={{ color: palette.primary, fontFamily: profileFontStrong }}>View Terms and Conditions</Text>
          </Pressable>
          <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
            <Text style={{ color: profileInk, fontFamily: profileFontMedium, flex: 1 }}>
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
            <Text style={{ color: palette.primary, fontFamily: profileFontStrong }}>View Privacy Policy</Text>
          </Pressable>
          <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
            <Text style={{ color: profileInk, fontFamily: profileFontMedium, flex: 1 }}>
              I agree to cookie consent and the Privacy Policy
            </Text>
            <Switch value={completionAcceptCookies} onValueChange={(value) => setCompletionAcceptCookies(!!value)} />
          </View>
        </ProfilePanel>
      ) : null}
      <ProfilePanel style={{ gap: spacing.md }}>
        <Text style={profileSectionLabelStyle}>Alerts</Text>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
          <View style={{ flex: 1, paddingRight: spacing.md }}>
            <Text style={{ color: profileInk, fontFamily: profileFontStrong, fontSize: 14 }}>Push notifications</Text>
            <Text style={{ color: profileMuted, fontFamily: profileFontMedium, fontSize: 12, lineHeight: 17, marginTop: 2 }}>{pushStatusSummary}</Text>
          </View>
          <Switch
            value={!!notificationsEnabled}
            disabled={notificationsSaving}
            onValueChange={onToggleNotifications}
            trackColor={{ false: profileBorder, true: palette.primary }}
            thumbColor={notificationsEnabled ? profileCard : profileMuted}
          />
        </View>
        {pushLastSeenLabel ? (
          <Text style={{ color: profileMuted, fontFamily: profileFontMedium, fontSize: 12, lineHeight: 17 }}>
            Last token heartbeat: {pushLastSeenLabel}
          </Text>
        ) : null}
        {pushRegistrationMessage && pushRegistrationStatus === "error" ? (
          <Text style={{ color: profileMuted, fontFamily: profileFontMedium, fontSize: 12, lineHeight: 17 }}>{pushRegistrationMessage}</Text>
        ) : null}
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
      </ProfilePanel>
      <ProfilePanel style={{ gap: spacing.md }}>
        <Text style={profileSectionLabelStyle}>WhatsApp</Text>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
          <View style={{ flex: 1, paddingRight: spacing.md }}>
            <Text style={{ color: profileInk, fontFamily: profileFontStrong, fontSize: 14 }}>WhatsApp updates</Text>
          </View>
          <Switch
            value={!!whatsAppConsent.whatsappOptIn}
            disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
            onValueChange={(nextValue) => setWhatsAppConsent((prev) => ({ ...prev, whatsappOptIn: !!nextValue }))}
            trackColor={{ false: profileBorder, true: palette.primary }}
            thumbColor={whatsAppConsent.whatsappOptIn ? profileCard : profileMuted}
          />
        </View>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
          <View style={{ flex: 1, paddingRight: spacing.md }}>
            <Text style={{ color: profileInk, fontFamily: profileFontStrong, fontSize: 14 }}>Contact consent</Text>
          </View>
          <Switch
            value={!!whatsAppConsent.consentContact}
            disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
            onValueChange={(nextValue) => setWhatsAppConsent((prev) => ({ ...prev, consentContact: !!nextValue }))}
            trackColor={{ false: profileBorder, true: palette.primary }}
            thumbColor={whatsAppConsent.consentContact ? profileCard : profileMuted}
          />
        </View>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
          <View style={{ flex: 1, paddingRight: spacing.md }}>
            <Text style={{ color: profileInk, fontFamily: profileFontStrong, fontSize: 14 }}>Data consent</Text>
          </View>
          <Switch
            value={!!whatsAppConsent.consentData}
            disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
            onValueChange={(nextValue) => setWhatsAppConsent((prev) => ({ ...prev, consentData: !!nextValue }))}
            trackColor={{ false: profileBorder, true: palette.primary }}
            thumbColor={whatsAppConsent.consentData ? profileCard : profileMuted}
          />
        </View>
        <PrimaryButton
          label={whatsAppConsentSaving ? "Saving consent..." : "Save WhatsApp consent"}
          onPress={onSaveWhatsAppConsent}
          disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
          variant="secondary"
        />
      </ProfilePanel>
        </>
      ) : null}
      {profileWorkspace === "security" ? (
        <>
      {!requireCompletion ? (
        <ProfileWorkspaceHeader title="Security" meta="Password, biometrics, and account access." />
      ) : null}
      <ProfilePanel style={{ gap: spacing.md }}>
        <Text style={profileSectionLabelStyle}>Unlock</Text>
        {biometricSupported ? (
          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
            <View style={{ flex: 1, paddingRight: spacing.md }}>
              <Text style={{ color: profileInk, fontFamily: profileFontStrong, fontSize: 14 }}>Biometric unlock</Text>
              <Text style={{ color: profileMuted, fontFamily: profileFontMedium, fontSize: 12, lineHeight: 17, marginTop: 2 }}>
                Use your device biometrics when opening ChurPay.
              </Text>
            </View>
            <Switch
              value={biometricEnabled}
              disabled={biometricLoading}
              onValueChange={onToggleBiometrics}
              trackColor={{ false: profileBorder, true: palette.primary }}
              thumbColor={biometricEnabled ? profileCard : profileMuted}
            />
          </View>
        ) : (
          <Text style={{ color: profileMuted, fontFamily: profileFontMedium, fontSize: 13, lineHeight: 18 }}>
            {biometricLoading
              ? "Checking device biometrics..."
              : biometricSupportReason || "Biometric unlock is not available on this device."}
          </Text>
        )}
        {!requireCompletion ? (
          <>
            <PrimaryButton label="Change password" variant="ghost" onPress={onOpenPasswordReset} />
            <PrimaryButton label="Delete my account" variant="ghost" onPress={onOpenDeleteAccount} />
          </>
        ) : null}
      </ProfilePanel>
      <ProfilePanel style={{ gap: spacing.md }}>
        <Text style={profileSectionLabelStyle}>Church</Text>
        <Text style={{ color: profileInk, fontFamily: profileFontStrong, fontSize: 15 }}>{profile?.churchName || "Not joined"}</Text>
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
      </ProfilePanel>
      <ProfilePanel style={{ gap: spacing.md }}>
        <Text style={profileSectionLabelStyle}>App build</Text>
        <Text style={{ color: profileMuted, fontFamily: profileFontMedium, fontSize: 12, lineHeight: 18 }}>
          {`Channel: ${Updates.channel || "-"}`}{`\n`}
          {`Runtime: ${Updates.runtimeVersion || "-"}`}{`\n`}
          {`Update ID: ${Updates.updateId || "-"}`}{`\n`}
          {`Embedded: ${Updates.isEmbeddedLaunch ? "yes" : "no"}`}
        </Text>
      </ProfilePanel>
        </>
      ) : null}
    </Screen>
  );
}

function AdminChurchScreen({ navigation }) {
  const { spacing, palette, typography } = useTheme();
  const { profile, setProfile, refreshProfile } = useContext(AuthContext);
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [logoPicking, setLogoPicking] = useState(false);
  const [churchExists, setChurchExists] = useState(false);
  const [name, setName] = useState("");
  const [joinCode, setJoinCode] = useState("");
  const [logoUrl, setLogoUrl] = useState("");
  const [error, setError] = useState("");
  const [unreadCount, setUnreadCount] = useState(0);
  const [paystackStatus, setPaystackStatus] = useState(null);
  const [paystackBanks, setPaystackBanks] = useState([]);
  const [paystackBankCode, setPaystackBankCode] = useState("");
  const [paystackAccountNumber, setPaystackAccountNumber] = useState("");
  const [paystackAccountName, setPaystackAccountName] = useState("");
  const [paystackBusy, setPaystackBusy] = useState(false);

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
      const [res, paystackRes, banksRes] = await Promise.all([
        getMyChurchProfile(),
        getChurchPaystackStatus().catch(() => null),
        listChurchPaystackBanks().catch(() => null),
      ]);
      setPaystackStatus(paystackRes || null);
      const banks = Array.isArray(banksRes?.banks) ? banksRes.banks : [];
      setPaystackBanks(banks);
      const primaryCandidate = Array.isArray(paystackRes?.bankAccountCandidates)
        ? paystackRes.bankAccountCandidates.find((candidate) => candidate?.isPrimary) || paystackRes.bankAccountCandidates[0]
        : null;
      if (primaryCandidate && !paystackBankCode) setPaystackBankCode(String(primaryCandidate?.bankName || ""));
      const church = res?.church || null;
      if (!church) {
        setChurchExists(false);
        setName("");
        setJoinCode("");
        setLogoUrl("");
        return;
      }
      setChurchExists(true);
      setName(church.name || "");
      setJoinCode(church.joinCode || "");
      setLogoUrl(getChurchLogoUri(church));
    } catch (e) {
      if (String(e?.message || "").includes("No church assigned") || String(e?.message || "").includes("HTTP 404")) {
        setChurchExists(false);
        setName("");
        setJoinCode("");
        setLogoUrl("");
      } else {
        setError(e?.message || "Could not load church profile");
      }
    } finally {
      setLoading(false);
    }
  }, [paystackBankCode]);

  useEffect(() => {
    if (!profile) {
      navigation.replace("Login");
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

  const onPickChurchLogo = async () => {
    try {
      setLogoPicking(true);
      setError("");
      const dataUrl = await pickProfilePhotoDataUrl();
      if (dataUrl) setLogoUrl(dataUrl);
    } catch (e) {
      setError(e?.message || "Could not choose church logo");
    } finally {
      setLogoPicking(false);
    }
  };

  const onSave = async () => {
    try {
      setSaving(true);
      setError("");
      const payload = { name: String(name || "").trim() };
      const normalizedJoinCode = String(joinCode || "").trim().toUpperCase();
      const normalizedLogoUrl = String(logoUrl || "").trim();
      if (!payload.name) throw new Error("Church name is required");
      if (!normalizedLogoUrl) throw new Error("Church logo is required");
      if (normalizedJoinCode) payload.joinCode = normalizedJoinCode;
      payload.logoUrl = normalizedLogoUrl;

      const res = churchExists ? await updateMyChurchProfile(payload) : await createMyChurchProfile(payload);
      if (res?.member) setProfile((current) => preserveKnownProfilePhoto(res.member, current));
      await refreshProfile();
      await loadChurch();
      Alert.alert(churchExists ? "Church updated" : "Church created");
    } catch (e) {
      setError(e?.message || "Could not save church profile");
    } finally {
      setSaving(false);
    }
  };

  const onVerifyPaystackAccount = async () => {
    try {
      setPaystackBusy(true);
      setError("");
      const res = await resolveChurchPaystackAccount({
        bankCode: paystackBankCode,
        accountNumber: paystackAccountNumber,
      });
      const account = res?.account || null;
      setPaystackAccountName(account?.accountName || "");
      Alert.alert("Bank verified", account?.accountName || "Paystack verified this account.");
    } catch (e) {
      setError(e?.message || "Could not verify Paystack bank account");
    } finally {
      setPaystackBusy(false);
    }
  };

  const onConnectPaystack = async () => {
    try {
      setPaystackBusy(true);
      setError("");
      await connectChurchPaystack({
        businessName: name || profile?.churchName,
        settlementBank: paystackBankCode || undefined,
        accountNumber: paystackAccountNumber || undefined,
      });
      const nextStatus = await getChurchPaystackStatus();
      setPaystackStatus(nextStatus || null);
      Alert.alert("Paystack connected", "Split settlement is ready for this church.");
    } catch (e) {
      setError(e?.message || "Could not connect Paystack");
    } finally {
      setPaystackBusy(false);
    }
  };

  const onDisconnectPaystack = async () => {
    try {
      setPaystackBusy(true);
      setError("");
      await disconnectChurchPaystack();
      const nextStatus = await getChurchPaystackStatus();
      setPaystackStatus(nextStatus || null);
      Alert.alert("Paystack disconnected");
    } catch (e) {
      setError(e?.message || "Could not disconnect Paystack");
    } finally {
      setPaystackBusy(false);
    }
  };

  return (
    <Screen
      footer={
        <PrimaryButton label={saving ? "Saving..." : churchExists ? "Save church profile" : "Create church"} onPress={onSave} disabled={saving} />
      }
    >
      <BrandHeader />
      <TopHeroHeader
        tone="admin"
        badge="Admin Workspace"
        title="Church profile"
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
        <View style={{ gap: spacing.md }}>
          <Card style={{ gap: spacing.md }}>
            <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.md }}>
              <ChurchLogoAvatar profile={{ logoUrl }} size={56} />
              <View style={{ flex: 1 }}>
                <Text style={{ color: palette.text, fontWeight: "800" }}>Church logo</Text>
              </View>
            </View>
            <View style={{ flexDirection: "row", gap: spacing.sm }}>
              <View style={{ flex: 1 }}>
                <PrimaryButton label={logoPicking ? "Opening..." : "Upload logo"} variant="secondary" onPress={onPickChurchLogo} disabled={logoPicking || saving} />
              </View>
              {logoUrl ? (
                <View style={{ flex: 1 }}>
                  <PrimaryButton label="Remove logo" variant="ghost" onPress={() => setLogoUrl("")} disabled={logoPicking || saving} />
                </View>
              ) : null}
            </View>
            <TextField label="Church name" value={name} onChangeText={setName} placeholder="Great Commission Church of Christ" />
            <TextField label="Join code (optional)" value={joinCode} onChangeText={setJoinCode} placeholder="Auto from name (e.g. GCCOC-1234)" autoCapitalize="characters" />
            <TextField label="Church logo URL" value={logoUrl} onChangeText={setLogoUrl} placeholder="https://example.com/church-logo.png" autoCapitalize="none" />
          </Card>

          <Card style={{ gap: spacing.md }}>
            <View style={{ gap: 4 }}>
              <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "800" }}>Paystack payments</Text>
              <Text style={{ color: palette.muted, fontSize: typography.small, lineHeight: 18 }}>
                {paystackStatus?.connected
                  ? `Connected${paystackStatus?.accountLast4 ? ` · account ending ${paystackStatus.accountLast4}` : ""}`
                  : "Verify the settlement account, then connect Paystack for split settlements."}
              </Text>
            </View>
            <View style={{ gap: spacing.sm }}>
              {[
                ["Split settlement", paystackStatus?.capabilities?.splitSettlement],
                ["Saved cards", paystackStatus?.capabilities?.savedCards],
                ["Recurring giving", paystackStatus?.capabilities?.recurringGiving],
                ["Bank verification", paystackStatus?.capabilities?.bankAccountVerification],
              ].map(([label, enabled]) => (
                <View key={label} style={{ flexDirection: "row", justifyContent: "space-between", gap: spacing.md }}>
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>{label}</Text>
                  <Text style={{ color: enabled ? palette.success : palette.muted, fontSize: typography.small, fontWeight: "800" }}>
                    {enabled ? "Ready" : "Pending"}
                  </Text>
                </View>
              ))}
            </View>
            <TextField
              label="Paystack bank code"
              value={paystackBankCode}
              onChangeText={(value) => {
                setPaystackBankCode(value);
                setPaystackAccountName("");
              }}
              placeholder={paystackBanks[0]?.code ? `e.g. ${paystackBanks[0].code}` : "e.g. bank code from Paystack"}
              autoCapitalize="none"
            />
            <TextField
              label="Settlement account number"
              value={paystackAccountNumber}
              onChangeText={(value) => {
                setPaystackAccountNumber(value);
                setPaystackAccountName("");
              }}
              placeholder="Account number"
              keyboardType="number-pad"
            />
            {paystackAccountName ? (
              <View style={{ paddingVertical: spacing.sm, borderTopWidth: StyleSheet.hairlineWidth, borderTopColor: palette.border }}>
                <Text style={{ color: palette.success, fontWeight: "800" }}>{paystackAccountName}</Text>
              </View>
            ) : null}
            <PrimaryButton
              label={paystackBusy ? "Checking..." : "Verify bank account"}
              variant="secondary"
              onPress={onVerifyPaystackAccount}
              disabled={paystackBusy || !paystackBankCode || !paystackAccountNumber}
            />
            <PrimaryButton
              label={paystackBusy ? "Saving..." : paystackStatus?.connected ? "Disconnect Paystack" : "Connect Paystack"}
              variant={paystackStatus?.connected ? "ghost" : "secondary"}
              onPress={paystackStatus?.connected ? onDisconnectPaystack : onConnectPaystack}
              disabled={paystackBusy}
            />
          </Card>
        </View>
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
      setError(e?.message || "We could not load funds right now. Please try again.");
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
      navigation.replace("Login");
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
    >
      <BrandHeader />
      <TopHeroHeader
        tone="admin"
        badge="Admin Workspace"
        title="Funds"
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
              {summary.lastDonationAt ? formatDateLabel(summary.lastDonationAt) : "--"}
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
                    Set church join code in Church settings.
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
            <EmptyStateCard icon="funds" title="No funds yet" />
          ) : null}
        </ScrollView>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function AdminCheckInsScreen({ navigation, route }) {
  const { spacing, palette, typography, radius, fonts } = useTheme();
  const { width: viewportWidth, height: viewportHeight } = useWindowDimensions();
  const { profile, logout } = useContext(AuthContext);
  const roleKey = normalizeStaffRole(profile?.role);
  const kioskMode = isKioskMode(profile);
  const kioskTeal = Brand.colors.dark.primary;
  const kioskTealText = Brand.colors.dark.onPrimary;
  const kioskLandscape = kioskMode && viewportWidth > viewportHeight && viewportWidth >= 700;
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
  const canManageKioskPrinter = kioskMode && canAccessStaffPortal;
  const defaultCheckInMode = canMemberMode
    ? "members"
    : canEventDeskCheckIn
    ? "events"
    : canChildrenCheckIn
    ? "children"
    : canProvisionMembers
    ? "register"
    : "members";
  const operationsHomeEnabled = !kioskMode && (roleKey === "admin" || roleKey === "super");
  const roleSurface = kioskMode ? "kiosk" : roleKey === "teacher" ? "children" : operationsHomeEnabled ? "admin" : "desk";
  const [services, setServices] = useState([]);
  const [selectedServiceId, setSelectedServiceId] = useState("");
  const [activeMode, setActiveMode] = useState(defaultCheckInMode);
  const kioskLayoutKey = kioskMode
    ? `kiosk-${activeMode}-${kioskLandscape ? "landscape" : "portrait"}-${Math.round(viewportWidth)}x${Math.round(viewportHeight)}`
    : "desk";
  const [operationsView, setOperationsView] = useState(operationsHomeEnabled ? "overview" : "desk");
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
  const [memberSearchQuery, setMemberSearchQuery] = useState("");
  const [memberSearchResults, setMemberSearchResults] = useState([]);
  const [memberSearchLoading, setMemberSearchLoading] = useState(false);
  const [selectedDoorMember, setSelectedDoorMember] = useState(null);
  const memberSearchSeqRef = useRef(0);
  const [doorCashFunds, setDoorCashFunds] = useState([]);
  const [doorGivingMode, setDoorGivingMode] = useState("none");
  const [doorCashAmount, setDoorCashAmount] = useState("");
  const [doorCashFundId, setDoorCashFundId] = useState("");
  const [doorCashFlow, setDoorCashFlow] = useState("received");
  const [doorTerminalResult, setDoorTerminalResult] = useState(null);
  const [doorTerminalSubmitting, setDoorTerminalSubmitting] = useState(false);
  const [liveRows, setLiveRows] = useState([]);
  const [summary, setSummary] = useState({
    total: 0,
    tapCount: 0,
    qrCount: 0,
    usherCount: 0,
    givingCashAmount: 0,
    givingCashCount: 0,
    givingDigitalNotedCount: 0,
    lastCheckInAt: null,
  });
  const [operationsOverview, setOperationsOverview] = useState({
    summary: {},
    attendance: {},
    meta: {},
    unavailable: false,
  });
  const [eventDeskEvents, setEventDeskEvents] = useState([]);
  const [selectedEventId, setSelectedEventId] = useState("");
  const [eventTicketValue, setEventTicketValue] = useState("");
  const [eventRegistrationIdInput, setEventRegistrationIdInput] = useState("");
  const [eventRegistrationKind, setEventRegistrationKind] = useState("MEMBER");
  const [eventCheckInResult, setEventCheckInResult] = useState(null);
  const [eventScannerVisible, setEventScannerVisible] = useState(false);
  const [eventScannerBusy, setEventScannerBusy] = useState(false);
  const [eventScannerLocked, setEventScannerLocked] = useState(false);
  const [pickupScannerVisible, setPickupScannerVisible] = useState(false);
  const [pickupScannerBusy, setPickupScannerBusy] = useState(false);
  const [pickupScannerLocked, setPickupScannerLocked] = useState(false);
  const [pickupManualCode, setPickupManualCode] = useState("");
  const [pickupResult, setPickupResult] = useState(null);
  const [pickupCodeModal, setPickupCodeModal] = useState(null);
  const [printerConfig, setPrinterConfig] = useState(null);
  const [printerSettingsOpen, setPrinterSettingsOpen] = useState(false);
  const [printerDiscoveryLoading, setPrinterDiscoveryLoading] = useState(false);
  const [printerResults, setPrinterResults] = useState([]);
  const [printerStatusMessage, setPrinterStatusMessage] = useState("");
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
  const [registerFullName, setRegisterFullName] = useState("");
  const [registerPhone, setRegisterPhone] = useState("");
  const [registerEmail, setRegisterEmail] = useState("");
  const [registerDateOfBirth, setRegisterDateOfBirth] = useState("");
  const [registerAddressLine1, setRegisterAddressLine1] = useState("");
  const [registerSuburb, setRegisterSuburb] = useState("");
  const [registerCity, setRegisterCity] = useState("");
  const [registerProvince, setRegisterProvince] = useState("");
  const [registerPostalCode, setRegisterPostalCode] = useState("");
  const [registerCountry, setRegisterCountry] = useState("");
  const [registerEmergencyContactName, setRegisterEmergencyContactName] = useState("");
  const [registerEmergencyContactPhone, setRegisterEmergencyContactPhone] = useState("");
  const [registerEmergencyContactRelation, setRegisterEmergencyContactRelation] = useState("");
  const [registerWhatsappNumber, setRegisterWhatsappNumber] = useState("");
  const [registerAlternatePhone, setRegisterAlternatePhone] = useState("");
  const [registerOccupation, setRegisterOccupation] = useState("");
  const [registerBaptismStatus, setRegisterBaptismStatus] = useState("UNKNOWN");
  const [error, setError] = useState("");
  const [feedback, setFeedback] = useState("");
  const [unreadCount, setUnreadCount] = useState(0);
  const todayIso = useMemo(() => formatDateInput(new Date()), []);
  const checkInsScrollRef = useRef(null);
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
  useEffect(() => {
    let cancelled = false;
    getSavedPrinter()
      .then((printer) => {
        if (!cancelled) setPrinterConfig(printer || null);
      })
      .catch(() => {});
    return () => {
      cancelled = true;
    };
  }, []);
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
    setSummary({
      total: 0,
      tapCount: 0,
      qrCount: 0,
      usherCount: 0,
      givingCashAmount: 0,
      givingCashCount: 0,
      givingDigitalNotedCount: 0,
      lastCheckInAt: null,
    });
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
  const resetOperationsOverview = useCallback(() => {
    setOperationsOverview({
      summary: {},
      attendance: {},
      meta: {},
      unavailable: false,
    });
  }, []);
  const runDoorMemberSearch = useCallback(
    async (query) => {
      const q = String(query || "").trim();
      const searchSeq = memberSearchSeqRef.current + 1;
      memberSearchSeqRef.current = searchSeq;
      setMemberSearchQuery(q);
      setSelectedDoorMember(null);
      setMemberRef("");
      if (q.length < 2) {
        setMemberSearchResults([]);
        return;
      }
      setMemberSearchLoading(true);
      try {
        const res = await searchAdminChurchLifeCheckInMembers({ search: q, limit: 12 });
        if (memberSearchSeqRef.current !== searchSeq) return;
        setMemberSearchResults(Array.isArray(res?.members) ? res.members : []);
      } catch (err) {
        if (memberSearchSeqRef.current !== searchSeq) return;
        setMemberSearchResults([]);
        setError(err?.message || "Could not search members.");
      } finally {
        if (memberSearchSeqRef.current === searchSeq) setMemberSearchLoading(false);
      }
    },
    []
  );
  const selectDoorMember = useCallback((member) => {
    const ref = String(member?.id || member?.memberId || member?.phone || member?.email || "").trim();
    setSelectedDoorMember(member || null);
    setMemberRef(ref);
    setMemberSearchQuery(String(member?.fullName || member?.memberId || ref || "").trim());
    setMemberSearchResults([]);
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
    if (!operationsHomeEnabled && operationsView !== "desk") {
      setOperationsView("desk");
    }
  }, [operationsHomeEnabled, operationsView]);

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
      setOperationsView("desk");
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
        setOperationsView("desk");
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
        setSummary({
          total: 0,
          tapCount: 0,
          qrCount: 0,
          usherCount: 0,
          givingCashAmount: 0,
          givingCashCount: 0,
          givingDigitalNotedCount: 0,
          lastCheckInAt: null,
        });
        return;
      }
      const res = await listAdminChurchLifeLiveCheckIns({ serviceId: finalServiceId, limit: 150 });
      setLiveRows(Array.isArray(res?.rows) ? res.rows : []);
      setSummary({
        total: Number(res?.summary?.total || 0),
        tapCount: Number(res?.summary?.tapCount || 0),
        qrCount: Number(res?.summary?.qrCount || 0),
        usherCount: Number(res?.summary?.usherCount || 0),
        givingCashAmount: Number(res?.summary?.givingCashAmount || 0),
        givingCashCount: Number(res?.summary?.givingCashCount || 0),
        givingDigitalNotedCount: Number(res?.summary?.givingDigitalNotedCount || 0),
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
      if (canMemberCheckIn) {
        tasks.push(
          listFunds(true)
            .then((res) => {
              const rows = Array.isArray(res?.funds) ? res.funds : [];
              setDoorCashFunds(rows);
              setDoorCashFundId((prev) => {
                if (prev && rows.some((fund) => String(fund?.id || "") === String(prev))) return prev;
                return String(rows.find((fund) => fund?.active !== false)?.id || rows[0]?.id || "");
              });
            })
            .catch((err) => {
              if (!isPermissionDeniedError(err)) {
                setDoorCashFunds([]);
                setDoorCashFundId("");
              }
            })
        );
      } else {
        setDoorCashFunds([]);
        setDoorCashFundId("");
      }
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
      if (operationsHomeEnabled) {
        tasks.push(
          getAdminOperationsOverview()
            .then((res) => {
              setOperationsOverview({
                summary: res?.summary && typeof res.summary === "object" ? res.summary : {},
                attendance: res?.attendance && typeof res.attendance === "object" ? res.attendance : {},
                meta: res?.meta && typeof res.meta === "object" ? res.meta : {},
                unavailable: false,
              });
            })
            .catch((err) => {
              if (isPermissionDeniedError(err)) {
                setOperationsOverview({
                  summary: {},
                  attendance: {},
                  meta: {},
                  unavailable: true,
                });
                return;
              }
              throw err;
            })
        );
      } else {
        resetOperationsOverview();
      }
      if (tasks.length) await Promise.all(tasks);
    } catch (e) {
      setError(e?.message || "Could not load check-ins");
      resetLiveState();
      resetChildrenState();
      resetEventDeskState();
      resetOperationsOverview();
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
    canMemberCheckIn,
    canMemberLive,
    childrenStatusFilter,
    isCheckInOpenService,
    isPermissionDeniedError,
    loadEventDeskEvents,
    loadChildrenHouseholdRoster,
    loadChildrenCheckIns,
    loadLiveCheckIns,
    operationsHomeEnabled,
    resetChildrenState,
    resetEventDeskState,
    resetLiveState,
    resetOperationsOverview,
    selectedServiceId,
  ]);

  useEffect(() => {
    if (!profile) {
      navigation.replace("Login");
      return;
    }
    if (!canAccessStaffPortal) {
      navigation.replace(resolveMemberHomeRoute(profile));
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
        const typedLookup = String(memberSearchQuery || "").trim();
        if (!member && typedLookup) {
          setMemberRef(typedLookup);
        }
        if (!member && !typedLookup) throw new Error("Search and select a member first.");
        if (doorGivingMode === "cash" && !canSubmitDoorCash) {
          throw new Error("Choose a fund and valid cash amount, or switch giving to none.");
        }
        throttleKey = `${serviceId}:member:${String(member || typedLookup).toLowerCase()}`;
      }
      const givingCapture =
        doorGivingMode === "alreadyDigital"
          ? { mode: "ALREADY_DIGITAL", alreadyGaveDigitally: true }
          : doorGivingMode === "cash"
          ? {
              mode: doorCashFlow === "expected" ? "CASH_EXPECTED" : "CASH_RECEIVED",
              fundId: selectedDoorCashFund?.id,
              amount: doorCashAmountValue,
              notes: `Captured at ${kioskMode ? kioskModeLabel : "door desk"} during check-in.`,
            }
          : undefined;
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
        memberRef: visitorMode ? undefined : member || typedLookup,
        visitorName: visitorMode ? visitorNameValue : undefined,
        visitorPhone: visitorMode ? visitorPhoneValue || undefined : undefined,
        visitorEmail: visitorMode ? visitorEmailValue || undefined : undefined,
        visitorDateOfBirth: visitorMode ? visitorDateOfBirthValue || undefined : undefined,
        visitorAddress: visitorMode ? visitorAddressValue || undefined : undefined,
        visitorCameWith: visitorMode ? visitorCameWithValue || undefined : undefined,
        visitorHeardAbout: visitorMode ? visitorHeardAboutValue || undefined : undefined,
        notes: String(notes || "").trim() || undefined,
        givingCapture,
      });
      let visitorPrinterWarning = "";
      if (visitorMode && printerConfig) {
        const printResult = await printKioskLabel({
          template: "VISITOR_BADGE",
          data: {
            visitorName: visitorNameValue.split(/\s+/).filter(Boolean)[0] || visitorNameValue || "Visitor",
            serviceName: selectedService?.serviceName || selectedService?.name || "Service",
            churchName: profile?.churchName || profile?.organizationName || "",
          },
        });
        if (!printResult?.ok) {
          visitorPrinterWarning = " Printer not reachable — badge was not printed.";
        }
      }
      if (kioskMode) {
        if (visitorMode) {
          setFeedback(`${res?.idempotent ? "Visitor was already checked in." : "Visitor checked in successfully."}${visitorPrinterWarning}`);
        } else {
          const cashGiving = res?.givingCapture?.cashGiving;
          const digitalNote = res?.givingCapture?.alreadyGaveDigitally;
          setFeedback(
            cashGiving
              ? `Member checked in. Cash ${money(cashGiving.amount)} saved for admin verification.`
              : digitalNote
              ? "Member checked in. Digital giving noted without creating a duplicate cash record."
              : res?.idempotent
              ? "Check-in already exists for this member."
              : "Member checked in successfully."
          );
        }
      } else {
        if (visitorMode) {
          const visitorLabel = res?.visitor?.name || visitorNameValue || "Visitor";
          const actionLabel = res?.idempotent ? "was already checked in (existing record reused)" : "checked in successfully";
          setFeedback(`${visitorLabel} ${actionLabel}.${visitorPrinterWarning}`);
        } else {
          const memberLabel = formatChurchLifeMemberLabel(res?.checkIn, member);
          const actionLabel = res?.idempotent ? "was already checked in (existing record reused)" : "checked in successfully";
          const cashGiving = res?.givingCapture?.cashGiving;
          const digitalNote = res?.givingCapture?.alreadyGaveDigitally;
          setFeedback(
            cashGiving
              ? `${memberLabel} ${actionLabel}. Cash ${money(cashGiving.amount)} saved for admin verification.`
              : digitalNote
              ? `${memberLabel} ${actionLabel}. Digital giving noted without a duplicate cash record.`
              : `${memberLabel} ${actionLabel}.`
          );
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
      setMemberSearchQuery("");
      setMemberSearchResults([]);
      setSelectedDoorMember(null);
      setDoorGivingMode("none");
      setDoorCashAmount("");
      setDoorCashFlow("received");
      setDoorTerminalResult(null);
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
      const fullName = String(registerFullName || "").trim();
      const phone = String(registerPhone || "").trim();
      const email = String(registerEmail || "").trim().toLowerCase();
      const normalizedDateOfBirth = normalizeBirthDateInput(registerDateOfBirth);
      const addressLine1 = String(registerAddressLine1 || "").trim();
      const suburb = String(registerSuburb || "").trim();
      const city = String(registerCity || "").trim();
      const province = String(registerProvince || "").trim();
      const postalCode = String(registerPostalCode || "").trim();
      const country = String(registerCountry || "").trim();
      const emergencyContactName = String(registerEmergencyContactName || "").trim();
      const emergencyContactPhone = String(registerEmergencyContactPhone || "").trim();
      const emergencyContactRelation = String(registerEmergencyContactRelation || "").trim();
      const whatsappNumber = String(registerWhatsappNumber || "").trim();
      const alternatePhone = String(registerAlternatePhone || "").trim();
      const occupation = String(registerOccupation || "").trim();
      const baptismStatus = normalizeBaptismStatus(registerBaptismStatus, "UNKNOWN");
      if (!fullName) throw new Error("Full name is required.");
      if (!phone && !email) throw new Error("Phone or email is required.");
      if (!normalizedDateOfBirth) throw new Error("Date of birth is required (DD-MM-YYYY).");
      if (!country) throw new Error("Country is required.");
      if (!emergencyContactName) throw new Error("Emergency contact name is required.");
      if (!emergencyContactPhone) throw new Error("Emergency contact phone is required.");
      if (!emergencyContactRelation) throw new Error("Emergency contact relationship is required.");
      if (!occupation) throw new Error("Occupation is required.");

      setRegisterSubmitting(true);
      const response = await registerAdminChurchLifeMember({
        fullName,
        phone: phone || undefined,
        email: email || undefined,
        dateOfBirth: normalizedDateOfBirth,
        addressLine1: addressLine1 || undefined,
        suburb: suburb || undefined,
        city: city || undefined,
        province: province || undefined,
        postalCode: postalCode || undefined,
        country,
        whatsappNumber: whatsappNumber || phone || undefined,
        alternatePhone: alternatePhone || undefined,
        occupation,
        emergencyContactName,
        emergencyContactPhone,
        emergencyContactRelation,
        baptismStatus,
      });
      const memberLabel =
        String(response?.member?.fullName || response?.member?.memberId || fullName).trim() || "Member";
      setFeedback(
        response?.existing
          ? `${memberLabel} already existed. Profile refreshed and ready for app activation.`
          : `${memberLabel} captured successfully. Ask them to create password in the app and verify email.`
      );
      setRegisterFullName("");
      setRegisterPhone("");
      setRegisterEmail("");
      setRegisterDateOfBirth("");
      setRegisterAddressLine1("");
      setRegisterSuburb("");
      setRegisterCity("");
      setRegisterProvince("");
      setRegisterPostalCode("");
      setRegisterCountry("");
      setRegisterEmergencyContactName("");
      setRegisterEmergencyContactPhone("");
      setRegisterEmergencyContactRelation("");
      setRegisterWhatsappNumber("");
      setRegisterAlternatePhone("");
      setRegisterOccupation("");
      setRegisterBaptismStatus("UNKNOWN");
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

  const printKioskLabel = useCallback(
    async ({ template, data }) => {
      if (!printerConfig) {
        return { ok: false, skipped: true, error: "NO_PRINTER" };
      }
      return printLabel({ template, data: { churchName: profile?.churchName || profile?.organizationName || "", ...data } });
    },
    [printerConfig, profile?.churchName, profile?.organizationName]
  );

  const handleDiscoverPrinters = useCallback(async () => {
    try {
      setPrinterStatusMessage("");
      setPrinterDiscoveryLoading(true);
      const found = await discoverBrotherPrinters();
      setPrinterResults(Array.isArray(found) ? found : []);
      setPrinterStatusMessage(found?.length ? `${found.length} printer${found.length === 1 ? "" : "s"} found.` : "No Brother printer found.");
    } catch (err) {
      setPrinterResults([]);
      setPrinterStatusMessage(err?.message || "Could not find Brother printers.");
    } finally {
      setPrinterDiscoveryLoading(false);
    }
  }, []);

  const handleSavePrinter = useCallback(async (printer) => {
    try {
      await saveSelectedPrinter(printer);
      setPrinterConfig(printer || null);
      setPrinterStatusMessage(printer?.name || printer?.model ? `Saved ${printer.name || printer.model}.` : "Printer saved.");
    } catch (err) {
      setPrinterStatusMessage(err?.message || "Could not save printer.");
    }
  }, []);

  const handleTestPrint = useCallback(async () => {
    try {
      setPrinterStatusMessage("Sending test label...");
      const service = services.find((row) => String(row?.id || "") === String(selectedServiceId || "")) || null;
      const result = await printKioskLabel({
        template: "VISITOR_BADGE",
        data: {
          visitorName: "Test",
          serviceName: service?.serviceName || service?.name || "Service",
        },
      });
      setPrinterStatusMessage(result?.ok ? "Test label sent." : result?.error || "Printer not reachable.");
    } catch (err) {
      setPrinterStatusMessage(err?.message || "Printer not reachable.");
    }
  }, [printKioskLabel, selectedServiceId, services]);

  const renderKioskPrinterSettingsCard = () => {
    if (!canManageKioskPrinter) return null;
    return (
      <Card style={{ gap: spacing.md }}>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.sm }}>
          <SectionTitle
            title="Label printer"
            subtitle={
              printerConfig
                ? `Saved: ${printerConfig.name || printerConfig.model || printerConfig.ip || "Brother printer"}`
                : "No Brother printer configured."
            }
          />
          <PrimaryButton
            label={printerSettingsOpen ? "Hide" : "Printer settings"}
            variant="ghost"
            onPress={() => setPrinterSettingsOpen((prev) => !prev)}
          />
        </View>
        {printerSettingsOpen ? (
          <View style={{ gap: spacing.sm }}>
            {printerStatusMessage ? (
              <Text style={{ color: palette.muted, fontSize: typography.small }}>{printerStatusMessage}</Text>
            ) : null}
            <View style={kioskLandscape ? { flexDirection: "row", gap: spacing.sm } : { gap: spacing.sm }}>
              <View style={{ flex: 1 }}>
                <PrimaryButton
                  label={printerDiscoveryLoading ? "Searching..." : "Find printer"}
                  variant="secondary"
                  onPress={() => {
                    void handleDiscoverPrinters();
                  }}
                  disabled={printerDiscoveryLoading}
                />
              </View>
              <View style={{ flex: 1 }}>
                <PrimaryButton
                  label="Test print"
                  variant="ghost"
                  onPress={() => {
                    void handleTestPrint();
                  }}
                  disabled={!printerConfig}
                />
              </View>
            </View>
            {printerResults.length ? (
              <View style={{ gap: spacing.xs }}>
                {printerResults.map((printer, index) => {
                  const label = printer?.name || printer?.model || printer?.ip || `Brother printer ${index + 1}`;
                  const active =
                    String(printerConfig?.ip || "") &&
                    String(printerConfig?.ip || "") === String(printer?.ip || "");
                  return (
                    <Pressable
                      key={`${String(printer?.ip || "")}-${index}`}
                      onPress={() => {
                        void handleSavePrinter(printer);
                      }}
                      style={({ pressed }) => ({
                        borderWidth: 1,
                        borderColor: active ? palette.primary : palette.border,
                        borderRadius: radius.md,
                        backgroundColor: active ? palette.focus : palette.card,
                        padding: spacing.sm,
                        opacity: pressed ? 0.78 : 1,
                      })}
                    >
                      <Text style={{ color: palette.text, fontWeight: "800" }}>{label}</Text>
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>
                        {[printer?.model, printer?.ip].filter(Boolean).join(" • ") || "Tap to save"}
                      </Text>
                    </Pressable>
                  );
                })}
              </View>
            ) : null}
          </View>
        ) : null}
      </Card>
    );
  };

  const onClosePickupScanner = useCallback(() => {
    setPickupScannerVisible(false);
    setPickupScannerLocked(false);
  }, []);

  const onOpenPickupScanner = useCallback(async () => {
    try {
      setError("");
      setFeedback("");
      setPickupResult(null);
      if (!canChildrenCheckIn) throw new Error("Your role cannot process children pickup.");
      if (!ExpoCameraView) {
        throw new Error("Camera scanner is unavailable in this app build. Please update the app.");
      }
      setPickupScannerBusy(true);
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
      setPickupScannerLocked(false);
      setPickupScannerVisible(true);
    } catch (err) {
      setError(err?.message || "Could not open pickup scanner");
    } finally {
      setPickupScannerBusy(false);
    }
  }, [canChildrenCheckIn]);

  const submitPickupToken = useCallback(
    async (rawToken) => {
      const pickupPayload =
        rawToken && typeof rawToken === "object" ? rawToken : extractPickupPayloadFromValue(rawToken);
      const token = String(pickupPayload?.token || "").trim();
      if (!token) {
        setError("Enter or scan a pickup code.");
        return;
      }
      try {
        setError("");
        setFeedback("");
        setPickupResult(null);
        setChildrenSubmitting(true);
        const res = await verifyAdminChurchLifeChildPickupToken(pickupPayload);
        const child = res?.child || {};
        setPickupResult(child);
        setPickupManualCode("");
        setFeedback(
          `Picked up: ${child?.childName || "Child"}${
            child?.pickedUpParentName ? ` by ${child.pickedUpParentName}` : ""
          }.`
        );
        if (selectedServiceId) {
          await loadChildrenCheckIns(selectedServiceId, childrenStatusFilter);
        }
        setTimeout(() => {
          setPickupResult((current) =>
            String(current?.checkinId || "") === String(child?.checkinId || "") ? null : current
          );
        }, 4000);
      } catch (err) {
        const code = String(err?.code || err?.error || "").trim().toUpperCase();
        const message =
          code === "NOT_FOUND"
            ? "Code not recognised."
            : code === "ALREADY_PICKED_UP"
            ? "This child has already been picked up."
            : code === "TOKEN_USED"
            ? "This code has been used — ask parent for a new one."
            : err?.message || "Could not verify pickup code.";
        setError(message);
      } finally {
        setChildrenSubmitting(false);
      }
    },
    [childrenStatusFilter, loadChildrenCheckIns, selectedServiceId]
  );

  const onPickupQrScanned = useCallback(
    (scanResult) => {
      if (pickupScannerLocked) return;
      const rawValue = String(scanResult?.data || "").trim();
      if (!rawValue) return;
      const pickupPayload = extractPickupPayloadFromValue(rawValue);
      if (!pickupPayload.token) return;
      setPickupScannerLocked(true);
      setPickupScannerVisible(false);
      void submitPickupToken(pickupPayload).finally(() => {
        setTimeout(() => setPickupScannerLocked(false), 600);
      });
    },
    [pickupScannerLocked, submitPickupToken]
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
      const pickup = res?.pickup || res?.checkIn?.pickup || {};
      const pickupToken = String(pickup?.token || "").trim().toUpperCase();
      const pickupQrPayload = String(pickup?.qrPayload || (pickupToken ? `churpay://pickup/${pickupToken}` : "")).trim();
      let childPrinterWarning = "";
      if (pickupToken) {
        const labelData = {
          childName: childLabel,
          parentName: effectiveParentName || effectiveParentPhone || "Parent",
          serviceName: selectedService?.serviceName || selectedService?.name || "Service",
          roomName: selectedService?.roomName || selectedService?.venue || "",
          qrPayload: pickupQrPayload,
          token: pickupToken,
          churchName: profile?.churchName || profile?.organizationName || "",
        };
        if (printerConfig) {
          const printResult = await printKioskLabel({ template: "KIDS_PICKUP", data: labelData });
          if (!printResult?.ok) {
            childPrinterWarning = ` Printer not reachable — give the parent the pickup code: ${pickupToken}.`;
          }
        } else {
          setPickupCodeModal({ token: pickupToken, qrPayload: pickupQrPayload, childName: childLabel });
        }
      }
      setChildrenNotes("");
      if (!householdChildId) {
        setWalkInChildName("");
        setWalkInGuardianName("");
        setWalkInGuardianPhone("");
        setWalkInGuardianExpanded(false);
      }
      setFeedback(`${kioskMode ? "Child checked in successfully." : `${childLabel} checked in successfully.`}${childPrinterWarning}`);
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
          await loadChildrenCheckIns(selectedServiceId, childrenStatusFilter).catch(() => { /* best-effort refresh after duplicate — feedback already shown */ });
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
  const recordedServiceAttendanceTotal = Math.max(
    Number(selectedService?.attendanceTotal || selectedService?.attendanceCount || 0),
    Number(selectedService?.checkInsCount || 0),
    0
  );
  const recordedServiceChildrenTotal = Math.max(
    Number(selectedService?.attendanceChildrenCount || selectedService?.childrenCount || 0),
    Number(selectedService?.childrenCheckInsCount || 0),
    0
  );
  const effectiveAttendanceTotal = Math.max(Number(summary.total || 0), recordedServiceAttendanceTotal, 0);
  const effectiveChildrenTotal = Math.max(Number(childrenSummary.checkedInCount || 0), recordedServiceChildrenTotal, 0);
  const activeDoorCashFunds = useMemo(
    () => doorCashFunds.filter((fund) => fund?.active !== false),
    [doorCashFunds]
  );
  const selectedDoorCashFund =
    activeDoorCashFunds.find((fund) => String(fund?.id || "") === String(doorCashFundId || "")) || activeDoorCashFunds[0] || null;
  const doorCashAmountValue = Number(String(doorCashAmount || "").replace(",", "."));
  const canSubmitDoorCash =
    doorGivingMode === "cash" && !!selectedDoorCashFund && Number.isFinite(doorCashAmountValue) && doorCashAmountValue > 0;
  const canCreateDoorTerminal =
    doorGivingMode === "terminal" && !!selectedDoorCashFund && Number.isFinite(doorCashAmountValue) && doorCashAmountValue >= MINIMUM_GIFT_AMOUNT;
  const onCreateDoorTerminal = async () => {
    try {
      setDoorTerminalSubmitting(true);
      setError("");
      setFeedback("");
      if (!selectedDoorCashFund?.id) throw new Error("Choose a fund first.");
      if (!Number.isFinite(doorCashAmountValue) || doorCashAmountValue < MINIMUM_GIFT_AMOUNT) {
        throw new Error(`Enter an amount of at least R${MINIMUM_GIFT_AMOUNT}.`);
      }
      const res = await createGivingLink({
        fundId: selectedDoorCashFund.id,
        amountType: "FIXED",
        amountFixed: doorCashAmountValue,
        expiresInHours: 2,
        maxUses: 1,
        message: `Door terminal payment${selectedService?.serviceName ? ` for ${selectedService.serviceName}` : ""}`,
      });
      const visitorMode = kioskVisitorOnly || String(checkInSubject || "member").toLowerCase() === "visitor";
      const shareUrl = appendGivingLinkPrefill(normalizePublicGivingLink(res?.data?.shareUrl || ""), {
        payerName: visitorMode ? visitorName : selectedDoorMember?.fullName,
        payerPhone: visitorMode ? visitorPhone : selectedDoorMember?.phone,
        payerEmail: visitorMode ? visitorEmail : selectedDoorMember?.email,
        notes: String(notes || "").trim(),
      });
      if (!shareUrl) throw new Error("Checkout link missing");
      setDoorTerminalResult({
        shareUrl,
        amount: doorCashAmountValue,
        fundName: selectedDoorCashFund?.name || selectedDoorCashFund?.code || "Fund",
      });
      setFeedback("Paystack terminal checkout is ready to scan.");
    } catch (e) {
      setError(e?.message || "Could not create terminal checkout");
    } finally {
      setDoorTerminalSubmitting(false);
    }
  };
  const shareDoorTerminal = async () => {
    const url = String(doorTerminalResult?.shareUrl || "").trim();
    if (!url) return;
    await Share.share({ title: "Churpay door payment", message: url });
  };
  const copyDoorTerminal = async () => {
    const url = String(doorTerminalResult?.shareUrl || "").trim();
    if (!url) return;
    await Clipboard.setStringAsync(url);
    Alert.alert("Copied", "Terminal link copied.");
  };
  const openDoorTerminal = async () => {
    const url = String(doorTerminalResult?.shareUrl || "").trim();
    if (!url) return;
    await Linking.openURL(url);
  };
  const roleBadge = roleKey === "teacher" ? "Teacher Workspace" : "Staff Workspace";
  const pickupPendingCount = Math.max(effectiveChildrenTotal - Number(childrenSummary.checkedOutCount || 0), 0);
  const operationsSummary = operationsOverview?.summary && typeof operationsOverview.summary === "object" ? operationsOverview.summary : {};
  const operationsAttendance = operationsOverview?.attendance && typeof operationsOverview.attendance === "object" ? operationsOverview.attendance : {};
  const operationsPeriodDays = Number(operationsOverview?.meta?.periodDays || operationsSummary?.periodDays || 30);
  const trackedServicesCount = Math.max(
    Number(operationsAttendance?.servicesTracked || 0),
    Number(operationsSummary?.servicesLast30Days || 0),
    Number(services.length || 0)
  );
  const operationsCheckInsCount = Math.max(Number(operationsSummary?.checkInsLast30Days || 0), effectiveAttendanceTotal);
  const operationsChildrenCount = Math.max(
    Number(operationsSummary?.childrenCheckInsLast30Days || 0),
    effectiveChildrenTotal
  );
  const latestAttendanceValue = Math.max(Number(operationsAttendance?.latestAttendance || 0), effectiveAttendanceTotal);
  const givingTotalLastWindow = Number(operationsSummary?.givingTotalLast30Days || 0);
  const givingTotalLabel = `R${Math.round(givingTotalLastWindow || 0).toLocaleString("en-ZA")}`;
  const adminOverviewStats = [
    { label: "Services tracked", value: String(trackedServicesCount) },
    { label: `Check-ins (${operationsPeriodDays}d)`, value: String(operationsCheckInsCount) },
    { label: `Children (${operationsPeriodDays}d)`, value: String(operationsChildrenCount) },
  ];
  const adminCurrentTaskRows = [
    {
      key: "door",
      title: "Live attendance ready",
      meta: selectedService
        ? `${formatServiceLabel(selectedService)} · ${effectiveAttendanceTotal} arrivals`
        : trackedServicesCount > 0
        ? `Latest attendance ${latestAttendanceValue} · Avg last 8 ${Math.round(
            Number(operationsAttendance?.avgLast8Services || 0)
          ).toLocaleString("en-ZA")}`
        : "Choose a service for arrivals and live attendance.",
      value: selectedService ? "Open" : "Setup",
    },
    {
      key: "children",
      title: "Children and apologies",
      meta:
        operationsChildrenCount || Number(operationsSummary?.apologiesLast30Days || 0)
          ? `${operationsChildrenCount} child check-ins · ${Number(
              operationsSummary?.apologiesLast30Days || 0
            )} apologies in ${operationsPeriodDays} days`
          : `${effectiveChildrenTotal} checked in now · ${pickupPendingCount} pickups pending`,
      value: String(
        Math.max(
          Number(operationsSummary?.childrenUniqueAttendeesLast30Days || 0),
          Number(pickupPendingCount || 0)
        )
      ),
    },
    {
      key: "registration",
      title: canProvisionMembers ? "Registration and events" : "Event desk ready",
      meta:
        canProvisionMembers
          ? `Capture new member details without leaving the desk${Number(operationsSummary?.uniqueGiversLast30Days || 0) ? ` · ${Number(operationsSummary?.uniqueGiversLast30Days || 0)} givers in ${operationsPeriodDays} days` : ""}.`
          : `${Number(eventDeskEvents.length || 0)} published event${Number(eventDeskEvents.length || 0) === 1 ? "" : "s"} available for scanning.`,
      value: canProvisionMembers && Number(operationsSummary?.transactionsLast30Days || 0) ? givingTotalLabel : "Open",
    },
  ];
  const deskModeOptions = [
    ...(canMemberMode ? [{ value: "members", label: "Members" }] : []),
    ...(canEventDeskCheckIn ? [{ value: "events", label: "Events" }] : []),
    ...(canChildrenCheckIn ? [{ value: "children", label: roleSurface === "children" ? "Children" : "Children" }] : []),
    ...(canProvisionMembers ? [{ value: "register", label: "Register" }] : []),
  ];
  const deskCards = useMemo(
    () =>
      [
        ...(canMemberMode
          ? [
              {
                key: "members",
                label: canMemberCheckIn ? (kioskVisitorOnly ? "Visitor desk" : "Live attendance") : "Live attendance",
                description: canMemberCheckIn
                  ? kioskVisitorOnly
                    ? "Capture visitors quickly and keep the line moving."
                    : "Record members, visitors, and giving for the active service."
                  : "Watch member attendance update in real time.",
                summary: selectedService
                  ? formatServiceLabel(selectedService)
                  : canMemberCheckIn
                  ? "Choose a service for arrivals."
                  : `${effectiveAttendanceTotal} arrivals`,
                heroTitle: canMemberCheckIn ? (kioskVisitorOnly ? "Visitor desk" : "Live attendance") : "Live attendance",
                heroSubtitle: canMemberCheckIn
                  ? "Arrivals, visitors, and giving in one flow."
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
                  : `${effectiveChildrenTotal} child${effectiveChildrenTotal === 1 ? "" : "ren"} checked in`,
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
      effectiveChildrenTotal,
      eventDeskEvents.length,
      kioskVisitorOnly,
      selectedEvent,
      selectedService,
      effectiveAttendanceTotal,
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
  const childrenSurfaceValue = childrenPickupFlowActive ? "pickup" : "checkin";
  const childrenProfiledRosterVisible = childrenProfiledFlowActive && childrenRosterMode === "HOUSEHOLD";
  const childrenWalkInRosterVisible = childrenWalkInFlowActive && childrenRosterMode === "WALK_IN";
  const selectedRosterChild =
    filteredChildrenHousehold.find(
      (child) => String(child?.selectionKey || child?.id || "").trim() === String(selectedHouseholdChildId || "").trim()
    ) || null;
  const checkInsNoticeMessage = operationsView !== "overview" ? String(error || feedback || "").trim() : "";
  const checkInsNoticeIsError = !!error;
  const checkInsNoticeOverlay = checkInsNoticeMessage ? (
    <View
      pointerEvents="none"
      style={{
        position: "absolute",
        top: spacing.sm,
        left: spacing.md,
        right: spacing.md,
        alignItems: "center",
        zIndex: 50,
      }}
    >
      <View
        style={{
          width: "100%",
          maxWidth: kioskLandscape ? Math.max(720, viewportWidth - spacing.md * 2) : 520,
          borderWidth: 1,
          borderColor: checkInsNoticeIsError ? withAlpha(palette.danger, 0.7) : withAlpha(palette.primary, 0.72),
          backgroundColor: checkInsNoticeIsError ? withAlpha(palette.danger, 0.12) : palette.focus,
          borderRadius: radius.lg,
          paddingVertical: spacing.md,
          paddingHorizontal: spacing.md,
          shadowColor: "#000",
          shadowOpacity: 0.18,
          shadowRadius: 18,
          shadowOffset: { width: 0, height: 10 },
        }}
      >
        <Text
          style={{
            color: checkInsNoticeIsError ? palette.danger : palette.primary,
            fontWeight: "800",
            fontSize: typography.small,
            lineHeight: 18,
          }}
        >
          {checkInsNoticeMessage}
        </Text>
      </View>
    </View>
  ) : null;

  useEffect(() => {
    if (operationsView === "overview" || (!error && !feedback)) return;
    const timer = setTimeout(() => {
      checkInsScrollRef.current?.scrollTo?.({ y: 0, animated: true });
    }, 80);
    return () => clearTimeout(timer);
  }, [error, feedback, operationsView]);

  useEffect(() => {
    if (operationsView === "overview" || (!error && !feedback)) return;
    const timer = setTimeout(() => {
      setError("");
      setFeedback("");
    }, 5000);
    return () => clearTimeout(timer);
  }, [error, feedback, operationsView]);

  return (
    <Screen
      key={kioskLayoutKey}
      scrollViewRef={checkInsScrollRef}
      horizontalPadding={kioskLandscape ? spacing.md : undefined}
      verticalPadding={kioskLandscape ? spacing.sm : undefined}
      sectionGap={kioskLandscape ? spacing.sm : undefined}
      maxWidth={kioskLandscape ? Math.max(720, viewportWidth - spacing.md * 2) : undefined}
      footerAvoidsKeyboard={!kioskMode}
      disableKeyboardAvoiding={kioskMode}
      footerContainerStyle={kioskLandscape ? { paddingVertical: spacing.sm } : undefined}
      overlay={checkInsNoticeOverlay}
      footer={
        kioskMode ? null : (
          <View style={{ gap: spacing.sm }}>
            <PrimaryButton
              label={refreshing ? "Refreshing..." : "Refresh"}
              onPress={onRefresh}
              disabled={refreshing || submitting || childrenSubmitting || eventSubmitting || registerSubmitting}
              variant="secondary"
            />
          </View>
        )
      }
    >
      {!kioskMode ? (
        <TopHeroHeader
          tone="admin"
          badge={
            roleSurface === "admin"
              ? "Admin Workspace"
              : roleSurface === "children"
              ? "Kids Desk"
              : roleBadge
          }
          title={
            roleSurface === "admin" && operationsView === "overview"
              ? "Today in church life"
              : roleSurface === "children"
              ? "Today’s children flow"
              : activeDeskCard?.heroTitle || "Check-ins"
          }
          subtitle={
            roleSurface === "admin" && operationsView === "overview"
              ? "Service, check-ins, children, and registration."
              : roleSurface === "children"
              ? "Check-in, pickup, and roster at a glance."
              : activeDeskCard?.heroSubtitle || "Members, event tickets, kids desk, and pickup."
          }
          churchName={profile?.churchName}
          actions={[]}
        />
      ) : null}
      {!kioskMode && roleSurface === "admin" ? <AdminTabBar navigation={navigation} activeTab="checkins" /> : null}

      {roleSurface === "admin" && operationsView === "overview" ? (
        <View style={{ gap: spacing.md }}>
          <RoleStatRow items={adminOverviewStats} />

          <View style={{ gap: spacing.sm }}>
            <SectionTitle title="Current task" />
            <View style={{ gap: spacing.md }}>
              <RoleListRow
                icon={
                  <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
                    <Rect x="4" y="4" width="16" height="16" rx="2.5" stroke={palette.primary} strokeWidth={1.8} />
                    <Path d="M8 9h8M8 13h8M8 17h5" stroke={palette.primary} strokeWidth={1.8} strokeLinecap="round" />
                  </Svg>
                }
                title={adminCurrentTaskRows[0].title}
                meta={adminCurrentTaskRows[0].meta}
                value={adminCurrentTaskRows[0].value}
                onPress={() => setOperationsView("desk")}
              />
              <RoleListRow
                icon={
                  <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
                    <Path d="M12 3v18" stroke={palette.primary} strokeWidth={1.8} strokeLinecap="round" />
                    <Path d="M3 12h18" stroke={palette.primary} strokeWidth={1.8} strokeLinecap="round" />
                  </Svg>
                }
                title={adminCurrentTaskRows[1].title}
                meta={adminCurrentTaskRows[1].meta}
                value={adminCurrentTaskRows[1].value}
                onPress={() => {
                  setOperationsView("desk");
                  setActiveMode("children");
                }}
              />
              <RoleListRow
                icon={
                  <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
                    <Path d="M3 5h18M3 12h18M3 19h10" stroke={palette.primary} strokeWidth={1.8} strokeLinecap="round" />
                  </Svg>
                }
                title={adminCurrentTaskRows[2].title}
                meta={adminCurrentTaskRows[2].meta}
                value={adminCurrentTaskRows[2].value}
                onPress={() => {
                  setOperationsView("desk");
                  setActiveMode(canProvisionMembers ? "register" : "events");
                }}
              />
            </View>
          </View>

          <View style={{ gap: spacing.sm }}>
            <SectionTitle title="Quick tools" />
            <RoleActionRow
              actions={[
                { label: "Church setup", onPress: () => navigation.navigate("AdminChurch") },
                { label: "Funds", onPress: () => navigation.navigate("AdminFunds") },
                { label: "QR", onPress: () => navigation.navigate("AdminQr") },
                { label: "Transactions", onPress: () => navigation.navigate("AdminTransactions") },
                { label: "Open desk", onPress: () => setOperationsView("desk") },
              ]}
            />
          </View>
        </View>
      ) : null}

      {roleSurface === "kiosk" ? (
        <View style={{ gap: spacing.md }}>
          <View
            style={{
              flexDirection: kioskLandscape ? "row" : "column",
              alignItems: kioskLandscape ? "center" : "stretch",
              justifyContent: "space-between",
              gap: spacing.md,
              paddingHorizontal: spacing.sm,
              paddingTop: spacing.xs,
            }}
          >
            <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.sm, flex: 1 }}>
              <ChurchLogoAvatar profile={profile} size={46} />
              <View style={{ flex: 1 }}>
                <Text
                  numberOfLines={1}
                  style={{
                    color: palette.text,
                    fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                    fontSize: kioskLandscape ? 26 : 22,
                    fontWeight: "800",
                    letterSpacing: -0.4,
                  }}
                >
                  {profile?.churchName || "Church check-in"}
                </Text>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  {selectedService ? formatServiceLabel(selectedService) : "Select today’s service"}
                </Text>
              </View>
            </View>
            <View style={{ flexDirection: "row", gap: spacing.sm }}>
              <Pressable
                onPress={onRefresh}
                disabled={refreshing || submitting || childrenSubmitting || eventSubmitting || registerSubmitting}
                style={({ pressed }) => ({
                  minHeight: 42,
                  paddingHorizontal: spacing.md,
                  borderRadius: radius.pill,
                  alignItems: "center",
                  justifyContent: "center",
                  borderWidth: 1,
                  borderColor: palette.border,
                  backgroundColor: pressed ? palette.focus : palette.card,
                  opacity: refreshing ? 0.7 : 1,
                })}
              >
                <Text style={{ color: palette.text, fontWeight: "800", fontSize: 12 }}>
                  {refreshing ? "Refreshing" : "Refresh"}
                </Text>
              </Pressable>
              <Pressable
                onPress={() => void signOutTablet()}
                style={({ pressed }) => ({
                  minHeight: 42,
                  paddingHorizontal: spacing.md,
                  borderRadius: radius.pill,
                  alignItems: "center",
                  justifyContent: "center",
                  backgroundColor: pressed ? withAlpha(palette.danger, 0.16) : withAlpha(palette.danger, 0.1),
                })}
              >
                <Text style={{ color: palette.danger, fontWeight: "800", fontSize: 12 }}>Sign out</Text>
              </Pressable>
            </View>
          </View>
          <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.lg, paddingHorizontal: spacing.sm }}>
            {deskModeOptions.map((option) => {
              const active = String(option.value) === String(activeMode);
              return (
                <Pressable
                  key={String(option.value)}
                  onPress={() => setActiveMode(String(option.value || defaultCheckInMode))}
                  style={({ pressed }) => ({
                    paddingVertical: spacing.sm,
                    borderBottomWidth: 2,
                    borderBottomColor: active ? palette.primary : "transparent",
                    opacity: pressed ? 0.72 : 1,
                  })}
                >
                  <Text
                    style={{
                      color: active ? palette.text : palette.muted,
                      fontSize: 13,
                      fontWeight: "900",
                      letterSpacing: 0.2,
                    }}
                  >
                    {option.label}
                  </Text>
                </Pressable>
              );
            })}
          </ScrollView>
          {renderKioskPrinterSettingsCard()}
        </View>
      ) : null}

      {roleSurface === "children" && !(operationsView !== "overview" && activeMode === "children") ? (
        <View style={{ gap: spacing.md }}>
          <ChoicePillRow
            options={[
              { value: "checkin", label: "Child check-in" },
              { value: "pickup", label: "Pickup" },
            ]}
            value={childrenSurfaceValue}
            onChange={(next) => {
              const value = String(next || "checkin");
              setChildrenDeskFlow(value === "pickup" ? "PICKUP" : "PROFILED");
              setActiveMode("children");
            }}
          />
          <RoleStatRow
            items={[
              { label: "Checked in", value: String(Number(childrenSummary.checkedInCount || 0)) },
              { label: "Pickup pending", value: String(pickupPendingCount) },
              { label: "Walk-ins", value: String(Number(visibleWalkInChildrenCount || 0)) },
            ]}
          />
          <View style={{ gap: spacing.sm }}>
            <SectionTitle title="Current service roster" />
            <View style={{ gap: spacing.md }}>
              <RoleListRow
                icon={
                  <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
                    <Circle cx="12" cy="8" r="4" stroke={palette.primary} strokeWidth={1.8} />
                    <Path d="M5 21a7 7 0 0 1 14 0" stroke={palette.primary} strokeWidth={1.8} strokeLinecap="round" />
                  </Svg>
                }
                title={selectedService ? formatServiceLabel(selectedService) : "No active kids service"}
                meta={`Checked in now ${effectiveChildrenTotal} · Picked up ${Number(childrenSummary.checkedOutCount || 0)}`}
                value={selectedService ? "Live" : "Setup"}
              />
            </View>
          </View>
          <View style={{ gap: spacing.sm }}>
            <SectionTitle title="Desk actions" />
            <RoleActionRow
              actions={[
                {
                  label: "Add child",
                  onPress: () => {
                    setOperationsView("desk");
                    setChildrenDeskFlow("PROFILED");
                    setActiveMode("children");
                  },
                },
                {
                  label: "Record pickup",
                  onPress: () => {
                    setOperationsView("desk");
                    setChildrenDeskFlow("PICKUP");
                    setActiveMode("children");
                  },
                },
              ]}
            />
          </View>
        </View>
      ) : null}

      {operationsView !== "overview" && deskModeOptions.length && roleSurface !== "kiosk" && roleSurface !== "children" ? (
        <Card style={{ gap: spacing.md }}>
          <SectionTitle title="Desk mode" />
          {roleSurface === "admin" ? <ActionPill label="Back to overview" onPress={() => setOperationsView("overview")} /> : null}
          <ChoicePillRow options={deskModeOptions} value={activeMode} onChange={(next) => setActiveMode(String(next || defaultCheckInMode))} />
        </Card>
      ) : null}

      {operationsView !== "overview" && activeMode === "members" && kioskMode ? (
        <View
          style={
            kioskLandscape
              ? { flexDirection: "row", gap: spacing.md, alignItems: "stretch" }
              : { gap: spacing.md }
          }
        >
          <View style={kioskLandscape ? { flex: 1.35, minWidth: 0, gap: spacing.md } : { gap: spacing.md }}>
            {canMemberCheckIn ? (
              <View
                style={{
                  padding: kioskLandscape ? spacing.lg : spacing.md,
                  gap: spacing.lg,
                }}
              >
                <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
                  <View style={{ flex: 1 }}>
                    <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "800", letterSpacing: 1.6 }}>
                      ATTENDANCE
                    </Text>
                    <Text
                      style={{
                        color: palette.text,
                        fontSize: kioskLandscape ? 30 : 24,
                        fontWeight: "900",
                        letterSpacing: -0.7,
                        marginTop: 2,
                      }}
                    >
                      {checkInSubject === "visitor" ? "Visitor" : "Find member"}
                    </Text>
                  </View>
                  <View style={{ flexDirection: "row", gap: spacing.md }}>
                    {(kioskVisitorOnly
                      ? [{ value: "visitor", label: "Visitor" }]
                      : [
                          { value: "member", label: "Member" },
                          { value: "visitor", label: "Visitor" },
                        ]
                    ).map((option) => {
                      const active = String(checkInSubject) === option.value;
                      return (
                        <Pressable
                          key={option.value}
                          onPress={() => setCheckInSubject(option.value)}
                          style={({ pressed }) => ({
                            paddingVertical: spacing.xs,
                            borderBottomWidth: 2,
                            borderBottomColor: active ? palette.primary : "transparent",
                            opacity: pressed ? 0.72 : 1,
                          })}
                        >
                          <Text style={{ color: active ? palette.text : palette.muted, fontSize: 13, fontWeight: "900" }}>
                            {option.label}
                          </Text>
                        </Pressable>
                      );
                    })}
                  </View>
                </View>

                {checkInSubject === "visitor" ? (
                  <View style={{ gap: spacing.sm }}>
                    <View style={kioskLandscape ? { flexDirection: "row", gap: spacing.sm } : { gap: spacing.sm }}>
                      <View style={{ flex: 1 }}>
                        <TextField label="Visitor name" value={visitorName} onChangeText={setVisitorName} placeholder="Full name" />
                      </View>
                      <View style={{ flex: 1 }}>
                        <TextField
                          label="Date of birth"
                          value={visitorDateOfBirth}
                          onChangeText={setVisitorDateOfBirth}
                          placeholder="DD-MM-YYYY"
                          keyboardType="numbers-and-punctuation"
                        />
                      </View>
                    </View>
                    <View style={kioskLandscape ? { flexDirection: "row", gap: spacing.sm } : { gap: spacing.sm }}>
                      <View style={{ flex: 1 }}>
                        <TextField
                          label="Phone"
                          value={visitorPhone}
                          onChangeText={setVisitorPhone}
                          placeholder="0820000000"
                          keyboardType="phone-pad"
                        />
                      </View>
                      <View style={{ flex: 1 }}>
                        <TextField
                          label="Email"
                          value={visitorEmail}
                          onChangeText={setVisitorEmail}
                          placeholder="name@email.com"
                          autoCapitalize="none"
                        />
                      </View>
                    </View>
                  </View>
                ) : (
                  <View style={{ gap: spacing.sm }}>
                    <View
                      style={{
                        minHeight: 58,
                        borderWidth: 1,
                        borderColor: selectedDoorMember ? withAlpha(palette.primary, 0.55) : palette.border,
                        borderRadius: radius.pill,
                        backgroundColor: palette.background,
                        paddingHorizontal: spacing.md,
                        flexDirection: "row",
                        alignItems: "center",
                        gap: spacing.sm,
                      }}
                    >
                      <Ionicons name="search-outline" size={22} color={palette.primary} />
                      <TextInput
                        value={memberSearchQuery}
                        onChangeText={runDoorMemberSearch}
                        placeholder="Search by name, phone, or email"
                        placeholderTextColor={palette.muted}
                        autoCapitalize="none"
                        style={{
                          flex: 1,
                          minHeight: 54,
                          color: palette.text,
                          fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
                          fontSize: kioskLandscape ? 19 : typography.body,
                        }}
                      />
                      {memberSearchLoading ? <ActivityIndicator size="small" color={palette.primary} /> : null}
                    </View>

                    {selectedDoorMember ? (
                      <View
                        style={{
                          flexDirection: "row",
                          alignItems: "center",
                          gap: spacing.md,
                          borderTopWidth: StyleSheet.hairlineWidth,
                          borderBottomWidth: StyleSheet.hairlineWidth,
                          borderColor: palette.border,
                          paddingVertical: spacing.md,
                        }}
                      >
                        <View
                          style={{
                            width: 56,
                            height: 56,
                            borderRadius: radius.lg,
                            alignItems: "center",
                            justifyContent: "center",
                            backgroundColor: palette.primary,
                          }}
                        >
                          <Text style={{ color: palette.onPrimary, fontSize: 18, fontWeight: "900" }}>
                            {getProfilePhotoInitials(selectedDoorMember?.fullName || selectedDoorMember?.memberId)}
                          </Text>
                        </View>
                        <View style={{ flex: 1 }}>
                          <Text style={{ color: palette.text, fontSize: 20, fontWeight: "900" }}>
                            {selectedDoorMember?.fullName || "Selected member"}
                          </Text>
                          <Text style={{ color: palette.muted, fontSize: typography.small }}>
                            {selectedDoorMember?.phone || selectedDoorMember?.email || selectedDoorMember?.memberId || "Profile linked"}
                          </Text>
                        </View>
                        <Pressable onPress={() => selectDoorMember(null)} hitSlop={12}>
                          <Ionicons name="close" size={24} color={palette.muted} />
                        </Pressable>
                      </View>
                    ) : null}

                    {memberSearchResults.length ? (
                      <View style={{ gap: spacing.xs }}>
                        {memberSearchResults.slice(0, kioskLandscape ? 5 : 4).map((member) => (
                          <Pressable
                          key={String(member?.id || member?.memberId || member?.phone || member?.email)}
                          onPress={() => selectDoorMember(member)}
                          style={({ pressed }) => ({
                            flexDirection: "row",
                            alignItems: "center",
                            gap: spacing.sm,
                            borderBottomWidth: StyleSheet.hairlineWidth,
                            borderBottomColor: palette.border,
                            backgroundColor: pressed ? palette.focus : "transparent",
                            paddingVertical: spacing.sm,
                            paddingHorizontal: spacing.xs,
                          })}
                        >
                            <View
                              style={{
                                width: 36,
                                height: 36,
                                borderRadius: radius.md,
                                alignItems: "center",
                                justifyContent: "center",
                                backgroundColor: palette.focus,
                              }}
                            >
                              <Text style={{ color: palette.primary, fontWeight: "900" }}>
                                {getProfilePhotoInitials(member?.fullName || member?.memberId)}
                              </Text>
                            </View>
                            <View style={{ flex: 1 }}>
                              <Text style={{ color: palette.text, fontWeight: "800" }}>{member?.fullName || "Member"}</Text>
                              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                                {member?.phone || member?.email || member?.memberId || ""}
                              </Text>
                            </View>
                            <Ionicons name="arrow-forward" size={18} color={palette.primary} />
                          </Pressable>
                        ))}
                      </View>
                    ) : memberSearchQuery.length >= 2 && !memberSearchLoading && !selectedDoorMember ? (
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>No matching member yet.</Text>
                    ) : null}
                  </View>
                )}

                <View
                  style={{
                    borderTopWidth: StyleSheet.hairlineWidth,
                    borderTopColor: palette.border,
                    paddingTop: spacing.md,
                    gap: spacing.sm,
                  }}
                >
                  <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
                    <Text style={{ color: palette.text, fontSize: 20, fontWeight: "900" }}>Giving</Text>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>
                      {doorGivingMode === "cash"
                        ? money(doorCashAmountValue || 0)
                        : doorGivingMode === "terminal"
                        ? "Paystack"
                        : doorGivingMode === "alreadyDigital"
                        ? "Noted"
                        : "None"}
                    </Text>
                  </View>
                  <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.lg }}>
                    {[
                      { value: "none", label: "Attendance only" },
                      { value: "cash", label: "Cash" },
                      { value: "terminal", label: "Paystack QR" },
                      { value: "alreadyDigital", label: "Already gave" },
                    ].map((option) => {
                      const active = doorGivingMode === option.value;
                      return (
                        <Pressable
                          key={option.value}
                          onPress={() => setDoorGivingMode(option.value)}
                          style={({ pressed }) => ({
                            paddingVertical: spacing.sm,
                            borderBottomWidth: 2,
                            borderBottomColor: active ? palette.primary : "transparent",
                            opacity: pressed ? 0.72 : 1,
                          })}
                        >
                          <Text style={{ color: active ? palette.text : palette.muted, fontSize: 13, fontWeight: "900" }}>
                            {option.label}
                          </Text>
                        </Pressable>
                      );
                    })}
                  </View>
                  {doorGivingMode === "cash" ? (
                    <View style={{ gap: spacing.sm }}>
                      <View style={{ flexDirection: "row", gap: spacing.lg }}>
                        {[
                          { value: "received", label: "Received" },
                          { value: "expected", label: "Will give" },
                        ].map((option) => {
                          const active = doorCashFlow === option.value;
                          return (
                            <Pressable
                              key={option.value}
                              onPress={() => setDoorCashFlow(option.value)}
                              style={({ pressed }) => ({
                                paddingVertical: spacing.xs,
                                borderBottomWidth: 2,
                                borderBottomColor: active ? palette.primary : "transparent",
                                opacity: pressed ? 0.72 : 1,
                              })}
                            >
                              <Text style={{ color: active ? palette.text : palette.muted, fontSize: 13, fontWeight: "900" }}>
                                {option.label}
                              </Text>
                            </Pressable>
                          );
                        })}
                      </View>
                      <View style={{ flexDirection: "row", gap: spacing.sm }}>
                        {["50", "100", "200"].map((amountOption) => {
                          const active = String(doorCashAmount || "") === amountOption;
                          return (
                            <Pressable
                              key={amountOption}
                              onPress={() => setDoorCashAmount(amountOption)}
                              style={{
                                flex: 1,
                                minHeight: 54,
                                borderRadius: radius.lg,
                                alignItems: "center",
                                justifyContent: "center",
                                backgroundColor: active ? palette.text : palette.background,
                              }}
                            >
                              <Text style={{ color: active ? palette.background : palette.text, fontSize: 18, fontWeight: "900" }}>
                                R {amountOption}
                              </Text>
                            </Pressable>
                          );
                        })}
                      </View>
                      <TextField
                        label="Amount"
                        value={doorCashAmount}
                        onChangeText={setDoorCashAmount}
                        placeholder="e.g. 150"
                        keyboardType="decimal-pad"
                      />
                      {activeDoorCashFunds.length ? (
                        <View style={{ gap: spacing.xs }}>
                          <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.5 }}>FUND</Text>
                          {activeDoorCashFunds.map((fund) => {
                            const active = String(selectedDoorCashFund?.id || "") === String(fund.id);
                            return (
                              <Pressable
                                key={String(fund.id)}
                                onPress={() => setDoorCashFundId(String(fund.id || ""))}
                                style={({ pressed }) => ({
                                  flexDirection: "row",
                                  alignItems: "center",
                                  justifyContent: "space-between",
                                  paddingVertical: spacing.sm,
                                  borderBottomWidth: StyleSheet.hairlineWidth,
                                  borderBottomColor: palette.border,
                                  opacity: pressed ? 0.72 : 1,
                                })}
                              >
                                <Text style={{ color: active ? palette.text : palette.muted, fontSize: 14, fontWeight: "900" }}>
                                  {fund.name || fund.code || "Fund"}
                                </Text>
                                {active ? <Ionicons name="checkmark" size={18} color={palette.primary} /> : null}
                              </Pressable>
                            );
                          })}
                        </View>
                      ) : (
                        <Text style={{ color: palette.danger, fontSize: typography.small }}>No active funds available.</Text>
                      )}
                    </View>
                  ) : null}
                  {doorGivingMode === "terminal" ? (
                    <View style={{ gap: spacing.sm }}>
                      <View style={{ flexDirection: "row", gap: spacing.sm }}>
                        {["50", "100", "200"].map((amountOption) => {
                          const active = String(doorCashAmount || "") === amountOption;
                          return (
                            <Pressable
                              key={amountOption}
                              onPress={() => {
                                setDoorCashAmount(amountOption);
                                setDoorTerminalResult(null);
                              }}
                              style={{
                                flex: 1,
                                minHeight: 54,
                                borderRadius: radius.lg,
                                alignItems: "center",
                                justifyContent: "center",
                                backgroundColor: active ? palette.text : palette.background,
                              }}
                            >
                              <Text style={{ color: active ? palette.background : palette.text, fontSize: 18, fontWeight: "900" }}>
                                R {amountOption}
                              </Text>
                            </Pressable>
                          );
                        })}
                      </View>
                      <TextField
                        label="Terminal amount"
                        value={doorCashAmount}
                        onChangeText={(value) => {
                          setDoorCashAmount(value);
                          setDoorTerminalResult(null);
                        }}
                        placeholder="e.g. 150"
                        keyboardType="decimal-pad"
                      />
                      {activeDoorCashFunds.length ? (
                        <View style={{ gap: spacing.xs }}>
                          <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.5 }}>FUND</Text>
                          {activeDoorCashFunds.map((fund) => {
                            const active = String(selectedDoorCashFund?.id || "") === String(fund.id);
                            return (
                              <Pressable
                                key={String(fund.id)}
                                onPress={() => {
                                  setDoorCashFundId(String(fund.id || ""));
                                  setDoorTerminalResult(null);
                                }}
                                style={({ pressed }) => ({
                                  flexDirection: "row",
                                  alignItems: "center",
                                  justifyContent: "space-between",
                                  paddingVertical: spacing.sm,
                                  borderBottomWidth: StyleSheet.hairlineWidth,
                                  borderBottomColor: palette.border,
                                  opacity: pressed ? 0.72 : 1,
                                })}
                              >
                                <Text style={{ color: active ? palette.text : palette.muted, fontSize: 14, fontWeight: "900" }}>
                                  {fund.name || fund.code || "Fund"}
                                </Text>
                                {active ? <Ionicons name="checkmark" size={18} color={palette.primary} /> : null}
                              </Pressable>
                            );
                          })}
                        </View>
                      ) : (
                        <Text style={{ color: palette.danger, fontSize: typography.small }}>No active funds available.</Text>
                      )}
                      <PrimaryButton
                        label={doorTerminalSubmitting ? "Creating..." : "Create Paystack QR"}
                        variant="secondary"
                        onPress={onCreateDoorTerminal}
                        disabled={doorTerminalSubmitting || !canCreateDoorTerminal}
                      />
                      {doorTerminalResult?.shareUrl ? (
                        <View style={{ alignItems: "center", gap: spacing.sm, paddingTop: spacing.sm }}>
                          <View style={{ padding: spacing.md, backgroundColor: "#fff", borderRadius: 16 }}>
                            <QRCode value={doorTerminalResult.shareUrl} size={180} />
                          </View>
                          <Text style={{ color: palette.muted, fontSize: typography.small, textAlign: "center" }}>
                            {doorTerminalResult.fundName} · {money(doorTerminalResult.amount)}
                          </Text>
                          <View style={{ flexDirection: "row", gap: spacing.xs }}>
                            <View style={{ flex: 1 }}>
                              <PrimaryButton label="Open" variant="ghost" onPress={openDoorTerminal} />
                            </View>
                            <View style={{ flex: 1 }}>
                              <PrimaryButton label="Share" variant="ghost" onPress={shareDoorTerminal} />
                            </View>
                            <View style={{ flex: 1 }}>
                              <PrimaryButton label="Copy" variant="ghost" onPress={copyDoorTerminal} />
                            </View>
                          </View>
                        </View>
                      ) : null}
                    </View>
                  ) : null}
                </View>

                <Pressable
                  onPress={onCheckIn}
                  disabled={
                    submitting ||
                    !selectedServiceId ||
                    (doorGivingMode === "cash" && !canSubmitDoorCash) ||
                    (checkInSubject === "visitor"
                      ? !String(visitorName || "").trim() || !normalizeBirthDateInput(visitorDateOfBirth)
                      : !String(memberRef || memberSearchQuery || "").trim())
                  }
                  style={({ pressed }) => ({
                    minHeight: 58,
                    borderRadius: radius.pill,
                    backgroundColor:
                      submitting ||
                      !selectedServiceId ||
                      (doorGivingMode === "cash" && !canSubmitDoorCash) ||
                      (checkInSubject === "visitor"
                        ? !String(visitorName || "").trim() || !normalizeBirthDateInput(visitorDateOfBirth)
                        : !String(memberRef || memberSearchQuery || "").trim())
                        ? withAlpha(palette.primary, 0.42)
                        : pressed
                        ? withAlpha(palette.primary, 0.82)
                        : palette.primary,
                    flexDirection: "row",
                    alignItems: "center",
                    justifyContent: "space-between",
                    paddingHorizontal: spacing.lg,
                  })}
                >
                  <Text style={{ color: palette.onPrimary, fontSize: 17, fontWeight: "900" }}>
                    {submitting
                      ? "Saving"
                      : doorGivingMode === "cash"
                      ? `Save with ${money(doorCashAmountValue || 0)}`
                      : doorGivingMode === "terminal"
                      ? "Save + Paystack QR"
                      : checkInSubject === "visitor"
                      ? "Save visitor"
                      : "Save check-in"}
                  </Text>
                  <View
                    style={{
                      width: 30,
                      height: 30,
                      borderRadius: radius.pill,
                      alignItems: "center",
                      justifyContent: "center",
                      backgroundColor: withAlpha(palette.onPrimary, 0.18),
                    }}
                  >
                    <Ionicons name="arrow-forward" size={18} color={palette.onPrimary} />
                  </View>
                </Pressable>
              </View>
            ) : null}
          </View>

          <View style={kioskLandscape ? { width: 330, gap: spacing.md } : { gap: spacing.md }}>
            <View
              style={{
                borderRadius: 34,
                backgroundColor: palette.text,
                padding: spacing.lg,
                gap: spacing.md,
              }}
            >
              <Text style={{ color: withAlpha(palette.background, 0.62), fontSize: 10, fontWeight: "900", letterSpacing: 1.7 }}>
                LIVE ATTENDANCE
              </Text>
              <Text style={{ color: palette.background, fontSize: kioskLandscape ? 58 : 48, fontWeight: "900", letterSpacing: -2 }}>
                {effectiveAttendanceTotal}
              </Text>
              <View style={{ flexDirection: "row", gap: spacing.sm }}>
                {[
                  { label: "Usher", value: summary.usherCount },
                  { label: "Tap", value: summary.tapCount + summary.qrCount },
                ].map((item) => (
                  <View key={item.label} style={{ flex: 1, gap: 4 }}>
                    <Text style={{ color: withAlpha(palette.background, 0.56), fontSize: 11, fontWeight: "800" }}>{item.label}</Text>
                    <Text style={{ color: palette.background, fontSize: 24, fontWeight: "900" }}>{item.value}</Text>
                  </View>
                ))}
              </View>
              <View
                style={{
                  borderTopWidth: StyleSheet.hairlineWidth,
                  borderTopColor: withAlpha(palette.background, 0.18),
                  paddingTop: spacing.md,
                  gap: 4,
                }}
              >
                <Text style={{ color: withAlpha(palette.background, 0.56), fontSize: 11, fontWeight: "800" }}>Giving</Text>
                <Text style={{ color: palette.primary, fontSize: 28, fontWeight: "900" }}>
                  {Number(summary.givingCashAmount || 0) > 0
                    ? money(summary.givingCashAmount)
                    : Number(summary.givingDigitalNotedCount || 0) > 0
                    ? `${summary.givingDigitalNotedCount} noted`
                    : doorGivingMode === "cash"
                    ? money(doorCashAmountValue || 0)
                    : doorGivingMode === "alreadyDigital"
                    ? "Noted"
                    : "-"}
                </Text>
              </View>
            </View>

            <View
              style={{
                paddingHorizontal: spacing.sm,
                paddingVertical: spacing.md,
                gap: spacing.sm,
              }}
            >
              <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.6 }}>SERVICE</Text>
              {services.length ? (
                <View style={{ gap: spacing.xs }}>
                  {services.slice(0, 4).map((service) => {
                    const active = String(selectedServiceId || "") === String(service.id || "");
                    return (
                      <Pressable
                        key={String(service.id)}
                        onPress={() => setSelectedServiceId(String(service.id || ""))}
                        style={({ pressed }) => ({
                          flexDirection: "row",
                          alignItems: "center",
                          justifyContent: "space-between",
                          paddingVertical: spacing.sm,
                          borderBottomWidth: StyleSheet.hairlineWidth,
                          borderBottomColor: palette.border,
                          opacity: pressed ? 0.72 : 1,
                        })}
                      >
                        <View style={{ flex: 1 }}>
                          <Text style={{ color: active ? palette.text : palette.muted, fontSize: 14, fontWeight: "900" }}>
                            {service.serviceName || "Service"}
                          </Text>
                          <Text style={{ color: palette.muted, fontSize: 11 }}>
                            {formatDateLabel(service.serviceDate || service.startsAt)}
                          </Text>
                        </View>
                        {active ? <Ionicons name="checkmark" size={18} color={palette.primary} /> : null}
                      </Pressable>
                    );
                  })}
                </View>
              ) : (
                <EmptyStateCard icon="church" title="No active services" />
              )}
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Last check-in: {summary.lastCheckInAt ? formatDateTimeLabel(summary.lastCheckInAt) : "-"}
              </Text>
            </View>
          </View>
        </View>
      ) : null}

      {operationsView !== "overview" && activeMode === "members" && !kioskMode ? (
        <View
          style={
            kioskLandscape
              ? { flexDirection: "row", gap: spacing.md, alignItems: "flex-start" }
              : { gap: spacing.md }
          }
        >
          <View style={kioskLandscape ? { flex: 1.25, minWidth: 0 } : { gap: spacing.md }}>
            {canMemberCheckIn ? (
            <Card
              style={[
                { gap: spacing.md },
                kioskMode
                  ? {
                      borderRadius: 30,
                      borderColor: withAlpha(palette.primary, 0.22),
                      backgroundColor: palette.card,
                      shadowColor: "#000",
                      shadowOpacity: 0.28,
                      shadowRadius: 24,
                      shadowOffset: { width: 0, height: 14 },
                    }
                  : null,
              ]}
            >
              {kioskMode ? (
                <>
                  <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.md }}>
                    <View style={{ flex: 1 }}>
                      <Text style={{ color: palette.text, fontFamily: Brand.fonts.display, fontSize: typography.h2 }}>
                        {selectedService ? formatServiceLabel(selectedService) : "Select service"}
                      </Text>
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>
                        Attendance and giving
                      </Text>
                    </View>
                    <View
                      style={{
                        borderRadius: radius.pill,
                        paddingVertical: spacing.xs,
                        paddingHorizontal: spacing.md,
                        backgroundColor: palette.focus,
                      }}
                    >
                      <Text style={{ color: palette.primary, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: 12 }}>
                        {checkInSubject === "visitor" ? "Visitor" : "Member"}
                      </Text>
                    </View>
                  </View>

                </>
              ) : (
                <SectionTitle
                  title={kioskVisitorOnly ? "Visitor desk" : "Live attendance"}
                  subtitle={
                    checkInSubject === "visitor"
                      ? "Name and date of birth required."
                      : "Search by member ID, phone, or email."
                  }
                />
              )}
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
                activeFillColor={kioskMode ? kioskTeal : undefined}
                activeTextColor={kioskMode ? kioskTealText : undefined}
                activeBorderColor={kioskMode ? kioskTeal : undefined}
                inactiveFillColor={kioskMode ? palette.elevated : undefined}
                inactiveTextColor={kioskMode ? palette.text : undefined}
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
                <View style={{ gap: spacing.sm }}>
                  <View
                    style={{
                      borderWidth: 1,
                      borderColor: selectedDoorMember ? withAlpha(palette.primary, 0.45) : palette.border,
                      borderRadius: kioskMode ? 22 : radius.lg,
                      backgroundColor: kioskMode ? palette.elevated : palette.card,
                      paddingHorizontal: spacing.md,
                      paddingVertical: spacing.sm,
                      flexDirection: "row",
                      alignItems: "center",
                      gap: spacing.sm,
                    }}
                  >
                    <Ionicons name="search-outline" size={20} color={palette.primary} />
                    <TextInput
                      value={memberSearchQuery}
                      onChangeText={runDoorMemberSearch}
                      placeholder="Search name, phone, or email"
                      placeholderTextColor={palette.muted}
                      autoCapitalize="none"
                      style={{
                        flex: 1,
                        minHeight: 42,
                        color: palette.text,
                        fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
                        fontSize: typography.body,
                      }}
                    />
                    {memberSearchLoading ? <ActivityIndicator size="small" color={palette.primary} /> : null}
                  </View>

                  {selectedDoorMember ? (
                    <View
                      style={{
                        flexDirection: "row",
                        alignItems: "center",
                        gap: spacing.sm,
                        borderWidth: 1,
                        borderColor: withAlpha(palette.primary, 0.28),
                        borderRadius: radius.lg,
                        backgroundColor: palette.focus,
                        padding: spacing.md,
                      }}
                    >
                      <View
                        style={{
                          width: 44,
                          height: 44,
                          borderRadius: radius.md,
                          alignItems: "center",
                          justifyContent: "center",
                          backgroundColor: palette.primary,
                        }}
                      >
                        <Text style={{ color: palette.onPrimary, fontWeight: "800" }}>
                          {getProfilePhotoInitials(selectedDoorMember?.fullName || selectedDoorMember?.memberId)}
                        </Text>
                      </View>
                      <View style={{ flex: 1 }}>
                        <Text style={{ color: palette.text, fontFamily: Brand.fonts.display, fontSize: typography.body }}>
                          {selectedDoorMember?.fullName || "Selected member"}
                        </Text>
                        <Text style={{ color: palette.muted, fontSize: typography.small }}>
                          {selectedDoorMember?.phone || selectedDoorMember?.email || selectedDoorMember?.memberId || "Profile linked"}
                        </Text>
                      </View>
                      <Pressable onPress={() => selectDoorMember(null)} hitSlop={12}>
                        <Ionicons name="close-circle" size={24} color={palette.muted} />
                      </Pressable>
                    </View>
                  ) : null}

                  {memberSearchResults.length ? (
                    <View style={{ gap: spacing.xs }}>
                      {memberSearchResults.map((member) => (
                        <Pressable
                          key={String(member?.id || member?.memberId || member?.phone || member?.email)}
                          onPress={() => selectDoorMember(member)}
                          style={({ pressed }) => ({
                            flexDirection: "row",
                            alignItems: "center",
                            gap: spacing.sm,
                            borderWidth: 1,
                            borderColor: palette.border,
                            borderRadius: radius.lg,
                            backgroundColor: pressed ? palette.focus : kioskMode ? palette.elevated : palette.card,
                            padding: spacing.md,
                          })}
                        >
                          <View
                            style={{
                              width: 38,
                              height: 38,
                              borderRadius: radius.md,
                              alignItems: "center",
                              justifyContent: "center",
                              backgroundColor: palette.focus,
                            }}
                          >
                            <Text style={{ color: palette.primary, fontWeight: "800" }}>
                              {getProfilePhotoInitials(member?.fullName || member?.memberId)}
                            </Text>
                          </View>
                          <View style={{ flex: 1 }}>
                            <Text style={{ color: palette.text, fontWeight: "700" }}>{member?.fullName || "Member"}</Text>
                            <Text style={{ color: palette.muted, fontSize: typography.small }}>
                              {member?.phone || member?.email || member?.memberId || "Tap to select"}
                            </Text>
                          </View>
                          <Ionicons name="chevron-forward" size={18} color={palette.muted} />
                        </Pressable>
                      ))}
                    </View>
                  ) : memberSearchQuery.length >= 2 && !memberSearchLoading && !selectedDoorMember ? (
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>No matching member yet.</Text>
                  ) : null}
                </View>
              )}
              <View style={{ gap: spacing.sm }}>
                {kioskMode ? (
                  <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.sm }}>
                    <View style={{ flex: 1 }}>
                      <Text style={{ color: palette.text, fontFamily: Brand.fonts.display, fontSize: typography.h2 }}>
                        Giving
                      </Text>
                    </View>
                    <Ionicons name="cash-outline" size={24} color={palette.primary} />
                  </View>
                ) : (
                  <SectionTitle title="Giving" />
                )}
                <ChoicePillRow
                  options={[
                    { value: "none", label: "Attendance only" },
                    { value: "cash", label: "Cash giving" },
                    { value: "terminal", label: "Paystack QR" },
                    { value: "alreadyDigital", label: "Already gave" },
                  ]}
                  value={doorGivingMode}
                  onChange={(next) => setDoorGivingMode(String(next || "none"))}
                  activeFillColor={kioskMode ? kioskTeal : undefined}
                  activeTextColor={kioskMode ? kioskTealText : undefined}
                  activeBorderColor={kioskMode ? kioskTeal : undefined}
                  inactiveFillColor={kioskMode ? palette.elevated : undefined}
                  inactiveTextColor={kioskMode ? palette.text : undefined}
                />
                {doorGivingMode === "cash" ? (
                  <View
                    style={{
                      gap: spacing.sm,
                      borderWidth: 1,
                      borderColor: palette.border,
                      borderRadius: kioskMode ? 24 : radius.lg,
                      backgroundColor: kioskMode ? palette.elevated : palette.focus,
                      padding: kioskMode ? spacing.lg : spacing.md,
                    }}
                  >
                    <ChoicePillRow
                      options={[
                        { value: "received", label: "Cash received" },
                        { value: "expected", label: "Will give cash" },
                      ]}
                      value={doorCashFlow}
                      onChange={(next) => setDoorCashFlow(String(next || "received"))}
                      activeFillColor={kioskMode ? kioskTeal : undefined}
                      activeTextColor={kioskMode ? kioskTealText : undefined}
                      activeBorderColor={kioskMode ? kioskTeal : undefined}
                      inactiveFillColor={kioskMode ? palette.card : undefined}
                      inactiveTextColor={kioskMode ? palette.text : undefined}
                    />
                    <View style={{ flexDirection: "row", gap: spacing.sm }}>
                      {["50", "100", "200"].map((amountOption) => {
                        const active = String(doorCashAmount || "") === amountOption;
                        return (
                          <Pressable
                            key={amountOption}
                            onPress={() => setDoorCashAmount(amountOption)}
                            style={{
                              flex: 1,
                              minHeight: 44,
                              borderRadius: radius.md,
                              alignItems: "center",
                              justifyContent: "center",
                              backgroundColor: active ? kioskTeal : palette.card,
                              borderWidth: 1,
                              borderColor: active ? kioskTeal : palette.border,
                            }}
                          >
                            <Text
                              style={{
                                color: active ? kioskTealText : palette.text,
                                fontFamily: Brand.fonts.display,
                                fontSize: typography.body,
                              }}
                            >
                              R {amountOption}
                            </Text>
                          </Pressable>
                        );
                      })}
                    </View>
                    <TextField
                      label="Custom amount"
                      value={doorCashAmount}
                      onChangeText={setDoorCashAmount}
                      placeholder="e.g. 150"
                      keyboardType="decimal-pad"
                    />
                    {activeDoorCashFunds.length ? (
                      <View style={{ gap: spacing.xs }}>
                        <Text style={{ color: palette.muted, fontSize: typography.small, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body }}>
                          Fund
                        </Text>
                        <ChoicePillRow
                          options={activeDoorCashFunds.map((fund) => ({ value: fund.id, label: fund.name || fund.code || "Fund" }))}
                          value={selectedDoorCashFund?.id || ""}
                          onChange={(next) => setDoorCashFundId(String(next || ""))}
                          activeFillColor={kioskMode ? kioskTeal : undefined}
                          activeTextColor={kioskMode ? kioskTealText : undefined}
                          activeBorderColor={kioskMode ? kioskTeal : undefined}
                        />
                      </View>
                    ) : (
                      <Text style={{ color: palette.danger, fontSize: typography.small, fontFamily: Brand.fonts.body }}>
                        No active funds available.
                      </Text>
                    )}
                    <View style={{ flexDirection: "row", gap: spacing.sm, alignItems: "flex-start" }}>
                      <Ionicons name="shield-checkmark-outline" size={18} color={palette.primary} />
                      <Text style={{ flex: 1, color: palette.muted, fontSize: typography.small, lineHeight: 18, fontFamily: Brand.fonts.body }}>
                        Pending finance check.
                      </Text>
                    </View>
                  </View>
                ) : null}
                {doorGivingMode === "terminal" ? (
                  <View
                    style={{
                      gap: spacing.sm,
                      borderWidth: 1,
                      borderColor: palette.border,
                      borderRadius: kioskMode ? 24 : radius.lg,
                      backgroundColor: kioskMode ? palette.elevated : palette.focus,
                      padding: kioskMode ? spacing.lg : spacing.md,
                    }}
                  >
                    <View style={{ flexDirection: "row", gap: spacing.sm }}>
                      {["50", "100", "200"].map((amountOption) => {
                        const active = String(doorCashAmount || "") === amountOption;
                        return (
                          <Pressable
                            key={amountOption}
                            onPress={() => {
                              setDoorCashAmount(amountOption);
                              setDoorTerminalResult(null);
                            }}
                            style={{
                              flex: 1,
                              minHeight: 44,
                              borderRadius: radius.md,
                              alignItems: "center",
                              justifyContent: "center",
                              backgroundColor: active ? kioskTeal : palette.card,
                              borderWidth: 1,
                              borderColor: active ? kioskTeal : palette.border,
                            }}
                          >
                            <Text
                              style={{
                                color: active ? kioskTealText : palette.text,
                                fontFamily: Brand.fonts.display,
                                fontSize: typography.body,
                              }}
                            >
                              R {amountOption}
                            </Text>
                          </Pressable>
                        );
                      })}
                    </View>
                    <TextField
                      label="Terminal amount"
                      value={doorCashAmount}
                      onChangeText={(value) => {
                        setDoorCashAmount(value);
                        setDoorTerminalResult(null);
                      }}
                      placeholder="e.g. 150"
                      keyboardType="decimal-pad"
                    />
                    {activeDoorCashFunds.length ? (
                      <View style={{ gap: spacing.xs }}>
                        <Text style={{ color: palette.muted, fontSize: typography.small, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body }}>
                          Fund
                        </Text>
                        <ChoicePillRow
                          options={activeDoorCashFunds.map((fund) => ({ value: fund.id, label: fund.name || fund.code || "Fund" }))}
                          value={selectedDoorCashFund?.id || ""}
                          onChange={(next) => {
                            setDoorCashFundId(String(next || ""));
                            setDoorTerminalResult(null);
                          }}
                          activeFillColor={kioskMode ? kioskTeal : undefined}
                          activeTextColor={kioskMode ? kioskTealText : undefined}
                          activeBorderColor={kioskMode ? kioskTeal : undefined}
                        />
                      </View>
                    ) : (
                      <Text style={{ color: palette.danger, fontSize: typography.small, fontFamily: Brand.fonts.body }}>
                        No active funds available.
                      </Text>
                    )}
                    <PrimaryButton
                      label={doorTerminalSubmitting ? "Creating..." : "Create Paystack QR"}
                      variant="secondary"
                      onPress={onCreateDoorTerminal}
                      disabled={doorTerminalSubmitting || !canCreateDoorTerminal}
                    />
                    {doorTerminalResult?.shareUrl ? (
                      <View style={{ alignItems: "center", gap: spacing.sm, paddingTop: spacing.sm }}>
                        <View style={{ padding: spacing.md, backgroundColor: "#fff", borderRadius: 16 }}>
                          <QRCode value={doorTerminalResult.shareUrl} size={kioskMode ? 220 : 180} />
                        </View>
                        <Text style={{ color: palette.muted, fontSize: typography.small, textAlign: "center", fontFamily: Brand.fonts.body }}>
                          {doorTerminalResult.fundName} · {money(doorTerminalResult.amount)}
                        </Text>
                        <View style={{ width: "100%", flexDirection: "row", gap: spacing.xs }}>
                          <View style={{ flex: 1 }}>
                            <PrimaryButton label="Open" variant="ghost" onPress={openDoorTerminal} />
                          </View>
                          <View style={{ flex: 1 }}>
                            <PrimaryButton label="Share" variant="ghost" onPress={shareDoorTerminal} />
                          </View>
                          <View style={{ flex: 1 }}>
                            <PrimaryButton label="Copy" variant="ghost" onPress={copyDoorTerminal} />
                          </View>
                        </View>
                      </View>
                    ) : null}
                  </View>
                ) : null}
                {doorGivingMode === "alreadyDigital" ? (
                  <View
                    style={{
                      flexDirection: "row",
                      gap: spacing.sm,
                      alignItems: "flex-start",
                      borderWidth: 1,
                      borderColor: palette.border,
                      borderRadius: radius.lg,
                      backgroundColor: palette.focus,
                      padding: spacing.md,
                    }}
                  >
                    <Ionicons name="checkmark-circle-outline" size={20} color={palette.primary} />
                    <Text style={{ flex: 1, color: palette.text, fontSize: typography.small, lineHeight: 18, fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body }}>
                      Noted. No cash record.
                    </Text>
                  </View>
                ) : null}
              </View>
              <PrimaryButton
                label={
                  submitting
                    ? "Saving..."
                    : doorGivingMode === "cash"
                    ? `Save + ${money(doorCashAmountValue || 0)} cash`
                    : doorGivingMode === "terminal"
                    ? "Save + Paystack QR"
                    : doorGivingMode === "alreadyDigital"
                    ? "Save + digital giving"
                    : checkInSubject === "visitor"
                    ? "Save visitor"
                    : "Save member"
                }
                onPress={onCheckIn}
                disabled={
                  submitting ||
                  !selectedServiceId ||
                  (doorGivingMode === "cash" && !canSubmitDoorCash) ||
                  (checkInSubject === "visitor"
                    ? !String(visitorName || "").trim() || !normalizeBirthDateInput(visitorDateOfBirth)
                    : !String(memberRef || memberSearchQuery || "").trim())
                }
              />
            </Card>
            ) : null}
          </View>

          <View style={kioskLandscape ? { flex: 1, minWidth: 0, gap: spacing.md } : { gap: spacing.md }}>
          <Card style={{ gap: kioskLandscape ? spacing.sm : spacing.md }}>
            <SectionTitle title="Select service" />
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
                  activeFillColor={kioskMode ? kioskTeal : undefined}
                  activeTextColor={kioskMode ? kioskTealText : undefined}
                  activeBorderColor={kioskMode ? kioskTeal : undefined}
                />
                {selectedService ? (
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>
                    Active service: {formatServiceLabel(selectedService)}
                  </Text>
                ) : null}
              </>
            ) : (
              <EmptyStateCard icon="church" title="No active services" />
            )}
          </Card>

          {canMemberLive ? (
            <Card style={{ gap: kioskLandscape ? spacing.sm : spacing.md }}>
              <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Live attendance</Text>
              <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                <View
                  style={{
                    width: "48%",
                    borderWidth: 1,
                    borderColor: palette.border,
                    borderRadius: radius.md,
                    backgroundColor: palette.focus,
                    padding: spacing.sm,
                    gap: 4,
                  }}
                >
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>Total</Text>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>{effectiveAttendanceTotal}</Text>
                </View>
                <View
                  style={{
                    width: "48%",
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
                    width: "48%",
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
                <View
                  style={{
                    width: "48%",
                    borderWidth: 1,
                    borderColor: palette.border,
                    borderRadius: radius.md,
                    backgroundColor: palette.focus,
                    padding: spacing.sm,
                    gap: 4,
                  }}
                >
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>Giving</Text>
                  <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>
                    {Number(summary.givingCashAmount || 0) > 0
                      ? money(summary.givingCashAmount)
                      : Number(summary.givingDigitalNotedCount || 0) > 0
                      ? `${summary.givingDigitalNotedCount} noted`
                      : doorGivingMode === "cash"
                      ? money(doorCashAmountValue || 0)
                      : doorGivingMode === "alreadyDigital"
                      ? "Noted"
                      : "-"}
                  </Text>
                </View>
              </View>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Last check-in: {summary.lastCheckInAt ? formatDateTimeLabel(summary.lastCheckInAt) : "-"}
              </Text>
            </Card>
          ) : null}
          </View>
        </View>
      ) : null}

      {operationsView !== "overview" && activeMode === "events" && kioskMode ? (
        <>
          <View style={kioskLandscape ? { flexDirection: "row", gap: spacing.md, alignItems: "stretch" } : { gap: spacing.md }}>
            <View style={kioskLandscape ? { flex: 1.35, minWidth: 0, padding: spacing.lg, gap: spacing.lg } : { padding: spacing.md, gap: spacing.lg }}>
              <View>
                <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.7 }}>EVENTS</Text>
                <Text style={{ color: palette.text, fontSize: kioskLandscape ? 30 : 24, fontWeight: "900", letterSpacing: -0.7, marginTop: 2 }}>
                  Ticket check-in
                </Text>
              </View>

              <View style={{ gap: spacing.xs }}>
                <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.5 }}>SELECT EVENT</Text>
                {eventDeskEvents.length ? (
                  eventDeskEvents.slice(0, 5).map((event) => {
                    const active = String(selectedEventId || "") === String(event.id || "");
                    return (
                      <Pressable
                        key={String(event.id)}
                        onPress={() => {
                          setSelectedEventId(String(event.id || ""));
                          setEventCheckInResult(null);
                        }}
                        style={({ pressed }) => ({
                          flexDirection: "row",
                          alignItems: "center",
                          justifyContent: "space-between",
                          paddingVertical: spacing.sm,
                          borderBottomWidth: StyleSheet.hairlineWidth,
                          borderBottomColor: palette.border,
                          opacity: pressed ? 0.72 : 1,
                        })}
                      >
                        <View style={{ flex: 1 }}>
                          <Text style={{ color: active ? palette.text : palette.muted, fontSize: 15, fontWeight: "900" }}>
                            {event.title || "Event"}
                          </Text>
                          <Text style={{ color: palette.muted, fontSize: 11 }}>{formatDateLabel(event?.startsAt)}</Text>
                        </View>
                        {active ? <Ionicons name="checkmark" size={18} color={palette.primary} /> : null}
                      </Pressable>
                    );
                  })
                ) : (
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>No published events available.</Text>
                )}
              </View>

              <View style={{ gap: spacing.sm }}>
                <TextField
                  label="Ticket link / QR value"
                  value={eventTicketValue}
                  onChangeText={setEventTicketValue}
                  placeholder="Paste full URL or ticket token"
                  autoCapitalize="none"
                />
                <View style={kioskLandscape ? { flexDirection: "row", gap: spacing.sm } : { gap: spacing.sm }}>
                  <View style={{ flex: 1 }}>
                    <PrimaryButton
                      label={eventScannerBusy ? "Opening camera..." : "Scan QR"}
                      variant="secondary"
                      onPress={() => {
                        void onOpenEventScanner();
                      }}
                      disabled={eventScannerBusy || eventSubmitting}
                    />
                  </View>
                  <View style={{ flex: 1 }}>
                    <TextField
                      label="Registration id"
                      value={eventRegistrationIdInput}
                      onChangeText={setEventRegistrationIdInput}
                      placeholder="Optional fallback"
                      autoCapitalize="none"
                    />
                  </View>
                </View>
                <View style={{ flexDirection: "row", gap: spacing.lg }}>
                  {[
                    { value: "MEMBER", label: "Member" },
                    { value: "EXTERNAL", label: "External" },
                  ].map((option) => {
                    const active = eventRegistrationKind === option.value;
                    return (
                      <Pressable
                        key={option.value}
                        onPress={() => setEventRegistrationKind(option.value)}
                        style={({ pressed }) => ({
                          paddingVertical: spacing.xs,
                          borderBottomWidth: 2,
                          borderBottomColor: active ? palette.primary : "transparent",
                          opacity: pressed ? 0.72 : 1,
                        })}
                      >
                        <Text style={{ color: active ? palette.text : palette.muted, fontSize: 13, fontWeight: "900" }}>
                          {option.label}
                        </Text>
                      </Pressable>
                    );
                  })}
                </View>
              </View>

              <Pressable
                onPress={onEventDeskCheckIn}
                disabled={eventSubmitting || !selectedEventId || (!String(eventTicketValue || "").trim() && !String(eventRegistrationIdInput || "").trim())}
                style={({ pressed }) => ({
                  minHeight: 58,
                  borderRadius: radius.pill,
                  backgroundColor:
                    eventSubmitting || !selectedEventId || (!String(eventTicketValue || "").trim() && !String(eventRegistrationIdInput || "").trim())
                      ? withAlpha(palette.primary, 0.42)
                      : pressed
                      ? withAlpha(palette.primary, 0.82)
                      : palette.primary,
                  flexDirection: "row",
                  alignItems: "center",
                  justifyContent: "space-between",
                  paddingHorizontal: spacing.lg,
                })}
              >
                <Text style={{ color: palette.onPrimary, fontSize: 17, fontWeight: "900" }}>
                  {eventSubmitting ? "Checking in" : "Check in ticket"}
                </Text>
                <Ionicons name="arrow-forward" size={18} color={palette.onPrimary} />
              </Pressable>
            </View>

            <View style={kioskLandscape ? { width: 330, gap: spacing.md } : { gap: spacing.md }}>
              <View style={{ borderRadius: 34, backgroundColor: palette.text, padding: spacing.lg, gap: spacing.sm }}>
                <Text style={{ color: withAlpha(palette.background, 0.62), fontSize: 10, fontWeight: "900", letterSpacing: 1.7 }}>
                  EVENT STATUS
                </Text>
                <Text style={{ color: palette.background, fontSize: 28, fontWeight: "900" }}>
                  {selectedEvent?.title || "No event"}
                </Text>
                <Text style={{ color: withAlpha(palette.background, 0.66), fontSize: typography.small }}>
                  {selectedEvent ? formatDateTimeLabel(selectedEvent?.startsAt) : "Select an event to begin."}
                </Text>
                {selectedEvent ? (
                  <Text style={{ color: palette.primary, fontSize: 22, fontWeight: "900", marginTop: spacing.sm }}>
                    {Number(selectedEvent?.totalRegistrationCount || selectedEvent?.registrationsCount || 0)} registrations
                  </Text>
                ) : null}
              </View>

              {eventCheckInResult?.ticket ? (
                <View style={{ paddingHorizontal: spacing.sm, paddingVertical: spacing.md, gap: spacing.sm }}>
                  <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.6 }}>CONFIRMED</Text>
                  <Text style={{ color: palette.text, fontSize: 20, fontWeight: "900" }}>Attendee confirmed</Text>
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>
                    Code: {eventCheckInResult?.ticket?.ticketCode || "-"}
                  </Text>
                  <Text style={{ color: palette.muted, fontSize: typography.small }}>
                    {formatDateTimeLabel(eventCheckInResult?.ticket?.checkedInAt || eventCheckInResult?.registration?.checkedInAt)}
                  </Text>
                </View>
              ) : null}
            </View>
          </View>

          <Modal transparent animationType="slide" visible={eventScannerVisible} onRequestClose={onCloseEventScanner}>
            <View style={styles.modalBackdrop}>
              <Card style={{ width: "100%", maxWidth: 560, gap: spacing.md }}>
                <SectionTitle title="Scan event ticket QR" />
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

      {operationsView !== "overview" && activeMode === "events" && !kioskMode ? (
        <>
          <Card style={{ gap: spacing.md }}>
            <SectionTitle title="Event desk" />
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
              placeholder="Registration ID"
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
                <SectionTitle title="Scan event ticket QR" />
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

      {operationsView !== "overview" && activeMode === "children" ? (
        <>
          {(childrenProfiledFlowActive || childrenWalkInFlowActive) ? (
            <Card style={{ gap: spacing.md }}>
              <SectionTitle
                title={childrenProfiledFlowActive ? "Profiled child" : "Walk-in child"}
                subtitle={
                  childrenProfiledFlowActive
                    ? "Find a child profile, then check in."
                    : "Add a new child or reuse a recent walk-in."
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
                {pickupResult ? (
                  <View
                    style={{
                      borderWidth: 1,
                      borderColor: withAlpha(palette.primary, 0.52),
                      borderRadius: radius.lg,
                      backgroundColor: palette.focus,
                      padding: spacing.md,
                      gap: spacing.xs,
                    }}
                  >
                    <Text style={{ color: palette.primary, fontSize: 28, fontWeight: "900" }}>
                      ✓ Picked up: {pickupResult?.childName || "Child"}
                    </Text>
                    <Text style={{ color: palette.muted, fontSize: typography.small }}>
                      {formatDateTimeLabel(pickupResult?.pickedUpAt)}
                    </Text>
                    {pickupResult?.pickedUpParentName ? (
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>
                        Collected by: {pickupResult.pickedUpParentName}
                      </Text>
                    ) : null}
                  </View>
                ) : null}
                <View style={kioskLandscape ? { flexDirection: "row", gap: spacing.sm } : { gap: spacing.sm }}>
                  <View style={{ flex: 1 }}>
                    <PrimaryButton
                      label={pickupScannerBusy ? "Opening camera..." : "Scan pickup QR"}
                      variant="secondary"
                      onPress={() => {
                        void onOpenPickupScanner();
                      }}
                      disabled={pickupScannerBusy || childrenSubmitting}
                    />
                  </View>
                  <View style={{ flex: 1 }}>
                    <TextField
                      label="Manual code"
                      value={pickupManualCode}
                      onChangeText={(value) => setPickupManualCode(String(value || "").toUpperCase())}
                      placeholder="B7K9XQ2M4PRA"
                      autoCapitalize="characters"
                    />
                  </View>
                  <View style={{ flex: 1, justifyContent: "flex-end" }}>
                    <PrimaryButton
                      label={childrenSubmitting ? "Verifying..." : "Verify code"}
                      onPress={() => {
                        void submitPickupToken(pickupManualCode);
                      }}
                      disabled={childrenSubmitting || !String(pickupManualCode || "").trim()}
                    />
                  </View>
                </View>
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
                          <View style={{ gap: 2 }}>
                            <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                              Picked up: {formatDateTimeLabel(row?.checkedOutAt)}
                            </Text>
                            {row?.pickedUpParentName ? (
                              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                                Collected by: {row.pickedUpParentName}
                              </Text>
                            ) : null}
                          </View>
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
                <EmptyStateCard icon="child" title="No children check-ins yet" />
              )}
            </Card>
          ) : null}

          <Card style={{ gap: spacing.md }}>
            <SectionTitle title="Kids desk" />
            <ChoicePillRow
              options={[
                { value: "checkin", label: "Check in" },
                { value: "pickup", label: "Pickup" },
              ]}
              value={childrenSurfaceValue}
              onChange={(next) => {
                setChildrenDeskFlow(next === "pickup" ? "PICKUP" : "PROFILED");
                setError("");
                setFeedback("");
                setPickupResult(null);
                if (next === "checkin") {
                  setSelectedHouseholdChildId("");
                  setWalkInChildName("");
                  setWalkInGuardianName("");
                  setWalkInGuardianPhone("");
                  void onFindChildrenHousehold("HOUSEHOLD");
                }
              }}
            />
            <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
              {[
                {
                  key: "PROFILED",
                  label: "Profiled child",
                  meta: "Check in a child with an existing profile.",
                },
                {
                  key: "WALK_IN",
                  label: "Walk-in child",
                  meta: "Add a child by name only.",
                },
                {
                  key: "PICKUP",
                  label: "Pickup",
                  meta: "View and check out children.",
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

          <Card style={{ gap: spacing.md }}>
            <SectionTitle title="Select kids service" />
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
              <EmptyStateCard icon="church" title="No active services" />
            )}
          </Card>
        </>
      ) : null}

      {operationsView !== "overview" && activeMode === "register" && kioskMode ? (
        <View style={kioskLandscape ? { flexDirection: "row", gap: spacing.md, alignItems: "flex-start" } : { gap: spacing.md }}>
          <View style={kioskLandscape ? { flex: 1, minWidth: 0, padding: spacing.lg, gap: spacing.lg } : { padding: spacing.md, gap: spacing.lg }}>
            <View>
              <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.7 }}>REGISTER</Text>
              <Text style={{ color: palette.text, fontSize: kioskLandscape ? 30 : 24, fontWeight: "900", letterSpacing: -0.7, marginTop: 2 }}>
                New person
              </Text>
            </View>

            <View style={{ gap: spacing.sm }}>
              <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.5 }}>ACCOUNT</Text>
              <View style={kioskLandscape ? { flexDirection: "row", gap: spacing.sm } : { gap: spacing.sm }}>
                <View style={{ flex: 1 }}>
                  <TextField label="Full name" value={registerFullName} onChangeText={setRegisterFullName} placeholder="Thabo Mkhize" autoCapitalize="words" />
                </View>
                <View style={{ flex: 1 }}>
                  <TextField label="Date of birth" value={registerDateOfBirth} onChangeText={setRegisterDateOfBirth} placeholder="DD-MM-YYYY" keyboardType="numbers-and-punctuation" />
                </View>
              </View>
              <View style={kioskLandscape ? { flexDirection: "row", gap: spacing.sm } : { gap: spacing.sm }}>
                <View style={{ flex: 1 }}>
                  <TextField label="Phone" value={registerPhone} onChangeText={setRegisterPhone} placeholder="063 000 0000" keyboardType="phone-pad" />
                </View>
                <View style={{ flex: 1 }}>
                  <TextField label="Email" value={registerEmail} onChangeText={setRegisterEmail} placeholder="thabo@gmail.com" autoCapitalize="none" keyboardType="email-address" />
                </View>
              </View>
            </View>

            <View style={{ gap: spacing.sm }}>
              <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.5 }}>ADDRESS</Text>
              <TextField label="Address line 1" value={registerAddressLine1} onChangeText={setRegisterAddressLine1} placeholder="Street address" autoCapitalize="words" />
              <View style={kioskLandscape ? { flexDirection: "row", gap: spacing.sm } : { gap: spacing.sm }}>
                <View style={{ flex: 1 }}>
                  <TextField label="Suburb" value={registerSuburb} onChangeText={setRegisterSuburb} placeholder="Suburb" autoCapitalize="words" />
                </View>
                <View style={{ flex: 1 }}>
                  <TextField label="City" value={registerCity} onChangeText={setRegisterCity} placeholder="City" autoCapitalize="words" />
                </View>
              </View>
              <View style={kioskLandscape ? { flexDirection: "row", gap: spacing.sm } : { gap: spacing.sm }}>
                <View style={{ flex: 1 }}>
                  <TextField label="Province" value={registerProvince} onChangeText={setRegisterProvince} placeholder="Province" autoCapitalize="words" />
                </View>
                <View style={{ flex: 1 }}>
                  <TextField label="Country" value={registerCountry} onChangeText={setRegisterCountry} placeholder="South Africa" autoCapitalize="words" />
                </View>
              </View>
            </View>
          </View>

          <View style={kioskLandscape ? { width: 360, padding: spacing.lg, gap: spacing.lg } : { padding: spacing.md, gap: spacing.lg }}>
            <View
              style={{
                borderRadius: radius.lg,
                backgroundColor: palette.focus,
                borderWidth: 1,
                borderColor: palette.border,
                padding: spacing.lg,
                gap: spacing.sm,
              }}
            >
              <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.7 }}>
                PROFILE
              </Text>
              <Text style={{ color: palette.text, fontSize: 28, fontWeight: "900" }}>
                {registerFullName || "New member"}
              </Text>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                {registerPhone || registerEmail || "Phone or email required"}
              </Text>
            </View>

            <View style={{ gap: spacing.sm }}>
              <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.5 }}>EMERGENCY</Text>
              <TextField label="Contact name" value={registerEmergencyContactName} onChangeText={setRegisterEmergencyContactName} placeholder="Nomusa Dlamini" autoCapitalize="words" />
              <TextField label="Contact phone" value={registerEmergencyContactPhone} onChangeText={setRegisterEmergencyContactPhone} placeholder="0712345678" keyboardType="phone-pad" />
              <TextField label="Relationship" value={registerEmergencyContactRelation} onChangeText={setRegisterEmergencyContactRelation} placeholder="Sister" autoCapitalize="words" />
              <TextField label="Occupation" value={registerOccupation} onChangeText={setRegisterOccupation} placeholder="Teacher" autoCapitalize="words" />
            </View>

            <View style={{ gap: spacing.xs }}>
              <Text style={{ color: palette.muted, fontSize: 10, fontWeight: "900", letterSpacing: 1.5 }}>BAPTISM</Text>
              <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.lg }}>
                {BAPTISM_STATUS_OPTIONS.map((option) => {
                  const value = typeof option === "string" ? option : option.value;
                  const label = typeof option === "string" ? option : option.label;
                  const normalized = normalizeBaptismStatus(value, "UNKNOWN");
                  const active = registerBaptismStatus === normalized;
                  return (
                    <Pressable
                      key={String(value)}
                      onPress={() => setRegisterBaptismStatus(normalized)}
                      style={({ pressed }) => ({
                        paddingVertical: spacing.xs,
                        borderBottomWidth: 2,
                        borderBottomColor: active ? palette.primary : "transparent",
                        opacity: pressed ? 0.72 : 1,
                      })}
                    >
                      <Text style={{ color: active ? palette.text : palette.muted, fontSize: 13, fontWeight: "900" }}>{label}</Text>
                    </Pressable>
                  );
                })}
              </View>
            </View>

            <Pressable
              onPress={onRegisterDeskMember}
              disabled={
                registerSubmitting ||
                !String(registerFullName || "").trim() ||
                !normalizeBirthDateInput(registerDateOfBirth) ||
                !String(registerCountry || "").trim() ||
                !String(registerEmergencyContactName || "").trim() ||
                !String(registerEmergencyContactPhone || "").trim() ||
                !String(registerEmergencyContactRelation || "").trim() ||
                !String(registerOccupation || "").trim() ||
                (!String(registerPhone || "").trim() && !String(registerEmail || "").trim())
              }
              style={({ pressed }) => ({
                minHeight: 58,
                borderRadius: radius.pill,
                backgroundColor:
                  registerSubmitting ||
                  !String(registerFullName || "").trim() ||
                  !normalizeBirthDateInput(registerDateOfBirth) ||
                  !String(registerCountry || "").trim() ||
                  !String(registerEmergencyContactName || "").trim() ||
                  !String(registerEmergencyContactPhone || "").trim() ||
                  !String(registerEmergencyContactRelation || "").trim() ||
                  !String(registerOccupation || "").trim() ||
                  (!String(registerPhone || "").trim() && !String(registerEmail || "").trim())
                    ? withAlpha(palette.primary, 0.42)
                    : pressed
                    ? withAlpha(palette.primary, 0.82)
                    : palette.primary,
                flexDirection: "row",
                alignItems: "center",
                justifyContent: "space-between",
                paddingHorizontal: spacing.lg,
              })}
            >
              <Text style={{ color: palette.onPrimary, fontSize: 17, fontWeight: "900" }}>
                {registerSubmitting ? "Saving" : "Save profile"}
              </Text>
              <Ionicons name="arrow-forward" size={18} color={palette.onPrimary} />
            </Pressable>
          </View>
        </View>
      ) : null}

      {operationsView !== "overview" && activeMode === "register" && !kioskMode ? (
        <Card style={{ gap: spacing.md }}>
          <SectionTitle title="Registration desk" />
          <TextField
            label="Full name"
            value={registerFullName}
            onChangeText={setRegisterFullName}
            placeholder="Thabo Mkhize"
            autoCapitalize="words"
          />
          <TextField
            label="Phone"
            value={registerPhone}
            onChangeText={setRegisterPhone}
            placeholder="063 000 0000"
            keyboardType="phone-pad"
          />
          <TextField
            label="Email"
            value={registerEmail}
            onChangeText={setRegisterEmail}
            placeholder="thabo@gmail.com"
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
          <TextField
            label="Address line 1"
            value={registerAddressLine1}
            onChangeText={setRegisterAddressLine1}
            placeholder="Street address"
            autoCapitalize="words"
          />
          <TextField
            label="Suburb"
            value={registerSuburb}
            onChangeText={setRegisterSuburb}
            placeholder="Suburb"
            autoCapitalize="words"
          />
          <TextField
            label="City"
            value={registerCity}
            onChangeText={setRegisterCity}
            placeholder="City"
            autoCapitalize="words"
          />
          <TextField
            label="Province"
            value={registerProvince}
            onChangeText={setRegisterProvince}
            placeholder="Province"
            autoCapitalize="words"
          />
          <TextField
            label="Postal code"
            value={registerPostalCode}
            onChangeText={setRegisterPostalCode}
            placeholder="Postal code"
            keyboardType="numbers-and-punctuation"
          />
          <TextField
            label="Country (required)"
            value={registerCountry}
            onChangeText={setRegisterCountry}
            placeholder="e.g. South Africa"
            autoCapitalize="words"
          />
          <TextField
            label="Emergency contact name (required)"
            value={registerEmergencyContactName}
            onChangeText={setRegisterEmergencyContactName}
            placeholder="e.g. Nomusa Dlamini"
            autoCapitalize="words"
          />
          <TextField
            label="Emergency contact phone (required)"
            value={registerEmergencyContactPhone}
            onChangeText={setRegisterEmergencyContactPhone}
            placeholder="e.g. 0712345678"
            keyboardType="phone-pad"
          />
          <TextField
            label="Emergency contact relationship (required)"
            value={registerEmergencyContactRelation}
            onChangeText={setRegisterEmergencyContactRelation}
            placeholder="e.g. Sister"
            autoCapitalize="words"
          />
          <TextField
            label="WhatsApp number"
            value={registerWhatsappNumber}
            onChangeText={setRegisterWhatsappNumber}
            placeholder="Defaults to mobile number if empty"
            keyboardType="phone-pad"
          />
          <TextField
            label="Alternate phone"
            value={registerAlternatePhone}
            onChangeText={setRegisterAlternatePhone}
            placeholder="Optional"
            keyboardType="phone-pad"
          />
          <TextField
            label="Occupation (required)"
            value={registerOccupation}
            onChangeText={setRegisterOccupation}
            placeholder="e.g. Teacher"
            autoCapitalize="words"
          />
          <View style={{ gap: spacing.xs }}>
            <Text style={{ color: palette.muted, fontSize: typography.small, fontWeight: "700" }}>
              Have you been baptized?
            </Text>
            <ChoicePillRow
              options={BAPTISM_STATUS_OPTIONS}
              value={registerBaptismStatus}
              onChange={(next) => setRegisterBaptismStatus(normalizeBaptismStatus(next, "UNKNOWN"))}
            />
          </View>
          <PrimaryButton
            label={registerSubmitting ? "Saving..." : "Save member profile"}
            onPress={onRegisterDeskMember}
            disabled={
              registerSubmitting ||
              !String(registerFullName || "").trim() ||
              !normalizeBirthDateInput(registerDateOfBirth) ||
              !String(registerCountry || "").trim() ||
              !String(registerEmergencyContactName || "").trim() ||
              !String(registerEmergencyContactPhone || "").trim() ||
              !String(registerEmergencyContactRelation || "").trim() ||
              !String(registerOccupation || "").trim() ||
              (!String(registerPhone || "").trim() && !String(registerEmail || "").trim())
            }
          />
        </Card>
      ) : null}

      {operationsView !== "overview" && loading ? (
        <LoadingCards count={2} />
      ) : operationsView !== "overview" && activeMode === "members" && canMemberLive && !kioskMode && liveRows.length ? (
        <View style={{ gap: spacing.sm }}>
          {liveRows.map((row, index) => (
            <Card key={row.id} style={{ gap: spacing.xs }}>
              <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>
                {formatChurchLifeMemberLabel(row, "Member")}
              </Text>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                {row?.memberId || "No member ID"} • {String(row?.method || "USHER").toUpperCase()}
              </Text>
              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                Checked in: {formatDateTimeLabel(row?.checkedInAt)}
              </Text>
              {row?.notes ? <Text style={{ color: palette.muted, fontSize: typography.small }}>{row.notes}</Text> : null}
            </Card>
          ))}
        </View>
      ) : operationsView !== "overview" && activeMode === "members" && canMemberLive && !kioskMode ? (
        <EmptyStateCard icon="check" title="No check-ins yet" />
      ) : null}

      <Modal transparent animationType="slide" visible={pickupScannerVisible} onRequestClose={onClosePickupScanner}>
        <View style={styles.modalBackdrop}>
          <Card style={{ width: "100%", maxWidth: 560, gap: spacing.md }}>
            <SectionTitle title="Scan pickup QR" subtitle="Scan the QR code shown in the parent app or on the printed label." />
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
                  onBarcodeScanned={pickupScannerLocked ? undefined : onPickupQrScanned}
                  onBarCodeScanned={pickupScannerLocked ? undefined : onPickupQrScanned}
                />
              </View>
            ) : (
              <Body muted>Camera scanner unavailable in this build. Update the app to the latest version.</Body>
            )}
            <PrimaryButton label="Close scanner" variant="ghost" onPress={onClosePickupScanner} />
          </Card>
        </View>
      </Modal>

      <Modal
        transparent
        animationType="fade"
        visible={!!pickupCodeModal}
        onRequestClose={() => setPickupCodeModal(null)}
      >
        <View style={styles.modalBackdrop}>
          <Card style={{ width: "100%", maxWidth: 460, gap: spacing.md, alignItems: "center" }}>
            <SectionTitle
              title="Give parent this pickup code"
              subtitle={pickupCodeModal?.childName || "Child checked in"}
            />
            {pickupCodeModal?.qrPayload ? (
              <View
                style={{
                  padding: spacing.md,
                  borderRadius: radius.lg,
                  borderWidth: 1,
                  borderColor: palette.border,
                  backgroundColor: "#ffffff",
                }}
              >
                <QRCode value={pickupCodeModal.qrPayload} size={190} />
              </View>
            ) : null}
            <Text style={{ color: palette.text, fontSize: 30, fontWeight: "900", letterSpacing: 2 }}>
              {pickupCodeModal?.token || ""}
            </Text>
            <Text style={{ color: palette.muted, fontSize: typography.body, textAlign: "center" }}>
              Parent can show this QR or code to the kids desk volunteer at pickup.
            </Text>
            <PrimaryButton label="Done" onPress={() => setPickupCodeModal(null)} />
          </Card>
        </View>
      </Modal>

      {operationsView === "overview" ? <ErrorBanner message={error} /> : null}
    </Screen>
  );
}

function AdminQrScreen({ navigation }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { profile } = useContext(AuthContext);
  const [funds, setFunds] = useState([]);
  const [selectedFundId, setSelectedFundId] = useState("");
  const [amount, setAmount] = useState("");
  const [qrMode, setQrMode] = useState("fund");
  const [qrValue, setQrValue] = useState("");
  const [qrPayload, setQrPayload] = useState(null);
  const [deepLink, setDeepLink] = useState("");
  const [webLink, setWebLink] = useState("");
  const [terminalResult, setTerminalResult] = useState(null);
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
      setError(e?.message || "We could not load funds right now. Please try again.");
    } finally {
      setLoading(false);
    }
  }, [isAdmin, selectedFundId]);

  useEffect(() => {
    if (!profile) {
      navigation.replace("Login");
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
      setTerminalResult(null);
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

  const onGenerateTerminal = async () => {
    try {
      setGenerating(true);
      setError("");
      if (!selectedFundId) throw new Error("Select a fund");
      const amountValue = Number(amount || 0);
      if (!Number.isFinite(amountValue) || amountValue < MINIMUM_GIFT_AMOUNT) {
        throw new Error(`Enter an amount of at least R${MINIMUM_GIFT_AMOUNT}.`);
      }
      setQrValue("");
      setQrPayload(null);
      setDeepLink("");
      setWebLink("");
      const res = await createGivingLink({
        fundId: selectedFundId,
        amountType: "FIXED",
        amountFixed: amountValue,
        expiresInHours: 2,
        maxUses: 1,
        message: "Virtual terminal payment",
      });
      const shareUrl = normalizePublicGivingLink(res?.data?.shareUrl || "");
      if (!shareUrl) throw new Error("Checkout link missing");
      setTerminalResult({
        shareUrl,
        givingLink: res?.data?.givingLink || null,
        fund: res?.data?.fund || selectedFund,
        amount: amountValue,
      });
    } catch (e) {
      setError(e?.message || "Could not create terminal checkout");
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
    const message = terminalResult?.shareUrl || webLink || deepLink || qrValue;
    if (!message) return;
    await Share.share({ title: qrMode === "terminal" ? "Churpay terminal payment" : "Churpay QR", message });
  };

  const openTerminalLink = async () => {
    const url = terminalResult?.shareUrl || "";
    if (!url) return;
    await Linking.openURL(url);
  };

  return (
    <Screen
    >
      <BrandHeader />
      <TopHeroHeader
        tone="admin"
        badge="Admin Workspace"
        title="QR Codes"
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

      <View style={{ flexDirection: "row", gap: spacing.sm }}>
        {[
          { key: "fund", label: "Reusable fund QR", meta: "For posters and giving stations" },
          { key: "terminal", label: "Virtual terminal", meta: "One payment, expires fast" },
        ].map((option) => {
          const active = qrMode === option.key;
          return (
            <Pressable
              key={option.key}
              onPress={() => {
                setQrMode(option.key);
                setError("");
              }}
              style={({ pressed }) => ({
                flex: 1,
                borderRadius: radius.lg,
                borderWidth: 1,
                borderColor: active ? palette.primary : palette.border,
                backgroundColor: active ? palette.focus : palette.card,
                padding: spacing.md,
                gap: 4,
                opacity: pressed ? 0.78 : 1,
              })}
            >
              <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.small }}>{option.label}</Text>
              <Text style={{ color: palette.muted, fontSize: 11, lineHeight: 15 }}>{option.meta}</Text>
            </Pressable>
          );
        })}
      </View>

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
                <Text style={{ color: selectedFundId === f.id ? palette.onPrimary : palette.text, fontWeight: "600" }}>
                  {f.name}
                </Text>
              </Pressable>
            ))}
          </ScrollView>
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>
            2. {qrMode === "terminal" ? "Payment amount" : "Optional amount"}
          </Text>
          <TextField
            label={qrMode === "terminal" ? "Amount" : "Preset amount (optional)"}
            value={amount}
            onChangeText={setAmount}
            keyboardType="decimal-pad"
            placeholder="10.00"
          />
          <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>3. Generate</Text>
          <PrimaryButton
            label={generating ? "Generating..." : qrMode === "terminal" ? "Create terminal checkout" : "Generate QR"}
            onPress={qrMode === "terminal" ? onGenerateTerminal : onGenerate}
            disabled={generating || !selectedFundId}
          />
        </Card>
      )}

      {terminalResult?.shareUrl ? (
        <Card style={{ alignItems: "center", gap: spacing.md }}>
          <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "700" }}>Virtual terminal</Text>
          <Text style={{ color: palette.muted, textAlign: "center" }}>
            One-use Paystack checkout for {selectedFund?.name || "selected fund"} · {money(terminalResult.amount || amount || 0)}
          </Text>
          <View style={{ padding: spacing.md, backgroundColor: "#fff", borderRadius: 16 }}>
            <QRCode value={terminalResult.shareUrl} size={200} />
          </View>
          <View style={{ width: "100%", gap: spacing.xs }}>
            <PrimaryButton label="Open checkout" variant="secondary" onPress={openTerminalLink} />
            <PrimaryButton label="Share terminal link" variant="ghost" onPress={shareLink} />
            <PrimaryButton label="Copy terminal link" variant="ghost" onPress={() => copyValue("Terminal link", terminalResult.shareUrl)} />
          </View>
          <Text style={{ color: palette.muted, fontSize: typography.small }} numberOfLines={2}>
            {terminalResult.shareUrl}
          </Text>
        </Card>
      ) : null}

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
            <PrimaryButton label="Copy QR data" variant="ghost" onPress={() => copyValue("QR data", JSON.stringify(qrPayload || {}))} />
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
        <EmptyStateCard icon="phone" title="No active funds" />
      ) : null}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function AdminTransactionsScreen({ navigation }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { profile } = useContext(AuthContext);
  const [txns, setTxns] = useState([]);
  const [funds, setFunds] = useState([]);
  const [fundId, setFundId] = useState("");
  const [channel, setChannel] = useState("");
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
  const [rejectCashTxn, setRejectCashTxn] = useState(null);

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
          channel: channel || undefined,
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
  }, [channel, fundId, fromDate, isAdmin, toDate]);

  const reconciliation = useMemo(() => {
    const paidStatuses = new Set(["PAID", "CONFIRMED", "COMPLETED"]);
    const paystackRows = txns.filter((txn) => String(txn?.provider || "").trim().toLowerCase() === "paystack");
    const paidRows = txns.filter((txn) => paidStatuses.has(String(txn?.status || "").trim().toUpperCase()));
    const pendingRows = txns.filter((txn) => !paidStatuses.has(String(txn?.status || "").trim().toUpperCase()));
    const paystackPaidRows = paystackRows.filter((txn) => paidStatuses.has(String(txn?.status || "").trim().toUpperCase()));
    const sum = (rows, key, fallbackKey) =>
      roundCurrency(rows.reduce((total, row) => total + Number(row?.[key] ?? row?.[fallbackKey] ?? 0), 0));
    return {
      paystackCount: paystackRows.length,
      paystackPaidAmount: sum(paystackPaidRows, "amountGross", "amount"),
      pendingCount: pendingRows.length,
      pendingAmount: sum(pendingRows, "amountGross", "amount"),
      churpayFees: sum(paidRows, "platformFeeAmount"),
      providerFees: sum(paidRows, "payfastFeeAmount"),
      churchNet: sum(paidRows, "churchNetAmount", "amount"),
    };
  }, [txns]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadData();
    setRefreshing(false);
  }, [loadData]);

  useEffect(() => {
    if (!profile) {
      navigation.replace("Login");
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
        channel: channel || undefined,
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
      Alert.alert("Record not found", "Could not find this record. Refresh and try again.");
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
    if (!selectedTxn) return;
    setRejectCashNote("");
    setRejectCashTxn(selectedTxn);
    setSelectedTxn(null);
    setRejectCashOpen(true);
  };

  const closeSelectedTxn = () => {
    setSelectedTxn(null);
  };

  const closeRejectCash = () => {
    setRejectCashOpen(false);
    setRejectCashTxn(null);
    setRejectCashNote("");
  };

  const onRejectCash = async () => {
    const targetTxn = rejectCashTxn || selectedTxn || null;
    if (!targetTxn) return;
    const paymentIntentId = targetTxn.paymentIntentId || targetTxn.payment_intent_id || null;
    const note = String(rejectCashNote || "").trim();
    if (!paymentIntentId) {
      Alert.alert("Record not found", "Could not find this record. Refresh and try again.");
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
      setRejectCashTxn(null);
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
        <PrimaryButton label={exporting ? "Exporting..." : "Export CSV (share)"} variant="secondary" onPress={onExportCsv} disabled={exporting} />
      }
    >
      <BrandHeader />
      <TopHeroHeader
        tone="admin"
        badge="Admin Workspace"
        title="Transactions"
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

      <Card style={{ gap: spacing.md }}>
        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}>
          <View style={{ flex: 1 }}>
            <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>Paystack reconciliation</Text>
            <Text style={{ color: palette.muted, fontSize: typography.small, lineHeight: 18 }}>
              Current filtered view, including pending setup and confirmed gifts.
            </Text>
          </View>
          <StatusChip label={`${reconciliation.paystackCount} Paystack`} active={reconciliation.paystackCount > 0} />
        </View>
        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
          {[
            ["Paystack paid", money(reconciliation.paystackPaidAmount)],
            ["Pending", `${reconciliation.pendingCount} · ${money(reconciliation.pendingAmount)}`],
            ["ChurPay fees", money(reconciliation.churpayFees)],
            ["Provider fees", money(reconciliation.providerFees)],
            ["Church net", money(reconciliation.churchNet)],
          ].map(([label, value]) => (
            <View
              key={label}
              style={{
                flexBasis: "48%",
                flexGrow: 1,
                borderRadius: radius.md,
                backgroundColor: palette.focus,
                padding: spacing.md,
                gap: 4,
              }}
            >
              <Text style={{ color: palette.muted, fontSize: typography.small }}>{label}</Text>
              <Text style={{ color: palette.text, fontWeight: "800" }}>{value}</Text>
            </View>
          ))}
        </View>
      </Card>

      <Card style={{ gap: spacing.sm }}>
        <Text style={{ color: palette.text, fontWeight: "700", fontSize: typography.h2 }}>Quick filters</Text>
        <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.xs }}>
          <QuickAmountChip label="Today" active={hasQuickRange(1)} onPress={() => applyQuickRange(1)} />
          <QuickAmountChip label="7 days" active={hasQuickRange(7)} onPress={() => applyQuickRange(7)} />
          <QuickAmountChip label="30 days" active={hasQuickRange(30)} onPress={() => applyQuickRange(30)} />
        </ScrollView>
        <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.xs }}>
          {[
            { key: "", label: "All methods" },
            { key: "paystack", label: "Paystack" },
            { key: "cash", label: "Cash" },
          ].map((option) => (
            <Pressable
              key={option.label}
              onPress={() => setChannel(option.key)}
              style={{
                paddingVertical: spacing.xs,
                paddingHorizontal: spacing.md,
                borderRadius: 999,
                backgroundColor: channel === option.key ? palette.primary : palette.focus,
              }}
            >
              <Text style={{ color: channel === option.key ? palette.onPrimary : palette.text, fontWeight: "600" }}>{option.label}</Text>
            </Pressable>
          ))}
        </ScrollView>
        <TextField label="From date" value={fromDate} onChangeText={setFromDate} placeholder="2026-02-01" />
        <TextField label="To date" value={toDate} onChangeText={setToDate} placeholder="2026-02-29" />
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
            <Text style={{ color: fundId ? palette.text : palette.onPrimary, fontWeight: "600" }}>All funds</Text>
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
              <Text style={{ color: fundId === f.id ? palette.onPrimary : palette.text, fontWeight: "600" }}>{f.name}</Text>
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
                  {String(t.provider || t.channel || "app").toUpperCase()} • {formatDateTimeLabel(t.createdAt)}
                </Text>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>
                  Gross {money(t.amountGross || t.amount)} • Net {money(t.churchNetAmount || t.amount)}
                </Text>
                <Text style={{ color: palette.muted, fontSize: typography.small }}>{t.reference}</Text>
              </Card>
            </Pressable>
          ))}
          {txns.length === 0 ? (
            <EmptyStateCard icon="inbox" title="No transactions found" actionLabel="Clear fund filter" onAction={() => setFundId("")} />
          ) : null}
        </ScrollView>
      )}
      <ErrorBanner message={error} />

      {selectedTxn ? (
      <Modal transparent animationType="fade" visible onRequestClose={closeSelectedTxn}>
        <View style={styles.modalBackdrop}>
          <Pressable style={StyleSheet.absoluteFill} onPress={closeSelectedTxn} />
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
            <Body>Created: {formatDateTimeLabel(selectedTxn?.createdAt)}</Body>
            <Body>Reference: {selectedTxn?.reference || "-"}</Body>
            <Card style={{ gap: spacing.xs, backgroundColor: palette.focus, borderColor: palette.border }}>
              <Body muted>Reconciliation</Body>
              <Body>Gross charged: {money(selectedTxn?.amountGross || selectedTxn?.amount || 0)}</Body>
              <Body>Donation amount: {money(selectedTxn?.amount || 0)}</Body>
              <Body>ChurPay fee: {money(selectedTxn?.platformFeeAmount || 0)}</Body>
              <Body>Provider fee: {money(selectedTxn?.payfastFeeAmount || 0)}</Body>
              <Body>Church net: {money(selectedTxn?.churchNetAmount || selectedTxn?.amount || 0)}</Body>
              {selectedTxn?.providerPaymentId ? <Body>Provider payment ID: {selectedTxn.providerPaymentId}</Body> : null}
              {selectedTxn?.paymentIntentId ? <Body>Payment intent: {selectedTxn.paymentIntentId}</Body> : null}
            </Card>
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
                <Pressable
                  onPress={closeSelectedTxn}
                  style={({ pressed }) => ({
                    alignSelf: "center",
                    width: 32,
                    height: 32,
                    borderRadius: 8,
                    alignItems: "center",
                    justifyContent: "center",
                    backgroundColor: pressed ? palette.border : "transparent",
                  })}
                >
                  <Text style={{ color: palette.muted, fontSize: 18, lineHeight: 20 }}>✕</Text>
                </Pressable>
              </View>
            </View>
          </Card>
        </View>
      </Modal>
      ) : null}

      {rejectCashOpen ? (
      <Modal transparent animationType="fade" visible onRequestClose={closeRejectCash}>
        <View style={styles.modalBackdrop}>
          <Pressable style={StyleSheet.absoluteFill} onPress={cashActionLoading ? undefined : closeRejectCash} />
          <Card style={{ gap: spacing.md, width: "92%" }}>
            <Text style={{ color: palette.text, fontSize: typography.h2, fontWeight: "700" }}>Reject cash record</Text>
            {rejectCashTxn ? (
              <Body muted>
                {money(rejectCashTxn?.amount)} • {rejectCashTxn?.fundName || rejectCashTxn?.fundCode || "Fund"}
              </Body>
            ) : null}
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
                <PrimaryButton
                  label="Cancel"
                  variant="ghost"
                  onPress={closeRejectCash}
                  disabled={cashActionLoading}
                />
              </View>
            </View>
          </Card>
        </View>
      </Modal>
      ) : null}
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
  const { palette, spacing, typography, scheme } = useTheme();
  const { token, profile, booting, logout } = useContext(AuthContext);
  const sessionToken = token || getToken();
  const navigationRef = useRef(null);
  const pendingGiveLinkRef = useRef(null);
  const pendingProjectLinkRef = useRef(null);
  const pendingCheckInLinkRef = useRef(null);
  const pendingEventLinkRef = useRef(null);
  const pendingEventTicketLinkRef = useRef(null);
  const handledNotificationResponseRef = useRef("");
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
  const kioskSession = !!sessionToken && isKioskMode(profile);
  const profileCompletionMissing = useMemo(() => getMissingRequiredProfileKeys(profile || {}), [profile]);
  const memberHasChurch = !!(profile?.organizationId || profile?.churchId);
  const requiresGoogleProfileCompletionGate =
    !!sessionToken &&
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
      dark: scheme === "dark",
      colors: {
        ...DefaultTheme.colors,
        background: palette.background,
        card: palette.card,
        text: palette.text,
        border: palette.border,
        primary: palette.primary,
      },
    }),
    [palette, scheme]
  );

  useEffect(() => {
    let cancelled = false;
    if (!sessionToken) {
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
  }, [sessionToken, profile?.id]);

  const initialRoute = sessionToken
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
    : "Login";

  const navKey = sessionToken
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
    : "auth";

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
    sessionToken,
  ]);

  const applyGiveLink = useCallback((payload) => {
    if (!payload || !navigationRef.current) return false;
    if (kioskSession) return false;

    const joinCode = payload.joinCode ? String(payload.joinCode).trim().toUpperCase() : "";
    const fundCode = payload.fundCode ? String(payload.fundCode).trim() : "";
    const amount = payload.amount;

    if (!sessionToken) {
      pendingGiveLinkRef.current = { joinCode, fundCode: fundCode || null, amount: amount || null };
      navigationRef.current.navigate("Login");
      return true;
    }

    if (joinCode) {
      pendingGiveLinkRef.current = null;
      navigationRef.current.navigate("MemberTabs", {
        screen: "Give",
        params: {
          givingMode: "EXTERNAL",
          joinCode: joinCode || undefined,
          fundCode: fundCode || undefined,
          amount: amount || undefined,
        },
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
  }, [kioskSession, profile?.organizationId || profile?.churchId, sessionToken]);

  const applyProjectLink = useCallback((payload) => {
    if (!payload || !navigationRef.current) return false;
    if (kioskSession) return false;

    const joinCode = payload.joinCode ? String(payload.joinCode).trim().toUpperCase() : "";
    const fundCode = payload.fundCode ? String(payload.fundCode).trim() : "";
    const projectValue = payload.projectSlug || payload.projectId || payload.project;
    const projectSlug = projectValue ? String(projectValue).trim() : "";
    const amount = payload.amount;

    if (!projectSlug) return false;

    if (!sessionToken) {
      pendingProjectLinkRef.current = {
        joinCode: joinCode || null,
        fundCode: fundCode || null,
        projectSlug,
        amount: amount || null,
      };
      navigationRef.current.navigate("Login");
      return true;
    }

    pendingProjectLinkRef.current = null;
    navigationRef.current.navigate("MemberTabs", {
      screen: "Projects",
      params: {
        joinCode: joinCode || undefined,
        fundCode: fundCode || undefined,
        projectSlug: projectSlug || undefined,
        amount: amount || undefined,
        source: "project_link",
      },
    });
    return true;
  }, [kioskSession, sessionToken]);

  const applyServiceActionLink = useCallback((payload) => {
    if (!payload || !navigationRef.current) return false;
    const serviceId = String(payload.serviceId || "").trim();
    const normalizedAction = normalizeServiceNotificationAction(payload.openAction || payload.action || "checkin");
    if (!UUID_REGEX.test(serviceId)) return false;

    if (!sessionToken) {
      pendingCheckInLinkRef.current = { serviceId, openAction: normalizedAction };
      navigationRef.current.navigate("Login");
      return true;
    }

    if (!(profile?.organizationId || profile?.churchId)) {
      pendingCheckInLinkRef.current = { serviceId, openAction: normalizedAction };
      navigationRef.current.navigate("JoinChurch", { mode: "join" });
      return true;
    }

    pendingCheckInLinkRef.current = null;
    navigationRef.current.navigate("ChurchLife", {
      openAction: normalizedAction,
      serviceId,
      source: normalizedAction === "apologies" ? "service_apology_link" : "service_checkin_link",
    });
    return true;
  }, [profile?.organizationId || profile?.churchId, sessionToken]);

  const applyEventLink = useCallback((payload) => {
    if (!payload || !navigationRef.current) return false;

    const eventId = String(payload.eventId || "").trim();
    if (!UUID_REGEX.test(eventId)) return false;

    if (!sessionToken) {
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
  }, [profile?.organizationId || profile?.churchId, sessionToken]);

  const applyEventTicketLink = useCallback((payload) => {
    if (!payload || !navigationRef.current) return false;

    const ticket = extractEventTicketTokenFromValue(payload.ticket || payload.ticketToken || payload.value || "");
    if (!ticket) return false;

    if (!sessionToken) {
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
  }, [profile, profile?.organizationId || profile?.churchId, profile?.role, sessionToken]);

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

    const isPaymentCallbackLink =
      host.includes("payfast") ||
      host.includes("paystack") ||
      path.includes("/payfast/") ||
      path.includes("/paystack/") ||
      path === "/return" ||
      path === "/cancel";

    if (isPaymentCallbackLink) {
      if (!token) return;

      const paymentIntentId = parsed.searchParams.get("pi");
      const mPaymentId = parsed.searchParams.get("mp");
      const provider = "paystack";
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
            provider,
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
      const checkInAction = String(parsed.searchParams.get("openAction") || parsed.searchParams.get("action") || "checkin").trim().toLowerCase();
      applyServiceActionLink({ serviceId: checkInServiceId, openAction: checkInAction });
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
    const projectSlug = String(
      parsed.searchParams.get("project") ||
        parsed.searchParams.get("projectSlug") ||
        parsed.searchParams.get("projectId") ||
        ""
    ).trim();
    const amountRaw = parsed.searchParams.get("amount");
    const amount = amountRaw ? Number(amountRaw) : null;
    const safeAmount = Number.isFinite(amount) && amount > 0 ? amount : null;

    if (projectSlug) {
      applyProjectLink({
        joinCode: joinCode ? decodeURIComponent(joinCode) : "",
        fundCode: fundCode || null,
        projectSlug,
        amount: safeAmount,
      });
      return;
    }

    applyGiveLink({
      joinCode: joinCode ? decodeURIComponent(joinCode) : "",
      fundCode: fundCode || null,
      amount: safeAmount,
    });
  }, [applyEventLink, applyEventTicketLink, applyGiveLink, applyProjectLink, applyServiceActionLink, token]);

  useEffect(() => {
    const processIncomingUrl = (url) => {
      if (!url) return;
      setTimeout(() => handleIncomingUrl(url), 300);
    };

    Linking.getInitialURL()
      .then((url) => processIncomingUrl(url))
      .catch(() => { /* best-effort: deep link unavailable on this platform/build — app opens normally */ });

    const sub = Linking.addEventListener("url", ({ url }) => processIncomingUrl(url));
    return () => sub.remove();
  }, [handleIncomingUrl]);

  useEffect(() => {
    let cancelled = false;
    let subscription = null;

    const routeNotificationResponse = (response) => {
      const notification = response?.notification;
      const requestId = String(notification?.request?.identifier || response?.actionIdentifier || "").trim();
      const payload = notification?.request?.content?.data || {};
      const serviceId = String(payload?.serviceId || "").trim();
      const actionIdentifier = String(response?.actionIdentifier || "").trim();
      let openAction = String(payload?.openAction || payload?.action || "checkin").trim().toLowerCase();
      if (actionIdentifier === SERVICE_NOTIFICATION_ACTION_CHECKIN) openAction = "checkin";
      if (actionIdentifier === SERVICE_NOTIFICATION_ACTION_APOLOGY) openAction = "apologies";
      if (!UUID_REGEX.test(serviceId)) return false;

      openAction = normalizeServiceNotificationAction(openAction);
      const actionDeepLinks = payload?.actionDeepLinks && typeof payload.actionDeepLinks === "object" && !Array.isArray(payload.actionDeepLinks)
        ? payload.actionDeepLinks
        : {};
      const actionDeepLink = String(actionDeepLinks?.[openAction] || "").trim();
      const dedupeKey = `${requestId}:${serviceId}:${openAction}`;
      if (handledNotificationResponseRef.current === dedupeKey) return true;
      handledNotificationResponseRef.current = dedupeKey;
      if (actionDeepLink) {
        setTimeout(() => handleIncomingUrl(actionDeepLink), 0);
        return true;
      }
      return applyServiceActionLink({ serviceId, openAction });
    };

    (async () => {
      const mods = await loadNotificationModules();
      if (cancelled || !mods?.Notifications) return;
      const { Notifications } = mods;
      await ensureServiceNotificationCategory(Notifications);
      if (typeof Notifications.addNotificationResponseReceivedListener === "function") {
        subscription = Notifications.addNotificationResponseReceivedListener((response) => {
          routeNotificationResponse(response);
        });
      }
      if (typeof Notifications.getLastNotificationResponseAsync === "function") {
        const response = await Notifications.getLastNotificationResponseAsync().catch(() => null);
        if (!cancelled && response) routeNotificationResponse(response);
      }
    })();

    return () => {
      cancelled = true;
      if (subscription?.remove) subscription.remove();
    };
  }, [applyServiceActionLink]);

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
    if (!pendingProjectLinkRef.current) return;
    const t = setTimeout(() => {
      if (pendingProjectLinkRef.current) {
        applyProjectLink(pendingProjectLinkRef.current);
      }
    }, 350);
    return () => clearTimeout(t);
  }, [applyProjectLink, token]);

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
        applyServiceActionLink(pendingCheckInLinkRef.current);
      }
    }, 350);
    return () => clearTimeout(t);
  }, [applyServiceActionLink, profile?.organizationId || profile?.churchId, profile?.role, token]);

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
      style={{ flex: 1, backgroundColor: palette.background }}
      onStartShouldSetResponderCapture={() => {
        recordActivity();
        return false;
      }}
    >
      <StatusBar
        barStyle={scheme === "dark" ? "light-content" : "dark-content"}
        backgroundColor={palette.background}
      />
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
          <Stack.Screen name="MemberTabs" component={MemberTabsNavigator} options={{ animation: GIVING_MODE_ROUTE_ANIMATION }} />
          <Stack.Screen name="Give" component={MemberTabRedirectScreen} options={{ animation: GIVING_MODE_ROUTE_ANIMATION }} />
          <Stack.Screen name="ExternalGiving" component={ExternalGivingScreen} options={{ animation: GIVING_MODE_ROUTE_ANIMATION }} />
          <Stack.Screen name="ChurchLife" component={MemberTabRedirectScreen} options={{ animation: "fade" }} />
          <Stack.Screen name="Projects" component={MemberTabRedirectScreen} options={{ animation: "fade" }} />
          <Stack.Screen name="Confirm" component={ConfirmScreen} />
          <Stack.Screen name="GivingLink" component={GivingLinkScreen} />
          <Stack.Screen name="PaymentCheckout" component={PaymentCheckoutScreen} options={{ headerShown: false, animation: "slide_from_bottom" }} />
          <Stack.Screen name="Pending" component={PendingScreen} />
          <Stack.Screen name="Success" component={SuccessScreen} />
          <Stack.Screen name="CashReceipt" component={CashReceiptScreen} />
          <Stack.Screen name="MemberTransactions" component={MemberTransactionsScreen} />
          <Stack.Screen name="RecurringGivings" component={RecurringGivingsScreen} />
          <Stack.Screen name="Notifications" component={MemberTabRedirectScreen} options={{ animation: "fade" }} />
          <Stack.Screen
            name="Profile"
            component={MemberTabRedirectScreen}
            options={{ animation: "fade" }}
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
          <Stack.Screen name="PastorHome" component={PastorHomeScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="PastorServices" component={PastorServicesScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="PastorFinance" component={PastorFinanceScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="PastorCare" component={PastorCareScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="PastorComms" component={PastorCommsScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="PastorMore" component={PastorMoreScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="ServiceComposerScreen" component={ServiceComposerScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="BroadcastComposerScreen" component={BroadcastComposerScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="CareDetailScreen" component={CareDetailScreen} options={{ headerShown: false, animation: "fade" }} />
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
  if (__DEV__) console.log("[boot] App render");

  const [fontsLoaded] = useFonts({
    CodecPro_100Thin: require("./assets/fonts/CodecPro-Thin.ttf"),
    CodecPro_100ThinItalic: require("./assets/fonts/CodecPro-ThinItalic.ttf"),
    CodecPro_200ExtraLight: require("./assets/fonts/CodecPro-ExtraLight.ttf"),
    CodecPro_200ExtraLightItalic: require("./assets/fonts/CodecPro-ExtraLightItalic.ttf"),
    CodecPro_300Light: require("./assets/fonts/CodecPro-Light.ttf"),
    CodecPro_300LightItalic: require("./assets/fonts/CodecPro-LightItalic.ttf"),
    CodecPro_News: require("./assets/fonts/CodecPro-News.ttf"),
    CodecPro_NewsItalic: require("./assets/fonts/CodecPro-NewsItalic.ttf"),
    CodecPro_400Regular: require("./assets/fonts/CodecPro-Regular.ttf"),
    CodecPro_400Italic: require("./assets/fonts/CodecPro-Italic.ttf"),
    CodecPro_700Bold: require("./assets/fonts/CodecPro-Bold.ttf"),
    CodecPro_700BoldItalic: require("./assets/fonts/CodecPro-BoldItalic.ttf"),
    CodecPro_800ExtraBold: require("./assets/fonts/CodecPro-ExtraBold.ttf"),
    CodecPro_800ExtraBoldItalic: require("./assets/fonts/CodecPro-ExtraBoldItalic.ttf"),
    CodecPro_900Heavy: require("./assets/fonts/CodecPro-Heavy.ttf"),
    CodecPro_900HeavyItalic: require("./assets/fonts/CodecPro-HeavyItalic.ttf"),
    CodecPro_950Ultra: require("./assets/fonts/CodecPro-Ultra.ttf"),
    CodecPro_950UltraItalic: require("./assets/fonts/CodecPro-UltraItalic.ttf"),
    CodecPro_1000UltraBlack: require("./assets/fonts/CodecPro-UltraBlack.ttf"),
    CodecPro_1000UltraBlackItalic: require("./assets/fonts/CodecPro-UltraBlackItalic.ttf"),
    CodecPro_Fat: require("./assets/fonts/CodecPro-Fat.ttf"),
    CodecPro_FatItalic: require("./assets/fonts/CodecPro-FatItalic.ttf"),
  });
  const [showBoot, setShowBoot] = useState(true);
  const otaSyncRef = useRef({
    running: false,
    lastCheckAt: 0,
    appliedUpdateId: "",
  });

  const runOtaSync = useCallback(async ({ force = false } = {}) => {
    if (__DEV__ || Constants?.appOwnership === "expo" || !Updates?.isEnabled) return;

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
      if (__DEV__) console.log("[ota] sync skipped", err?.message || err);
    } finally {
      state.running = false;
    }
  }, []);

  useEffect(() => {
    const t = setTimeout(() => setShowBoot(false), 3000);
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

  if (showBoot || !fontsLoaded) {
    return <BootScreen />;
  }

  return (
    <GestureHandlerRootView style={{ flex: 1 }}>
      <View style={{ flex: 1 }}>
        <SafeAreaProvider>
          <AuthProvider>
            <RootNavigator />
          </AuthProvider>
        </SafeAreaProvider>
      </View>
    </GestureHandlerRootView>
  );
}
