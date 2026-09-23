import LoginHomeScreen from "./src/screens/LoginHomeScreen";
import { contentWidthFor, setMeasuredWindowWidth, ui, useLayoutWidth, useWindowHeight, useWindowWidth, tileRowWidth, tilesAcross, useIsTablet } from "./src/components/ui/scale";
import { GuestGiveScreen, GuestDetailsScreen, GuestSuccessScreen, ScanScreen } from "./src/screens/GuestGiveScreen";
import { I18nProvider, useI18n } from "./src/lib/i18n";
import { getRememberedChurch } from "./src/lib/loginPrefs";
import { Row as SunsetRow, Illo as SunsetIllo, Tile as SunsetTile, StatusWord as SunsetStatus, statusWordFor, fundIconId, Ttl, Circ, BigObj, Youre, SumRows, Opt, OptToggle, AltRow, WideButton, SmallButton, Field as SunsetField, Banner as SunsetBanner, TxRow, ChipRow, MemberCard, Bricks as SunsetBricks, SectionLabel as Mon, EmptyState as SunsetEmpty, Chips as SunsetChips, Avatar as SunsetAvatar } from "./src/components/ui/sunset";
import { LanguageWorkspace, ShortcutsWorkspace } from "./src/screens/ProfilePrefs";
import { IllustrationProvider, resolvePalette } from "./src/illustrations";
import { EventHouseholdScreen } from "./src/screens/EventHouseholdScreen";
import { GroupWorkspaceScreen } from "./src/screens/GroupWorkspaceScreen";
import { ChildSafetyScreen } from "./src/screens/ChildSafetyScreen";
import { HouseholdScreen } from "./src/screens/HouseholdScreen";
import { CalendarScreen } from "./src/screens/CalendarScreen";
import { HelpNeededScreen } from "./src/screens/HelpNeededScreen";
import { ServingScheduleScreen } from "./src/screens/ServingScheduleScreen";
import { revokeSessions } from "./src/api";
import { createOfflineActionQueue } from "./src/offline-actions.mjs";
import "react-native-gesture-handler";
import React, { useCallback, useContext, useEffect, useMemo, useRef, useState } from "react";
import { View, Text as RNText, StyleSheet, ActivityIndicator, Linking, Image, Pressable, Alert, ScrollView, RefreshControl, Share, Modal, useWindowDimensions, AppState, Switch, Platform, TextInput as RNTextInput, Animated, Easing, BackHandler, StatusBar,
  useColorScheme,
} from "react-native";
import { GestureHandlerRootView } from "react-native-gesture-handler";
import { NavigationContainer, DefaultTheme } from "@react-navigation/native";
import { createBottomTabNavigator } from "@react-navigation/bottom-tabs";
import { SafeAreaProvider } from "react-native-safe-area-context";
import * as AppleAuthentication from "expo-apple-authentication";
import * as AuthSession from "expo-auth-session";
import * as WebBrowser from "expo-web-browser";
import Constants from "expo-constants";
import { useFonts } from "expo-font";
import {
  Figtree_300Light,
  Figtree_400Regular,
  Figtree_400Regular_Italic,
  Figtree_500Medium,
  Figtree_600SemiBold,
  Figtree_700Bold,
} from "@expo-google-fonts/figtree";
import { Ionicons } from "@expo/vector-icons";
import QRCode from "react-native-qrcode-svg";
import Svg, { Circle, Line, Path, Polyline, Rect, Text as SvgText } from "react-native-svg";
import { createNativeStackNavigator } from "@react-navigation/native-stack";
import AsyncStorage from "@react-native-async-storage/async-storage";
import { recordLastLogin, rememberChurch } from "./src/lib/loginPrefs";
import * as Clipboard from "expo-clipboard";
import * as Updates from "expo-updates";
import BottomSheet, { BottomSheetBackdrop, BottomSheetScrollView, BottomSheetTextInput } from "@gorhom/bottom-sheet";
import { WebView } from "react-native-webview";
import { loadCheckoutPresentation, openPaymentSheet, usesPaymentSheet } from "./src/paymentSheet";
import { Screen, TwoColumns } from "./src/components/ui/Screen";
import { Card } from "./src/components/ui/Card";
import { PrimaryButton } from "./src/components/ui/PrimaryButton";
import { TextField } from "./src/components/ui/TextField";
import { BrandHeader } from "./src/components/ui/BrandHeader";
import { BrandLogo, BrandMark } from "./src/components/ui/BrandLogo";
import { ChurchLifeKioskRedesign } from "./src/kiosk/ChurchLifeKioskRedesign";
import { LinkButton } from "./src/components/ui/LinkButton";
import { LiquidGlassSurface } from "./src/components/ui/LiquidGlassSurface";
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
  refreshSessionToken,
  setSessionToken,
  registerMember,
  login,
  loginAdmin,
  authenticateGoogleMember,
  authenticateAppleMember,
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
  getPaymentPricingPreview,
  createExternalGivingPaymentIntent,
  getExternalGivingPricingPreview,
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
  createChurchLifeChildCheckIn,
  listChurchLifeChildrenCheckIns,
  pickupChurchLifeChildCheckIn,
  listAdminChurchLifeServices,
  getAdminChurchLifeServiceCheckInLink,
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
  deleteMyAccount,
  respondChurchLifeVolunteerSchedule,
  unlockSessionWithBiometrics,
  getMyHousehold,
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
  ServiceComposerScreen,
  PastorFinanceScreen,
  PastorCareScreen,
  PastorCommsScreen,
  PastorMoreScreen,
  PastorVolunteersScreen,
  PastorDiaryScreen,
  BroadcastComposerScreen,
  CareDetailScreen,
} from "./src/screens/PastorScreens";
import { AdminWorkspaceScreen } from "./src/screens/AdminWorkspaceScreens";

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
const EXPO_IMAGE_PICKER_COMPATIBLE_REPRESENTATION =
  expoImagePickerModule?.UIImagePickerPreferredAssetRepresentationMode?.Compatible || "compatible";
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
  if (!launchExpoImageLibraryAsync) {
    throw new Error("Profile photo upload is not available in this build yet.");
  }

  // iOS uses Apple's privacy-preserving system picker and does not need broad
  // photo-library permission. Requiring it prevented members who chose limited
  // or denied access from selecting a photo even though the picker still works.
  if (Platform.OS !== "ios" && requestExpoMediaLibraryPermissionsAsync) {
    const currentPermission = await getExpoMediaLibraryPermissionsAsync?.(false).catch(() => null);
    if (currentPermission?.granted !== true) {
      const requestedPermission = await requestExpoMediaLibraryPermissionsAsync(false);
      if (requestedPermission?.granted !== true) {
        throw new Error("Photo library access was denied. Allow Photos access in settings to continue.");
      }
    }
  }

  const result = await launchExpoImageLibraryAsync({
    mediaTypes: EXPO_IMAGE_PICKER_MEDIA_TYPES,
    allowsEditing: true,
    aspect: [1, 1],
    quality: 0.6,
    base64: true,
    selectionLimit: 1,
    preferredAssetRepresentationMode: EXPO_IMAGE_PICKER_COMPATIBLE_REPRESENTATION,
  });

  if (!result || result.canceled || !Array.isArray(result.assets) || !result.assets[0]) {
    return null;
  }

  const asset = result.assets[0];
  const sourceWidth = Number(asset?.width || 0);
  const preferredWidth = sourceWidth > 0 ? Math.min(512, sourceWidth) : 512;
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
const USE_HOSTED_GIVING_IN_APP = false;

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
  const returnUrl = `${CHURPAY_LEGACY_APP_SCHEME}://${providerKey}`;
  // iPhone: the payment sheet (src/paymentSheet.js). The sign-in style session below shows an "wants to use
  // paystack.com to sign in" alert on iOS, which reads as leaving the app.
  if (usesPaymentSheet) return { type: await openPaymentSheet(startUrl) };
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
      scheme: CHURPAY_LEGACY_APP_SCHEME,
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

const formatAppleCredentialFullName = (fullName) => {
  const parts = [
    fullName?.givenName,
    fullName?.middleName,
    fullName?.familyName,
  ]
    .map((part) => String(part || "").trim())
    .filter(Boolean);
  return parts.join(" ").trim();
};

async function requestAppleIdentityCredential() {
  if (Platform.OS !== "ios") {
    throw new Error("Sign in with Apple is only available on iOS.");
  }
  const available = await AppleAuthentication.isAvailableAsync();
  if (!available) {
    throw new Error("Sign in with Apple is not available on this device.");
  }

  try {
    const credential = await AppleAuthentication.signInAsync({
      requestedScopes: [
        AppleAuthentication.AppleAuthenticationScope.FULL_NAME,
        AppleAuthentication.AppleAuthenticationScope.EMAIL,
      ],
    });
    const identityToken = String(credential?.identityToken || "").trim();
    if (!identityToken) throw new Error("Apple did not return a credential.");
    return {
      identityToken,
      authorizationCode: String(credential?.authorizationCode || "").trim() || undefined,
      email: String(credential?.email || "").trim() || undefined,
      fullName: formatAppleCredentialFullName(credential?.fullName) || undefined,
      appleUserId: String(credential?.user || "").trim() || undefined,
    };
  } catch (err) {
    const code = String(err?.code || "").toUpperCase();
    if (code === "ERR_REQUEST_CANCELED" || code === "ERR_CANCELED") {
      throw new Error("Apple sign-in cancelled");
    }
    throw err;
  }
}

const buildPublicGivingUrl = ({ joinCode, fundCode, amount, frequency, anonymous, project, projectSlug, projectId } = {}) => {
  const code = String(joinCode || "").trim().toUpperCase();
  if (!code) return "";
  const params = new URLSearchParams();
  const normalizedFundCode = String(fundCode || "").trim();
  if (normalizedFundCode) params.set("fund", normalizedFundCode);
  const normalizedProject = String(project || projectSlug || projectId || "").trim();
  if (normalizedProject) params.set("project", normalizedProject);
  const numericAmount = Number(amount);
  if (Number.isFinite(numericAmount) && numericAmount > 0) {
    params.set("amount", numericAmount.toFixed(2));
  }
  const normalizedFrequency = String(frequency || "").trim().toLowerCase();
  if (normalizedFrequency && normalizedFrequency !== "once") {
    params.set("frequency", normalizedFrequency);
  }
  if (anonymous) params.set("anonymous", "1");
  const qs = params.toString();
  return `https://churpay.com/g/${encodeURIComponent(code)}${qs ? `?${qs}` : ""}`;
};

const getProfileJoinCode = (value) => {
  if (!value || typeof value !== "object") return "";
  return String(
    value.churchJoinCode ||
      value.church_join_code ||
      value.joinCode ||
      value.join_code ||
      value.organizationJoinCode ||
      value.organization_join_code ||
      value.church?.joinCode ||
      value.church?.join_code ||
      value.organization?.joinCode ||
      value.organization?.join_code ||
      value.member?.churchJoinCode ||
      value.member?.church_join_code ||
      value.member?.joinCode ||
      value.member?.join_code ||
      value.profile?.churchJoinCode ||
      value.profile?.church_join_code ||
      value.profile?.joinCode ||
      value.profile?.join_code ||
      ""
  )
    .trim()
    .toUpperCase();
};

async function appendGivingHandoffToken(url) {
  // Signed-in members get a short-lived handoff token so the web giving page can
  // greet them and link the gift to their record. Any failure falls back to the
  // plain anonymous URL — giving must never block on this.
  try {
    let sessionToken = getToken();
    if (!sessionToken) {
      // Some restored iOS sessions have not warmed the in-memory token yet.
      sessionToken = await loadSessionToken({ authenticateBiometric: true });
    }
    if (!sessionToken) return url;
    const response = await fetch(`${API_BASE_URL}/external-giving/handoff`, {
      method: "POST",
      headers: { Authorization: `Bearer ${sessionToken}`, "Content-Type": "application/json" },
    });
    if (!response.ok) return url;
    const data = await response.json();
    if (!data?.token) return url;
    const target = new URL(url);
    target.searchParams.set("s", data.token);
    return target.toString();
  } catch (_err) {
    return url;
  }
}

async function openExternalDonationCheckout(url) {
  let checkoutUrl = String(url || "").trim();
  if (!checkoutUrl) throw new Error("Public giving link missing");
  checkoutUrl = await appendGivingHandoffToken(checkoutUrl);
  try {
    await WebBrowser.openBrowserAsync(checkoutUrl, {
      showTitle: true,
      enableBarCollapsing: true,
    });
  } catch (err) {
    const message = String(err?.message || "").toLowerCase();
    if (Platform.OS !== "ios" && (message.includes("not available") || message.includes("not supported"))) {
      await Linking.openURL(checkoutUrl);
      return;
    }
    throw err;
  }
}

const summarizeMemberGivingTransactions = (transactions = []) => {
  const paidStatuses = new Set(["PAID", "CONFIRMED", "COMPLETED"]);
  const paidTransactions = (Array.isArray(transactions) ? transactions : []).filter((tx) =>
    paidStatuses.has(String(tx?.status || "").trim().toUpperCase())
  );
  const now = new Date();
  const monthStart = new Date(now.getFullYear(), now.getMonth(), 1).getTime();
  const monthlyTransactions = paidTransactions.filter((tx) => {
    const createdAt = Date.parse(tx?.createdAt || "");
    return Number.isFinite(createdAt) && createdAt >= monthStart;
  });

  return {
    totalAmount: roundCurrency(paidTransactions.reduce((sum, tx) => sum + Number(tx?.amount || 0), 0)),
    totalCount: paidTransactions.length,
    monthlyAmount: roundCurrency(monthlyTransactions.reduce((sum, tx) => sum + Number(tx?.amount || 0), 0)),
    monthlyCount: monthlyTransactions.length,
    recentRows: paidTransactions.slice(0, 5),
  };
};

const money = (n) => {
  const value = Number(n || 0);
  const [whole, cents] = Math.abs(value).toFixed(2).split(".");
  return `${value < 0 ? "-" : ""}R${whole.replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${cents}`;
};
const PLATFORM_FEE_TIERS = Object.freeze({
  STARTER: { fixed: 2.5, pct: 0.015, label: "Starter" },
  GROWTH: { fixed: 2.5, pct: 0.0125, label: "Growth" },
  CHURCH_PLUS: { fixed: 2.5, pct: 0.01, label: "Church+" },
  ENTERPRISE: { fixed: 2.5, pct: 0.0075, label: "Enterprise" },
});
const DEFAULT_PLATFORM_FEE_TIER = PLATFORM_FEE_TIERS.STARTER;
const PLATFORM_FEE_FIXED = DEFAULT_PLATFORM_FEE_TIER.fixed;
const PLATFORM_FEE_PCT = DEFAULT_PLATFORM_FEE_TIER.pct;
const PROFILE_CACHE_KEY = "churpay.profile.cache.v1";
const GOOGLE_SIGNUP_COMPLETION_PENDING_KEY = "churpay.google_signup.completion_pending.v1";
const BIOMETRIC_SETUP_ALERT_TITLE = "Enable biometric login";
const CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS = 2500;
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
  // the day-before reminder asks "are you coming?", which is answered on the calendar, not at check-in
  if (["rsvp", "coming", "not_coming"].includes(action)) return "rsvp";
  if (["apology", "apologies", "cant_attend", "can't_attend", "cannot_attend"].includes(action)) return "apologies";
  return "checkin";
};
const EXPO_PROJECT_ID_FALLBACK = "e25fac1d-73b0-46c9-af0c-4c2b654f55fe";
const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const CHURPAY_APP_SCHEME = "churpay";
const CHURPAY_LEGACY_APP_SCHEME = "churpaydemo";
const CHURPAY_APP_PROTOCOLS = new Set([`${CHURPAY_APP_SCHEME}:`, `${CHURPAY_LEGACY_APP_SCHEME}:`]);
const isChurpayAppProtocol = (protocol) => CHURPAY_APP_PROTOCOLS.has(String(protocol || "").toLowerCase());
const isChurpayAppUrl = (value) => {
  try {
    return isChurpayAppProtocol(new URL(String(value || "").trim()).protocol);
  } catch (_err) {
    return false;
  }
};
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
const normalizeUpperToken = (value) => String(value || "").trim().toUpperCase();
const normalizeStaffRole = (role) => {
  const key = String(role || "")
    .trim()
    .toLowerCase();
  if (key === "accountant") return "finance";
  if (["kids", "kids_church", "children", "children_team"].includes(key)) return "kids_team";
  if (["connect_leader", "group_leader"].includes(key)) return "connect_group_leader";
  if (key === "communications") return "comms";
  return key;
};
const isAdminRole = (role) => {
  const key = normalizeStaffRole(role);
  return key === "admin" || key === "super";
};
const hasPrivilegedChurchAccessRole = (role) => {
  const key = normalizeStaffRole(role);
  return key === "admin" || key === "super" || key === "finance" || key === "pastor" || key === "comms";
};
const shouldPreservePrivilegedSessionProfile = () => false; // Current server authority always wins.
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
const churchLifeOfflineActions = createOfflineActionQueue(AsyncStorage);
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
  const churchJoinCode = getProfileJoinCode(value);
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
    churchJoinCode: churchJoinCode || null,
    church_join_code: value.church_join_code || churchJoinCode || null,
    joinCode: value.joinCode || churchJoinCode || null,
    join_code: value.join_code || churchJoinCode || null,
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
  return ["admin", "super", "finance", "pastor", "kids_team", "connect_group_leader", "comms", "prayer_team_lead"].includes(key);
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
  // Locked kiosk: the kids tablet (teacher device) also has the "Check in" and "I'm new here" tiles.
  if (["volunteer", "usher", "teacher"].includes(key)) return isKioskMode(profile);
  return ["admin", "super", "pastor", "connect_group_leader"].includes(key);
};
const isStaffChildrenCheckInRole = (role, profile) => {
  const key = normalizeStaffRole(role);
  if (!key) return false;
  if (["usher", "teacher"].includes(key)) return isKioskMode(profile);
  return ["admin", "super", "pastor", "kids_team"].includes(key);
};
const CHURCH_LIFE_ROLE_LABELS = {
  admin: "Admin",
  super: "Super Admin",
  pastor: "Pastor",
  finance: "Finance",
  kids_team: "Kids Team",
  connect_group_leader: "Connect Group Leader",
  comms: "Comms",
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
const resolveMemberHomeRoute = (profile) => (hasChurchMembership(profile) ? "Give" : "JoinChurch");
const resolveStaffHomeRoute = (profile) => {
  if (!hasChurchMembership(profile)) return isAdminRole(profile?.role) ? "AdminChurch" : "JoinChurch";
  const key = normalizeStaffRole(profile?.role);
  if (key !== "admin" && key !== "super") return "PastorHome";
  return "AdminWorkspace";
};
const formatDateInput = (date) => new Date(date.getTime() - date.getTimezoneOffset() * 60000).toISOString().slice(0, 10);
const roundCurrency = (value) => Number((Math.round(Number(value || 0) * 100) / 100).toFixed(2));
const estimateCheckoutPricing = (amount) => {
  const donationAmount = roundCurrency(amount);
  const churpayFee = roundCurrency(PLATFORM_FEE_FIXED + donationAmount * PLATFORM_FEE_PCT);
  const totalCharged = roundCurrency(donationAmount + churpayFee);
  return { donationAmount, churpayFee, totalCharged };
};
const normalizeCheckoutPricing = (payload, amount, fallbackPricing = null) => {
  const fallback = fallbackPricing || estimateCheckoutPricing(amount);
  const source = payload?.data?.pricing || payload?.pricing || payload?.data || payload || {};
  const donationAmount = roundCurrency(source.donationAmount ?? source.amount ?? fallback.donationAmount);
  const feeRaw = source.churpayFee ?? source.processingFee ?? source.platformFeeAmount;
  const churpayFee = roundCurrency(Number.isFinite(Number(feeRaw)) ? feeRaw : fallback.churpayFee);
  const totalRaw = source.totalCharged ?? source.amountGross;
  const totalCharged = roundCurrency(Number.isFinite(Number(totalRaw)) ? totalRaw : donationAmount + churpayFee);
  const feeRateRaw = source.feeRate ?? source.platformFeePct;
  const feeFixedRaw = source.feeFixed ?? source.platformFeeFixed;
  return {
    donationAmount,
    churpayFee,
    totalCharged,
    feeRate: Number.isFinite(Number(feeRateRaw)) ? Number(feeRateRaw) : fallback.feeRate,
    feeFixed: Number.isFinite(Number(feeFixedRaw)) ? Number(feeFixedRaw) : fallback.feeFixed,
    tierCode: source.tierCode ?? source.platformFeeTierCode ?? fallback.tierCode ?? null,
    tierLabel: source.tierLabel ?? source.platformFeeTierLabel ?? fallback.tierLabel ?? null,
    superadminCutAmount: source.superadminCutAmount ?? fallback.superadminCutAmount,
  };
};
const estimateCashPricing = (amount) => {
  // Cash records are FREE for now (fee = 0). Backend has a feature flag for later.
  const donationAmount = roundCurrency(amount);
  const churpayFee = 0;
  const totalCharged = donationAmount;
  return { donationAmount, churpayFee, totalCharged };
};
const normalizeCurrencyInput = (raw) => {
  const value = String(raw || "").replace(/[^0-9.,]/g, "").replace(/,/g, ".");
  if (!value) return "";
  const dotIndex = value.indexOf(".");
  const hasDecimal = dotIndex !== -1;
  const integerRaw = hasDecimal ? value.slice(0, dotIndex) : value;
  const decimalRaw = hasDecimal ? value.slice(dotIndex + 1).replace(/\./g, "") : "";
  const integerPart = integerRaw.replace(/^0+(?=\d)/, "");
  if (hasDecimal) return `${integerPart || "0"}.${decimalRaw.slice(0, 2)}`;
  return integerPart;
};
const appendCurrencyInputKey = (current, key) => {
  const normalized = normalizeCurrencyInput(current);
  if (key === "." || key === ",") {
    if (normalized.includes(".")) return normalized;
    return normalizeCurrencyInput(`${normalized || "0"}.`);
  }
  return normalizeCurrencyInput(`${normalized}${String(key || "").replace(/\D/g, "")}`);
};
const deleteCurrencyInputKey = (current) => normalizeCurrencyInput(String(current || "").slice(0, -1));
const CURRENCY_NUMPAD_KEYS = ["1", "2", "3", "4", "5", "6", "7", "8", "9", ".", "0", "delete"];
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
const formatPickupCollectorDisplayName = (row, fallback = "") => {
  const name = formatPersonName(row?.pickedUpParentName || "");
  const relationship = String(row?.pickedUpParentRelationshipType || "")
    .trim()
    .toLowerCase()
    .split(/[_\s-]+/)
    .filter(Boolean)
    .map((part) => `${part.charAt(0).toUpperCase()}${part.slice(1)}`)
    .join(" ");
  if (name && relationship) return `${relationship}: ${name}`;
  return name || relationship || fallback;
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
  { key: "household", label: "My Children" },
  { key: "prayer", label: "Prayer Request" },
  { key: "events", label: "Events" },
  { key: "groups", label: "Groups" },
  { key: "volunteer", label: "Volunteer" },
  { key: "apologies", label: "Can't attend" },
  { key: "calendar", label: "What's on" },
  { key: "help", label: "Someone needs help" },
];
const CHURCH_LIFE_MEMBER_ACTIONS = new Set(["checkin", "events", "prayer", "groups", "volunteer", "apologies", "family", "calendar", "help"]);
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
const lifePrayerCategoryLabel = (category) => {
  const key = String(category || "").toUpperCase();
  if (key === "MENTAL_HEALTH") return "Mental health";
  if (key === "GENERAL") return "General";
  return key ? key.charAt(0) + key.slice(1).toLowerCase().replaceAll("_", " ") : "General";
};
const lifePrayerVisibilityLabel = (visibility) => {
  const key = String(visibility || "").toUpperCase();
  if (key === "CHURCH") return "Whole church";
  if (key === "TEAM_ONLY") return "Care team";
  return "Pastor only";
};
const CHURCH_LIFE_PRAYER_URGENT_CATEGORIES = new Set(["MENTAL_HEALTH", "ADDICTION", "GRIEF", "HEALTH"]);
const CHURCH_LIFE_PRAYER_VISIBILITIES = ["RESTRICTED", "TEAM_ONLY", "CHURCH"];
const MINIMUM_GIFT_AMOUNT = 5;

function makeClientIdempotencyKey() {
  const cryptoApi = globalThis?.crypto;
  if (typeof cryptoApi?.randomUUID === "function") return cryptoApi.randomUUID();
  const now = Date.now().toString(16).slice(-8).padStart(8, "0");
  const random = Math.random().toString(16).slice(2).padEnd(24, "0");
  return `${now}-${random.slice(0, 4)}-4${random.slice(4, 7)}-8${random.slice(7, 10)}-${random.slice(10, 22)}`;
}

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
const getChurchLifeServiceDateKey = (service) => {
  const raw = String(service?.serviceDate || service?.startsAt || "").trim();
  const direct = raw.slice(0, 10);
  if (/^\d{4}-\d{2}-\d{2}$/.test(direct)) return direct;
  const parsed = raw ? new Date(raw) : null;
  if (!parsed || Number.isNaN(parsed.getTime())) return "";
  return formatDateInput(parsed);
};
/* Nearest first: today's service, then the coming days in order, then older ones newest-first. The API
   sends the same order, but every picker sorts again so a list never leads with next week's service. */
// ChurchLifeScreen declares a local getChurchLifeServiceDateKey further down its body; code earlier in that
// component must use this alias or it hits the local binding before it exists ("is not a function").
const serviceDateKeyOf = getChurchLifeServiceDateKey;
const sortServicesNearestFirst = (serviceRows = []) => {
  const todayIso = formatDateInput(new Date());
  const key = (service) => serviceDateKeyOf(service);
  return (Array.isArray(serviceRows) ? serviceRows : []).slice().sort((left, right) => {
    const l = key(left);
    const r = key(right);
    const lu = l >= todayIso;
    const ru = r >= todayIso;
    if (lu !== ru) return lu ? -1 : 1;
    if (l !== r) return lu ? l.localeCompare(r) : r.localeCompare(l);
    return String(left?.startsAt || "").localeCompare(String(right?.startsAt || ""));
  });
};
const pickPreferredCheckInService = (serviceRows = [], { campusId = "" } = {}) => {
  const todayIso = formatDateInput(new Date());
  const wantedCampusId = String(campusId || "").trim();
  const rows = (Array.isArray(serviceRows) ? serviceRows : [])
    .filter((service) => service && service.published !== false && service.isClosed !== true)
    .filter((service) => !wantedCampusId || String(service?.campusId || "").trim() === wantedCampusId);
  const bySoonest = (left, right) => {
    const leftDate = getChurchLifeServiceDateKey(left);
    const rightDate = getChurchLifeServiceDateKey(right);
    const dateCompare = leftDate.localeCompare(rightDate);
    if (dateCompare !== 0) return dateCompare;
    return String(left?.startsAt || "").localeCompare(String(right?.startsAt || ""));
  };
  const todayRows = rows.filter((service) => getChurchLifeServiceDateKey(service) === todayIso).sort(bySoonest);
  if (todayRows.length) return todayRows[0];
  const upcomingRows = rows.filter((service) => getChurchLifeServiceDateKey(service) >= todayIso).sort(bySoonest);
  return upcomingRows[0] || rows.sort(bySoonest)[0] || null;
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

function currentOrNextSundayIso() {
  const now = new Date();
  const day = now.getUTCDay(); // 0=Sun..6=Sat
  const daysUntilSunday = (7 - day) % 7;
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

const AuthAppleButton = ({ label, onPress, disabled, loading = false }) => {
  return (
    <AuthActionButton
      label={label}
      onPress={onPress}
      disabled={disabled}
      loading={loading}
      variant="secondary"
      icon={<Ionicons name="logo-apple" size={18} color="#FFFFFF" />}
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
  const viewportWidth = useWindowWidth(); // live on a fold: see scale.js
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

const ProfileEditPanel = ({ children, style, isChurchAdmin = false }) => {
  const { spacing, palette } = useTheme();
  if (isChurchAdmin) return <Card style={style}>{children}</Card>;
  return (
    <View
      style={[
        {
          gap: spacing.md,
          paddingVertical: spacing.lg,
          borderBottomWidth: StyleSheet.hairlineWidth,
          borderBottomColor: palette.border,
        },
        style,
      ]}
    >
      {children}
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
  return ["pastor", "kids_team", "connect_group_leader", "comms", "volunteer", "usher", "teacher", "prayer_team_lead"].includes(key);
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
  const { palette, fonts, scheme } = useTheme();
  const { t } = useI18n();
  const { unreadNotificationCount, refreshUnreadNotificationCount } = useContext(AuthContext);
  const showPastorTab = hasPastorDashboardAccess(profile);
  const tabs = [
    { key: "Give", label: t("Home") },
    { key: "ChurchLife", label: t("Church Life") },
    { key: "Projects", label: t("Projects") },
    { key: "Notifications", label: t("Notifications") },
    ...(showPastorTab ? [{ key: "PastorHome", label: t("Pastor") }] : []),
    { key: "Profile", label: t("Profile") },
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
        height: ui(62),
        borderRadius: 999,
        backgroundColor: palette.card,
        padding: ui(4),
        flexDirection: "row",
        alignItems: "center",
        gap: ui(2),
        shadowColor: "#101828",
        shadowOffset: { width: ui(0), height: ui(12) },
        shadowOpacity: scheme === "dark" ? 0.4 : 0.14,
        shadowRadius: 34,
        elevation: 8,
      }}
    >
      {tabs.map((tab) => {
        const active = tab.key === activeTab;
        const color = active ? palette.onAction : palette.muted;
        return (
          <Pressable
            key={tab.key}
            accessibilityRole="tab"
            accessibilityState={{ selected: active }}
            onPress={() => {
              switchMemberRootTab(navigation, tab.key, activeTab);
            }}
            style={({ pressed }) => ({
              flex: active ? 1.3 : 1,
              height: ui(54),
              borderRadius: 999,
              alignItems: "center",
              justifyContent: "center",
              gap: ui(3),
              backgroundColor: active ? palette.action : "transparent",
              opacity: pressed ? 0.86 : 1,
            })}
          >
            <View style={{ position: "relative", alignItems: "center", justifyContent: "center" }}>
              <MemberTabIcon tabKey={tab.key} color={color} />
              {tab.key === "Notifications" && Number(unreadNotificationCount || 0) > 0 ? (
                <View
                  style={{
                    position: "absolute",
                    top: ui(-2),
                    right: ui(-6),
                    width: ui(8),
                    height: ui(8),
                    borderRadius: 999,
                    backgroundColor: palette.primary,
                    borderWidth: 1.5,
                    borderColor: palette.card,
                  }}
                />
              ) : null}
            </View>
            <Text numberOfLines={1} adjustsFontSizeToFit minimumFontScale={0.75} style={{ color, fontFamily: fonts.bodyMedium || fonts.body, fontSize: ui(10), letterSpacing: -0.1 }}>
              {tab.label}
            </Text>
          </Pressable>
        );
      })}
    </View>
  );
};

const GivingFlowProgress = ({ activeStep = 1 }) => {
  const { palette, spacing, radius, fonts, scheme } = useTheme();
  const steps = ["Amount", "Review", "Pay"];

  return (
    <LiquidGlassSurface
      accessibilityRole="progressbar"
      accessibilityLabel={`Giving step ${activeStep} of ${steps.length}: ${steps[activeStep - 1]}`}
      accessibilityValue={{ min: 1, max: steps.length, now: activeStep, text: steps[activeStep - 1] }}
      fallbackColor={scheme === "dark" ? "rgba(255,255,255,0.07)" : "rgba(255,255,255,0.82)"}
      tintColor={scheme === "dark" ? "rgba(18,18,20,0.62)" : "rgba(255,255,255,0.48)"}
      style={{
        minHeight: 46,
        borderRadius: radius.pill,
        borderWidth: StyleSheet.hairlineWidth,
        borderColor: scheme === "dark" ? "rgba(255,255,255,0.14)" : "rgba(255,255,255,0.74)",
        paddingHorizontal: spacing.sm,
        paddingVertical: 6,
        flexDirection: "row",
        alignItems: "center",
      }}
    >
      {steps.map((label, index) => {
        const step = index + 1;
        const active = step === activeStep;
        const complete = step < activeStep;
        return (
          <React.Fragment key={label}>
            <View style={{ flex: 1, flexDirection: "row", alignItems: "center", justifyContent: "center", gap: 6 }}>
              <View
                style={{
                  width: 24,
                  height: 24,
                  borderRadius: 12,
                  alignItems: "center",
                  justifyContent: "center",
                  backgroundColor: active || complete ? palette.primary : "transparent",
                  borderWidth: active || complete ? 0 : 1,
                  borderColor: palette.border,
                }}
              >
                {complete ? (
                  <Ionicons name="checkmark" size={13} color={palette.onPrimary} />
                ) : (
                  <Text style={{ color: active ? palette.onPrimary : palette.muted, fontFamily: fonts.bodyMedium || fonts.body, fontSize: 11 }}>
                    {step}
                  </Text>
                )}
              </View>
              <Text
                numberOfLines={1}
                style={{
                  color: active ? palette.text : palette.muted,
                  fontFamily: active ? fonts.bodyStrong || fonts.bodyMedium || fonts.body : fonts.bodyMedium || fonts.body,
                  fontSize: 11,
                }}
              >
                {label}
              </Text>
            </View>
            {index < steps.length - 1 ? <View style={{ width: 10, height: StyleSheet.hairlineWidth, backgroundColor: palette.border }} /> : null}
          </React.Fragment>
        );
      })}
    </LiquidGlassSurface>
  );
};

function MemberTabsNavigator({ navigation }) {
  const { profile, token } = useContext(AuthContext);
  const showPastorTab = token ? (!profile ? true : hasPastorDashboardAccess(profile)) : false;

  // A login shortcut behind sign-in (Prayer, My family, Volunteer…) remembered what was tapped. Signing in
  // lands there instead of on Home — otherwise the shortcut is just a second Login button.
  useEffect(() => {
    if (!token) return;
    AsyncStorage.getItem("churpay.login.pendingTool")
      .then((raw) => {
        if (!raw) return;
        AsyncStorage.removeItem("churpay.login.pendingTool").catch(() => {});
        const pending = JSON.parse(raw);
        if (!pending?.tool || Date.now() - Number(pending.at || 0) > 10 * 60 * 1000) return;
        if (pending.tool === "projects") navigation.navigate("MemberTabs", { screen: "Projects" });
        else navigation.navigate("MemberTabs", { screen: "ChurchLife", params: { openAction: pending.tool } });
      })
      .catch(() => {});
  }, [navigation, token]);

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
      <Tab.Screen
        name="Give"
        component={GiveScreen}
        initialParams={{ __memberTabs: true }}
      />
      <Tab.Screen name="ChurchLife" component={ChurchLifeScreen} initialParams={{ __memberTabs: true }} />
      <Tab.Screen name="Projects" component={ProjectsScreen} initialParams={{ __memberTabs: true }} />
      <Tab.Screen name="Notifications" component={NotificationsScreen} initialParams={{ __memberTabs: true }} />
      {showPastorTab ? <Tab.Screen name="PastorHome" component={PastorHomeScreen} initialParams={{ __memberTabs: true }} /> : null}
      <Tab.Screen name="Profile" component={ProfileScreen} initialParams={{ __memberTabs: true }} />
    </Tab.Navigator>
  );
}

function BootScreen() {
  const bootScheme = useColorScheme() === "dark" ? "dark" : "light";
  const [heroOpacity] = useState(() => new Animated.Value(0));
  const [heroScale] = useState(() => new Animated.Value(0.9));
  const [loadingProgress] = useState(() => new Animated.Value(0));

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

  // Drawn from vectors and the wordmark, not a phone-sized bitmap: crisp on phones, tablets and iPad, and the
  // same sunset composition as the native splash (background colour, church hero at the foot, sand ground).
  const bootHeight = useWindowHeight(); // live on a fold or a turn: see scale.js
  const bootWidth = useWindowWidth(); // live on a fold or a turn: see scale.js
  const heroWidth = Math.min(bootWidth, Math.max(392, Math.round(bootHeight * 0.62)));
  const heroHeight = Math.round(heroWidth / 392 * 190);
  const groundColor = bootScheme === "dark" ? "#232220" : "#DAD5C8";
  const groundHeight = Math.max(48, Math.round(bootHeight * 0.16));
  // The hero's own sky runs edge to edge behind it, so a wide screen never shows the artwork as a boxed picture.
  const skyColor = resolvePalette("soweto-sunset", bootScheme === "dark").sky;
  return (
    <View style={{ flex: 1, backgroundColor: bootScheme === "dark" ? "#2A2320" : "#FBF0E6" }}>
      <View pointerEvents="none" style={{ position: "absolute", left: 0, right: 0, bottom: 0, alignItems: "center" }}>
        <View style={{ width: "100%", height: heroHeight, backgroundColor: skyColor, alignItems: "center" }}>
          <IllustrationProvider palette="soweto-sunset" dark={bootScheme === "dark"}>
            <SunsetIllo id="il-hero" width={heroWidth} />
          </IllustrationProvider>
        </View>
        <View style={{ width: "100%", height: groundHeight, backgroundColor: groundColor }} />
      </View>
      <Animated.View
        style={{
          opacity: heroOpacity,
          transform: [{ scale: heroScale }],
          alignItems: "center",
          justifyContent: "center",
              position: "absolute",
              left: 0,
              right: 0,
              top: 0,
              height: Math.max(200, bootHeight - heroHeight - groundHeight),
            }}
          >
            <Image
              accessible
              accessibilityRole="image"
              accessibilityLabel="ChurPay"
              source={bootScheme === "dark" ? require("./assets/brand/churpay-wordmark-light.png") : require("./assets/brand/churpay-wordmark.png")}
              style={{ width: 236, height: 52 }}
              resizeMode="contain"
            />
        <View
          style={{
            width: 236,
            marginTop: 28,
            gap: 10,
          }}
        >
          <View
            style={{
              height: 4,
              borderRadius: 999,
              overflow: "hidden",
              backgroundColor: bootScheme === "dark" ? "rgba(255,255,255,0.14)" : "rgba(168,75,52,0.18)",
            }}
          >
            <Animated.View
              style={{
                width: lineWidth,
                height: "100%",
                borderRadius: 999,
                backgroundColor: bootScheme === "dark" ? "#E38A70" : "#E07A5F",
              }}
            />
          </View>
          <RNText
            style={{
              color: bootScheme === "dark" ? "rgba(255,255,255,0.7)" : "rgba(20,27,34,0.6)",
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
        // With biometric unlock on, ask for Face ID / fingerprint right at launch (outside the boot timeout,
        // the prompt takes as long as the person takes). A cancel simply lands on the signed-out home.
        const biometricOn = await safe(getBiometricEnabled());
        const biometricToken = biometricOn ? await safe(unlockSessionWithBiometrics()) : null;
        await withTimeout(
          (async () => {
            const stored = biometricOn ? biometricToken : await safe(loadSessionToken({ authenticateBiometric: false }));
            if (__DEV__) console.log("[boot] token loaded", !!stored, biometricOn ? "(biometric)" : "");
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
    if (__DEV__) console.log("[auth] logout called");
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
  const { art: sunsetArt } = useTheme();
  const { spacing, palette, typography, fonts, scheme } = useTheme();
  const { t } = useI18n();
  const [loginChurchName, setLoginChurchName] = useState("");
  const [loginChurchLogo, setLoginChurchLogo] = useState("");
  const [loginChurchTown, setLoginChurchTown] = useState("");
  const [showLoginPassword, setShowLoginPassword] = useState(false);
  useEffect(() => {
    getRememberedChurch()
      .then((c) => {
        setLoginChurchName(String(c?.name || "").trim());
        setLoginChurchLogo(String(c?.logoUrl || "").trim());
        setLoginChurchTown(String(c?.town || "").trim());
      })
      .catch(() => {});
  }, []);
  const viewportWidth = useWindowWidth(); // live on a fold: see scale.js
  const isTabletLayout = useIsTablet();
  const { setSession } = useContext(AuthContext);
  const [identifier, setIdentifier] = useState("");
  const [password, setPassword] = useState("");
  const [loading, setLoading] = useState(false);
  const [googleLoading, setGoogleLoading] = useState(false);
  const [appleLoading, setAppleLoading] = useState(false);
  const [appleAvailable, setAppleAvailable] = useState(false);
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

  useEffect(() => {
    const notice = String(route?.params?.authNotice || "").trim();
    if (!notice) return;
    setError(notice);
  }, [route?.params?.authNotice]);

  useEffect(() => {
    let cancelled = false;
    (async () => {
      if (Platform.OS !== "ios") {
        if (!cancelled) setAppleAvailable(false);
        return;
      }
      try {
        const available = await AppleAuthentication.isAvailableAsync();
        if (!cancelled) setAppleAvailable(!!available);
      } catch (_err) {
        if (!cancelled) setAppleAvailable(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, []);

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
      try {
        const method = completionSource === "apple_signin" ? "apple" : completionSource === "google_signin" ? "google" : "email";
        await recordLastLogin(method, method === "email" ? identifier : "");
        await rememberChurch({
          joinCode: getProfileJoinCode(nextMember),
          id: nextMember?.churchId || nextMember?.church?.id || null,
          name: nextMember?.churchName || nextMember?.church?.name || nextMember?.organization?.name || "",
          logoUrl: nextMember?.churchLogoUrl || nextMember?.church?.logoUrl || nextMember?.organization?.logoUrl || "",
          town: nextMember?.church?.city || nextMember?.organization?.city || "",
          serviceSchedule: nextMember?.church?.serviceSchedule || nextMember?.organization?.serviceSchedule || [],
          illustrationPalette: nextMember?.church?.illustrationPalette || nextMember?.organization?.illustrationPalette || "soweto-sunset",
        });
      } catch (_prefErr) {}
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

  const onAppleSubmit = async () => {
    try {
      setAppleLoading(true);
      setError("");
      const credential = await requestAppleIdentityCredential();
      const data = await authenticateAppleMember({ mode: "continue", ...credential });
      await AsyncStorage.removeItem(GOOGLE_SIGNUP_COMPLETION_PENDING_KEY).catch(() => {});
      await completeSignIn(data, {
        enforceProfileCompletion: false,
        completionSource: "apple_signin",
        respectPendingCompletionMarker: false,
      });
    } catch (e) {
      const message = e?.message || "Apple sign-in failed";
      if (String(message).toLowerCase().includes("cancelled")) return;
      setError(message);
    } finally {
      setAppleLoading(false);
    }
  };

  const onBiometricUnlock = useCallback(async ({ silentFallback = false } = {}) => {
    try {
      setBiometricUnlocking(true);
      setError("");
      const storedToken = await loadSessionToken();
      if (!storedToken) {
        if (silentFallback) return;
        throw new Error("No saved biometric session found. Sign in once with password, then enable biometric unlock in Profile.");
      }
      // The stored access token may already be expired (they live 12h). Exchange it for a
      // fresh one before hitting an authenticated endpoint, so unlock works the next day.
      const token = (await safe(refreshSessionToken())) || storedToken;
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
    if (!biometricReady || biometricAutoPromptedRef.current || biometricUnlocking || loading || googleLoading || appleLoading || adminTwoFactor?.challengeId) return;
    biometricAutoPromptedRef.current = true;
    const timer = setTimeout(() => {
      void onBiometricUnlock({ silentFallback: true });
    }, 250);
    return () => clearTimeout(timer);
  }, [adminTwoFactor?.challengeId, appleLoading, biometricReady, biometricUnlocking, googleLoading, loading, onBiometricUnlock]);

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
    <Screen tabletWide tabletCenter horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1 }}>
      <Ttl title="" left={navigation.canGoBack() ? <Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} /> : null} />
      {/* Sunset sign-in (2026-09-12): one warm card, two fields, the buttons, one line of links.
          On a tablet the card and the usher take the left, the fields keep a phone-width column on the right:
          an input stretched across an iPad is worse to use, not better. */}
      <TwoColumns
        left={<>
      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(14), backgroundColor: sunsetArt.pale2, borderRadius: ui(22), paddingVertical: ui(18), paddingHorizontal: ui(18) }}>
        <View style={{ flex: 1, minWidth: 0, gap: ui(4) }}>
          {loginChurchTown ? (
            <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{loginChurchTown}</Text>
          ) : null}
          <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(22), lineHeight: ui(27), letterSpacing: -0.4 }}>
            {loginChurchName ? `Sign in to ${loginChurchName}.` : t("Sign in.")}
          </Text>
        </View>
        <View style={{ width: ui(56), height: ui(56), borderRadius: ui(28), backgroundColor: palette.card, alignItems: "center", justifyContent: "center", overflow: "hidden" }}>
          {loginChurchLogo ? (
            <Image source={{ uri: loginChurchLogo }} style={{ width: ui(56), height: ui(56) }} accessibilityLabel={loginChurchName} />
          ) : (
            <SunsetIllo id="ob-church" width={ui(40)} />
          )}
        </View>
      </View>
      {isTabletLayout ? (
        <View style={{ alignItems: "center", paddingTop: ui(18) }}>
          <SunsetIllo id="il-usher" width={ui(220)} />
        </View>
      ) : null}
        </>}
        right={<>
      <SunsetField
        label={t("Email, phone or username")}
        value={identifier}
        onChangeText={setIdentifier}
        placeholder="name@church.org"
        autoCapitalize="none"
        keyboardType="email-address"
        textContentType="username"
        autoComplete="username"
        returnKeyType="next"
      />
      <SunsetField
        label={t("Password or PIN")}
        value={password}
        onChangeText={setPassword}
        placeholder="••••••••"
        secureTextEntry={!showLoginPassword}
        autoCapitalize="none"
        textContentType="password"
        autoComplete="password"
        returnKeyType="go"
        onSubmitEditing={onSubmit}
        right={
          <Pressable hitSlop={ui(10)} accessibilityRole="button" accessibilityLabel={showLoginPassword ? "Hide password" : "Show password"} onPress={() => setShowLoginPassword((current) => !current)}>
            <Ionicons name={showLoginPassword ? "eye-off-outline" : "eye-outline"} size={ui(18)} color={palette.faint} />
          </Pressable>
        }
      />
      <ErrorBanner message={error} />
      <WideButton
        label={loading ? "Signing in…" : "Sign in"}
        onPress={onSubmit}
        disabled={!identifier || !password || loading || googleLoading || appleLoading || biometricUnlocking}
      />
      {Platform.OS === "ios" || appleAvailable ? (
        <WideButton icon="logo-apple" label={appleLoading ? "Opening Apple…" : "Sign in with Apple"} onPress={onAppleSubmit} disabled={loading || googleLoading || appleLoading || biometricUnlocking} style={{ backgroundColor: "#000000" }} />
      ) : null}
      <WideButton tone="ghost" icon="logo-google" label={googleLoading ? "Opening Google…" : "Sign in with Google"} onPress={onGoogleSubmit} disabled={loading || googleLoading || appleLoading || biometricUnlocking} />
      <AltRow actions={[{ label: t("Forgot password?"), onPress: onForgotPassword }, { label: t("Create an account"), onPress: () => navigation.navigate("Register") }, { label: t("Join with a code"), onPress: () => navigation.navigate("Register", { step: "church" }) }]} />
      {isTabletLayout ? null : <View style={{ flex: 1 }} />}
      {isTabletLayout ? null : (
        <View style={{ alignItems: "center" }}>
          <SunsetIllo id="il-usher" width={ui(150)} />
        </View>
      )}
        </>}
      />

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
            <View style={{ gap: ui(6) }}>
              <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h2 }}>{t("Enter verification code")}</Text>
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
              <PrimaryButton label={t("Resend code")} variant="secondary" onPress={resendAdminOtp} disabled={adminOtpLoading} />
              <PrimaryButton label={t("Cancel")} variant="ghost" onPress={closeAdminOtp} disabled={adminOtpLoading} />
            </View>
          </Card>
        </View>
      </Modal>
    </Screen>
  );
}

function PasswordResetScreen({ navigation, route }) {
  const { palette, spacing } = useTheme();
  const viewportWidth = useWindowWidth(); // live on a fold: see scale.js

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
  const { spacing, palette, typography, fonts } = useTheme();
  const { t } = useI18n();
  const { setSession, setProfile, refreshProfile } = useContext(AuthContext);
  const registerScrollRef = useRef(null);
  const [showPassword, setShowPassword] = useState(false);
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
  const [appleLoading, setAppleLoading] = useState(false);
  const [appleAvailable, setAppleAvailable] = useState(false);
  const [profilePhotoLoading, setProfilePhotoLoading] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    const bootstrap = route?.params?.googleBootstrap === true;
    const appleBootstrap = route?.params?.appleBootstrap === true;
    const prefillEmail = String(route?.params?.email || "").trim();
    if ((bootstrap || appleBootstrap) && prefillEmail) {
      setEmail(prefillEmail);
      setEmailConfirm(prefillEmail);
    }
    if (bootstrap) {
      setError("Complete Sign up with Google to create a new account.");
    }
    if (appleBootstrap) {
      setError("Complete Sign up with Apple to create a new account.");
    }
  }, [route?.params?.appleBootstrap, route?.params?.email, route?.params?.googleBootstrap]);

  useEffect(() => {
    let cancelled = false;
    (async () => {
      if (Platform.OS !== "ios") {
        if (!cancelled) setAppleAvailable(false);
        return;
      }
      try {
        const available = await AppleAuthentication.isAvailableAsync();
        if (!cancelled) setAppleAvailable(!!available);
      } catch (_err) {
        if (!cancelled) setAppleAvailable(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, []);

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
        fullName: 120,
        email: 200,
        emailConfirm: 280,
        phone: 360,
        password: 450,
        passwordConfirm: 540,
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
      const scheduleFrame =
        typeof globalThis.requestAnimationFrame === "function" ? globalThis.requestAnimationFrame : (callback) => setTimeout(callback, 0);
      scheduleFrame(() => {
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
    return "";
  }, [joinCode]);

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
      setError(validateRegisterAccountStep() || "Complete your account details first.");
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

  const onAppleRegister = async () => {
    try {
      setAppleLoading(true);
      setError("");
      const credential = await requestAppleIdentityCredential();
      const data = await authenticateAppleMember({
        mode: "continue",
        ...credential,
      });
      const nextProfile = normalizeProfileOrganizationAliases(data?.member || data?.profile || null);
      if (data?.existingAccount === true) {
        await setSession(data);
        await promptEnableBiometricsIfAvailable(nextProfile);
        navigation.replace(resolveMemberHomeRoute(nextProfile));
        return;
      }
      const hasChurch = !!(nextProfile?.organizationId || nextProfile?.churchId);
      await AsyncStorage.removeItem(GOOGLE_SIGNUP_COMPLETION_PENDING_KEY);
      await setSession(data);
      await promptEnableBiometricsIfAvailable(nextProfile);
      if (!hasChurch) {
        navigation.replace("JoinChurch", {
          mode: "join",
        });
        return;
      }
      navigation.replace(resolveMemberHomeRoute(nextProfile));
    } catch (e) {
      const message = e?.message || "Apple sign-up failed";
      if (String(message).toLowerCase().includes("cancelled")) return;
      if (String(e?.code || "").toUpperCase() === "ACCOUNT_EXISTS") {
        navigation.replace("Login", {
          identifier: String(email || "").trim(),
          authNotice: "This Apple account already exists. Use Sign in with Apple.",
        });
        return;
      }
      setError(message);
    } finally {
      setAppleLoading(false);
    }
  };

  const busy = loading || googleLoading || appleLoading;
  const orRow = (
    <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), paddingVertical: ui(2) }}>
      <View style={{ flex: 1, height: ui(1), backgroundColor: palette.border }} />
      <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>or</Text>
      <View style={{ flex: 1, height: ui(1), backgroundColor: palette.border }} />
    </View>
  );
  const eyeToggle = (
    <Pressable accessibilityRole="button" accessibilityLabel={showPassword ? "Hide password" : "Show password"} onPress={() => setShowPassword((current) => !current)} hitSlop={ui(8)}>
      <Ionicons name={showPassword ? "eye-off-outline" : "eye-outline"} size={ui(18)} color={palette.faint} />
    </Pressable>
  );
  const searchPill = (
    <View style={{ height: ui(48), borderRadius: 999, backgroundColor: palette.card, flexDirection: "row", alignItems: "center", gap: ui(10), paddingLeft: ui(16), paddingRight: ui(12), shadowColor: "#101828", shadowOffset: { width: ui(0), height: ui(8) }, shadowOpacity: 0.08, shadowRadius: 24, elevation: 3 }}>
      <Ionicons name="search" size={ui(16)} color={palette.faint} />
      <TextInput
        value={churchQuery}
        onChangeText={setChurchQuery}
        placeholder={t("Start typing your church name\u2026")}
        placeholderTextColor={palette.faint}
        autoCapitalize="words"
        autoCorrect={false}
        style={{ flex: 1, height: ui(48), color: palette.text, fontFamily: fonts.body, fontSize: ui(12.5), padding: ui(0), margin: ui(0) }}
      />
      {churchSearching ? <ActivityIndicator size="small" color={palette.primary} /> : null}
    </View>
  );
  const onBack = registerStep > 1 ? goToPreviousRegisterStep : () => (navigation.canGoBack() ? navigation.goBack() : navigation.navigate("Login"));
  const goSignIn = () => navigation.navigate("LoginForm");

  return (
    <Screen
      scrollViewRef={registerScrollRef}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      backgroundColor={palette.background}
      contentContainerStyle={{ flexGrow: 1, gap: ui(10), paddingBottom: ui(16) }}
    >
      <Ttl
        title={registerStep === 1 ? "Create account" : registerStep === 2 ? "Your church" : "One last thing"}
        left={<Circ icon="chevron-back" label={t("Back")} onPress={onBack} />}
      />
      <View style={{ flexDirection: "row", gap: ui(6) }}>
        {[1, 2, 3].map((step) => (
          <View key={step} style={{ flex: 1, height: ui(4), borderRadius: 999, backgroundColor: step <= registerStep ? palette.primary : palette.border }} />
        ))}
      </View>
      <ErrorBanner message={error} />

      {registerStep === 1 ? (
        <>
          <WideButton tone="ghost" icon="logo-google" label={googleLoading ? "Opening Google…" : "Sign up with Google"} onPress={onGoogleRegister} disabled={busy} />
          {Platform.OS === "ios" || appleAvailable ? (
            <WideButton tone="ghost" icon="logo-apple" label={appleLoading ? "Opening Apple…" : "Sign up with Apple"} onPress={onAppleRegister} disabled={busy} />
          ) : null}
          {orRow}
          <SunsetField label={t("Full name")} value={fullName} onChangeText={setFullName} placeholder="Thabo Mkhize" autoCapitalize="words" textContentType="name" />
          <SunsetField
            label={t("Email")}
            value={email}
            onChangeText={(value) => {
              setEmail(value);
              setEmailConfirm(value);
            }}
            placeholder="thabo@gmail.com"
            keyboardType="email-address"
            autoCapitalize="none"
            textContentType="emailAddress"
          />
          <SunsetField label={t("Phone")} value={phone} onChangeText={setPhone} placeholder="063 000 0000" keyboardType="phone-pad" textContentType="telephoneNumber" />
          <SunsetField
            label={password ? `Password · ${passwordStrengthLabel}` : "Password · at least 8 characters"}
            value={password}
            onChangeText={(value) => {
              setPassword(value);
              setPasswordConfirm(value);
            }}
            placeholder="••••••••"
            secureTextEntry={!showPassword}
            autoCapitalize="none"
            right={eyeToggle}
          />
          <View style={{ flex: 1 }} />
          <WideButton label={t("Continue")} onPress={goToNextRegisterStep} disabled={busy} />
          <View style={{ flexDirection: "row", justifyContent: "center", alignItems: "center", gap: ui(4), paddingVertical: ui(4) }}>
            <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Already have an account?")}</Text>
            <Pressable accessibilityRole="button" onPress={goSignIn} hitSlop={ui(8)} style={({ pressed }) => ({ opacity: pressed ? 0.7 : 1 })}>
              <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{t("Sign in")}</Text>
            </Pressable>
          </View>
        </>
      ) : null}

      {registerStep === 2 ? (
        <>
          <Pressable
            accessibilityRole="button"
            accessibilityLabel={profilePhotoDataUrl ? "Change photo" : "Add photo"}
            onPress={onPickProfilePhoto}
            disabled={profilePhotoLoading || busy}
            style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: ui(12), backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(14), opacity: pressed ? 0.85 : 1 })}
          >
            <ProfilePhotoAvatar profilePhotoDataUrl={profilePhotoDataUrl} fullName={fullName} size={ui(48)} />
            <View style={{ flex: 1, minWidth: ui(0) }}>
              <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>
                {profilePhotoLoading ? "Opening photos…" : profilePhotoDataUrl ? "Change photo" : "Add photo"}
              </Text>
              <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Optional")}</Text>
            </View>
            {profilePhotoDataUrl ? (
              <SmallButton tone="ghost" label={t("Remove")} onPress={() => setProfilePhotoDataUrl("")} disabled={profilePhotoLoading || busy} />
            ) : (
              <Ionicons name="chevron-forward" size={ui(16)} color={palette.faint} />
            )}
          </Pressable>
          {searchPill}
          {churchMatches?.length
            ? churchMatches.map((c) => {
                const churchJoinCode = String(c.joinCode || "").trim().toUpperCase();
                const isSelected =
                  !!churchJoinCode &&
                  churchJoinCode === String(selectedRegisterChurch?.joinCode || "").trim().toUpperCase();
                return (
                  <SunsetRow
                    key={c.id || c.joinCode || c.name}
                    icon="ob-church"
                    image={c.logoUrl || c.logo_url || undefined}
                    title={c.name}
                    meta={c.town || c.city || c.suburb || churchJoinCode}
                    selected={isSelected}
                    trailing={isSelected ? <Ionicons name="checkmark-circle" size={ui(18)} color={palette.primary} /> : null}
                    onPress={() => {
                      setSelectedRegisterChurch(c);
                      setJoinCode(churchJoinCode);
                      setChurchQuery(String(c.name || ""));
                    }}
                  />
                );
              })
            : null}
          {orRow}
          <SunsetField
            label={t("Join code")}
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
          />
          <View style={{ flex: 1 }} />
          <WideButton label={t("Continue")} onPress={goToNextRegisterStep} disabled={busy} />
        </>
      ) : null}

      {registerStep === 3 ? (
        <>
          {/* Sign-up asks only for what it needs (2026-09-22). Address, emergency contact, WhatsApp, occupation and
              baptism all live in Profile › Personal details already, and the app prompts for them there; asking for
              fifteen optional fields on a screen called "Almost there" is what made this feel old. */}
          <View style={{ flexDirection: "row", alignItems: "center", gap: ui(12) }}>
            <SunsetIllo id="il-usher" width={ui(110)} />
            <View style={{ flex: 1, gap: ui(4) }}>
              <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(20), lineHeight: ui(24), letterSpacing: -0.4 }}>{t("Your birthday, then you\u2019re in.")}</Text>
              <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(13), lineHeight: ui(18) }}>{t("Your address, emergency contact and the rest can wait for your profile.")}</Text>
            </View>
          </View>
          {/* Date of birth stays on sign-up: the church wishes members well on the day (notification-jobs.js) and
              age groups in the church's own reports are worked out from it. Everything else waits for Profile. */}
          <SunsetField
            label={t("Date of birth")}
            value={birthDate}
            onChangeText={(value) => setBirthDate(String(value || "").slice(0, 10))}
            placeholder="14-03-1991"
            keyboardType="numbers-and-punctuation"
          />
          <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>
            {t("So your church can wish you well, and group ages for its own reports.")}
          </Text>
          <Mon>{t("Terms")}</Mon>
          <OptToggle
            title={t("I accept the Terms and Privacy")}
            value={acceptTerms && acceptCookies}
            onValueChange={(value) => {
              setAcceptTerms(!!value);
              setAcceptCookies(!!value);
            }}
            disabled={busy}
          />
          <AltRow
            actions={[
              { label: "Terms", onPress: () => Linking.openURL("https://churpay.com/legal/terms") },
              { label: "Privacy", onPress: () => Linking.openURL("https://churpay.com/legal/privacy") },
            ]}
          />
          <View style={{ flex: 1 }} />
          <WideButton label={loading ? "Creating…" : t("Create account")} onPress={onSubmit} disabled={busy} />
        </>
      ) : null}
    </Screen>
  );
}

function VerifyEmailScreen({ navigation, route }) {
  const { spacing, palette, typography, fonts } = useTheme();
  const { t } = useI18n();
  const { setSession, setProfile, refreshProfile } = useContext(AuthContext);
  const codeInputRef = useRef(null);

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
      if (data?.signInRequired || data?.alreadyVerified && !data?.token) {
        navigation.replace("Login", { mode: "member" });
        return;
      }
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

  const codeDigits = String(code || "").replace(/\D/g, "").slice(0, 6);
  const goSignIn = () => navigation.replace("Login", { mode: "member" });

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1, gap: ui(10) }}>
      <Ttl title={t("Verify email")} left={<Circ icon="chevron-back" label={t("Back to sign in")} onPress={goSignIn} />} />
      <BigObj id="ob-cert" />
      <View style={{ alignItems: "center", gap: ui(2) }}>
        <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>{t("We sent a code to")}</Text>
        <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(16) }}>{email || identifier || "your email"}</Text>
      </View>
      <Pressable
        accessibilityRole="button"
        accessibilityLabel="Enter the 6-digit code"
        onPress={() => codeInputRef.current?.focus?.()}
        style={{ flexDirection: "row", justifyContent: "center", gap: ui(8) }}
      >
        {Array.from({ length: 6 }).map((_, index) => {
          const current = index === codeDigits.length;
          return (
            <View
              key={index}
              style={{ width: ui(44), height: ui(52), borderRadius: ui(12), backgroundColor: palette.card, alignItems: "center", justifyContent: "center", borderWidth: current ? 2 : 0, borderColor: palette.primary }}
            >
              <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(22) }}>{codeDigits[index] || ""}</Text>
            </View>
          );
        })}
        <TextInput
          ref={codeInputRef}
          value={codeDigits}
          onChangeText={(value) => setCode(String(value || "").replace(/\D/g, "").slice(0, 6))}
          keyboardType="number-pad"
          textContentType="oneTimeCode"
          autoComplete="sms-otp"
          maxLength={6}
          autoFocus
          caretHidden
          style={{ position: "absolute", opacity: 0, width: ui(1), height: ui(1) }}
        />
      </Pressable>
      {info ? (
        <View style={{ alignItems: "center" }}>
          <SunsetStatus kind="ok">{t("Code sent")}</SunsetStatus>
        </View>
      ) : null}
      <ErrorBanner message={error} />
      <View style={{ flex: 1 }} />
      <WideButton label={loading ? "Verifying…" : "Verify"} onPress={onVerify} disabled={!codeDigits || loading} />
      <AltRow
        actions={[
          { label: resending ? "Resending…" : "Resend code", onPress: onResend },
          { label: "Cancel", muted: true, onPress: goSignIn },
        ]}
      />
    </Screen>
  );
}

function JoinChurchScreen({ navigation, route }) {
  const { spacing, palette, typography, fonts } = useTheme();
  const { t } = useI18n();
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
      const targetChurchId =
        res?.church?.id ||
        res?.organization?.id ||
        responseProfile?.organizationId ||
        responseProfile?.churchId ||
        null;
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
      let nextProfile = normalizeProfileOrganizationAliases(refreshed || responseProfile || profile);
      const nextChurchId = nextProfile?.organizationId || nextProfile?.churchId || null;
      if (targetChurchId && String(nextChurchId || "") !== String(targetChurchId)) {
        nextProfile = normalizeProfileOrganizationAliases(responseProfile || {
          ...profile,
          churchId: targetChurchId,
          organizationId: targetChurchId,
          churchName: res?.church?.name || res?.organization?.name || profile?.churchName || null,
          organizationName: res?.church?.name || res?.organization?.name || profile?.organizationName || null,
        });
        if (nextProfile) setProfile((current) => preserveKnownProfilePhoto(nextProfile, current));
      }
      if (!(nextProfile?.organizationId || nextProfile?.churchId)) {
        throw new Error("Church switch did not apply. Please try again.");
      }
      if (targetChurchId && String(nextProfile.organizationId || nextProfile.churchId || "") !== String(targetChurchId)) {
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

  const title = isSwitchMode ? "Switch church" : "Find your church";
  const selectedName = String(selectedChurch?.name || "").trim();
  const primaryLabel = loading
    ? "Saving…"
    : isSwitchMode
    ? selectedName
      ? `Switch to ${selectedName}`
      : "Switch church"
    : selectedName
    ? `Join ${selectedName}`
    : "Join church";
  const orRow = (
    <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), paddingVertical: ui(2) }}>
      <View style={{ flex: 1, height: ui(1), backgroundColor: palette.border }} />
      <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>or</Text>
      <View style={{ flex: 1, height: ui(1), backgroundColor: palette.border }} />
    </View>
  );

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1, gap: ui(10) }}>
      <Ttl title={title} left={navigation.canGoBack() ? <Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} /> : null} />
      <View style={{ height: ui(48), borderRadius: 999, backgroundColor: palette.card, flexDirection: "row", alignItems: "center", gap: ui(10), paddingLeft: ui(16), paddingRight: ui(12), shadowColor: "#101828", shadowOffset: { width: ui(0), height: ui(8) }, shadowOpacity: 0.08, shadowRadius: 24, elevation: 3 }}>
        <Ionicons name="search" size={ui(16)} color={palette.faint} />
        <TextInput
          value={churchQuery}
          onChangeText={setChurchQuery}
          placeholder={t("Start typing your church name\u2026")}
          placeholderTextColor={palette.faint}
          autoCapitalize="words"
          autoCorrect={false}
          style={{ flex: 1, height: ui(48), color: palette.text, fontFamily: fonts.body, fontSize: ui(12.5), padding: ui(0), margin: ui(0) }}
        />
        {churchSearching ? <ActivityIndicator size="small" color={palette.primary} /> : null}
      </View>
      {churchMatches?.length
        ? churchMatches.map((c) => {
            const churchJoinCode = String(c.joinCode || "").trim().toUpperCase();
            const isSelected =
              !!churchJoinCode && churchJoinCode === String(selectedChurch?.joinCode || "").trim().toUpperCase();
            return (
              <SunsetRow
                key={c.id || c.joinCode || c.name}
                icon="ob-church"
                image={c.logoUrl || c.logo_url || undefined}
                title={c.name}
                meta={c.town || c.city || c.suburb || churchJoinCode}
                selected={isSelected}
                trailing={isSelected ? <Ionicons name="checkmark-circle" size={ui(18)} color={palette.primary} /> : null}
                onPress={() => {
                  setJoinCode(churchJoinCode);
                  setChurchQuery(String(c.name || ""));
                  setSelectedChurch(c);
                }}
              />
            );
          })
        : null}
      {orRow}
      <SunsetField
        label={t("Join code")}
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
        placeholder="GCCOC-1234"
        autoCapitalize="characters"
      />
      <ErrorBanner message={error} />
      <View style={{ flex: 1 }} />
      <View style={{ alignItems: "center" }}>
        <SunsetIllo id="il-usher" width={ui(110)} />
      </View>
      <WideButton label={primaryLabel} onPress={onSubmit} disabled={!joinCode || loading} style={{ marginBottom: ui(12) }} />
    </Screen>
  );
}

function IosGivingLinkScreen({ navigation }) {
  const { spacing, palette, typography, radius, scheme, art } = useTheme();
  const { t } = useI18n();
  const { profile, token, refreshProfile } = useContext(AuthContext);
  const [opening, setOpening] = useState(false);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [hydratedJoinCode, setHydratedJoinCode] = useState("");
  const [givingProfile, setGivingProfile] = useState({
    totalAmount: 0,
    totalCount: 0,
    monthlyAmount: 0,
    monthlyCount: 0,
    recentRows: [],
  });
  const [error, setError] = useState("");
  const showMemberTabs = !isKioskMode(profile);
  const churchName =
    profile?.churchName ||
    profile?.organizationName ||
    profile?.church?.name ||
    profile?.organization?.name ||
    "your church";
  const profileJoinCode = getProfileJoinCode(profile);
  const joinCode = profileJoinCode || hydratedJoinCode;

  useEffect(() => {
    if (profileJoinCode) setHydratedJoinCode(profileJoinCode);
  }, [profileJoinCode]);

  const resolveGivingJoinCode = useCallback(async () => {
    let nextJoinCode = getProfileJoinCode(profile);
    if (nextJoinCode) {
      setHydratedJoinCode(nextJoinCode);
      return nextJoinCode;
    }

    const refreshed = await safe(refreshProfile());
    nextJoinCode = getProfileJoinCode(refreshed);
    if (nextJoinCode) {
      setHydratedJoinCode(nextJoinCode);
      return nextJoinCode;
    }

    const churchRes = await safe(getMyChurchProfile());
    nextJoinCode = getProfileJoinCode(churchRes?.church || churchRes?.organization || churchRes);
    if (nextJoinCode) {
      setHydratedJoinCode(nextJoinCode);
      return nextJoinCode;
    }

    return "";
  }, [profile, refreshProfile]);

  const loadGivingHistory = useCallback(async ({ silent = false } = {}) => {
    if (!token) {
      navigation.replace("Login");
      return;
    }

    try {
      if (!silent) setLoading(true);
      setError("");
      const txRes = await listTransactions({ limit: 200 });
      const nextSummary = summarizeMemberGivingTransactions(txRes?.transactions || []);
      setGivingProfile(nextSummary);
    } catch (err) {
      setError(err?.message || "We could not load your giving history right now.");
    } finally {
      if (!silent) setLoading(false);
    }
  }, [navigation, token]);

  useEffect(() => {
    if (!token) {
      navigation.replace("Login");
      return;
    }
    if (!joinCode) void resolveGivingJoinCode();
    loadGivingHistory();
    const unsubscribe = navigation.addListener("focus", () => {
      loadGivingHistory({ silent: true });
    });
    return unsubscribe;
  }, [joinCode, loadGivingHistory, navigation, resolveGivingJoinCode, token]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadGivingHistory({ silent: true });
    setRefreshing(false);
  }, [loadGivingHistory]);

  const openGivingPage = async () => {
    try {
      setOpening(true);
      setError("");
      const nextJoinCode = await resolveGivingJoinCode();
      if (!nextJoinCode) {
        setError("We could not find your church giving page yet. Please refresh or rejoin your church.");
        return;
      }
      await openExternalDonationCheckout(buildPublicGivingUrl({ joinCode: nextJoinCode }));
    } catch (err) {
      setError(err?.message || "Could not open the giving page.");
    } finally {
      setOpening(false);
    }
  };

  if (!token) return <BootScreen />;

  const recentGiftRows = givingProfile.recentRows?.length
    ? givingProfile.recentRows
    : [
        { id: "empty-giving", fundName: "Giving history", reference: "No gift yet", amount: 0, createdAt: null },
      ];
  const givingSummarySurface = palette.text;
  const givingSummaryText = scheme === "dark" ? Brand.colors.light.text : Brand.colors.dark.text;
  const givingSummaryMuted = scheme === "dark" ? Brand.colors.light.muted : "rgba(250,250,249,0.72)";
  const givingSummarySubtle = scheme === "dark" ? "rgba(0,0,0,0.50)" : "rgba(250,250,249,0.58)";

  const providerWordIos = (tx) => {
    const provider = String(tx?.provider || "").toLowerCase();
    if (provider === "cash") return "Cash";
    if (provider === "eft") return "EFT";
    if (provider === "payshap") return "PayShap";
    return "Card";
  };
  const historyRows = (givingProfile.recentRows || []).slice(0, 8);
  const totalGivenIos = Number(givingProfile.totalAmount || 0);

  return (
    <Screen
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="Give" profile={profile} /> : null}
      backgroundColor={palette.background}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
    >
      <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: ui(12), backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(14) }}>
        <View style={{ flex: 1, minWidth: ui(0) }}>
          <Text style={{ color: palette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Your church")}</Text>
          <Text numberOfLines={1} style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{churchName}</Text>
        </View>
        <Pressable hitSlop={ui(10)} accessibilityRole="button" onPress={() => switchGivingMode(navigation, "EXTERNAL", {})}>
          <Text style={{ color: art.artDark, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{t("Change")}</Text>
        </Pressable>
      </View>

      <Pressable
        accessibilityRole="button"
        onPress={() => navigation.navigate("MemberTransactions")}
        style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(8), paddingHorizontal: ui(12), opacity: pressed ? 0.85 : 1 })}
      >
        <SunsetIllo id="ob-cert" width={ui(40)} />
        <View style={{ flex: 1, minWidth: ui(0) }}>
          <Text style={{ color: palette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Given this year")}</Text>
          <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{money(totalGivenIos)}</Text>
        </View>
        {totalGivenIos > 0 ? <SunsetStatus kind="soft">18A in Feb</SunsetStatus> : null}
        <Ionicons name="chevron-forward" size={ui(16)} color={palette.faint} />
      </Pressable>

      <View style={{ alignItems: "center", paddingVertical: ui(6) }}>
        <SunsetIllo id="il-give" width={ui(170)} />
      </View>

      <WideButton icon="open-outline" label={opening ? "Opening…" : "Open giving website"} onPress={openGivingPage} disabled={opening} />
      <ErrorBanner message={error} />

      {loading ? <LoadingCards count={2} /> : null}
      {!loading && historyRows.length ? (
        <>
          <Mon>{t("Giving history")}</Mon>
          {historyRows.map((tx, index) => {
            const word = statusWordFor(tx?.status);
            return (
              <TxRow
                key={String(tx?.id || tx?.reference || index)}
                icon={fundIconId({ name: tx?.fundName, code: tx?.fundCode })}
                title={`${tx?.fundName || tx?.fundCode || "Gift"} · ${money(tx?.amount || 0)}`}
                meta={[tx?.createdAt ? formatDateLabel(tx.createdAt) : null, providerWordIos(tx)].filter(Boolean).join(" · ")}
                trailing={word.word ? <SunsetStatus kind={word.kind}>{word.word}</SunsetStatus> : null}
              />
            );
          })}
        </>
      ) : null}
      {!loading && !historyRows.length && !error ? (
        <SunsetEmpty icon="ob-coins" title={t("No gifts yet")} text={t("Your first gift shows here as soon as it lands.")} />
      ) : null}
    </Screen>
  );
}

function GiveScreen({ navigation, route }) {
  const isTabletLayout = useIsTablet();
  const { spacing, palette, typography, radius, scheme, art } = useTheme();
  const { t } = useI18n();
  const windowWidth = useWindowWidth(); // live on a fold: see scale.js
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
  const [anonymousGiving, setAnonymousGiving] = useState(false);
  const [givingComposerOpen, setGivingComposerOpen] = useState(false);
  const [fundPickerOpen, setFundPickerOpen] = useState(false);
  const [fundSearch, setFundSearch] = useState("");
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

  // Quick amounts come from the church's giving options (beta Admin › Settings); the lock's four are the default.
  const churchQuickAmounts = Array.isArray(profile?.church?.quickAmounts) ? profile.church.quickAmounts.map(Number).filter((n) => Number.isFinite(n) && n > 0) : [];
  const quickAmounts = churchQuickAmounts.length >= 2 ? churchQuickAmounts.slice(0, 6) : [50, 100, 200, 500];

  const onChangeAmount = (raw) => {
    setAmount(normalizeCurrencyInput(raw));
  };
  const appendAmountDigit = useCallback((digit) => {
    setError("");
    setAmount((current) => appendCurrencyInputKey(current, digit));
  }, []);
  const deleteAmountDigit = useCallback(() => {
    setError("");
    setAmount((current) => deleteCurrencyInputKey(current));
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
      anonymousGiving,
    });
  };

  const openFundSheet = useCallback(() => {
    setGivingComposerOpen(false);
    setFundPickerOpen(true);
  }, []);
  const closeFundSheet = useCallback(() => {
    if (givingComposerOpen || fundPickerOpen) {
      setGivingComposerOpen(false);
      setFundPickerOpen(false);
      setFundSearch("");
      return;
    }
    fundSheetRef.current?.close?.();
  }, [givingComposerOpen, fundPickerOpen]);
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
  const numpadKeys = CURRENCY_NUMPAD_KEYS;
  const anonymousGivingToggle = (
    <View
      style={{
        minHeight: ui(58),
        borderRadius: radius.md,
        backgroundColor: memberPalette.card,
        borderWidth: 1,
        borderColor: anonymousGiving ? memberPalette.primary : memberPalette.border,
        paddingHorizontal: spacing.lg,
        paddingVertical: spacing.md,
        flexDirection: "row",
        alignItems: "center",
        justifyContent: "space-between",
        gap: spacing.md,
      }}
    >
      <View style={{ flex: 1, gap: ui(2) }}>
        <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: ui(13) }}>{t("Give anonymously")}</Text>
        <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(11), lineHeight: ui(15) }}>{t("Church reports show Anonymous donor")}</Text>
      </View>
      <Switch
        value={!!anonymousGiving}
        onValueChange={(value) => setAnonymousGiving(!!value)}
        trackColor={{ false: memberPalette.border, true: memberPalette.primary }}
        thumbColor={anonymousGiving ? memberPalette.card : memberPalette.muted}
      />
    </View>
  );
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
          gap: ui(14),
        }}
      >
        <View
          style={{
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            minHeight: ui(36),
          }}
        >
          <View style={{ width: ui(36) }} />
          <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.display, fontSize: ui(16), lineHeight: ui(20) }}>{t("Give")}</Text>
          <Pressable
            onPress={closeFundSheet}
            style={({ pressed }) => ({
              width: ui(36),
              height: ui(36),
              borderRadius: ui(18),
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: memberPalette.card,
              opacity: pressed ? 0.7 : 1,
            })}
          >
            <Ionicons name="close" size={ui(18)} color={memberPalette.muted} />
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
                <View style={{ flex: 1, gap: ui(2) }}>
                  <Text
                    style={{
                      color: memberPalette.muted,
                      fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                      fontSize: ui(10),
                      letterSpacing: 1.4,
                      textTransform: "uppercase",
                    }}
                  >{t("Fund")}</Text>
                  <Text
                    numberOfLines={1}
                    style={{
                      color: memberPalette.text,
                      fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                      fontSize: ui(15),
                    }}
                  >
                    {selected?.name || "Choose fund"}
                  </Text>
                </View>
                <Ionicons name="chevron-down" size={ui(16)} color={memberPalette.muted} />
              </View>
              <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
                {funds.slice(0, 8).map((fund, fundIndex) => {
                  const active = selected?.id === fund.id;
                  const isMoreTile = funds.length > 8 && fundIndex === 7;
                  return (
                    <SunsetTile
                      key={fund.id}
                      label={isMoreTile ? "More" : fund.name || fund.code || "Fund"}
                      icon={isMoreTile ? "ob-more" : fundIconId(fund)}
                      selected={active && !isMoreTile}
                      iconWidth={ui(48)}
                      style={{ width: "31%", minHeight: ui(96) }}
                      onPress={() => {
                        if (isMoreTile) { setFundPickerOpen(true); return; }
                        setSelected(fund);
                        setError("");
                      }}
                    />
                  );
                })}
              </View>
            </View>

            <View
              style={{
                minHeight: ui(132),
                alignItems: "center",
                justifyContent: "center",
                paddingVertical: spacing.lg,
              }}
            >
              <Text
                style={{
                  color: memberPalette.muted,
                  fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                  fontSize: ui(11),
                  letterSpacing: 1.4,
                  textTransform: "uppercase",
                  marginBottom: ui(10),
                }}
              >{t("Amount")}</Text>
              <Text
                style={{
                  color: memberPalette.text,
                  fontFamily: Brand.fonts.display,
                  fontSize: ui(54),
                  lineHeight: ui(58),
                  letterSpacing: -2.2,
                  textAlign: "center",
                }}
              >
                <Text style={{ fontSize: ui(24), lineHeight: ui(30) }}>R </Text>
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
                minHeight: ui(48),
                borderRadius: radius.pill,
                backgroundColor: memberPalette.card,
                borderWidth: 1,
                borderColor: memberPalette.border,
                padding: ui(4),
                flexDirection: "row",
                gap: ui(4),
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
                        fontSize: ui(13),
                      }}
                    >
                      {t(option.label)}
                    </Text>
                  </Pressable>
                );
              })}
            </View>

            <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
              {numpadKeys.map((key, index) => {
                if (!key) return <View key={`empty-${index}`} style={{ width: "31.7%", height: ui(76) }} />;
                const isDelete = key === "delete";
                return (
                  <Pressable
                    key={key}
                    onPress={() => (isDelete ? deleteAmountDigit() : appendAmountDigit(key))}
                    style={({ pressed }) => ({
                      width: "31.7%",
                      height: ui(76),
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
                      <Ionicons name="backspace-outline" size={ui(22)} color={memberPalette.text} />
                    ) : (
                      <Text
                        style={{
                          color: memberPalette.text,
                          fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body,
                          fontSize: ui(26),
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
                  minHeight: ui(44),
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
                <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: ui(13) }}>{t("Tithe calculator")}</Text>
                <Ionicons name={showTitheCalculator ? "chevron-up" : "chevron-down"} size={ui(16)} color={memberPalette.primary} />
              </Pressable>
            ) : null}

            {isTitheFundSelected && showTitheCalculator ? (
              <Card style={{ gap: spacing.sm, backgroundColor: memberPalette.card, borderColor: memberPalette.border }} padding={spacing.md}>
                <TextField
                  label={t("Income amount")}
                  value={titheIncome}
                  onChangeText={(raw) => setTitheIncome(normalizeCurrencyInput(raw))}
                  placeholder="R 5000.00"
                  keyboardType="decimal-pad"
                  InputComponent={BottomSheetTextInput}
                />
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
                  <Text style={{ color: memberPalette.muted }}>{t("Suggested tithe")}</Text>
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

            {anonymousGivingToggle}

            <Pressable
              onPress={onContinue}
              disabled={!canConfirmGift}
              style={({ pressed }) => ({
                minHeight: ui(52),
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
                  fontSize: ui(15),
                }}
              >
                {givingFrequency === "once" ? t("Confirm Gift") : t(givingFrequency === "weekly" ? "Set Up Weekly" : "Set Up Monthly")}
              </Text>
              <View
                style={{
                  minWidth: ui(72),
                  minHeight: ui(30),
                  borderRadius: radius.pill,
                  backgroundColor: memberPalette.focus,
                  alignItems: "center",
                  justifyContent: "center",
                  paddingHorizontal: spacing.sm,
                }}
              >
                <Text
                  style={{ color: memberPalette.onPrimary, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: ui(12) }}
                >
                  {money(Number(amount || 0))}
                </Text>
              </View>
            </Pressable>

            <Text style={{ color: memberPalette.muted, fontSize: ui(11), textAlign: "center", fontFamily: Brand.fonts.bodyMedium || Brand.fonts.body }}>{t("Receipt by SMS after confirmation")}</Text>
          </>
        ) : (
          <Card style={{ alignItems: "center", gap: spacing.md, borderWidth: 1, borderColor: memberPalette.border, backgroundColor: memberPalette.card }}>
            <Text style={{ color: memberPalette.text, fontSize: typography.h2, fontWeight: "700", textAlign: "center" }}>{t("No active funds")}</Text>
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

  if (fundPickerOpen) {
    const query = fundSearch.trim().toLowerCase();
    const shownFunds = funds.filter(
      (fund) => !query || String(fund?.name || "").toLowerCase().includes(query) || String(fund?.code || "").toLowerCase().includes(query)
    );
    return (
      <Screen bottomBar={null} backgroundColor={memberPalette.background} horizontalPadding={16} verticalPadding={12} sectionGap={12}>
        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}>
          <Pressable
            onPress={closeFundSheet}
            accessibilityRole="button"
            accessibilityLabel="Close"
            style={({ pressed }) => ({ width: ui(38), height: ui(38), borderRadius: ui(19), backgroundColor: memberPalette.card, alignItems: "center", justifyContent: "center", opacity: pressed ? 0.7 : 1 })}
          >
            <Ionicons name="close" size={ui(18)} color={memberPalette.text} />
          </Pressable>
          <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{t("Choose fund")}</Text>
          <View style={{ width: ui(38) }} />
        </View>
        <View style={{ height: ui(48), borderRadius: 999, backgroundColor: memberPalette.card, flexDirection: "row", alignItems: "center", gap: ui(10), paddingLeft: ui(16), paddingRight: ui(8) }}>
          <Ionicons name="search" size={ui(16)} color={memberPalette.faint} />
          <RNTextInput
            value={fundSearch}
            onChangeText={setFundSearch}
            placeholder={`Search ${funds.length} funds`}
            placeholderTextColor={memberPalette.faint}
            autoCorrect={false}
            style={{ flex: 1, color: memberPalette.text, fontFamily: Brand.fonts.body, fontSize: ui(13), padding: ui(0) }}
          />
        </View>
        {!query && funds.length > 8 ? (
          <>
            <Mon>{t("Featured")}</Mon>
            <View style={{ gap: ui(6) }}>
              {funds.slice(0, 4).map((fund) => {
                const on = selected?.id === fund.id;
                return (
                  <SunsetRow
                    key={`featured-${fund.id}`}
                    icon={fundIconId(fund)}
                    title={fund.name || fund.code || "Fund"}
                    meta={fund.code ? String(fund.code).toUpperCase() : undefined}
                    selected={on}
                    trailing={on ? <Ionicons name="checkmark-circle" size={ui(18)} color={memberPalette.primary} /> : <View style={{ width: ui(18) }} />}
                    onPress={() => {
                      setSelected(fund);
                      setError("");
                      closeFundSheet();
                    }}
                  />
                );
              })}
            </View>
          </>
        ) : null}
        <Text style={{ color: memberPalette.faint, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12), letterSpacing: 0.7, textTransform: "uppercase", marginTop: ui(2) }}>
          {query ? t("Results") : t("All funds")}
        </Text>
        <View style={{ gap: ui(6) }}>
          {(query || funds.length <= 8 ? shownFunds : shownFunds.filter((fund) => !funds.slice(0, 4).some((f) => f.id === fund.id))).map((fund) => {
            const on = selected?.id === fund.id;
            return (
              <SunsetRow
                key={fund.id}
                icon={fundIconId(fund)}
                title={fund.name || fund.code || "Fund"}
                meta={fund.code ? String(fund.code).toUpperCase() : undefined}
                selected={on}
                trailing={on ? <Ionicons name="checkmark-circle" size={ui(18)} color={memberPalette.primary} /> : <View style={{ width: ui(18) }} />}
                onPress={() => {
                  setSelected(fund);
                  setError("");
                  closeFundSheet();
                }}
              />
            );
          })}
          {!shownFunds.length ? (
            <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(13), textAlign: "center", paddingVertical: ui(24) }}>{t("No fund matches that.")}</Text>
          ) : null}
        </View>
      </Screen>
    );
  }

  const fundTilesAcross = tilesAcross(4, windowWidth);
  const fundTileWidth = Math.floor((tileRowWidth(windowWidth, ui(32)) - ui(8) * (fundTilesAcross - 1)) / fundTilesAcross);
  const totalGiven = Number(givingProfile.totalAmount || 0);
  const lastGift = recentGifts[0];
  const lastGiftStatus = lastGift ? statusWordFor(lastGift.status) : null;
  const lastGiftProvider = (() => {
    const provider = String(lastGift?.provider || "").toLowerCase();
    if (provider === "cash") return "Cash";
    if (provider === "eft") return "EFT";
    if (provider === "payshap") return "PayShap";
    return "Card";
  })();
  const externalAmount = Number.isFinite(Number(amount)) && Number(amount) > 0 ? Number(amount) : undefined;

  // On a tablet these move to the right column (see TwoColumns): what you have given this year and your last gifts
  // are what the phone can only reach by scrolling, so a wide screen shows them beside the giving instead of under it.
  const givenThisYearCard = (
  <Pressable
    accessibilityRole="button"
    onPress={() => navigation.navigate("MemberTransactions")}
    style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: memberPalette.card, borderRadius: ui(16), paddingVertical: ui(8), paddingHorizontal: ui(12), opacity: pressed ? 0.85 : 1 })}
  >
    <SunsetIllo id="ob-cert" width={ui(40)} />
    <View style={{ flex: 1, minWidth: ui(0) }}>
      <Text style={{ color: memberPalette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Given this year")}</Text>
      <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{money(totalGiven)}</Text>
    </View>
    {totalGiven > 0 ? <SunsetStatus kind="soft">18A in Feb</SunsetStatus> : null}
    <Ionicons name="chevron-forward" size={ui(16)} color={memberPalette.faint} />
  </Pressable>
  );
  const lastGiftCard = lastGift ? (
    <Pressable
      accessibilityRole="button"
      onPress={() => navigation.navigate("MemberTransactions")}
      style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: ui(8), backgroundColor: memberPalette.card, borderRadius: ui(16), paddingVertical: ui(9), paddingHorizontal: ui(12), opacity: pressed ? 0.85 : 1 })}
    >
      <Text numberOfLines={1} style={{ flex: 1, color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>
        {[lastGift.createdAt ? formatDateLabel(lastGift.createdAt) : null, lastGiftProvider, money(Number(lastGift.amount || 0))].filter(Boolean).join(" · ")}
      </Text>
      {lastGiftStatus?.word ? <SunsetStatus kind={lastGiftStatus.kind}>{lastGiftStatus.word}</SunsetStatus> : null}
    </Pressable>
  ) : null;
  const tabletGiftList = recentGifts.length ? (
    <View style={{ gap: ui(8) }}>
      <Text style={{ color: memberPalette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Your last gifts")}</Text>
      {recentGifts.slice(0, 6).map((gift) => (
        <Pressable
          key={String(gift.id)}
          accessibilityRole="button"
          onPress={() => navigation.navigate("MemberTransactions")}
          style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: memberPalette.card, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12), opacity: pressed ? 0.85 : 1 })}
        >
          <View style={{ flex: 1, minWidth: ui(0) }}>
            <Text numberOfLines={1} style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(13) }}>
              {[gift.fundName, money(Number(gift.amount || 0))].filter(Boolean).join(" \u00b7 ")}
            </Text>
            <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(11) }}>
              {gift.createdAt ? formatDateLabel(gift.createdAt) : ""}
            </Text>
          </View>
          <Ionicons name="checkmark-circle" size={ui(17)} color={memberPalette.primary} />
        </Pressable>
      ))}
    </View>
  ) : null;

  return (
    <Screen
      overlay={null}
      tabletWide
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="Give" profile={profile} /> : null}
      backgroundColor={memberPalette.background}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
    >
      <TwoColumns
        rightOnlyOnTablet
        left={
          <>
      {/* church header */}
      <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: ui(12), backgroundColor: memberPalette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(14) }}>
        <View style={{ flex: 1, minWidth: ui(0) }}>
          <Text style={{ color: memberPalette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Your church")}</Text>
          <Text numberOfLines={1} style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{churchName}</Text>
        </View>
        <Pressable hitSlop={ui(10)} accessibilityRole="button" onPress={() => switchGivingMode(navigation, "EXTERNAL", { amount: externalAmount })}>
          <Text style={{ color: art.artDark, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{t("Change")}</Text>
        </Pressable>
      </View>

      {givenThisYearCard}

      {loading && !funds.length ? <LoadingCards count={2} /> : null}

      {/* funds, four across, eight at most */}
      {funds.length ? (
        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(8) }}>
          {funds.slice(0, 8).map((fund, fundIndex) => {
            const isMoreTile = funds.length > 8 && fundIndex === 7;
            if (isMoreTile) {
              return (
                <Pressable
                  key="more-funds"
                  accessibilityRole="button"
                  accessibilityLabel="More funds"
                  onPress={openFundSheet}
                  style={({ pressed }) => ({ width: fundTileWidth, alignItems: "center", justifyContent: "center", gap: ui(4), backgroundColor: memberPalette.card, borderRadius: ui(16), paddingVertical: ui(8), paddingHorizontal: ui(4), opacity: pressed ? 0.85 : 1 })}
                >
                  <View style={{ width: ui(44), height: ui(40), borderRadius: ui(12), backgroundColor: art.pale2, alignItems: "center", justifyContent: "center" }}>
                    <Text style={{ color: art.artDark, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>+{funds.length - 7}</Text>
                  </View>
                  <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{t("More")}</Text>
                </Pressable>
              );
            }
            return (
              <SunsetTile
                key={fund.id}
                label={fund.name || fund.code || "Fund"}
                icon={fundIconId(fund)}
                selected={selected?.id === fund.id}
                iconWidth={ui(44)}
                style={{ width: fundTileWidth, borderRadius: ui(16), paddingVertical: ui(8), paddingHorizontal: ui(4) }}
                onPress={() => {
                  setSelected(fund);
                  setError("");
                }}
              />
            );
          })}
        </View>
      ) : null}

      {/* amount */}
      <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "center", gap: ui(4), paddingTop: ui(6) }}>
        <Text style={{ color: memberPalette.primary, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(18) }}>R</Text>
        <RNTextInput
          value={amount}
          onChangeText={(raw) => {
            setAmount(normalizeCurrencyInput(raw));
            setError("");
          }}
          keyboardType="decimal-pad"
          placeholder="0"
          placeholderTextColor={memberPalette.faint}
          accessibilityLabel="Amount"
          style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(44), letterSpacing: -1.2, minWidth: ui(72), maxWidth: "72%", textAlign: "center", padding: ui(0) }}
        />
      </View>
      {amount && Number.parseFloat(String(amount || "")) < MINIMUM_GIFT_AMOUNT ? (
        <Text style={{ color: memberPalette.danger, fontFamily: Brand.fonts.body, fontSize: typography.small, textAlign: "center" }}>
          Minimum gift amount is R{MINIMUM_GIFT_AMOUNT}
        </Text>
      ) : null}

      {/* quick amounts */}
      <View style={{ flexDirection: "row", justifyContent: "center", gap: ui(6) }}>
        {quickAmounts.map((value) => {
          const on = Number(amount) === value;
          return (
            <Pressable
              key={value}
              accessibilityRole="button"
              onPress={() => {
                setAmount(String(value));
                setError("");
              }}
              style={({ pressed }) => ({ paddingVertical: ui(7), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: on ? memberPalette.primary : memberPalette.card, borderWidth: 1, borderColor: on ? memberPalette.primary : memberPalette.border, opacity: pressed ? 0.85 : 1 })}
            >
              <Text style={{ color: on ? memberPalette.onPrimary : memberPalette.text, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>R{value}</Text>
            </Pressable>
          );
        })}
      </View>

      {/* once / weekly / monthly */}
      <View style={{ flexDirection: "row", backgroundColor: memberPalette.card, borderRadius: 999, padding: ui(4) }}>
        {frequencyOptions.map((option) => {
          const on = givingFrequency === option.key;
          return (
            <Pressable
              key={option.key}
              accessibilityRole="button"
              accessibilityState={{ selected: on }}
              onPress={() => setGivingFrequency(option.key)}
              style={{ flex: 1, alignItems: "center", paddingVertical: ui(8), borderRadius: 999, backgroundColor: on ? memberPalette.primary : "transparent" }}
            >
              <Text style={{ color: on ? memberPalette.onPrimary : memberPalette.muted, fontFamily: on ? Brand.fonts.bodyMedium : Brand.fonts.body, fontSize: ui(12) }}>{option.label}</Text>
            </Pressable>
          );
        })}
      </View>

      {/* suggested tithe */}
      {isTitheFundSelected ? (
        <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: art.pale2, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
          <SunsetIllo id="ob-cert" width={ui(40)} />
          <View style={{ flex: 1, minWidth: ui(0) }}>
            <Text style={{ color: art.artDark, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{t("Suggested tithe")}</Text>
            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "flex-end", gap: ui(8), marginTop: ui(2) }}>
              <View>
                <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Income")}</Text>
                <RNTextInput
                  value={titheIncome}
                  onChangeText={(raw) => setTitheIncome(normalizeCurrencyInput(raw))}
                  keyboardType="decimal-pad"
                  placeholder="R 5 000,00"
                  placeholderTextColor={memberPalette.faint}
                  accessibilityLabel="Income amount"
                  style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12), padding: ui(0), minWidth: ui(96) }}
                />
              </View>
              <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(16) }}>{money(titheAmount)}</Text>
            </View>
          </View>
          <Pressable hitSlop={ui(10)} accessibilityRole="button" onPress={applyTitheAmount} disabled={!titheAmount}>
            <Text style={{ color: memberPalette.primary, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12), opacity: titheAmount ? 1 : 0.5 }}>{t("Use")}</Text>
          </Pressable>
        </View>
      ) : null}

      <Pressable
        accessibilityRole="button"
        onPress={onContinue}
        disabled={!canConfirmGift}
        style={({ pressed }) => ({ height: ui(54), borderRadius: 999, backgroundColor: memberPalette.primary, alignItems: "center", justifyContent: "center", opacity: !canConfirmGift ? 0.45 : pressed ? 0.84 : 1 })}
      >
        <Text style={{ color: memberPalette.onPrimary, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>
          {givingFrequency === "once" ? t("Confirm Gift") : t(givingFrequency === "weekly" ? "Set Up Weekly" : "Set Up Monthly")}
        </Text>
      </Pressable>
            {lastGiftCard}
            <ErrorBanner message={error} />
          </>
        }
        right={
          <>
            {givenThisYearCard}
            {tabletGiftList}
            {lastGiftCard}
          </>
        }
      />
    </Screen>
  );
}

function ExternalGivingScreen({ navigation, route, embedded = false }) {
  const { spacing, palette, typography, radius, art } = useTheme();
  const { t } = useI18n();
  const windowWidth = useWindowWidth(); // live on a fold: see scale.js
  const { profile, token } = useContext(AuthContext);
  const memberPalette = palette;
  const [funds, setFunds] = useState([]);
  const [loading, setLoading] = useState(false);
  const [selected, setSelected] = useState(null);
  const [amount, setAmount] = useState("");
  const [titheIncome, setTitheIncome] = useState("");
  const [showTitheCalculator, setShowTitheCalculator] = useState(false);
  const [givingFrequency, setGivingFrequency] = useState("once");
  const [anonymousGiving, setAnonymousGiving] = useState(false);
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
    setAmount((current) => appendCurrencyInputKey(current, digit));
  }, []);
  const deleteAmountDigit = useCallback(() => {
    setError("");
    setAmount((current) => deleteCurrencyInputKey(current));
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
        anonymous: anonymousGiving,
      },
      anonymousGiving,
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
  const numpadKeys = CURRENCY_NUMPAD_KEYS;
  const anonymousGivingToggle = (
    <View
      style={{
        minHeight: ui(58),
        borderRadius: radius.md,
        backgroundColor: memberPalette.card,
        borderWidth: 1,
        borderColor: anonymousGiving ? memberPalette.primary : memberPalette.border,
        paddingHorizontal: spacing.lg,
        paddingVertical: spacing.md,
        flexDirection: "row",
        alignItems: "center",
        justifyContent: "space-between",
        gap: spacing.md,
      }}
    >
      <View style={{ flex: 1, gap: ui(2) }}>
        <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body, fontSize: ui(13) }}>{t("Give anonymously")}</Text>
        <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(11), lineHeight: ui(15) }}>{t("Recipient reports show Anonymous donor")}</Text>
      </View>
      <Switch
        value={!!anonymousGiving}
        onValueChange={(value) => setAnonymousGiving(!!value)}
        trackColor={{ false: memberPalette.border, true: memberPalette.primary }}
        thumbColor={anonymousGiving ? memberPalette.card : memberPalette.muted}
      />
    </View>
  );

  const openIosExternalGivingPage = async () => {
    try {
      setError("");
      const requestedJoinCode = String(externalJoinCode || loadedJoinCode || routeJoinCode || "").trim().toUpperCase();
      if (!requestedJoinCode) {
        setError("Enter a church join code to open the giving website.");
        return;
      }
      await openExternalDonationCheckout(
        buildPublicGivingUrl({
          joinCode: requestedJoinCode,
          fundCode: routeFundCode || undefined,
          amount: route?.params?.amount,
          project: route?.params?.projectSlug || route?.params?.projectId || route?.params?.project,
        })
      );
    } catch (err) {
      setError(err?.message || "Could not open the giving website.");
    }
  };

  const externalQuick = [50, 100, 200, 500];
  const externalTilesAcross = tilesAcross(4, windowWidth);
  const externalTileWidth = Math.floor((tileRowWidth(windowWidth, ui(32)) - ui(8) * (externalTilesAcross - 1)) / externalTilesAcross);
  const churchLoaded = Boolean(externalContext?.church?.id);
  const hostedOnly = USE_HOSTED_GIVING_IN_APP; // iPhone uses the same flow now: only the Paystack page opens, as a sheet
  const goHome = () => (navigation.canGoBack() ? navigation.goBack() : navigation.navigate("Give"));
  const resetChurch = () => {
    setExternalContext(null);
    setFunds([]);
    setSelected(null);
    setLoadedJoinCode("");
    setExternalJoinCode("");
    setChurchQuery("");
    setError("");
  };
  const pickChurch = (code) => {
    const nextJoinCode = String(code || "").trim().toUpperCase();
    if (!nextJoinCode) return;
    setExternalJoinCode(nextJoinCode);
    loadExternalByJoinCode(nextJoinCode);
  };
  const shownExternalFunds = fundPickerOpen ? funds : funds.slice(0, 8);
  const externalMoreCount = funds.length > 8 && !fundPickerOpen ? funds.length - 7 : 0;
  const externalQuery = String(churchQuery || "").trim();

  const content = churchLoaded ? (
    <>
      <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: ui(12), backgroundColor: memberPalette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(14) }}>
        <View style={{ flex: 1, minWidth: ui(0) }}>
          <Text style={{ color: memberPalette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Giving to")}</Text>
          <Text numberOfLines={1} style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{externalContext?.church?.name || "Church"}</Text>
        </View>
        <Pressable hitSlop={ui(10)} accessibilityRole="button" onPress={resetChurch}>
          <Text style={{ color: art.artDark, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{t("Change")}</Text>
        </Pressable>
      </View>
      {isOwnChurchTarget ? <SunsetBanner icon="home-outline" title={t("This is your own church")} text={t("Give to it from Home.")} actionLabel={t("Home")} onAction={goHome} /> : null}
      {loading ? <LoadingCards count={2} /> : null}
      {funds.length ? (
        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(8) }}>
          {shownExternalFunds.map((fund, fundIndex) => {
            const isMoreTile = externalMoreCount > 0 && fundIndex === 7;
            if (isMoreTile) {
              return (
                <Pressable key="more-external-funds" accessibilityRole="button" onPress={() => setFundPickerOpen(true)} style={({ pressed }) => ({ width: externalTileWidth, alignItems: "center", justifyContent: "center", gap: ui(4), backgroundColor: memberPalette.card, borderRadius: ui(16), paddingVertical: ui(8), paddingHorizontal: ui(4), opacity: pressed ? 0.85 : 1 })}>
                  <View style={{ width: ui(44), height: ui(40), borderRadius: ui(12), backgroundColor: art.pale2, alignItems: "center", justifyContent: "center" }}>
                    <Text style={{ color: art.artDark, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>+{externalMoreCount}</Text>
                  </View>
                  <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{t("More")}</Text>
                </Pressable>
              );
            }
            return (
              <SunsetTile
                key={fund.id}
                label={fund.name || fund.code || "Fund"}
                icon={fundIconId(fund)}
                selected={selected?.id === fund.id}
                iconWidth={ui(44)}
                style={{ width: externalTileWidth, borderRadius: ui(16), paddingVertical: ui(8), paddingHorizontal: ui(4) }}
                onPress={() => {
                  setSelected(fund);
                  setError("");
                }}
              />
            );
          })}
        </View>
      ) : null}

      {hostedOnly ? (
        <>
          <View style={{ alignItems: "center", paddingVertical: ui(6) }}>
            <SunsetIllo id="il-give" width={ui(170)} />
          </View>
          <WideButton icon="open-outline" label={t("Open giving website")} onPress={openIosExternalGivingPage} />
        </>
      ) : (
        <>
          <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "center", gap: ui(4), paddingTop: ui(6) }}>
            <Text style={{ color: memberPalette.primary, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(18) }}>R</Text>
            <RNTextInput
              value={amount}
              onChangeText={(raw) => {
                setAmount(normalizeCurrencyInput(raw));
                setError("");
              }}
              keyboardType="decimal-pad"
              placeholder="0"
              placeholderTextColor={memberPalette.faint}
              accessibilityLabel="Amount"
              style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(44), letterSpacing: -1.2, minWidth: ui(72), maxWidth: "72%", textAlign: "center", padding: ui(0) }}
            />
          </View>
          {amount && Number.parseFloat(String(amount || "")) < MINIMUM_GIFT_AMOUNT ? (
            <Text style={{ color: memberPalette.danger, fontFamily: Brand.fonts.body, fontSize: typography.small, textAlign: "center" }}>Minimum gift amount is R{MINIMUM_GIFT_AMOUNT}</Text>
          ) : null}
          <View style={{ flexDirection: "row", justifyContent: "center", gap: ui(6) }}>
            {externalQuick.map((value) => {
              const on = Number(amount) === value;
              return (
                <Pressable key={value} accessibilityRole="button" onPress={() => { setAmount(String(value)); setError(""); }} style={({ pressed }) => ({ paddingVertical: ui(7), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: on ? memberPalette.primary : memberPalette.card, borderWidth: 1, borderColor: on ? memberPalette.primary : memberPalette.border, opacity: pressed ? 0.85 : 1 })}>
                  <Text style={{ color: on ? memberPalette.onPrimary : memberPalette.text, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>R{value}</Text>
                </Pressable>
              );
            })}
          </View>
          <View style={{ flexDirection: "row", backgroundColor: memberPalette.card, borderRadius: 999, padding: ui(4) }}>
            {frequencyOptions.map((option) => {
              const on = givingFrequency === option.key;
              return (
                <Pressable key={option.key} accessibilityRole="button" accessibilityState={{ selected: on }} onPress={() => setGivingFrequency(option.key)} style={{ flex: 1, alignItems: "center", paddingVertical: ui(8), borderRadius: 999, backgroundColor: on ? memberPalette.primary : "transparent" }}>
                  <Text style={{ color: on ? memberPalette.onPrimary : memberPalette.muted, fontFamily: on ? Brand.fonts.bodyMedium : Brand.fonts.body, fontSize: ui(12) }}>{option.label}</Text>
                </Pressable>
              );
            })}
          </View>
          {isTitheFundSelected ? (
            <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: art.pale2, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
              <SunsetIllo id="ob-cert" width={ui(40)} />
              <View style={{ flex: 1, minWidth: ui(0) }}>
                <Text style={{ color: art.artDark, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{t("Suggested tithe")}</Text>
                <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "flex-end", gap: ui(8), marginTop: ui(2) }}>
                  <View>
                    <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Income")}</Text>
                    <RNTextInput value={titheIncome} onChangeText={(raw) => setTitheIncome(normalizeCurrencyInput(raw))} keyboardType="decimal-pad" placeholder="R 5 000,00" placeholderTextColor={memberPalette.faint} accessibilityLabel="Income amount" style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12), padding: ui(0), minWidth: ui(96) }} />
                  </View>
                  <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(16) }}>{money(titheAmount)}</Text>
                </View>
              </View>
              <Pressable hitSlop={ui(10)} accessibilityRole="button" onPress={applyTitheAmount} disabled={!titheAmount}>
                <Text style={{ color: memberPalette.primary, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12), opacity: titheAmount ? 1 : 0.5 }}>{t("Use")}</Text>
              </Pressable>
            </View>
          ) : null}
          <OptToggle title={t("Give anonymously")} text={t("The church sees the gift, not your name")} value={anonymousGiving} onValueChange={setAnonymousGiving} />
          <WideButton
            label={givingFrequency === "once" ? t("Confirm Gift") : t(givingFrequency === "weekly" ? "Set Up Weekly" : "Set Up Monthly")}
            onPress={onContinue}
            disabled={!canConfirmGift}
          />
        </>
      )}
      <ErrorBanner message={error} />
    </>
  ) : (
    <>
      <View style={{ height: ui(48), borderRadius: 999, backgroundColor: memberPalette.card, flexDirection: "row", alignItems: "center", gap: ui(10), paddingLeft: ui(16), paddingRight: ui(8) }}>
        <Ionicons name="search" size={ui(16)} color={memberPalette.faint} />
        <RNTextInput
          value={churchQuery}
          onChangeText={setChurchQuery}
          placeholder={t("Church name")}
          placeholderTextColor={memberPalette.faint}
          autoCorrect={false}
          autoCapitalize="none"
          style={{ flex: 1, color: memberPalette.text, fontFamily: Brand.fonts.body, fontSize: ui(13), padding: ui(0) }}
        />
      </View>
      {churchMatches?.length
        ? churchMatches.map((c) => (
            <SunsetRow key={c.id || c.joinCode} icon="ob-church" image={c.logoUrl || c.logo_url || undefined} title={c.name} meta={c.joinCode} onPress={() => pickChurch(c.joinCode || c.join_code)} />
          ))
        : null}
      {churchSearching ? <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), textAlign: "center" }}>{t("Searching\u2026")}</Text> : null}
      {!churchSearching && externalQuery.length >= 2 && !churchMatches?.length ? (
        <SunsetEmpty icon="ob-globe" title={t("No church with that name")} text={t("Try the join code printed on the church's card or screen.")} />
      ) : null}
      <SunsetField
        label={t("Join code")}
        value={externalJoinCode}
        onChangeText={(value) => setExternalJoinCode(String(value || "").toUpperCase())}
        placeholder="e.g. GCCOC-1234"
        autoCapitalize="characters"
        returnKeyType="go"
        onSubmitEditing={() => pickChurch(externalJoinCode)}
        right={<SmallButton label="Load" onPress={() => pickChurch(externalJoinCode)} disabled={!String(externalJoinCode || "").trim() || loading} />}
      />
      {loading ? <LoadingCards count={2} /> : null}
      {externalQuery.length < 2 && !loading ? (
        <View style={{ alignItems: "center", paddingTop: ui(16) }}>
          <SunsetIllo id="il-usher" width={ui(150)} />
        </View>
      ) : null}
      <ErrorBanner message={error} />
    </>
  );

  if (embedded) {
    return <>{content}</>;
  }

  return (
    <Screen
      overlay={null}
      bottomBar={<MemberTabBar navigation={navigation} activeTab="Give" profile={profile} />}
      backgroundColor={memberPalette.background}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
    >
      <Ttl title={t("Give to another church")} left={<Circ icon="chevron-back" label={t("Back")} onPress={goHome} />} />
      {content}
    </Screen>
  );
}

function ChurchLifeScreen({ navigation, route }) {
  const { spacing, palette, typography, radius, art } = useTheme();
  const { t } = useI18n();
  // Your home, shown on Church Life itself so family is never something you have to go looking for — and so
  // the tablet's right-hand column always has something in it. Reloads on focus, after an add or a remove.
  const [lifeHousehold, setLifeHousehold] = useState(null);
  useEffect(() => {
    const load = () => { getMyHousehold().then((out) => setLifeHousehold(out || null)).catch(() => {}); };
    load();
    const off = navigation.addListener("focus", load);
    return off;
  }, [navigation]);
  const memberPalette = palette;
  const viewportHeight = useWindowHeight(); // live on a fold or a turn: see scale.js
  const viewportWidth = useWindowWidth(); // live on a fold or a turn: see scale.js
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
  const [householdSearching, setHouseholdSearching] = useState(false);
  const [householdManualChildName, setHouseholdManualChildName] = useState("");
  const [householdManualChildDateOfBirth, setHouseholdManualChildDateOfBirth] = useState("");
  const [householdManualChildGrade, setHouseholdManualChildGrade] = useState("");
  const [editingHouseholdChildId, setEditingHouseholdChildId] = useState("");
  const [editingHouseholdChildName, setEditingHouseholdChildName] = useState("");
  const [familyRelationships, setFamilyRelationships] = useState([]);
  const [familyCandidates, setFamilyCandidates] = useState([]);
  const [familySearch, setFamilySearch] = useState("");
  const [familyRelationshipType, setFamilyRelationshipType] = useState("SPOUSE");
  const [familySearching, setFamilySearching] = useState(false);
  const [selectedServiceId, setSelectedServiceId] = useState("");
  const [selectedGroupId, setSelectedGroupId] = useState("");
  const [checkInNotes, setCheckInNotes] = useState("");
  const [checkInEntryMethod, setCheckInEntryMethod] = useState("TAP");
  const recentCheckInSubmissionsRef = useRef(new Map());
  const [apologyReason, setApologyReason] = useState("");
  const [lifeApologyWho, setLifeApologyWho] = useState(null);
  const [lifeApologyLonger, setLifeApologyLonger] = useState(false);
  const [lifeApologyUntil, setLifeApologyUntil] = useState("");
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
  const eventTicketPassAnim = useRef(new Animated.Value(0)).current;
  const [acceptingVolunteerTermId, setAcceptingVolunteerTermId] = useState("");
  const pendingVolunteerTermsPromptedRef = useRef(false);
  const churchLifeQueueFlushingRef = useRef(false);
  const handledCheckInDeepLinkRef = useRef("");
  const handledEventDeepLinkRef = useRef("");
  const handledEventTicketDeepLinkRef = useRef("");

  const isTabletLayout = useIsTablet();
  const selectedService = useMemo(() => {
    if (!services.length) return null;
    return (
      services.find((service) => String(service?.id || "") === String(selectedServiceId || "")) ||
      pickPreferredCheckInService(services) ||
      services[0] ||
      null
    );
  }, [services, selectedServiceId]);
  // Members check in to today's service, not to next week's list. When nothing is on today, the nearest one shows alone.
  const checkInServices = useMemo(() => {
    const todayIso = formatDateInput(new Date());
    const today = services.filter((service) => serviceDateKeyOf(service) === todayIso);
    if (today.length) return today;
    const next = sortServicesNearestFirst(services).find((service) => serviceDateKeyOf(service) >= todayIso);
    return next ? [next] : [];
  }, [services]);
  // Apologies can look a week ahead ("can't make next Sunday"), no further.
  const apologyServices = useMemo(() => {
    const todayIso = formatDateInput(new Date());
    const weekAhead = formatDateInput(new Date(Date.now() + 7 * 24 * 60 * 60 * 1000));
    const soon = sortServicesNearestFirst(services).filter((service) => { const key = serviceDateKeyOf(service); return key >= todayIso && key <= weekAhead; });
    return soon.length ? soon : checkInServices;
  }, [services, checkInServices]);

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
  const showPendingVolunteerTermsBanner = false;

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
        if (key === "household") return true;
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
        // Three tiles used to compete over the same word: "Children" (this one, the Sunday check-in),
        // "Household" (the roster) and "My children" (profiles). Each says its own job now, and the one
        // that shows everybody is called My family.
        key: "children",
        label: "Kids check-in",
        meta: activeChildrenPickupItems.length
          ? `${activeChildrenPickupItems.length} child${activeChildrenPickupItems.length === 1 ? "" : "ren"} checked in now`
          : "Sunday check-in",
      },
      { key: "calendar", label: "What's on", meta: "The year at your church" },
      { key: "help", label: "Someone needs help", meta: "Tell your church about a need" },
      { key: "events", label: "Events", meta: "Register or view tickets" },
      { key: "volunteer", label: "Volunteer", meta: "Serving availability" },
      { key: "family", label: "My family", meta: "Everyone in your home" },
      { key: "household", label: "Add a child", meta: "Profiles and pickup" },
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
                  : item.key === "calendar"
                  ? "calendar-outline"
                  : item.key === "help"
                    ? "hand-left-outline"
                  : item.key === "events"
                    ? "ticket-outline"
                    : item.key === "volunteer"
                      ? "list-outline"
                      : item.key === "family"
                        ? "people-circle-outline"
                        : item.key === "household"
                          ? "person-add-outline"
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
    if (normalizedAction === "checkin") setCheckInEntryMethod("TAP");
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
    return (
      isLikelyNetworkError(err) ||
      err?.code === "REQUEST_TIMEOUT" ||
      statusCode === 403 ||
      statusCode === 404 ||
      statusCode === 429 ||
      statusCode === 503 ||
      statusCode >= 500
    );
  }, []);
  const offlineOwner = useMemo(() => ({ memberId: profile?.id, churchId: profile?.organizationId || profile?.churchId }), [profile?.id, profile?.organizationId, profile?.churchId]);
  const [offlinePending, setOfflinePending] = useState([]);
  const [legacyOfflineRecovery, setLegacyOfflineRecovery] = useState(false);
  useEffect(() => { churchLifeOfflineActions.legacyStatus().then(status => setLegacyOfflineRecovery(status.needsRecovery === true)).catch(() => setLegacyOfflineRecovery(true)); }, []);
  const enqueueChurchLifeOfflineAction = (item) => churchLifeOfflineActions.enqueue(offlineOwner, item);
  const flushChurchLifeOfflineQueue = useCallback(async () => {
    if (!offlineOwner.memberId || !offlineOwner.churchId || !sessionToken) return { flushed: 0, pending: 0 };
    const result = await churchLifeOfflineActions.flush(offlineOwner, async (item) => {
      const payload = { ...item.payload, sessionToken };
      if (item.type === "checkin") return createChurchLifeCheckIn(payload);
      if (item.type === "apology") return createChurchLifeApology(payload);
      if (item.type === "prayer") return createChurchLifePrayerRequest(payload);
      throw new Error("This saved action needs support. It has been kept on this device.");
    });
    setOfflinePending(result.items || []);
    return result;
  }, [offlineOwner, sessionToken]);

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
      const preferred = pickPreferredCheckInService(services) || services[0] || null;
      setSelectedServiceId(String(preferred?.id || ""));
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
    const deepLinkChurchId = String(route?.params?.churchId || route?.params?.organizationId || "").trim();
    const deepLinkCampusId = String(route?.params?.campusId || "").trim();
    const targetAction = normalizeServiceNotificationAction(requestedAction || "checkin");
    const requestedCheckInMethod = normalizeUpperToken(route?.params?.checkInMethod || route?.params?.method || "");
    const nextCheckInMethod = targetAction === "checkin" && requestedCheckInMethod === "QR" ? "QR" : "TAP";
    const wantsServiceAction =
      requestedAction === "checkin" ||
      requestedAction === "apology" ||
      requestedAction === "apologies" ||
      !!deepLinkServiceId ||
      !!deepLinkChurchId ||
      !!deepLinkCampusId;
    if (!wantsServiceAction) return;
    if (targetAction === "checkin" && !services.length) return;
    if (deepLinkServiceId && !services.length) return;

    const marker = `${targetAction}:${deepLinkServiceId || "-"}:${deepLinkChurchId || "-"}:${deepLinkCampusId || "-"}:${nextCheckInMethod}`;
    if (handledCheckInDeepLinkRef.current === marker) return;
    handledCheckInDeepLinkRef.current = marker;

    const memberChurchId = String(profile?.organizationId || profile?.churchId || "").trim();
    if (deepLinkChurchId && memberChurchId && deepLinkChurchId !== memberChurchId) {
      setFeedback("This check-in QR belongs to another church.");
      if (typeof navigation?.setParams === "function") {
        navigation.setParams({
          openAction: undefined,
          serviceId: undefined,
          churchId: undefined,
          organizationId: undefined,
          campusId: undefined,
          source: undefined,
          checkInMethod: undefined,
          method: undefined,
        });
      }
      return;
    }

    const hasTargetAction = visibleChurchLifeActions.some(
      (action) => String(action?.key || "").trim().toLowerCase() === targetAction
    );
    if (hasTargetAction) {
      let nextFeedback =
        targetAction === "apologies"
          ? "Opened from service apology reminder."
          : deepLinkServiceId
            ? "Opened from service check-in QR."
            : "Opened from church check-in QR.";
      openChurchLifeAction(targetAction);
      if (targetAction === "checkin") {
        setCheckInEntryMethod(nextCheckInMethod);
      }
      if (deepLinkServiceId && services.some((service) => String(service?.id || "").trim() === deepLinkServiceId)) {
        setSelectedServiceId(deepLinkServiceId);
      } else if (targetAction === "checkin") {
        const preferred = pickPreferredCheckInService(services, { campusId: deepLinkCampusId });
        if (preferred?.id) {
          setSelectedServiceId(String(preferred.id));
        } else {
          nextFeedback = "No open service is available for this check-in QR yet.";
        }
      }
      setFeedback(nextFeedback);
    } else {
      setFeedback(
        targetAction === "apologies"
          ? "This account does not currently have Apology access."
          : "This account does not currently have Check In access."
      );
    }

    if (typeof navigation?.setParams === "function") {
      navigation.setParams({
        openAction: undefined,
        serviceId: undefined,
        churchId: undefined,
        organizationId: undefined,
        campusId: undefined,
        source: undefined,
        checkInMethod: undefined,
        method: undefined,
      });
    }
  }, [
    navigation,
    openChurchLifeAction,
    profile?.churchId,
    profile?.organizationId,
    route?.params?.campusId,
    route?.params?.checkInMethod,
    route?.params?.churchId,
    route?.params?.method,
    route?.params?.openAction,
    route?.params?.organizationId,
    route?.params?.serviceId,
    services,
    visibleChurchLifeActions,
  ]);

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

  // Every other tool — prayer, kids check-in, my family, volunteer, add a child… — used to arrive here and do
  // nothing, because only check-in, apologies and events were handled. The Household screen's "Add a child"
  // also sends `action`, not `openAction`, so that link never opened anything either.
  useEffect(() => {
    const requested = String(route?.params?.openAction || route?.params?.action || "").trim().toLowerCase();
    if (!requested || ["checkin", "apology", "apologies", "events"].includes(requested)) return;
    const navigatesAway = ["family", "calendar", "help"].includes(requested);
    const available = navigatesAway || visibleChurchLifeActions.some((a) => String(a?.key || "").trim().toLowerCase() === requested);
    if (!available) {
      if (!visibleChurchLifeActions.length) return; // still loading; try again when the tools arrive
      setFeedback("That part of Church Life is not switched on for your church.");
    } else {
      openLifeTool(requested);
    }
    if (typeof navigation?.setParams === "function") navigation.setParams({ openAction: undefined, action: undefined });
  }, [navigation, route?.params?.action, route?.params?.openAction, visibleChurchLifeActions]);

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
      if (queuedSync.pending > 0) setError(`${queuedSync.pending} saved action(s) still need attention. Pull down to retry. Your work remains on this device.`);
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
      setServices(sortServicesNearestFirst(visibleServiceRows));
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
      setHouseholdChildren(
        Array.isArray(householdRes?.children)
          ? householdRes.children.filter((child) => isChildrenChurchRosterProfile(child))
          : []
      );
      setFamilyRelationships(Array.isArray(familyRes?.relationships) ? familyRes.relationships : []);
      setActiveChildrenPickupItems(Array.isArray(activeChildrenPickupRes?.items) ? activeChildrenPickupRes.items : []);
    } catch (err) {
      if (isLikelyNetworkError(err) || err?.code === "REQUEST_TIMEOUT") {
        if (!silent) {
          setFeedback("Connection is slow. Showing available Church Life tools.");
        }
        return;
      }
      setError(err?.message || "Could not load Church Life.");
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

  const submitCheckIn = async ({ householdMemberPks } = {}) => {
    const serviceId = String(selectedService?.id || "").trim();
    if (!serviceId) throw new Error("Select a service first.");
    const checkInMethod = normalizeUpperToken(checkInEntryMethod) === "QR" ? "QR" : "TAP";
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
        householdMemberPks,
      });
      setCheckInNotes("");
      setCheckInEntryMethod("TAP");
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
            clientActionId: err?.clientActionId,
            serviceId,
            method: checkInMethod,
            notes: String(checkInNotes || "").trim() || undefined,
          },
        });
        setCheckInNotes("");
        setCheckInEntryMethod("TAP");
        setFeedback("No connection. Check-in saved on this device. Open Church Life when connected to retry.");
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

  const submitApology = async ({ attendees, untilDate } = {}) => {
    const serviceId = String(selectedService?.id || "").trim();
    if (!serviceId) throw new Error("Select a service first.");
    const reason = String(apologyReason === "Other" ? apologyCustomReason : apologyReason || CHURCH_LIFE_APOLOGY_REASONS[0]).trim();
    const message = String(apologyMessage || "").trim();
    if (!reason && !message) throw new Error("Add a reason or short message.");
    try {
      const response = await createChurchLifeApology({
        serviceId,
        reason: reason || undefined,
        message: message || undefined,
        attendees,
        untilDate,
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
            clientActionId: err?.clientActionId,
            serviceId,
            reason: reason || undefined,
            message: message || undefined,
          },
        });
        setApologyReason("");
        setApologyCustomReason("");
        setApologyMessage("");
        setFeedback("No connection. Apology saved on this device. Open Church Life when connected to retry.");
        return;
      }
      throw err;
    }
  };

  const submitGroupMeetingApology = async (meeting) => {
    const serviceId = String(meeting?.serviceId || "").trim();
    if (!serviceId) throw new Error("This group meeting is not linked to a service yet.");
    try {
      const response = await createChurchLifeApology({
        serviceId,
        reason: "Can't attend",
        message: "Submitted from Connect Groups.",
      });
      setFeedback(`Apology submitted for ${response?.service?.serviceName || "group meeting"}.`);
      await loadChurchLife({ silent: true });
      const groupId = String(selectedGroup?.id || "").trim();
      if (groupId) {
        const meetingsRes = await listChurchLifeGroupMeetings(groupId, { limit: 40, includePastDays: 180 });
        setGroupMeetings(Array.isArray(meetingsRes?.meetings) ? meetingsRes.meetings : []);
      }
    } catch (err) {
      if (isLikelyNetworkError(err)) {
        await enqueueChurchLifeOfflineAction({
          type: "apology",
          payload: {
            clientActionId: err?.clientActionId,
            serviceId,
            reason: "Can't attend",
            message: "Submitted from Connect Groups.",
          },
        });
        setFeedback("No connection. Group apology saved on this device. Open Church Life when connected to retry.");
        return;
      }
      throw err;
    }
  };

  const submitGroupMeetingCheckIn = async (meeting) => {
    const serviceId = String(meeting?.serviceId || "").trim();
    if (!serviceId) throw new Error("This group meeting is not linked to a service yet.");
    const throttleKey = `group:${serviceId}`;
    const now = Date.now();
    const previous = Number(recentCheckInSubmissionsRef.current.get(throttleKey) || 0);
    if (previous && now - previous < CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS) {
      throw new Error("Check-in already submitted. Please wait a moment before retrying.");
    }
    recentCheckInSubmissionsRef.current.set(throttleKey, now);
    try {
      const response = await createChurchLifeCheckIn({
        serviceId,
        method: "TAP",
        notes: "Connect Group check-in",
      });
      const serviceLabel = response?.service?.serviceName || "group meeting";
      const actionLabel = response?.idempotent ? "already checked in. Existing record reused" : "checked in";
      setFeedback(`You are ${actionLabel} for ${serviceLabel}.`);
      await loadChurchLife({ silent: true });
      const groupId = String(selectedGroup?.id || "").trim();
      if (groupId) {
        const meetingsRes = await listChurchLifeGroupMeetings(groupId, { limit: 40, includePastDays: 180 });
        setGroupMeetings(Array.isArray(meetingsRes?.meetings) ? meetingsRes.meetings : []);
      }
    } catch (err) {
      recentCheckInSubmissionsRef.current.delete(throttleKey);
      if (isLikelyNetworkError(err)) {
        await enqueueChurchLifeOfflineAction({
          type: "checkin",
          payload: {
            clientActionId: err?.clientActionId,
            serviceId,
            method: "TAP",
            notes: "Connect Group check-in",
          },
        });
        setFeedback("No connection. Group check-in saved on this device. Open Church Life when connected to retry.");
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
      setLifePrayerSent({ category: prayerCategory, visibility: prayerVisibility, urgency: prayerUrgency, subject, message, at: Date.now() });
      setPrayerSubject("");
      setPrayerMessage("");
      setPrayerUrgency("NORMAL");
      await loadChurchLife({ silent: true });
    } catch (err) {
      if (isLikelyNetworkError(err)) {
        await enqueueChurchLifeOfflineAction({
          type: "prayer",
          payload: {
            clientActionId: err?.clientActionId,
            category: prayerCategory,
            visibility: prayerVisibility,
            subject: prayerUrgency === "URGENT" && subject ? `URGENT • ${subject}` : subject || undefined,
            message,
          },
        });
        setPrayerSubject("");
        setPrayerMessage("");
        setPrayerUrgency("NORMAL");
        setFeedback("No connection. Prayer request saved on this device. Open Church Life when connected to retry.");
        return;
      }
      throw err;
    }
  };

  const searchFamilyMembers = async () => {
    const query = String(familySearch || "").trim();
    if (!query) throw new Error("Enter a member ID, phone, email, or name.");
    const relationshipType = String(familyRelationshipType || "OTHER").trim().toUpperCase() || "OTHER";
    const isChildLink = relationshipType === "CHILD" || relationshipType === "STEP_CHILD";
    setFamilySearching(true);
    try {
      const res = isChildLink
        ? await listChurchLifeHouseholdMemberCandidates({
            search: query,
            allowEmpty: false,
            includeAll: true,
            preferChildren: true,
            childrenOnly: true,
            limit: 30,
          })
        : await listChurchLifeFamilyCandidates({ search: query, limit: 30, relationshipType });
      const rows = Array.isArray(res?.members) ? res.members : [];
      setFamilyCandidates(rows);
      setFeedback(rows.length ? `Found ${rows.length} ${isChildLink ? "child" : "family"} match candidate(s).` : `No ${isChildLink ? "child" : "CRM member"} matched your search.`);
    } finally {
      setFamilySearching(false);
    }
  };

  const submitFamilyRelationshipAdd = async (memberRow) => {
    const memberPk = String(memberRow?.memberPk || "").trim();
    if (!memberPk) throw new Error("Selected member is missing an ID.");
    const relationshipType = String(familyRelationshipType || "OTHER").trim().toUpperCase() || "OTHER";
    if (relationshipType === "CHILD" || relationshipType === "STEP_CHILD") {
      await submitHouseholdMemberAdd(memberRow);
      try {
        await createChurchLifeFamilyRelationship({
          relatedMemberPk: memberPk,
          relationshipType,
        });
      } catch (err) {
        const message = String(err?.message || "").toLowerCase();
        if (!message.includes("already") && !message.includes("exists")) throw err;
      }
      return;
    }
    const response = await createChurchLifeFamilyRelationship({
      relatedMemberPk: memberPk,
      relationshipType,
    });
    const memberName = String(memberRow?.fullName || memberRow?.memberId || "Member").trim() || "Member";
    const relationshipLabel = formatTokenLabel(response?.relationship?.relationshipType || relationshipType);
    setFeedback(`${memberName} added as ${relationshipLabel.toLowerCase()} in your family tree.`);
    await loadChurchLife({ silent: true });
    if (String(familySearch || "").trim()) {
      const refreshed = await listChurchLifeFamilyCandidates({
        search: String(familySearch || "").trim(),
        limit: 30,
        relationshipType,
      });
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
      const refreshed = await listChurchLifeFamilyCandidates({ search: String(familySearch || "").trim(), limit: 30, relationshipType: familyRelationshipType });
      setFamilyCandidates(Array.isArray(refreshed?.members) ? refreshed.members : []);
    }
  };

  const searchHouseholdMembers = async ({ allowEmpty = false, silent = false } = {}) => {
    const query = String(householdSearch || "").trim();
    if (!query && !allowEmpty) throw new Error("Enter a member ID, phone, email, or name.");
    if (!query) {
      setHouseholdCandidates([]);
      if (!silent) setFeedback("");
      return;
    }
    setHouseholdSearching(true);
    try {
      const res = await listChurchLifeHouseholdMemberCandidates({
        search: query,
        allowEmpty: false,
        includeAll: true,
        preferChildren: true,
        childrenOnly: true,
        limit: 30,
      });
      const rows = Array.isArray(res?.members) ? res.members : [];
      setHouseholdCandidates(rows);
      if (!silent) {
        setFeedback(rows.length ? `Found ${rows.length} child profile(s).` : "No child profile matched your search.");
      }
    } finally {
      setHouseholdSearching(false);
    }
  };

  const submitHouseholdMemberAdd = async (memberRow) => {
    const memberPk = String(memberRow?.memberPk || "").trim();
    if (!memberPk) throw new Error("Selected member is missing an ID.");
    const response = await createChurchLifeHouseholdChild({
      childMemberPk: memberPk,
      relationship: "CHILD",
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
    const query = String(householdSearch || "").trim();
    if (query) {
      const refreshed = await listChurchLifeHouseholdMemberCandidates({
        search: query,
        allowEmpty: false,
        includeAll: true,
        preferChildren: true,
        childrenOnly: true,
        limit: 30,
      });
      setHouseholdCandidates(Array.isArray(refreshed?.members) ? refreshed.members : []);
    } else {
      setHouseholdCandidates([]);
    }
  };

  const submitHouseholdManualChildAdd = async () => {
    const childName = String(householdManualChildName || "").trim();
    if (!childName) throw new Error("Child name is required.");
    const dateOfBirth = String(householdManualChildDateOfBirth || "").trim();
    const schoolGrade = String(householdManualChildGrade || "").trim();
    await createChurchLifeHouseholdChild({
      childName,
      dateOfBirth: dateOfBirth || undefined,
      schoolGrade: schoolGrade || undefined,
      relationship: "CHILD",
      shareAddress: true,
    });
    setHouseholdManualChildName("");
    setHouseholdManualChildDateOfBirth("");
    setHouseholdManualChildGrade("");
    setFeedback(`${childName} added to My Children.`);
    await loadChurchLife({ silent: true });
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
    const query = String(householdSearch || "").trim();
    if (query) {
      const refreshed = await listChurchLifeHouseholdMemberCandidates({
        search: query,
        allowEmpty: false,
        includeAll: true,
        preferChildren: true,
        childrenOnly: true,
        limit: 30,
      });
      setHouseholdCandidates(Array.isArray(refreshed?.members) ? refreshed.members : []);
    } else {
      setHouseholdCandidates([]);
    }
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

  const submitHouseholdChildCheckIn = async (child, { pickupToken: sharedPickupToken } = {}) => {
    const childId = String(child?.id || "").trim();
    if (!childId) throw new Error("Child profile is missing an id.");
    const serviceId = String(selectedService?.id || selectedServiceId || "").trim();
    if (!serviceId) throw new Error("No published service is available for check-in yet.");
    const childLabel =
      String(child?.childName || child?.childMemberName || child?.childMemberId || "Child").trim() || "Child";
    const response = await createChurchLifeChildCheckIn({
      serviceId,
      householdChildId: childId,
      checkInMethod: "PARENT",
      pickupToken: sharedPickupToken || undefined,
    });
    const serviceName = String(response?.service?.serviceName || selectedService?.serviceName || selectedService?.name || "").trim();
    const savedCheckIn = response?.checkIn || {};
    const pickup = response?.pickup || savedCheckIn?.pickup || {};
    const savedCheckInId = String(savedCheckIn?.id || savedCheckIn?.checkInId || response?.checkInId || "").trim();
    if (savedCheckInId || pickup?.token || pickup?.qrPayload) {
      const activePickupItem = {
        checkinId: savedCheckInId,
        householdChildId: childId,
        childName: savedCheckIn?.childName || childLabel,
        checkedInAt: savedCheckIn?.checkedInAt || new Date().toISOString(),
        serviceName: serviceName || "Service",
        roomName: savedCheckIn?.campusName || savedCheckIn?.campusCode || "",
        pickup,
      };
      setActiveChildrenPickupItems((prev) => {
        const rows = Array.isArray(prev) ? prev : [];
        const withoutCurrent = rows.filter((item) => {
          const itemCheckInId = String(item?.checkinId || item?.id || "").trim();
          const itemChildId = String(item?.householdChildId || "").trim();
          if (savedCheckInId && itemCheckInId === savedCheckInId) return false;
          return itemChildId !== childId;
        });
        return [activePickupItem, ...withoutCurrent];
      });
      if (savedCheckInId) {
        setChildrenCheckIns((prev) => {
          const rows = Array.isArray(prev) ? prev : [];
          const normalizedCheckIn = {
            ...savedCheckIn,
            id: savedCheckInId,
            householdChildId: childId,
            childName: savedCheckIn?.childName || childLabel,
            status: savedCheckIn?.status || "CHECKED_IN",
            checkedInAt: savedCheckIn?.checkedInAt || activePickupItem.checkedInAt,
            serviceName: serviceName || savedCheckIn?.serviceName || "Service",
          };
          return [normalizedCheckIn, ...rows.filter((item) => String(item?.id || "") !== savedCheckInId)];
        });
      }
    }
    setFeedback(`${childLabel} checked in${serviceName ? ` for ${serviceName}` : ""}.`);
    await loadChurchLife({ silent: true });
    return { pickup, checkIn: savedCheckIn };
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
      try {
        const existingTicket = await getChurchLifeEventTicket(eventId);
        if (existingTicket?.ticket) {
          const title = String(existingTicket?.event?.title || eventRow?.title || "event").trim() || "event";
          setEventTicketModalOpen(true);
          setEventTicketLoading(false);
          setEventTicketSubmitting(false);
          setEventTicketData(existingTicket);
          setEventTicketEventId(String(existingTicket?.event?.id || eventId));
          mergeChurchLifeEvent(existingTicket?.event);
          setFeedback(`Ticket ready for ${title}.`);
          await loadChurchLife({ silent: true });
          return;
        }
      } catch (err) {
        const status = Number(err?.status || err?.statusCode || err?.response?.status || 0);
        if (![404, 410].includes(status)) {
          const message = String(err?.message || "").toLowerCase();
          if (!message.includes("not registered") && !message.includes("cancelled") && !message.includes("not found")) {
            throw err;
          }
        }
      }
      const checkout = await createChurchLifeEventTicketCheckout(eventId, { quantity: 1 });
      if (checkout?.alreadyRegistered || checkout?.registration) {
        await openMemberEventTicketModal({ eventId });
        const title = String(checkout?.event?.title || eventRow?.title || "event").trim() || "event";
        setFeedback(`Ticket ready for ${title}.`);
        await loadChurchLife({ silent: true });
        return;
      }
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
  const eventTicketHolderInitials =
    eventTicketHolderName
      .split(/\s+/)
      .filter(Boolean)
      .slice(0, 2)
      .map((part) => part.charAt(0).toUpperCase())
      .join("") || "GA";
  const eventTicketAssignedSeatLabel = String(activeEventTicket?.seatLabel || activeEventTicketRegistration?.seatLabel || "").trim();
  const eventTicketAssignedRow = String(activeEventTicket?.seatRow || activeEventTicketRegistration?.seatRow || "").trim();
  const eventTicketAssignedSeatNumber = activeEventTicket?.seatNumber ?? activeEventTicketRegistration?.seatNumber ?? null;
  const eventTicketSeatCode = String(activeEventTicket?.ticketCode || "")
    .replace(/[^A-Z0-9]/gi, "")
    .slice(-3)
    .toUpperCase();
  const eventTicketDisplayRow = eventTicketAssignedRow || (eventTicketAssignedSeatLabel ? "ASSIGNED" : eventTicketHolderInitials);
  const eventTicketDisplaySeat =
    eventTicketAssignedSeatNumber == null || eventTicketAssignedSeatNumber === ""
      ? eventTicketAssignedSeatLabel || eventTicketSeatCode || "GA"
      : String(eventTicketAssignedSeatNumber);
  const eventTicketTypeLabel = eventTicketAssignedSeatLabel
    ? `Assigned seating - ${String(activeEventTicket?.seatSection || activeEventTicketEvent?.seatingSectionName || "General").trim() || "General"}`
    : activeEventTicketEvent?.isTicketed
      ? "General admission"
      : "Registration";
  const eventTicketPosterUri = String(activeEventTicketEvent?.posterDataUrl || activeEventTicketEvent?.posterUrl || "").trim();
  const eventTicketDateLabel = formatDateTimeLabel(activeEventTicketEvent?.startsAt);
  useEffect(() => {
    if (!eventTicketModalOpen || !activeEventTicket) {
      eventTicketPassAnim.setValue(0);
      return;
    }
    eventTicketPassAnim.setValue(0);
    Animated.timing(eventTicketPassAnim, {
      toValue: 1,
      duration: 420,
      easing: Easing.out(Easing.cubic),
      useNativeDriver: true,
    }).start();
  }, [activeEventTicket, eventTicketModalOpen, eventTicketPassAnim]);
  const churchLifePrimaryHeadingStyle = {
    color: palette.text,
    fontFamily: Brand.fonts.display,
    fontSize: typography.h2,
    lineHeight: ui(20),
    letterSpacing: -0.32,
  };
  const churchLifeCardHeadingStyle = {
    color: palette.text,
    fontFamily: Brand.fonts.display,
    fontSize: ui(15),
    lineHeight: ui(18),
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
    fontSize: ui(14),
  });
  // ---- Locked "life" layout (2026-09-11): helpers and local UI state ----
  const [lifeCheckInChildIds, setLifeCheckInChildIds] = useState(null);
  const [lifeCheckInAdultPks, setLifeCheckInAdultPks] = useState(null);
  const [lifeCheckInDone, setLifeCheckInDone] = useState(false);
  const [lifeApologySent, setLifeApologySent] = useState(null);
  const [lifePrayerSent, setLifePrayerSent] = useState(null);
  const lifeDayNames = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
  const lifeTodayKey = formatDateInput(new Date());
  const lifeServiceDay = (service) => {
    const key = getChurchLifeServiceDateKey(service);
    if (!/^\d{4}-\d{2}-\d{2}$/.test(key)) return null;
    const [y, m, d] = key.split("-").map(Number);
    return new Date(y, m - 1, d);
  };
  const lifeServiceTime = (service) => {
    const raw = String(service?.startsAt || "").trim();
    if (!raw) return "";
    const dt = new Date(raw);
    if (Number.isNaN(dt.getTime())) return "";
    return `${String(dt.getHours()).padStart(2, "0")}:${String(dt.getMinutes()).padStart(2, "0")}`;
  };
  const lifeServiceEyebrow = (service) => {
    const day = lifeServiceDay(service);
    if (!day) return t("This Sunday");
    const name = lifeDayNames[day.getDay()];
    return getChurchLifeServiceDateKey(service) === lifeTodayKey ? `This ${name} · today` : `This ${name} · ${formatDateLabel(day)}`;
  };
  const lifeServiceTitle = (service) => {
    const time = lifeServiceTime(service);
    if (time) return `${time} ${t("service")}`;
    return String(service?.serviceName || "Service").trim() || "Service";
  };
  const lifeServicePill = (service) => {
    const day = lifeServiceDay(service);
    const time = lifeServiceTime(service);
    if (!time) return formatServiceLabel(service);
    return [day ? lifeDayNames[day.getDay()].slice(0, 3) : "", time].filter(Boolean).join(" ");
  };
  const lifeServiceDateLine = (service) => {
    const day = lifeServiceDay(service);
    if (!day) return String(service?.serviceName || "Service").trim() || "Service";
    return `${lifeDayNames[day.getDay()]} ${formatDateLabel(day)}`;
  };
  const lifeServiceSentence = (service) => {
    const time = lifeServiceTime(service);
    return [lifeServiceDateLine(service), time].filter(Boolean).join(", ");
  };
  const lifeReturnLine = (message) => {
    const match = String(message || "").match(/\b(?:back|return(?:ing)?|home)\b[^0-9]{0,24}?(\d{1,2})(st|nd|rd|th)?\b/i);
    if (!match) return "See you soon";
    const n = Number(match[1]);
    if (!n || n > 31) return "See you soon";
    const suffix = match[2] ? match[2].toLowerCase() : n % 10 === 1 && n !== 11 ? "st" : n % 10 === 2 && n !== 12 ? "nd" : n % 10 === 3 && n !== 13 ? "rd" : "th";
    return `See you on the ${n}${suffix}`;
  };
  const lifeApologyReasonLabel = (reason) => (reason === "Travel" ? "Away" : reason === "Sick" ? "Not well" : String(reason || ""));
  const lifeHasChildrenTool = visibleChurchLifeActionKeys.has("children");
  const lifeToolIcons = { checkin: "ob-qr", apologies: "ob-cal", prayer: "ob-pray", children: "ob-child", events: "ob-tent", volunteer: "ob-shirt", family: "ob-house", household: "ob-profile", calendar: "ob-cal", help: "ob-plate" };
  const lifeToolsAcross = tilesAcross(4, viewportWidth);
  const lifeToolWidth = Math.floor((tileRowWidth(viewportWidth, ui(32)) - ui(9) * (lifeToolsAcross - 1)) / lifeToolsAcross);
  const openLifeTool = (key) => {
    if (key === "family") {
      navigation.navigate("Household");
      return;
    }
    if (key === "calendar") {
      navigation.navigate("Calendar");
      return;
    }
    if (key === "help") {
      navigation.navigate("HelpNeeded");
      return;
    }
    setLifeCheckInDone(false);
    setLifeApologySent(null);
    setLifePrayerSent(null);
    setLifeCheckInChildIds(null);
    setError("");
    setFeedback("");
    openChurchLifeAction(key);
  };
  const closeLifeTool = () => {
    setLifeCheckInDone(false);
    setLifeApologySent(null);
    setLifePrayerSent(null);
    setLifeCheckInChildIds(null);
    closeChurchLifeSheet();
  };
  const openKidsQr = () => openLifeTool(lifeHasChildrenTool ? "children" : "checkin");
  const lifeMemberName = String(profile?.fullName || "").trim() || "You";
  const lifeFamilySurname = lifeMemberName === "You" ? "" : lifeMemberName.split(/\s+/).filter(Boolean).slice(-1)[0] || "";
  const lifeMemberCheckedIn = Boolean(activeServiceStatus?.checkedInAt);
  const lifeChildRows = householdChildren.map((child) => {
    const childId = String(child?.id || "").trim();
    const label = String(child?.childName || child?.childMemberName || child?.childMemberId || "").trim() || "Child";
    const activeCheckIn = childId
      ? childrenCheckIns.find(
          (item) => String(item?.householdChildId || "") === childId && String(item?.status || "").toUpperCase() !== "CHECKED_OUT"
        )
      : null;
    const pickup = childId ? activeChildrenPickupItems.find((item) => String(item?.householdChildId || "") === childId) : null;
    const room = String(pickup?.roomName || activeCheckIn?.roomName || activeCheckIn?.campusName || child?.grade || "").trim();
    return { child, childId, label, checkedIn: Boolean(activeCheckIn || pickup), room };
  });
  const lifeSelectedChildIds = lifeCheckInChildIds || lifeChildRows.filter((row) => row.childId && !row.checkedIn).map((row) => row.childId);
  const toggleLifeChild = (childId) => {
    const next = new Set(lifeSelectedChildIds);
    if (next.has(childId)) next.delete(childId);
    else next.add(childId);
    setLifeCheckInChildIds(Array.from(next));
  };
  const lifeChildrenToCheckIn = lifeChildRows.filter((row) => row.childId && !row.checkedIn && lifeSelectedChildIds.includes(row.childId));
  // The adults you live with — a spouse, a parent — so a family can arrive together and be marked present
  // together. Children go through the kids desk above; this is everyone else in your confirmed home.
  const lifeAdultRows = (lifeHousehold?.household?.members || []).filter(
    (m) => m.status === "CONFIRMED" && m.role !== "CHILD" && String(m.memberPk || "") !== String(profile?.id || "")
  );
  const lifeSelectedAdultPks = lifeCheckInAdultPks || lifeAdultRows.map((m) => String(m.memberPk));
  const toggleLifeAdult = (pk) => {
    const next = new Set(lifeSelectedAdultPks);
    if (next.has(pk)) next.delete(pk);
    else next.add(pk);
    setLifeCheckInAdultPks(Array.from(next));
  };
  const lifeAdultsToCheckIn = lifeAdultRows.filter((m) => lifeSelectedAdultPks.includes(String(m.memberPk)));
  const lifeCheckInCount = (lifeMemberCheckedIn ? 0 : 1) + lifeChildrenToCheckIn.length + lifeAdultsToCheckIn.length;
  const lifeCheckedInCount = 1 + lifeChildRows.filter((row) => row.checkedIn).length;
  const submitLifeFamilyCheckIn = async () => {
    const householdMemberPks = lifeAdultsToCheckIn.map((m) => String(m.memberPk));
    if (!lifeMemberCheckedIn || householdMemberPks.length) await submitCheckIn({ householdMemberPks });
    let familyPickupToken = "";
    for (const row of lifeChildrenToCheckIn) {
      const result = await submitHouseholdChildCheckIn(row.child, { pickupToken: familyPickupToken || undefined });
      const token = String(result?.pickup?.token || result?.pickupToken || "").trim();
      if (!familyPickupToken && token) familyPickupToken = token;
    }
    setLifeCheckInChildIds(null);
    setLifeCheckInAdultPks(null);
    setLifeCheckInDone(true);
  };
  const lifeApologyPeople = [
    { key: "me", name: lifeMemberName, sub: "You" },
    ...(lifeChildRows.length
      ? [{ key: "children", name: lifeChildRows.map((row) => String(row.label || "").split(/\s+/)[0]).filter(Boolean).join(" and "), sub: lifeChildRows.length === 1 ? "Child" : "Children" }]
      : []),
  ];
  const lifeApologySelected = lifeApologyWho || ["me"];
  const toggleLifeApologyWho = (key) => {
    const next = new Set(lifeApologySelected);
    if (next.has(key)) next.delete(key);
    else next.add(key);
    if (!next.size) next.add("me");
    setLifeApologyWho(Array.from(next));
  };
  const submitLifeApology = async () => {
    const who = lifeApologyPeople.filter((person) => lifeApologySelected.includes(person.key));
    const attendees = who.flatMap((person) =>
      person.key === "children"
        ? lifeChildRows.map((row) => ({ name: String(row.label || "").trim(), role: "child" }))
        : [{ name: String(person.name || "").trim(), role: "member" }]
    );
    const untilDate = lifeApologyLonger && /^\d{4}-\d{2}-\d{2}$/.test(String(lifeApologyUntil || "").trim()) ? String(lifeApologyUntil).trim() : undefined;
    const sent = {
      reason: apologyReason === "Other" ? String(apologyCustomReason || "").trim() || "Other" : lifeApologyReasonLabel(apologyReason || CHURCH_LIFE_APOLOGY_REASONS[0]),
      message: String(apologyMessage || "").trim(),
      service: selectedService,
      who,
      untilDate,
      childrenStay: lifeChildRows.length > 0 && !lifeApologySelected.includes("children"),
    };
    await submitApology({ attendees, untilDate });
    setLifeApologySent(sent);
    setLifeApologyWho(null);
    setLifeApologyLonger(false);
    setLifeApologyUntil("");
  };
  const lifeNextAssignment = todayVolunteerSchedules[0] || upcomingVolunteerSchedules[0] || null;
  const lifeToolTitle =
    activeAction === "checkin"
      ? lifeCheckInDone
        ? "Checked in"
        : "Check in"
      : activeAction === "apologies"
        ? lifeApologySent
          ? "Apologies sent"
          : "Send apologies"
        : churchLifeHomeActions.find((item) => item.key === activeAction)?.label || activeActionLabel;
  const lifeDoneState = (activeAction === "checkin" && lifeCheckInDone) || (activeAction === "apologies" && !!lifeApologySent);
  const renderLifeNote = (kind, message) =>
    message ? (
      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: art.pale2, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
        <Ionicons name={kind === "error" ? "alert-circle-outline" : "checkmark-circle-outline"} size={ui(18)} color={kind === "error" ? art.artDark : memberPalette.primary} />
        <Text numberOfLines={3} style={{ flex: 1, color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{message}</Text>
      </View>
    ) : null;
  const lifeShortWhen = (dateValue, timeValue) => {
    const day = dateValue ? new Date(String(dateValue).length === 10 ? `${dateValue}T00:00:00` : dateValue) : null;
    const dayPart = day && !Number.isNaN(day.getTime()) ? `${["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"][day.getDay()]} ${formatDateLabel(day)}` : "";
    let timePart = "";
    if (timeValue) {
      const t = new Date(timeValue);
      if (!Number.isNaN(t.getTime())) timePart = `${String(t.getHours()).padStart(2, "0")}:${String(t.getMinutes()).padStart(2, "0")}`;
      else if (/^\d{1,2}:\d{2}/.test(String(timeValue))) timePart = String(timeValue).slice(0, 5);
    }
    return [dayPart, timePart].filter(Boolean).join(" · ");
  };
  const [lifeConfirmingAssignment, setLifeConfirmingAssignment] = useState(false);
  const confirmLifeAssignment = async (row) => {
    const scheduleId = String(row?.scheduleId || row?.id || "").trim();
    if (!scheduleId || lifeConfirmingAssignment) return;
    try {
      setLifeConfirmingAssignment(true);
      await respondChurchLifeVolunteerSchedule(scheduleId, "CONFIRMED");
      await onRefresh();
    } catch (e) {
      Alert.alert("Couldn't confirm", e?.message || "Try again in a moment.");
    } finally {
      setLifeConfirmingAssignment(false);
    }
  };
  const renderLifeCard = ({ key, eyebrow, title, icon, onPress, trailing }) => (
    <Pressable key={key} accessibilityRole="button" onPress={onPress} style={({ pressed }) => ({ opacity: pressed ? 0.85 : 1 })}>
      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: memberPalette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
        <View style={{ flex: 1, minWidth: ui(0) }}>
          <Text style={{ color: art.ink, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12), letterSpacing: 0.7, textTransform: "uppercase", marginBottom: ui(3) }}>{t(eyebrow)}</Text>
          <Text numberOfLines={1} style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12.5) }}>{title}</Text>
        </View>
        {trailing !== undefined ? trailing : <SunsetIllo id={icon} width={ui(44)} />}
      </View>
    </Pressable>
  );
  const renderLifeFamilyCard = () => {
    const people = (lifeHousehold?.household?.members || []).filter((m) => m.status === "CONFIRMED");
    const kids = (lifeHousehold?.kids || []).filter((k) => !k.memberPk || !people.some((m) => String(m.memberPk) === String(k.memberPk)));
    const names = [...people.map((m) => m.name), ...kids.map((k) => k.childName)].map((n) => String(n || "").trim().split(/\s+/)[0]).filter(Boolean);
    return renderLifeCard({
      key: "family",
      eyebrow: "My family",
      title: names.length ? names.slice(0, 5).join(" \u00b7 ") + (names.length > 5 ? ` +${names.length - 5}` : "") : t("Add the people you live with"),
      icon: "ob-people",
      onPress: () => openLifeTool("family"),
    });
  };
  const renderLifePerson = ({ key, name, sub, on, trailing, onPress }) => {
    const initials = String(name || "").split(/\s+/).filter(Boolean).slice(0, 2).map((part) => part.charAt(0).toUpperCase()).join("") || "?";
    const inner = (
      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: memberPalette.card, borderRadius: ui(18), paddingVertical: ui(9), paddingHorizontal: ui(12), opacity: on ? 1 : 0.6 }}>
        <SunsetAvatar dim={on === false} />
        <View style={{ flex: 1, minWidth: ui(0) }}>
          <Text numberOfLines={1} style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(13) }}>{name}</Text>
          {sub ? <Text numberOfLines={1} style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{sub}</Text> : null}
        </View>
        {trailing || null}
        <Ionicons name={on ? "checkmark-circle" : "ellipse-outline"} size={ui(20)} color={on ? memberPalette.primary : memberPalette.faint} />
      </View>
    );
    return onPress ? (
      <Pressable key={key} accessibilityRole="button" accessibilityState={{ selected: on }} onPress={onPress} style={({ pressed }) => ({ opacity: pressed ? 0.85 : 1 })}>
        {inner}
      </Pressable>
    ) : (
      <View key={key}>{inner}</View>
    );
  };

  if (!loading && status?.active && churchLifeActionOpen) {
    return (
      <Screen
        tabletWide
        backgroundColor={memberPalette.background}
        horizontalPadding={16}
        verticalPadding={12}
        sectionGap={12}
        contentContainerStyle={{ flexGrow: 1, paddingBottom: spacing.xl }}
      >
        <Ttl
          title={lifeToolTitle}
          left={lifeDoneState ? null : <Circ icon="chevron-back" label={t("Back")} onPress={closeLifeTool} />}
          right={
            lifeDoneState ? (
              <Circ icon="close" label={t("Close")} onPress={closeLifeTool} />
            ) : activeAction === "checkin" && lifeHasChildrenTool ? (
              <Circ icon="qr-code-outline" label={t("Kids QR")} onPress={openKidsQr} />
            ) : null
          }
        />

        {hasPendingVolunteerTerms && activeAction !== "volunteer" ? (
          <SunsetBanner icon="document-text-outline" title={t("Volunteer terms pending")} actionLabel={t("Open volunteer")} onAction={() => openLifeTool("volunteer")} />
        ) : null}
        {renderLifeNote("error", error)}
        {lifeDoneState ? null : renderLifeNote("ok", feedback)}

        <TwoColumns
          left={<>
        {activeAction === "checkin" && !lifeCheckInDone ? (
          <>
            {checkInServices.length ? (
              <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: memberPalette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
                <View style={{ flex: 1, minWidth: ui(0) }}>
                  <Text style={{ color: memberPalette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{lifeServiceDateLine(selectedService)}</Text>
                  <Text numberOfLines={1} style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{profile?.churchName || "Your church"}</Text>
                </View>
                <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "flex-end", gap: ui(5), maxWidth: "55%" }}>
                  {checkInServices.map((service) => {
                    const on = String(service?.id || "") === String(selectedService?.id || "");
                    return (
                      <Pressable
                        key={String(service?.id || lifeServicePill(service))}
                        accessibilityRole="button"
                        accessibilityState={{ selected: on }}
                        onPress={() => setSelectedServiceId(String(service?.id || ""))}
                        style={{ paddingVertical: ui(5), paddingHorizontal: ui(9), borderRadius: 999, backgroundColor: on ? memberPalette.action : memberPalette.background }}
                      >
                        <Text style={{ color: on ? memberPalette.onAction : memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(11) }}>{lifeServicePill(service)}</Text>
                      </Pressable>
                    );
                  })}
                </View>
              </View>
            ) : (
              <SunsetEmpty band icon="il-sunday" title={t("No published service yet")} text={t("Your church will post Sunday here.")} />
            )}

            <Mon>{t("Who's here today?")}</Mon>
            <View style={{ gap: ui(8) }}>
              {renderLifePerson({
                key: "me",
                name: lifeMemberName,
                sub: lifeMemberCheckedIn ? "You · checked in" : "You",
                on: true,
              })}
              {lifeAdultRows.map((m) =>
                renderLifePerson({
                  key: `adult-${m.memberPk}`,
                  name: m.name,
                  sub: t({ SPOUSE: "Spouse", PARENT: "Parent", RELATIVE: "Relative", HEAD: "Head of household" }[m.role] || "Lives here"),
                  on: lifeSelectedAdultPks.includes(String(m.memberPk)),
                  onPress: () => toggleLifeAdult(String(m.memberPk)),
                })
              )}
              {lifeChildRows.map((row) =>
                renderLifePerson({
                  key: row.childId || row.label,
                  name: row.label,
                  sub: row.room || "Kids church",
                  on: row.checkedIn || lifeSelectedChildIds.includes(row.childId),
                  trailing: row.checkedIn ? <SunsetStatus kind="ok">{t("Pickup code")}</SunsetStatus> : null,
                  onPress: row.checkedIn || !row.childId ? undefined : () => toggleLifeChild(row.childId),
                })
              )}
            </View>

            <WideButton
              icon="checkmark"
              label={
                lifeCheckInCount === 0
                  ? "Checked in"
                  : `Check in ${lifeCheckInCount} ${lifeCheckInCount === 1 ? "person" : "people"}`
              }
              onPress={() => performAction(submitLifeFamilyCheckIn)}
              disabled={busy || !selectedService || lifeCheckInCount === 0}
              loading={busy}
              style={{ marginTop: ui(4) }}
            />
            {visibleChurchLifeActionKeys.has("apologies") ? (
              <AltRow actions={[{ label: "Someone can't come?", onPress: () => openLifeTool("apologies") }]} />
            ) : null}
          </>
        ) : null}

        {activeAction === "checkin" && lifeCheckInDone ? (
          <>
            <BigObj id="ob-people" />
            <Youre
              label={lifeFamilySurname ? `Welcome, ${lifeFamilySurname} family` : "Welcome"}
              amount={`${lifeCheckedInCount} checked in`}
              sub={[lifeServiceTitle(selectedService), profile?.churchName].filter(Boolean).join(" · ")}
            />
            {Object.values(
              activeChildrenPickupItems.reduce((acc, item) => {
                const pickup = item?.pickup || {};
                const tokenValue = String(pickup?.token || item?.pickupToken || "").trim();
                const qrPayload = String(pickup?.qrPayload || item?.pickupTokenQrPayload || item?.qrPayload || "").trim();
                if (!tokenValue && !qrPayload) return acc;
                const key = tokenValue || qrPayload;
                if (!acc[key]) acc[key] = { key, tokenValue, qrPayload, names: [], instructions: pickup?.instructions || "" };
                const first = String(item?.childName || "").trim().split(/\s+/)[0];
                if (first && !acc[key].names.includes(first)) acc[key].names.push(first);
                return acc;
              }, {})
            ).map((group, index) => {
              const item = { childName: group.names.length > 1 ? `${group.names.slice(0, -1).join(", ")} and ${group.names[group.names.length - 1]}` : group.names[0] || "" };
              const pickup = { instructions: group.instructions };
              const qrPayload = group.qrPayload;
              const tokenValue = group.tokenValue;
              return (
                <View key={String(group.key || `pickup-${index}`)} style={{ flexDirection: "row", alignItems: "center", gap: ui(12), backgroundColor: memberPalette.action, borderRadius: ui(22), padding: ui(16) }}>
                  <View style={{ flex: 1, minWidth: 0, gap: ui(4) }}>
                    <Text style={{ color: memberPalette.onAction, opacity: 0.7, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Pickup code \u00b7 kids desk")}</Text>
                    {tokenValue ? (
                      <Text style={{ color: memberPalette.onAction, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(34), letterSpacing: 3, lineHeight: ui(40) }}>{tokenValue}</Text>
                    ) : null}
                    <Text style={{ color: memberPalette.onAction, opacity: 0.7, fontFamily: Brand.fonts.body, fontSize: ui(12), lineHeight: ui(16) }}>
                      {[item?.childName, "show this at pickup, or the usher scans it"].filter(Boolean).join(" · ")}
                    </Text>
                  </View>
                  {qrPayload ? (
                    <View style={{ padding: ui(6), borderRadius: ui(12), backgroundColor: "#ffffff" }}>
                      <QRCode value={qrPayload} size={ui(56)} />
                    </View>
                  ) : null}
                </View>
              );
            })}
            <SumRows
              rows={[
                { label: String(lifeMemberName || "").split(/\s+/)[0] || lifeMemberName, value: String(selectedService?.serviceName || "Main service").trim() || "Main service" },
                ...lifeChildRows.filter((row) => row.checkedIn).map((row) => ({ label: String(row.label || "").split(/\s+/)[0] || row.label, value: row.room || "Kids church" })),
              ]}
            />
            <WideButton label={t("Done")} onPress={closeLifeTool} style={{ marginTop: ui(4) }} />
            <AltRow
              actions={[
                lifeChildRows.some((row) => !row.checkedIn) ? { label: "Add someone", onPress: () => setLifeCheckInDone(false) } : null,
                { label: "Give now", onPress: () => navigation.navigate("Give") },
              ]}
            />
          </>
        ) : null}

        {activeAction === "apologies" && !lifeApologySent ? (
          <>
            <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(13), lineHeight: ui(18) }}>
              {`Let ${profile?.churchName || "your church"} know you won't be there. Only the pastor and care team see this.`}
            </Text>
            <Mon>{t("Who")}</Mon>
            {lifeApologyPeople.map((person) =>
              renderLifePerson({
                key: `apology-${person.key}`,
                name: person.name,
                sub: person.sub,
                on: lifeApologySelected.includes(person.key),
                onPress: () => toggleLifeApologyWho(person.key),
              })
            )}
            <Mon>{t("Which service")}</Mon>
            {apologyServices.length ? (
              <ChipRow
                options={[
                  ...apologyServices.map((service) => ({ key: String(service?.id || ""), label: lifeServicePill(service) })),
                  { key: "__longer", label: "Longer" },
                ]}
                value={lifeApologyLonger ? "__longer" : String(selectedService?.id || "")}
                onChange={(next) => {
                  if (String(next) === "__longer") {
                    setLifeApologyLonger(true);
                    return;
                  }
                  setLifeApologyLonger(false);
                  setSelectedServiceId(String(next || ""));
                }}
              />
            ) : (
              <SunsetEmpty icon="il-sunday" title={t("No published service yet")} text={t("Your church will post Sunday here.")} />
            )}
            {lifeApologyLonger ? (
              <SunsetField label={t("Back on \u00b7 YYYY-MM-DD")} value={lifeApologyUntil} onChangeText={setLifeApologyUntil} placeholder={formatDateInput(new Date(Date.now() + 14 * 86400000))} keyboardType="numbers-and-punctuation" autoCapitalize="none" />
            ) : null}
            <Mon>{t("Reason \u00b7 optional")}</Mon>
            <SunsetChips
              options={CHURCH_LIFE_APOLOGY_REASONS.map((reason) => ({ key: reason, label: lifeApologyReasonLabel(reason) }))}
              value={apologyReason || CHURCH_LIFE_APOLOGY_REASONS[0]}
              onChange={(next) => {
                const nextReason = String(next || "");
                setApologyReason(nextReason);
                if (nextReason !== "Other") setApologyCustomReason("");
              }}
            />
            {apologyReason === "Other" ? (
              <SunsetField label={t("Other reason")} value={apologyCustomReason} onChangeText={setApologyCustomReason} placeholder={t("Type your reason")} />
            ) : null}
            <SunsetField label={t("Anything the church should know?")} value={apologyMessage} onChangeText={setApologyMessage} placeholder={t("e.g. back on the 28th")} />
            <View style={{ flex: 1 }} />
            <WideButton
              icon="send"
              label={t("Send apologies")}
              onPress={() => performAction(submitLifeApology)}
              disabled={busy || !selectedService}
              loading={busy}
              style={{ marginTop: ui(4) }}
            />
          </>
        ) : null}

        {activeAction === "apologies" && lifeApologySent ? (
          <>
            <BigObj id="ob-cal" />
            <Youre
              label={t("Thank you for letting us know")}
              amount={lifeApologySent.untilDate ? `See you on ${formatDateLabel(lifeApologySent.untilDate)}` : lifeReturnLine(lifeApologySent.message)}
              sub={[
                (lifeApologySent.who || []).map((person) => (person.key === "children" ? person.name : String(person.name || "").split(/\s+/)[0])).join(" and ") || lifeMemberName,
                lifeServiceSentence(lifeApologySent.service),
                lifeApologySent.reason,
              ]
                .filter(Boolean)
                .join(" · ")}
            />
            <SumRows
              rows={[
                { label: "Sent to", value: "Pastor and care team" },
                lifeApologySent.childrenStay
                  ? { label: lifeChildRows.map((row) => String(row.label || "").split(/\s+/)[0]).filter(Boolean).join(" and "), value: "Still expected · Kids church" }
                  : null,
              ]}
            />
            <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: memberPalette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
              <SunsetIllo id="ob-coins" width={ui(44)} />
              <View style={{ flex: 1, minWidth: ui(0) }}>
                <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12.5) }}>{t("Give this Sunday anyway?")}</Text>
                <Text style={{ color: memberPalette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Your tithe and offering can still go in while you're away.")}</Text>
                <SmallButton label={t("Give now")} onPress={() => navigation.navigate("Give")} style={{ alignSelf: "flex-start", marginTop: ui(8) }} />
              </View>
            </View>
            <View style={{ flex: 1 }} />
            {visibleChurchLifeActionKeys.has("prayer") ? (
              <WideButton
                tone="ghost"
                label={t("Ask for prayer while I'm away")}
                onPress={() => {
                  if (!String(prayerMessage || "").trim() && lifeApologySent.message) setPrayerMessage(lifeApologySent.message);
                  openLifeTool("prayer");
                }}
                style={{ marginTop: ui(4) }}
              />
            ) : null}
            <AltRow actions={[{ label: "Done", onPress: closeLifeTool }]} />
          </>
        ) : null}

        {activeAction === "prayer" && !lifePrayerSent ? (
          <>
            <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(13), lineHeight: ui(18) }}>
              {`Ask ${profile?.churchName || "your church"} to pray with you. Only the pastor and care team see this unless you choose to share it.`}
            </Text>
            <Mon>{t("What is it about")}</Mon>
            <SunsetChips
              options={CHURCH_LIFE_PRAYER_CATEGORIES.map((category) => ({ key: category, label: lifePrayerCategoryLabel(category) }))}
              value={prayerCategory}
              onChange={(next) => setPrayerCategory(String(next || "GENERAL"))}
            />
            <Mon>{t("How urgent")}</Mon>
            <SunsetChips
              options={[
                { key: "NORMAL", label: t("Whenever the team can") },
                { key: "URGENT", label: t("Urgent") },
              ]}
              value={prayerUrgency}
              onChange={(next) => setPrayerUrgency(String(next || "NORMAL"))}
            />
            <Mon>{t("Who can see it")}</Mon>
            <SunsetChips
              options={CHURCH_LIFE_PRAYER_VISIBILITIES.map((visibility) => ({ key: visibility, label: lifePrayerVisibilityLabel(visibility) }))}
              value={prayerVisibility}
              onChange={(next) => setPrayerVisibility(String(next || "RESTRICTED"))}
            />
            <SunsetField label={t("Subject \u00b7 optional")} value={prayerSubject} onChangeText={setPrayerSubject} placeholder={t("e.g. Mom's operation on Tuesday")} />
            <SunsetField label={t("Your prayer request")} value={prayerMessage} onChangeText={setPrayerMessage} placeholder={t("Tell us what to pray for")} multiline minHeight={110} />
            <View style={{ flex: 1 }} />
            <WideButton
              icon="send"
              label={t("Send prayer request")}
              onPress={() => performAction(submitPrayer)}
              disabled={busy || !String(prayerMessage || "").trim()}
              loading={busy}
              style={{ marginTop: ui(4) }}
            />
          </>
        ) : null}

        {activeAction === "prayer" && lifePrayerSent ? (
          <>
            <BigObj id="ob-people" />
            <Youre
              label={t("Your church is praying with you")}
              amount={lifePrayerSent.subject || lifePrayerCategoryLabel(lifePrayerSent.category)}
              sub={[
                lifePrayerSent.urgency === "URGENT" ? "Urgent" : null,
                lifePrayerCategoryLabel(lifePrayerSent.category),
                `Sent ${formatDateLabel(new Date(lifePrayerSent.at).toISOString().slice(0, 10))}`,
              ]
                .filter(Boolean)
                .join(" \u00b7 ")}
            />
            <SumRows
              rows={[
                { label: "Sent to", value: lifePrayerSent.visibility === "CHURCH" ? "Pastor, care team and the church" : lifePrayerSent.visibility === "TEAM_ONLY" ? "Pastor and care team" : "Pastor only" },
                { label: "What happens next", value: lifePrayerSent.urgency === "URGENT" ? "Someone reaches out today" : "The team prays this week" },
              ]}
            />
            <View style={{ flex: 1 }} />
            <WideButton tone="ghost" label={t("Send another request")} onPress={() => setLifePrayerSent(null)} style={{ marginTop: ui(4) }} />
            <AltRow actions={[{ label: "Done", onPress: closeLifeTool }]} />
          </>
        ) : null}

        {activeAction === "events" ? (
          // Lock language: one card per event — poster when the church uploaded one, otherwise the tent
          // illustration — a status word instead of "Your status: TICKET PAID", and small pill buttons instead
          // of the old grey full-width ones. Every action and rule is unchanged.
          events.length ? (
            <View style={{ gap: ui(10) }}>
              <Mon>{t("Coming up")}</Mon>
              {events.map((event) => {
                const posterUri = String(event?.posterUrl || event?.posterDataUrl || "").trim();
                const registrationStatus = String(event?.myRegistrationStatus || "").trim().toUpperCase();
                const isRegistered = registrationStatus === "REGISTERED";
                const isCheckedIn = registrationStatus === "CHECKED_IN";
                const isCancelled = registrationStatus === "CANCELLED";
                const isTicketed = event?.isTicketed === true && Number(event?.price || 0) > 0;
                const hasPaidTicket = isTicketed && event?.myHasPaidTicket === true;
                const hasMemberRegistration = Boolean(event?.myRegistrationId) && !isCancelled;
                const paidTicketOverridesCancelled = hasPaidTicket && isCancelled;
                const capacityRaw = Number(event?.capacity || 0);
                const hasCapacity = Number.isFinite(capacityRaw) && capacityRaw > 0;
                const registrationsCount = Math.max(0, Number(event?.registrationsCount || 0));
                const availableSpots = hasCapacity
                  ? Math.max(Number.isFinite(Number(event?.availableSpots)) ? Number(event?.availableSpots) : capacityRaw - registrationsCount, 0)
                  : null;
                const isFull = hasCapacity ? event?.isFull === true || availableSpots <= 0 : false;
                const hasTicketAccess = isRegistered || isCheckedIn || hasPaidTicket || hasMemberRegistration;
                const canRegister = !hasTicketAccess && !isFull;
                const primaryActionLabel = isTicketed ? (isCancelled ? "Buy ticket again" : "Buy ticket") : isCancelled ? "Register again" : "Register";
                const word =
                  hasPaidTicket ? ["ok", "Ticket paid"]
                  : isCheckedIn ? ["ok", "Checked in"]
                  : isRegistered || hasMemberRegistration ? ["ok", "Registered"]
                  : isCancelled ? ["off", "Cancelled"]
                  : isFull ? ["late", "Full"]
                  : isTicketed ? ["wait", money(event?.price)]
                  : ["ok", "Free"];
                const meta = [formatDateTimeLabel(event?.startsAt), event?.venue].filter(Boolean).join(" \u00b7 ");
                return (
                  <View key={String(event?.id)} style={{ backgroundColor: memberPalette.card, borderRadius: ui(18), overflow: "hidden" }}>
                    {posterUri ? (
                      <Pressable accessibilityRole="imagebutton" onPress={() => openEventPosterPreview(event)}>
                        <Image source={{ uri: posterUri }} style={{ width: "100%", height: ui(180), backgroundColor: memberPalette.background }} resizeMode="cover" />
                      </Pressable>
                    ) : null}
                    <View style={{ paddingVertical: ui(11), paddingHorizontal: ui(12), gap: ui(6) }}>
                      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
                        {posterUri ? null : <SunsetIllo id="ob-tent" width={ui(44)} />}
                        <View style={{ flex: 1, minWidth: ui(0) }}>
                          <Text numberOfLines={2} style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{event?.title || "Event"}</Text>
                          {meta ? <Text numberOfLines={1} style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{meta}</Text> : null}
                        </View>
                        <SunsetStatus kind={word[0]}>{word[1]}</SunsetStatus>
                      </View>
                      {hasCapacity ? (
                        <Text style={{ color: memberPalette.faint, fontFamily: Brand.fonts.body, fontSize: ui(11.5) }}>{`${registrationsCount} of ${Math.trunc(capacityRaw)} ${t("seats taken")}`}</Text>
                      ) : null}
                      {isCancelled && !paidTicketOverridesCancelled ? (
                        <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Your earlier registration was cancelled. You can book again.")}</Text>
                      ) : null}
                      {event?.description ? (
                        <Text numberOfLines={3} style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>{event.description}</Text>
                      ) : null}
                      <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(8), marginTop: ui(2) }}>
                        {event.householdRegistrationEnabled ? (
                          <SmallButton label={t("Household registration and tickets")} tone="action" disabled={busy} onPress={() => navigation.navigate("EventHousehold", { eventId: event.id, eventTitle: event.title })} />
                        ) : hasTicketAccess ? (
                          <>
                            <SmallButton
                              label={busy || eventTicketLoading ? t("Loading…") : t("View ticket")}
                              tone="action"
                              onPress={() => performAction(() => openMemberEventTicketModal({ eventId: event?.id }))}
                              disabled={busy || eventTicketLoading}
                            />
                            {isRegistered && !paidTicketOverridesCancelled ? (
                              <SmallButton label={t("Cancel registration")} tone="ghost" onPress={() => performAction(() => submitEventRegistrationCancel(event))} disabled={busy} />
                            ) : null}
                          </>
                        ) : (
                          <SmallButton label={busy ? t("Saving…") : t(primaryActionLabel)} onPress={() => performAction(() => submitEventRegistration(event))} disabled={busy || !canRegister} />
                        )}
                      </View>
                    </View>
                  </View>
                );
              })}
            </View>
          ) : (
            <SunsetEmpty icon="ob-tent" title={t("No events right now")} text={t("Events your church posts appear here")} />
          )
        ) : null}

        {activeAction === "events" && !kioskMode ? (
          <AltRow actions={[{ label: "Household bookings and refunds", onPress: () => navigation.navigate("EventHousehold") }]} />
        ) : null}

        {activeAction === "volunteer" ? (
          // Lock language: the teams you serve on as cards with a status word, terms to agree to inside the card
          // as two small buttons, and your next dates with Confirm. Same rules and calls as before.
          <View style={{ gap: ui(10) }}>
            <Mon>{t("You serve on")}</Mon>
            {volunteerTerms.length ? (
              volunteerTerms.map((term) => {
                const ministryName = String(term?.ministryName || "Ministry").trim() || "Ministry";
                const roleName = String(term?.ministryRoleName || "").trim();
                const statusText = String(term?.status || "ACTIVE").trim().toUpperCase();
                const statusWord =
                  statusText === "ACTIVE" ? ["ok", "Active"]
                  : statusText === "REVIEW_DUE" ? ["wait", "Review due"]
                  : ["off", formatTokenLabel(statusText)];
                const joined = term?.startDate ? `${t("Joined")} ${formatDateLabel(term.startDate)}` : "";
                const ends = term?.endDate ? `${t("until")} ${formatDateLabel(term.endDate)}` : t("open-ended");
                const responsibilities = Array.isArray(term?.departmentPolicy?.responsibilitiesTemplate) ? term.departmentPolicy.responsibilitiesTemplate : [];
                const jobDescription = String(term?.departmentPolicy?.jobDescription || responsibilities.join("\n") || "").trim();
                const busyThis = acceptingVolunteerTermId === String(term?.id || "");
                return (
                  <View key={String(term?.id || `${ministryName}-${roleName}`)} style={{ backgroundColor: memberPalette.card, borderRadius: ui(18), paddingVertical: ui(11), paddingHorizontal: ui(12), gap: ui(6) }}>
                    <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
                      <SunsetIllo id="ob-shirt" width={ui(44)} />
                      <View style={{ flex: 1, minWidth: ui(0) }}>
                        <Text numberOfLines={1} style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{roleName ? `${ministryName} \u00b7 ${roleName}` : ministryName}</Text>
                        <Text numberOfLines={1} style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{[joined, ends].filter(Boolean).join(" \u00b7 ")}</Text>
                      </View>
                      <SunsetStatus kind={statusWord[0]}>{statusWord[1]}</SunsetStatus>
                    </View>
                    {volunteerServiceRatingLabel(term) ? (
                      <Text style={{ color: memberPalette.primary, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{volunteerServiceRatingLabel(term)}</Text>
                    ) : null}
                    {jobDescription ? (
                      <Text numberOfLines={4} style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>{jobDescription}</Text>
                    ) : null}
                    {term?.termsAcceptancePending ? (
                      <View style={{ backgroundColor: memberPalette.background, borderRadius: ui(14), padding: ui(10), gap: ui(6) }}>
                        <Text style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(13) }}>{String(term?.departmentPolicy?.memberTermsTitle || t("Volunteer terms"))}</Text>
                        {term?.memberTermsStatus === "DECLINED" ? (
                          <SunsetStatus kind="late">{"You said you do not agree"}</SunsetStatus>
                        ) : null}
                        {term?.departmentPolicy?.memberTermsText ? (
                          <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>{String(term.departmentPolicy.memberTermsText)}</Text>
                        ) : null}
                        <View style={{ flexDirection: "row", gap: ui(8), flexWrap: "wrap" }}>
                          <SmallButton label={busyThis && busy ? t("Saving…") : t("I agree")} onPress={() => performAction(() => submitVolunteerTermsAcceptance(term))} disabled={busy || busyThis} />
                          <SmallButton label={t("I do not agree")} tone="ghost" onPress={() => performAction(() => submitVolunteerTermsDecline(term))} disabled={busy || busyThis} />
                        </View>
                      </View>
                    ) : term?.memberTermsStatus === "ACCEPTED" ? (
                      <SunsetStatus kind="ok">{`${t("Terms accepted")}${term?.memberTermsAcceptedAt ? ` \u00b7 ${formatDateLabel(term.memberTermsAcceptedAt)}` : ""}`}</SunsetStatus>
                    ) : term?.memberTermsStatus === "DECLINED" ? (
                      <SunsetStatus kind="late">{"Terms declined"}</SunsetStatus>
                    ) : null}
                  </View>
                );
              })
            ) : (
              <SunsetEmpty icon="ob-shirt" title={t("No volunteer roles yet")} text={t("When your church adds you to a team, it appears here with your serving dates.")} />
            )}
            {upcomingVolunteerSchedules.length ? (
              <>
                <Mon>{t("Coming up for you")}</Mon>
                {upcomingVolunteerSchedules.slice(0, 6).map((row) => {
                  const confirmed = String(row?.assignmentStatus || row?.status || "").toUpperCase() === "CONFIRMED";
                  return (
                    <SunsetRow
                      key={String(row?.id || row?.scheduleId)}
                      icon="ob-cal"
                      title={[lifeShortWhen(row?.scheduleDate), row?.ministryName].filter(Boolean).join(" \u00b7 ")}
                      meta={row?.serviceName || undefined}
                      trailing={confirmed ? <SunsetStatus kind="ok">{"Confirmed"}</SunsetStatus> : <SmallButton label={t("Confirm")} onPress={() => confirmLifeAssignment(row)} disabled={lifeConfirmingAssignment} />}
                    />
                  );
                })}
              </>
            ) : null}
          </View>
        ) : null}

        {activeAction === "volunteer" && !kioskMode ? (
          <AltRow actions={[{ label: "My serving schedule and availability", onPress: () => navigation.navigate("ServingSchedule") }]} />
        ) : null}

        {activeAction === "children" ? (
          <>
            {/* Lock language (checkin_done): pickup code block, person rows, summary rows, wide button, alt row. */}
            {activeChildrenPickupItems.length ? (
              <BigObj id="ob-people" />
            ) : null}
            {Object.values(
              activeChildrenPickupItems.reduce((acc, item) => {
                const pickup = item?.pickup || {};
                const tokenValue = String(pickup?.token || item?.pickupToken || "").trim();
                const qrPayload = String(pickup?.qrPayload || item?.pickupTokenQrPayload || item?.qrPayload || "").trim();
                if (!tokenValue && !qrPayload) return acc;
                const key = tokenValue || qrPayload;
                if (!acc[key]) acc[key] = { key, tokenValue, qrPayload, names: [] };
                const first = String(item?.childName || "").trim().split(/\s+/)[0];
                if (first && !acc[key].names.includes(first)) acc[key].names.push(first);
                return acc;
              }, {})
            ).map((group, index) => {
              const names = group.names.length > 1 ? `${group.names.slice(0, -1).join(", ")} and ${group.names[group.names.length - 1]}` : group.names[0] || "";
              return (
                <View key={String(group.key || `pickup-${index}`)} style={{ flexDirection: "row", alignItems: "center", gap: ui(12), backgroundColor: memberPalette.action, borderRadius: ui(20), paddingVertical: ui(14), paddingHorizontal: ui(16) }}>
                  <View style={{ flex: 1, minWidth: 0, gap: ui(4) }}>
                    <Text style={{ color: memberPalette.onAction, opacity: 0.7, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Pickup code \u00b7 kids desk")}</Text>
                    {group.tokenValue ? (
                      <Text style={{ color: memberPalette.onAction, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(34), letterSpacing: 3, lineHeight: ui(40) }}>{group.tokenValue}</Text>
                    ) : null}
                    <Text style={{ color: memberPalette.onAction, opacity: 0.7, fontFamily: Brand.fonts.body, fontSize: ui(12), lineHeight: ui(16) }}>
                      {[names, "show this at pickup, or the usher scans it"].filter(Boolean).join(" \u00b7 ")}
                    </Text>
                  </View>
                  {group.qrPayload ? (
                    <View style={{ padding: ui(6), borderRadius: ui(12), backgroundColor: "#ffffff" }}>
                      <QRCode value={group.qrPayload} size={ui(72)} />
                    </View>
                  ) : null}
                </View>
              );
            })}

            <Mon>{t("My children")}</Mon>
            {lifeChildRows.length ? (
              <View style={{ gap: ui(8) }}>
                {lifeChildRows.map((row) =>
                  renderLifePerson({
                    key: row.childId || row.label,
                    name: row.label,
                    sub: row.checkedIn ? row.room || "Kids church" : selectedService ? lifeServiceTitle(selectedService) : "Not checked in",
                    on: row.checkedIn,
                    trailing: row.checkedIn ? (
                      <SunsetStatus kind="ok">{t("Pickup code")}</SunsetStatus>
                    ) : row.childId && selectedService?.id ? (
                      <SmallButton label={t("Check in")} onPress={() => performAction(() => submitHouseholdChildCheckIn(row.child))} disabled={busy} />
                    ) : null,
                  })
                )}
              </View>
            ) : (
              <SunsetEmpty
                icon="ob-people"
                title={t("No children added yet")}
                text={t("Add your children once, then check them in on Sundays.")}
                actionLabel={t("Add a child")}
                onAction={() => {
                  setError("");
                  setFeedback("");
                  setActiveAction("household");
                }}
              />
            )}

            {childrenCheckIns.length ? (
              <>
                <Mon>{t("Today at the kids desk")}</Mon>
                <SumRows
                  rows={childrenCheckIns.map((row) => {
                    const checkedOut = String(row?.status || "").toUpperCase() === "CHECKED_OUT";
                    const childLabel = String(row?.childName || row?.childMemberId || "Child").trim().split(/\s+/)[0] || "Child";
                    const collectorLabel = formatPickupCollectorDisplayName(row);
                    const when = formatDateTimeLabel(checkedOut ? row?.checkedOutAt || row?.checkedInAt : row?.checkedInAt);
                    return {
                      label: childLabel,
                      value: checkedOut ? [collectorLabel ? `Collected by ${collectorLabel}` : "Collected", when].filter(Boolean).join(" \u00b7 ") : [row?.roomName || "Checked in", when].filter(Boolean).join(" \u00b7 "),
                    };
                  })}
                />
                {childrenCheckIns.some((row) => String(row?.status || "").toUpperCase() !== "CHECKED_OUT") ? (
                  <AltRow
                    actions={childrenCheckIns
                      .filter((row) => String(row?.status || "").toUpperCase() !== "CHECKED_OUT" && row?.id)
                      .map((row) => {
                        const childLabel = String(row?.childName || row?.childMemberId || "Child").trim().split(/\s+/)[0] || "Child";
                        return { label: `${childLabel} collected`, onPress: () => performAction(() => submitChildPickup(row?.id, childLabel)) };
                      })}
                  />
                ) : null}
              </>
            ) : null}

            <WideButton label={t("Done")} onPress={closeLifeTool} style={{ marginTop: ui(4) }} />
            <AltRow
              actions={[
                { label: "My children", onPress: () => { setError(""); setFeedback(""); setActiveAction("household"); } },
                lifeChildRows.some((row) => !row.checkedIn) && visibleChurchLifeActionKeys.has("checkin") ? { label: "Check in the family", onPress: () => openLifeTool("checkin") } : null,
              ]}
            />
          </>
        ) : null}

        {activeAction === "family" ? (
          <Card style={{ gap: spacing.md }} padding={spacing.lg}>
            <SectionTitle title={t("Family Tree")} />
            <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
              <Text style={churchLifeCardHeadingStyle}>{t("Current family network")}</Text>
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
                <Body muted>{t("No family members linked yet.")}</Body>
              )}
            </Card>
            <Card style={{ gap: spacing.sm, borderWidth: 1, borderColor: palette.border }} padding={spacing.md}>
              <Text style={churchLifeCardHeadingStyle}>{t("Add member from CRM")}</Text>
              <TextField
                label={t("Member search")}
                value={familySearch}
                onChangeText={setFamilySearch}
                placeholder={t("Member ID, phone, email, or name")}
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
                    const isChildLink = ["CHILD", "STEP_CHILD"].includes(String(familyRelationshipType || "").trim().toUpperCase());
                    return (
                      <Card key={memberPk || memberLabel} style={{ gap: spacing.xs }} padding={spacing.sm}>
                        <Text style={{ color: palette.text, fontWeight: "700" }}>{memberLabel}</Text>
                        <PrimaryButton
                          label={busy ? "Saving..." : isChildLink ? "Link to My Children" : "Add to family tree"}
                          onPress={() => performAction(() => submitFamilyRelationshipAdd(member))}
                          disabled={busy || !memberPk || member?.alreadyRelated === true || member?.alreadyLinked === true}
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
          <View style={{ gap: ui(10) }}>
            <Mon>{t("My children")}</Mon>
            {householdChildren.length ? (
              householdChildren.map((child) => {
                const childId = String(child?.id || "").trim();
                const isEditingChild = childId && childId === editingHouseholdChildId;
                const childLabel = String(child?.childName || child?.childMemberName || child?.childMemberId || "").trim() || "Household member";
                const activeChildCheckIn = childId
                  ? childrenCheckIns.find(
                      (item) =>
                        String(item?.householdChildId || "") === childId &&
                        String(item?.status || "").toUpperCase() !== "CHECKED_OUT"
                    )
                  : null;
                const activePickupForChild = childId
                  ? activeChildrenPickupItems.find((item) => String(item?.householdChildId || "") === childId)
                  : null;
                const isCheckedIn = Boolean(activeChildCheckIn || activePickupForChild);
                const meta = isCheckedIn
                  ? t("Checked in to kids church")
                  : [child?.schoolGrade ? String(child.schoolGrade) : "", child?.dateOfBirth ? String(child.dateOfBirth).slice(0, 10) : ""].filter(Boolean).join(" · ") || t("Tap for safety notes and collectors");
                return (
                  <View key={String(child?.id || childLabel)} style={{ gap: ui(6) }}>
                    <SunsetRow
                      icon="ob-tent"
                      title={childLabel}
                      meta={meta}
                      onPress={childId ? () => navigation.navigate("ChildSafety", { childId }) : undefined}
                      trailing={
                        isCheckedIn ? (
                          <SunsetStatus kind="ok">{t("In")}</SunsetStatus>
                        ) : (
                          <SmallButton
                            label={busy ? "…" : t("Check in")}
                            onPress={() => performAction(() => submitHouseholdChildCheckIn(child))}
                            disabled={busy || !childId || !selectedService?.id}
                          />
                        )
                      }
                    />
                    {isEditingChild ? (
                      <View style={{ gap: ui(8) }}>
                        <SunsetField label={t("Child name")} value={editingHouseholdChildName} onChangeText={setEditingHouseholdChildName} placeholder={t("Child name")} autoCapitalize="words" />
                        <View style={{ flexDirection: "row", gap: ui(8) }}>
                          <WideButton label={busy ? "Saving…" : t("Save name")} onPress={() => performAction(() => submitHouseholdChildEdit(child))} disabled={busy || !String(editingHouseholdChildName || "").trim()} style={{ flex: 1 }} />
                          <WideButton label={t("Cancel")} tone="ghost" onPress={cancelHouseholdChildEdit} disabled={busy} style={{ flex: 0.6 }} />
                        </View>
                      </View>
                    ) : (
                      <AltRow
                        actions={[
                          { label: t("Safety and collectors"), onPress: () => navigation.navigate("ChildSafety", { childId }) },
                          { label: t("Edit name"), onPress: () => { setError(""); setFeedback(""); startHouseholdChildEdit(child); } },
                          { label: t("Remove"), onPress: () => confirmHouseholdChildRemove(child) },
                        ]}
                      />
                    )}
                  </View>
                );
              })
            ) : (
              <SunsetRow icon="ob-tent" title={t("No children yet")} meta={t("Add a child below. Every adult in your household will see them.")} />
            )}

            <Mon>{t("Add a child")}</Mon>
            <SunsetField label={t("Child full name")} value={householdManualChildName} onChangeText={setHouseholdManualChildName} placeholder="Lwazi Dlamini" autoCapitalize="words" />
            <View style={{ flexDirection: "row", gap: ui(8) }}>
              <View style={{ flex: 1 }}>
                <SunsetField label={`${t("Date of birth")} \u00b7 ${t("optional")}`} value={householdManualChildDateOfBirth} onChangeText={setHouseholdManualChildDateOfBirth} placeholder="YYYY-MM-DD" autoCapitalize="none" />
              </View>
              <View style={{ flex: 1 }}>
                <SunsetField label={`${t("School grade")} \u00b7 ${t("optional")}`} value={householdManualChildGrade} onChangeText={setHouseholdManualChildGrade} placeholder="Grade 4" autoCapitalize="words" />
              </View>
            </View>
            <WideButton label={busy ? "Saving…" : t("Add to My children")} onPress={() => performAction(submitHouseholdManualChildAdd)} disabled={busy || !String(householdManualChildName || "").trim()} />

            <Mon>{t("Already a member?")}</Mon>
            <Text style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>{t("Link a child who already has a church record so their history stays in one place.")}</Text>
            <SunsetField
              label={t("Find their profile")}
              value={householdSearch}
              onChangeText={(next) => {
                setHouseholdSearch(next);
                if (!String(next || "").trim()) setHouseholdCandidates([]);
              }}
              placeholder={t("Name, phone, email or member ID")}
              autoCapitalize="none"
            />
            <WideButton
              label={householdSearching ? "Searching…" : t("Search")}
              tone="ghost"
              onPress={() => {
                setError("");
                setFeedback("");
                searchHouseholdMembers({ allowEmpty: false }).catch((err) => setError(err?.message || "Could not search church records."));
              }}
              disabled={householdSearching || busy || !String(householdSearch || "").trim()}
            />
            {householdCandidates.map((member) => {
              const memberPk = String(member?.memberPk || "").trim();
              const memberLabel = String(member?.fullName || member?.memberId || "").trim() || "Member";
              return (
                <SunsetRow
                  key={memberPk || memberLabel}
                  icon="ob-people"
                  title={memberLabel}
                  meta={member?.alreadyLinked === true ? t("Already linked to you") : String(member?.phone || member?.memberId || t("Church record"))}
                  trailing={member?.alreadyLinked === true ? <SunsetStatus kind="ok">{t("Linked")}</SunsetStatus> : <SmallButton label={busy ? "…" : t("Add")} onPress={() => performAction(() => submitHouseholdMemberAdd(member))} disabled={busy || !memberPk} />}
                />
              );
            })}
          </View>
        ) : null}

        {activeAction === "groups" ? (
          // Lock language, like Events: pick the group with the lock's chips, then one card per meeting with a
          // status word and small pill buttons — instead of a card of cards, "Your status: …" text and grey
          // buttons. Same calls, same rules.
          groups.length ? (
            <View style={{ gap: ui(10) }}>
              {groups.length > 1 ? (
                <>
                  <Mon>{t("My groups")}</Mon>
                  <SunsetChips
                    options={groups.map((group) => ({ key: group.id, label: group.name || "Group" }))}
                    value={selectedGroup?.id || ""}
                    onChange={setSelectedGroupId}
                  />
                </>
              ) : null}
              <Mon>{selectedGroup?.name ? `${selectedGroup.name} \u00b7 ${t("Meetings")}` : t("Meetings")}</Mon>
              {groupMeetings.length ? (
                groupMeetings.slice(0, 8).map((meeting) => {
                  const cancelled = String(meeting?.status || "").toUpperCase() === "CANCELLED";
                  const checkedIn = !!(meeting?.myCheckInAt || meeting?.myAttendanceStatus);
                  const apologised = !!meeting?.myApologyStatus;
                  const word = cancelled ? ["late", "Cancelled"] : checkedIn ? ["ok", "Checked in"] : apologised ? ["off", "Apology sent"] : null;
                  return (
                    <View
                      key={String(meeting?.id || `${meeting?.meetingDate || ""}-${meeting?.status || ""}`)}
                      style={{ backgroundColor: memberPalette.card, borderRadius: ui(18), paddingVertical: ui(11), paddingHorizontal: ui(12), gap: ui(8) }}
                    >
                      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
                        <SunsetIllo id="ob-cal" width={ui(44)} />
                        <View style={{ flex: 1, minWidth: ui(0) }}>
                          <Text numberOfLines={1} style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>
                            {lifeShortWhen(meeting?.meetingDate, meeting?.startsAt) || formatDateLabel(meeting?.meetingDate || meeting?.startsAt)}
                          </Text>
                          {meeting?.location ? <Text numberOfLines={1} style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{meeting.location}</Text> : null}
                        </View>
                        {word ? <SunsetStatus kind={word[0]}>{word[1]}</SunsetStatus> : null}
                      </View>
                      {!cancelled && (!checkedIn || !apologised) ? (
                        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(8) }}>
                          {!checkedIn ? (
                            <SmallButton label={t("Check in")} onPress={() => performAction(() => submitGroupMeetingCheckIn(meeting))} disabled={busy || !meeting?.serviceId} />
                          ) : null}
                          {!apologised && !checkedIn ? (
                            <SmallButton label={t("I can't make it")} tone="ghost" onPress={() => performAction(() => submitGroupMeetingApology(meeting))} disabled={busy || !meeting?.serviceId} />
                          ) : null}
                        </View>
                      ) : null}
                    </View>
                  );
                })
              ) : (
                <SunsetEmpty icon="ob-cal" title={t("No group meetings yet")} text={t("When your group plans a meeting, it appears here so you can check in or send an apology.")} />
              )}
            </View>
          ) : (
            <SunsetEmpty icon="ob-people" title={t("No group assignment yet")} text={t("When your church adds you to a group, its meetings appear here.")} />
          )
        ) : null}
        {activeAction === "groups" && !kioskMode ? (
          <AltRow actions={[{ label: "Groups and shared resources", onPress: () => navigation.navigate("GroupWorkspace") }]} />
        ) : null}
          </>}
        />
      </Screen>
    );
  }

  return (
    <Screen
      tabletWide
      contentContainerStyle={{ paddingBottom: spacing.xl, flexGrow: 1 }}
      footerContainerStyle={{ paddingTop: spacing.sm }}
      disableKeyboardAvoiding
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="ChurchLife" profile={profile} /> : null}
      backgroundColor={memberPalette.background}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
    >
      <Ttl
        title={t("Church Life")}
        left={<Circ icon="refresh" label="Refresh" onPress={onRefresh} />}
        right={<Circ icon="qr-code-outline" label={t("Kids QR")} onPress={openKidsQr} />}
      />

      {legacyOfflineRecovery ? (
        <SunsetBanner icon="archive-outline" title={t("Older saved work needs recovery")} text="Saved by an older app version. Ask church support before recovering; do not clear app data." />
      ) : null}
      {offlinePending.length > 0 ? (
        <SunsetBanner
          icon="cloud-upload-outline"
          title={`${offlinePending.length} saved action${offlinePending.length === 1 ? "" : "s"} waiting to send`}
          text={offlinePending.map((item) => `${item.type}: ${item.error || "Waiting for connection"}`).join(" · ")}
          actionLabel="Retry"
          onAction={() => loadChurchLife({ silent: true })}
        />
      ) : null}
      {renderLifeNote("ok", feedback)}
      {!loading && status?.active ? renderLifeNote("error", error) : null}

      {loading ? <LoadingCards count={3} /> : null}

      {!loading && !status?.active && error ? (
        <SunsetEmpty failed title={t("Couldn't load Church Life")} text={error} actionLabel={t("Try again")} onAction={() => loadChurchLife()} />
      ) : null}
      {!loading && !status?.active && !error ? (
        <SunsetEmpty icon="ob-church" title={t("Church Life is locked")} text={churchLifeAccessMessage(status)} actionLabel={t("Go to giving")} onAction={() => navigation.navigate("Give")} />
      ) : null}

      {!loading && status?.active ? (
        <TwoColumns
          left={<>
          {selectedService ? (
            <View style={{ overflow: "hidden", borderRadius: ui(22), backgroundColor: art.sky, minHeight: ui(132), flexDirection: "row", alignItems: "center" }}>
              <View style={{ flex: 1, minWidth: ui(0), paddingTop: ui(14), paddingBottom: ui(14), paddingLeft: ui(16) }}>
                <Text numberOfLines={1} style={{ color: art.ink, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12), letterSpacing: 0.7, textTransform: "uppercase", marginBottom: ui(2) }}>
                  {lifeServiceEyebrow(selectedService)}
                </Text>
                <Text numberOfLines={1} style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(16) }}>{lifeServiceTitle(selectedService)}</Text>
                <View style={{ flexDirection: "row", gap: ui(6), marginTop: ui(10) }}>
                  {canCheckInFromHome ? (
                    <SmallButton label={t(lifeMemberCheckedIn ? "Checked in" : "Check in")} onPress={() => openLifeTool("checkin")} />
                  ) : null}
                  {lifeHasChildrenTool ? <SmallButton label={t("Kids QR")} tone="ghost" onPress={openKidsQr} /> : null}
                </View>
              </View>
              <View style={{ width: ui(150), alignSelf: "stretch", alignItems: "center", justifyContent: "center" }}>
                <SunsetIllo id="il-sunday" width={ui(150)} />
              </View>
            </View>
          ) : (
            <SunsetEmpty icon="il-sunday" title={t("No published service yet")} text={t("Your church will post Sunday here.")} />
          )}

          <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(9) }}>
            {churchLifeHomeActions.map((item) => (
              <SunsetTile
                key={item.key}
                label={t(item.label)}
                icon={lifeToolIcons[item.key] || "ob-more"}
                iconWidth={ui(54)}
                style={[{ width: lifeToolWidth, minHeight: 0, paddingHorizontal: ui(4), paddingTop: ui(12), paddingBottom: ui(10) }, selectedService ? null : { opacity: 0.55 }]}
                onPress={() => openLifeTool(item.key)}
              />
            ))}
          </View>
          </>}
          right={<>
          {renderLifeFamilyCard()}
          {isTabletLayout && services.length > 1 ? (
            <View style={{ gap: ui(8) }}>
              <Text style={{ color: memberPalette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("The week ahead")}</Text>
              {services
                .filter((service) => String(service?.id || "") !== String(selectedService?.id || ""))
                .slice(0, 5)
                .map((service) => (
                  <View
                    key={String(service?.id || lifeServicePill(service))}
                    style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: memberPalette.card, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}
                  >
                    <SunsetIllo id="ob-church" width={ui(30)} />
                    <View style={{ flex: 1, minWidth: ui(0) }}>
                      <Text numberOfLines={1} style={{ color: memberPalette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(13) }}>{lifeServiceTitle(service)}</Text>
                      <Text numberOfLines={1} style={{ color: memberPalette.muted, fontFamily: Brand.fonts.body, fontSize: ui(11) }}>{lifeServiceDateLine(service)}</Text>
                    </View>
                  </View>
                ))}
            </View>
          ) : null}
          {activeChildrenPickupItems.length && lifeHasChildrenTool
            ? renderLifeCard({
                key: "pickup",
                eyebrow: "Children to pick up",
                title: activeChildrenPickupItems.map((item) => (String(item?.childName || "Child").trim().split(/\s+/)[0] || "Child")).join(" · "),
                icon: "ob-qr",
                onPress: () => openLifeTool("children"),
              })
            : null}
          {lifeNextAssignment
            ? renderLifeCard({
                key: "assignment",
                eyebrow: "Your next assignments",
                title: [
                  String(lifeNextAssignment?.ministryName || "").trim(),
                  lifeShortWhen(lifeNextAssignment?.scheduleDate, lifeNextAssignment?.serviceStartsAt || lifeNextAssignment?.startsAt || lifeNextAssignment?.serviceStartTime),
                ]
                  .filter(Boolean)
                  .join(" · "),
                icon: "ob-shirt",
                onPress: () => (!kioskMode ? navigation.navigate("ServingSchedule") : openLifeTool("volunteer")),
                trailing:
                  String(lifeNextAssignment?.status || "").toUpperCase() === "CONFIRMED" ? (
                    <SunsetStatus kind="ok">{t("Confirmed")}</SunsetStatus>
                  ) : (
                    <SmallButton label={lifeConfirmingAssignment ? "Confirming…" : "Confirm"} onPress={() => confirmLifeAssignment(lifeNextAssignment)} disabled={lifeConfirmingAssignment} />
                  ),
              })
            : null}
          {groups.length
            ? renderLifeCard({
                key: "groups",
                eyebrow: "My groups",
                title: [
                  groups.map((group) => String(group?.name || "Group").trim() || "Group").join(" · "),
                  groups.length === 1 && groups[0]?.nextMeeting?.meetingDate
                    ? (() => {
                        const m = groups[0].nextMeeting;
                        const d = new Date(`${String(m.meetingDate).slice(0, 10)}T00:00:00`);
                        const t = m.startsAt ? new Date(m.startsAt) : null;
                        return [Number.isNaN(d.getTime()) ? "" : ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"][d.getDay()], t && !Number.isNaN(t.getTime()) ? `${String(t.getHours()).padStart(2, "0")}:${String(t.getMinutes()).padStart(2, "0")}` : ""].filter(Boolean).join(" ");
                      })()
                    : "",
                ]
                  .filter(Boolean)
                  .join(" · "),
                icon: "ob-people",
                onPress: () => (visibleChurchLifeActionKeys.has("groups") ? openLifeTool("groups") : navigation.navigate("GroupWorkspace")),
              })
            : null}
          </>}
        />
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
              maxHeight: "90%",
              alignSelf: "center",
              borderWidth: 1,
              borderColor: palette.border,
            }}
            padding={spacing.md}
          >
            <Text style={{ color: palette.text, fontWeight: "800", fontSize: typography.h3 }}>{t("Event ticket")}</Text>
            {eventTicketLoading ? (
              <View style={{ alignItems: "center", justifyContent: "center", paddingVertical: spacing.xl, gap: spacing.sm }}>
                <ActivityIndicator color={palette.primary} />
                <Text style={{ color: palette.muted, fontSize: typography.small }}>{t("Loading ticket...")}</Text>
              </View>
            ) : eventTicketData?.error ? (
              <View style={{ gap: spacing.sm }}>
                <ErrorBanner message={eventTicketData.error} />
                <Pressable
                  onPress={closeEventTicketModal}
                  style={({ pressed }) => ({
                    alignSelf: "center",
                    width: ui(32),
                    height: ui(32),
                    borderRadius: ui(8),
                    alignItems: "center",
                    justifyContent: "center",
                    backgroundColor: pressed ? palette.border : "transparent",
                  })}
                >
                  <Text style={{ color: palette.muted, fontSize: ui(18), lineHeight: ui(20) }}>✕</Text>
                </Pressable>
              </View>
            ) : activeEventTicket ? (
              <ScrollView showsVerticalScrollIndicator={false} contentContainerStyle={{ gap: spacing.sm }}>
                <Animated.View
                  style={{
                    opacity: eventTicketPassAnim,
                    transform: [
                      {
                        translateY: eventTicketPassAnim.interpolate({
                          inputRange: [0, 1],
                          outputRange: [28, 0],
                        }),
                      },
                      {
                        scale: eventTicketPassAnim.interpolate({
                          inputRange: [0, 1],
                          outputRange: [0.96, 1],
                        }),
                      },
                    ],
                  }}
                >
                  <View
                    style={{
                      backgroundColor: "#ffffff",
                      borderRadius: ui(24),
                      borderWidth: 1,
                      borderColor: palette.border,
                      overflow: "hidden",
                      shadowColor: "#000",
                      shadowOpacity: 0.12,
                      shadowRadius: 18,
                      shadowOffset: { width: ui(0), height: ui(10) },
                      elevation: 6,
                    }}
                  >
                    <View
                      pointerEvents="none"
                      style={{
                        position: "absolute",
                        top: ui(-28),
                        left: "50%",
                        marginLeft: ui(-36),
                        width: ui(72),
                        height: ui(72),
                        borderRadius: ui(36),
                        backgroundColor: palette.card,
                        borderWidth: 1,
                        borderColor: palette.border,
                        zIndex: 2,
                      }}
                    />
                    <View style={{ padding: spacing.md, gap: spacing.md }}>
                      <View style={{ flexDirection: "row", justifyContent: "space-between", gap: spacing.md }}>
                        {eventTicketPosterUri ? (
                          <Image
                            source={{ uri: eventTicketPosterUri }}
                            style={{
                              width: ui(62),
                              height: ui(62),
                              borderRadius: ui(4),
                              borderWidth: 1,
                              borderColor: palette.border,
                              backgroundColor: "#f5f5f5",
                            }}
                            resizeMode="cover"
                          />
                        ) : (
                          <View
                            style={{
                              width: ui(62),
                              height: ui(62),
                              borderRadius: ui(4),
                              backgroundColor: "#0b0b0b",
                              alignItems: "center",
                              justifyContent: "center",
                            }}
                          >
                            <BrandMark size={ui(30)} color={palette.primary} />
                          </View>
                        )}
                        <View style={{ alignItems: "flex-end", flex: 1 }}>
                          <Text style={{ color: "#111111", fontSize: ui(12), fontWeight: "900", letterSpacing: 0.8 }}>
                            EVENT STARTS
                          </Text>
                          <Text style={{ color: "#111111", fontSize: ui(14), textAlign: "right" }}>{eventTicketDateLabel}</Text>
                        </View>
                      </View>

                      <View style={{ gap: ui(6) }}>
                        <Text style={{ color: "#111111", fontSize: ui(12), fontWeight: "900", letterSpacing: 0.8 }}>EVENT</Text>
                        <Text style={{ color: "#111111", fontSize: ui(27), lineHeight: ui(31), fontWeight: "500" }}>
                          {activeEventTicketEvent?.title || "Church event"}
                        </Text>
                      </View>

                      <View style={{ flexDirection: "row", gap: spacing.md }}>
                        <View style={{ flex: 1, gap: ui(4) }}>
                          <Text style={{ color: "#111111", fontSize: ui(12), fontWeight: "900", letterSpacing: 0.8 }}>ROW</Text>
                          <Text style={{ color: "#111111", fontSize: ui(25) }}>{eventTicketDisplayRow}</Text>
                        </View>
                        <View style={{ width: ui(86), gap: ui(4), alignItems: "flex-end" }}>
                          <Text style={{ color: "#111111", fontSize: ui(12), fontWeight: "900", letterSpacing: 0.8 }}>SEAT</Text>
                          <Text style={{ color: "#111111", fontSize: ui(25) }}>{eventTicketDisplaySeat}</Text>
                        </View>
                      </View>

                      <View style={{ flexDirection: "row", gap: spacing.lg }}>
                        <View style={{ flex: 1, gap: ui(5) }}>
                          <Text style={{ color: "#111111", fontSize: ui(12), fontWeight: "900", letterSpacing: 0.8 }}>LOCATION</Text>
                          <Text style={{ color: "#111111", fontSize: ui(15), lineHeight: ui(20) }}>
                            {activeEventTicketEvent?.venue || "Venue to be confirmed"}
                          </Text>
                        </View>
                        <View style={{ flex: 1, gap: ui(5) }}>
                          <Text style={{ color: "#111111", fontSize: ui(12), fontWeight: "900", letterSpacing: 0.8 }}>TICKET TYPE</Text>
                          <Text style={{ color: "#111111", fontSize: ui(18), lineHeight: ui(22) }}>{eventTicketTypeLabel}</Text>
                        </View>
                      </View>

                      <View
                        style={{
                          borderTopWidth: 1,
                          borderColor: "#dddddd",
                          borderStyle: "dashed",
                          paddingTop: spacing.md,
                          alignItems: "center",
                          gap: spacing.xs,
                        }}
                      >
                        <View style={{ padding: spacing.sm, backgroundColor: "#ffffff" }}>
                          {activeEventTicket?.qrValue ? (
                            <QRCode value={activeEventTicket.qrValue} size={ui(190)} />
                          ) : activeEventTicket?.qrImageUrl ? (
                            <Image source={{ uri: activeEventTicket.qrImageUrl }} style={{ width: ui(190), height: ui(190) }} resizeMode="contain" />
                          ) : null}
                        </View>
                        {activeEventTicket?.ticketCode ? (
                          <Text style={{ color: "#111111", fontSize: ui(18), letterSpacing: 1.2 }}>{activeEventTicket.ticketCode}</Text>
                        ) : null}
                        <Text style={{ color: "#777777", fontSize: typography.small, textAlign: "center" }}>{t("Show this QR at the venue for scan check-in.")}</Text>
                      </View>
                    </View>
                  </View>
                </Animated.View>

                <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.sm }}>
                  <StatusChip
                    label={activeEventTicketStatus ? activeEventTicketStatus.replace(/_/g, " ") : "REGISTERED"}
                    active={eventTicketCheckedIn || activeEventTicketStatus === "REGISTERED"}
                  />
                  {eventTicketIsMember ? <Text style={{ color: palette.muted, fontSize: typography.small }}>{t("Member ticket")}</Text> : null}
                </View>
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
                  <Text style={{ color: palette.primary, fontWeight: "700", fontSize: typography.small }}>{t("Check-in already confirmed. Keep this ticket as your proof.")}</Text>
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
                    width: ui(32),
                    height: ui(32),
                    borderRadius: ui(8),
                    alignItems: "center",
                    justifyContent: "center",
                    backgroundColor: pressed ? palette.border : "transparent",
                    opacity: eventTicketSubmitting ? 0.4 : 1,
                  })}
                >
                  <Text style={{ color: palette.muted, fontSize: ui(18), lineHeight: ui(20) }}>✕</Text>
                </Pressable>
              </ScrollView>
            ) : (
              <View style={{ gap: spacing.sm }}>
                <Text style={{ color: palette.muted }}>{t("No ticket data yet.")}</Text>
                <Pressable
                  onPress={closeEventTicketModal}
                  style={({ pressed }) => ({
                    alignSelf: "center",
                    width: ui(32),
                    height: ui(32),
                    borderRadius: ui(8),
                    alignItems: "center",
                    justifyContent: "center",
                    backgroundColor: pressed ? palette.border : "transparent",
                  })}
                >
                  <Text style={{ color: palette.muted, fontSize: ui(18), lineHeight: ui(20) }}>✕</Text>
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
                width: ui(32),
                height: ui(32),
                borderRadius: ui(8),
                alignItems: "center",
                justifyContent: "center",
                backgroundColor: pressed ? palette.border : "transparent",
              })}
            >
              <Text style={{ color: palette.muted, fontSize: ui(18), lineHeight: ui(20) }}>✕</Text>
            </Pressable>
          </Card>
        </View>
      </Modal>
    </Screen>
  );
}

function ConfirmScreen({ navigation, route }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { t } = useI18n();
  const { profile } = useContext(AuthContext);
  const requestedGivingFrequency = String(route?.params?.givingFrequency || "once").trim().toLowerCase();
  const requestedRecurringFrequency = requestedGivingFrequency === "weekly" ? "weekly" : requestedGivingFrequency === "monthly" ? "monthly" : "";
  const [submitting, setSubmitting] = useState(false);
  const [cashSubmitting, setCashSubmitting] = useState(false);
  const [recurringSubmitting, setRecurringSubmitting] = useState(false);
  const [error, setError] = useState("");
  const [otherOptionsOpen, setOtherOptionsOpen] = useState(Platform.OS !== "ios" && !!requestedRecurringFrequency);
  const [activeOptionTab, setActiveOptionTab] = useState(Platform.OS !== "ios" && requestedRecurringFrequency ? "recurring" : "card");
  const fund = route.params?.fund;
  const amount = route.params?.amount;
  const externalGiving = route.params?.externalGiving || null;
  const requestedAnonymousGiving = [route.params?.anonymousGiving, externalGiving?.anonymous].some(
    (value) => value === true || ["1", "true", "yes", "on"].includes(String(value || "").trim().toLowerCase())
  );
  const [anonymousGiving, setAnonymousGiving] = useState(requestedAnonymousGiving);
  const isExternalGiving = Boolean(
    externalGiving?.joinCode &&
    (externalGiving?.organizationId || externalGiving?.churchId) &&
    (
      !(profile?.organizationId || profile?.churchId) ||
      String((externalGiving?.organizationId || externalGiving?.churchId)) !== String((profile?.organizationId || profile?.churchId))
    )
  );
  const recipientChurchName = isExternalGiving ? externalGiving?.churchName || "Recipient church" : profile?.churchName;
  const useExternalDonationCheckout = USE_HOSTED_GIVING_IN_APP;
  const recipientJoinCode = isExternalGiving
    ? String(externalGiving?.joinCode || "").trim().toUpperCase()
    : String(profile?.churchJoinCode || profile?.joinCode || profile?.organizationJoinCode || "").trim().toUpperCase();
  const publicGivingUrl = buildPublicGivingUrl({
    joinCode: recipientJoinCode,
    fundCode: fund?.code,
    amount,
    frequency: requestedGivingFrequency,
    anonymous: anonymousGiving,
  });
  const fallbackPricing = useMemo(() => estimateCheckoutPricing(Number(amount || 0)), [amount]);
  const [pricingPreview, setPricingPreview] = useState(null);
  const [pricingPreviewLoading, setPricingPreviewLoading] = useState(() => Number(amount || 0) > 0);
  const pricing = pricingPreview || fallbackPricing;
  const cashPricing = useMemo(() => estimateCashPricing(Number(amount || 0)), [amount]);
  const [serviceDate, setServiceDate] = useState(currentOrNextSundayIso());
  const [notes, setNotes] = useState("");
  const [saveCard, setSaveCard] = useState(false);
  const [selectedSavedMethodId, setSelectedSavedMethodId] = useState("");
  const [recurringFrequency, setRecurringFrequency] = useState(requestedRecurringFrequency || "monthly");
  const [recurringCycles, setRecurringCycles] = useState("0");
  const [recurringBillingDate, setRecurringBillingDate] = useState(formatDateInput(new Date()));
  const paymentAttemptRef = useRef({ signature: "", key: "" });
  const canSaveCard = Boolean(profile?.email) && !isExternalGiving && !useExternalDonationCheckout;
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
  const hasSavedCard = (savedPaymentMethods.length > 0 || Boolean(profile?.hasSavedCard)) && !isExternalGiving && !useExternalDonationCheckout;
  const preferredPaymentProvider = String(process.env.EXPO_PUBLIC_PAYMENT_PROVIDER || "paystack").trim().toLowerCase();
  const paymentProviderLabel = preferredPaymentProvider === "paystack" ? "Paystack" : "secure checkout";
  const primaryPaymentLabel = useExternalDonationCheckout
    ? "Continue in Browser"
    : preferredPaymentProvider === "paystack" ? "Pay with Paystack" : "Pay securely";
  const openingPaymentLabel = useExternalDonationCheckout
    ? "Opening browser..."
    : preferredPaymentProvider === "paystack" ? "Opening Paystack..." : "Opening payment...";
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
      ...(!isExternalGiving && !useExternalDonationCheckout
        ? [{ key: "recurring", label: "Recurring", icon: "sync-outline", iconActive: "sync" }]
        : []),
      { key: "cash", label: "Record\ncash", icon: "cash-outline", iconActive: "cash" },
      ...(!isExternalGiving
        ? [{ key: "link", label: "Share\nlink", icon: "share-social-outline", iconActive: "share-social" }]
        : []),
    ],
    [canSaveCard, hasSavedCard, isExternalGiving, useExternalDonationCheckout]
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

  useEffect(() => {
    const amt = Number(amount || 0);
    const joinCode = String(externalGiving?.joinCode || "").trim().toUpperCase();
    if (!Number.isFinite(amt) || amt <= 0 || (isExternalGiving && !joinCode)) {
      setPricingPreview(null);
      setPricingPreviewLoading(false);
      return;
    }

    let cancelled = false;
    (async () => {
      try {
        setPricingPreviewLoading(true);
        const response = isExternalGiving
          ? await getExternalGivingPricingPreview({ joinCode, amount: amt })
          : await getPaymentPricingPreview({ amount: amt });
        if (!cancelled) {
          setPricingPreview(normalizeCheckoutPricing(response, amt, fallbackPricing));
        }
      } catch (_err) {
        if (!cancelled) setPricingPreview(null);
      } finally {
        if (!cancelled) setPricingPreviewLoading(false);
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [amount, externalGiving?.joinCode, fallbackPricing, isExternalGiving]);

  const getPaymentAttemptKey = useCallback(({ useSavedCard = false, savedPaymentMethodId = "" } = {}) => {
    const signature = [
      fund?.id || "",
      Number(amount || 0).toFixed(2),
      useSavedCard ? "saved" : "checkout",
      savedPaymentMethodId || "",
      anonymousGiving ? "anonymous" : "named",
    ].join("|");
    if (paymentAttemptRef.current.signature !== signature || !paymentAttemptRef.current.key) {
      paymentAttemptRef.current = { signature, key: makeClientIdempotencyKey() };
    }
    return paymentAttemptRef.current.key;
  }, [amount, anonymousGiving, fund?.id]);

  const createIntent = async ({ useSavedCard = false, savedPaymentMethodId = "" } = {}) => {
    try {
      setSubmitting(true);
      setError("");
      if (useExternalDonationCheckout) {
        if (!publicGivingUrl) {
          throw new Error("This church needs a public giving link before iOS payments can continue.");
        }
        await openExternalDonationCheckout(publicGivingUrl);
        return;
      }
      const res = isExternalGiving
        ? await createExternalGivingPaymentIntent({
            joinCode: String(externalGiving?.joinCode || "").trim().toUpperCase(),
            fundId: fund?.id,
            amount: Number(amount),
            channel: "member_app",
            anonymous: anonymousGiving,
          })
        : await createPaymentIntent({
            fundId: fund.id,
            amount: Number(amount),
            saveCard: !useSavedCard && saveCard,
            useSavedCard,
            savedPaymentMethodId,
            anonymous: anonymousGiving,
            idempotencyKey: getPaymentAttemptKey({ useSavedCard, savedPaymentMethodId }),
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
        if (usesPaymentSheet) {
          // iPhone: the app's status screen goes underneath and Paystack's page opens over it as Safari's sheet, which
          // closes itself (or in the Safari app, if the server says so; the return link then brings the giver back).
          navigation.navigate("Pending", { intent });
          const outcome = await openPaymentSheet(checkoutUrl, { tint: palette.primary, background: palette.background });
          // Cancelled on Paystack's page: back to the Give screen. Closed by hand: stay on the status screen, which
          // checks the payment (they may have paid and closed the sheet before it closed itself).
          if (outcome === "cancel") navigation.navigate("Give");
        } else {
          navigation.navigate("PaymentCheckout", {
            checkoutUrl,
            provider: intent.provider,
            intent,
          });
        }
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
      if (useExternalDonationCheckout) {
        if (!publicGivingUrl) {
          throw new Error("This church needs a public giving link before recurring setup can continue.");
        }
        await openExternalDonationCheckout(publicGivingUrl);
        return;
      }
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
            anonymous: anonymousGiving,
          })
        : await createCashGiving({
            fundId: fund.id,
            amount: Number(amount),
            flow,
            serviceDate,
            notes: notes?.trim() ? notes.trim() : undefined,
            anonymous: anonymousGiving,
          });
      setOtherOptionsOpen(false);
      navigation.replace("CashReceipt", { cash: res });
    } catch (e) {
      setError(e?.message || "Could not save cash giving");
    } finally {
      setCashSubmitting(false);
    }
  };

  const pricingPreviewPending = pricingPreviewLoading && !pricingPreview;
  const processingFeeLabel = pricingPreviewPending ? "Calculating..." : money(pricing.churpayFee);
  const totalChargedLabel = pricingPreviewPending ? "Calculating..." : money(pricing.totalCharged);

  const busy = submitting || cashSubmitting || recurringSubmitting;
  const isRecurringRequest = !!requestedRecurringFrequency && !isExternalGiving && !useExternalDonationCheckout;
  const frequencyWord = isRecurringRequest ? String(recurringFrequencyLabel(recurringFrequency) || recurringFrequency).toLowerCase() : "once";
  const givingSub = [fund?.name, frequencyWord, isExternalGiving ? recipientChurchName : null].filter(Boolean).join(" · ");
  const cyclesLabel = Number(recurringCycles || 0) > 0 ? `${Number(recurringCycles)} cycles` : "Ongoing";
  const summaryRows = [
    { label: "Donation amount", value: money(pricing.donationAmount) },
    { label: "Processing fee", value: processingFeeLabel },
    { label: "Church receives", value: money(pricing.donationAmount) },
    { label: "Total charged", value: totalChargedLabel, total: true },
  ];
  const selectedSavedId = selectedSavedMethod?.id || selectedSavedMethodId;
  const payWithValue = hasSavedCard && selectedSavedMethod
    ? `${selectedSavedMethod.brand || "Saved card"}${selectedSavedMethod.last4 ? ` ····${selectedSavedMethod.last4}` : ""}`
    : saveCard && canSaveCard
      ? "New card · saved for next time"
      : `New card · ${paymentProviderLabel}`;
  const onPrimary = () => {
    if (isRecurringRequest) return createRecurring();
    if (hasSavedCard && selectedSavedId) return createIntent({ useSavedCard: true, savedPaymentMethodId: selectedSavedId });
    return createIntent({ useSavedCard: false });
  };
  const primaryLabel = isRecurringRequest
    ? `Set up ${frequencyWord}`
    : pricingPreviewPending
      ? "Confirm"
      : `Confirm ${money(pricing.totalCharged)}`;
  const visibilityRow = (
    <Opt
      items={[{ label: "Giving visibility", value: anonymousGiving ? "Anonymous · the church sees the gift, not your name" : "Visible to my church" }]}
      onPress={busy ? undefined : () => setAnonymousGiving((current) => !current)}
      trailing={<Ionicons name={anonymousGiving ? "eye-off-outline" : "eye-outline"} size={ui(16)} color={palette.faint} />}
    />
  );

  if (useExternalDonationCheckout) {
    return (
      <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1 }}>
        <Ttl title={t("Confirm")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
        <BigObj id="il-give" />
        <Youre label={t("You're giving")} amount={money(pricing.donationAmount)} sub={givingSub} />
        <SumRows rows={summaryRows} />
        {visibilityRow}
        <Opt items={[{ label: "Pay on", value: recipientChurchName ? `${recipientChurchName} · secure web checkout` : "Secure web checkout" }]} />
        <ErrorBanner message={error} />
        <View style={{ flex: 1 }} />
        <WideButton icon="lock-closed" label={submitting ? "Opening…" : "Open giving website"} onPress={() => createIntent()} disabled={submitting} />
        <AltRow actions={[{ label: "Cancel", onPress: () => navigation.goBack(), muted: true }]} />
      </Screen>
    );
  }

  if (otherOptionsOpen) {
    const activeOption = optionTabs.find((tab) => tab.key === activeOptionTab) || optionTabs[0] || null;
    return (
      <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background}>
        <Ttl title={t("Other options")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => setOtherOptionsOpen(false)} />} />
        <Youre amount={money(Number(amount || 0))} sub={fund?.name || "Giving"} />
        <ChipRow
          options={optionTabs.map((tab) => ({ key: tab.key, label: String(tab.label || "").replace("\n", " ") }))}
          value={activeOption?.key}
          onChange={setActiveOptionTab}
        />
        <ErrorBanner message={error} />

        {activeOption?.key === "card" && (hasSavedCard || canSaveCard) ? (
          <>
            {canSaveCard ? (
              <OptToggle title={`Save ${savedMethodProviderLabel} method`} text={t("One tap next time")} value={saveCard} onValueChange={setSaveCard} disabled={busy} />
            ) : null}
            {hasSavedCard && savedPaymentMethods.length > 0
              ? savedPaymentMethodDetails.map((method, index) => {
                  const methodId = method.id;
                  const active = methodId && methodId === selectedSavedId;
                  return (
                    <Opt
                      key={methodId || `${method.brand}-${method.last4}-${index}`}
                      items={[{ label: method.meta, value: method.label }]}
                      onPress={() => {
                        if (methodId) setSelectedSavedMethodId(methodId);
                      }}
                      trailing={<Ionicons name={active ? "checkmark-circle" : "ellipse-outline"} size={ui(20)} color={active ? palette.primary : palette.faint} />}
                    />
                  );
                })
              : null}
            {hasSavedCard ? (
              <WideButton
                label={submitting ? "Charging…" : selectedSavedMethod ? `Pay with ${selectedSavedMethod.brand}` : "Pay with saved method"}
                onPress={() => createIntent({ useSavedCard: true, savedPaymentMethodId: selectedSavedId })}
                disabled={busy}
              />
            ) : null}
          </>
        ) : null}

        {activeOption?.key === "recurring" && !isExternalGiving ? (
          <>
            <ChipRow
              options={RECURRING_FREQUENCY_OPTIONS.map((option) => ({ key: option.code, label: option.label }))}
              value={recurringFrequency}
              onChange={setRecurringFrequency}
            />
            <SunsetField label={t("Start date")} value={recurringBillingDate} onChangeText={setRecurringBillingDate} placeholder={formatDateInput(new Date())} autoCapitalize="none" />
            <SunsetField label={t("Cycles \u00b7 0 means ongoing")} value={recurringCycles} onChangeText={(raw) => setRecurringCycles(String(raw || "").replace(/[^0-9]/g, ""))} keyboardType="number-pad" />
            <WideButton label={recurringSubmitting ? "Opening…" : "Set up recurring"} onPress={createRecurring} disabled={busy} />
          </>
        ) : null}

        {activeOption?.key === "cash" ? (
          <>
            <SunsetField label={t("Service date")} value={serviceDate} onChangeText={setServiceDate} placeholder={currentOrNextSundayIso()} autoCapitalize="none" />
            <SunsetField label={t("Notes \u00b7 optional")} value={notes} onChangeText={setNotes} placeholder={t("Notes")} />
            <SumRows rows={[{ label: "Amount", value: money(Number(amount || 0)), total: true }]} />
            <WideButton label={cashSubmitting ? "Saving…" : "Record cash"} onPress={() => saveCash("recorded")} disabled={busy} />
            <WideButton tone="ghost" label={t("Prepare for service")} onPress={() => saveCash("prepared")} disabled={busy} />
          </>
        ) : null}

        {activeOption?.key === "link" && !isExternalGiving ? (
          <>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>{t("A link someone else can use to give this amount.")}</Text>
            <WideButton
              label={t("Create giving link")}
              onPress={() => {
                setOtherOptionsOpen(false);
                navigation.navigate("GivingLink", { fund, amount: Number(amount) });
              }}
              disabled={busy}
            />
          </>
        ) : null}
      </Screen>
    );
  }

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1 }}>
      <Ttl
        title={t("Confirm")}
        left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />}
        right={<Circ icon="close" label={t("Cancel")} onPress={() => navigation.navigate("Give")} />}
      />
      <BigObj id="il-give" />
      <Youre label={t("You're giving")} amount={money(pricing.donationAmount)} sub={givingSub} />
      <SumRows rows={summaryRows} />
      {visibilityRow}
      {isRecurringRequest ? (
        <Opt
          items={[{ label: "Start date", value: recurringBillingDate }, { label: "Cycles", value: cyclesLabel }]}
          onPress={() => {
            setActiveOptionTab("recurring");
            setOtherOptionsOpen(true);
          }}
        />
      ) : (
        <Opt
          items={[{ label: "Pay with", value: payWithValue }]}
          onPress={
            optionTabs.some((tab) => tab.key === "card")
              ? () => {
                  setActiveOptionTab("card");
                  setOtherOptionsOpen(true);
                }
              : undefined
          }
        />
      )}
      <ErrorBanner message={error} />
      <View style={{ flex: 1 }} />
      <WideButton icon="lock-closed" label={busy ? "One moment…" : primaryLabel} onPress={onPrimary} disabled={busy} />
      <AltRow actions={[{ label: "Other options", onPress: () => setOtherOptionsOpen(true) }, { label: "Cancel", onPress: () => navigation.goBack(), muted: true }]} />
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

  const fallbackPricingPreview = useMemo(() => {
    const amt = Number(amountFixed || 0);
    if (!Number.isFinite(amt) || amt <= 0) return estimateCheckoutPricing(0);
    return estimateCheckoutPricing(amt);
  }, [amountFixed]);
  const [serverPricingPreview, setServerPricingPreview] = useState(null);
  const [serverPricingPreviewLoading, setServerPricingPreviewLoading] = useState(() => defaultAmount > 0);
  const pricingPreview = serverPricingPreview || fallbackPricingPreview;

  useEffect(() => {
    const amt = Number(amountFixed || 0);
    if (allowOpenAmount || !Number.isFinite(amt) || amt <= 0) {
      setServerPricingPreview(null);
      setServerPricingPreviewLoading(false);
      return;
    }

    let cancelled = false;
    (async () => {
      try {
        setServerPricingPreviewLoading(true);
        const response = await getPaymentPricingPreview({ amount: amt });
        if (!cancelled) {
          setServerPricingPreview(normalizeCheckoutPricing(response, amt, fallbackPricingPreview));
        }
      } catch (_err) {
        if (!cancelled) setServerPricingPreview(null);
      } finally {
        if (!cancelled) setServerPricingPreviewLoading(false);
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [allowOpenAmount, amountFixed, fallbackPricingPreview]);

  const shareUrl = result?.shareUrl || "";
  const linkPricingPending = serverPricingPreviewLoading && !serverPricingPreview;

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
              <Text style={{ color: palette.text, fontWeight: "700" }}>{linkPricingPending ? "Calculating..." : money(pricingPreview.churpayFee)}</Text>
            </View>
            <View style={{ flexDirection: "row", justifyContent: "space-between" }}>
              <Text style={{ color: palette.muted }}>Total charged</Text>
              <Text style={{ color: palette.text, fontWeight: "800" }}>{linkPricingPending ? "Calculating..." : money(pricingPreview.totalCharged)}</Text>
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
      if (intent?.guest) {
        if (reason === "return") {
          navigation.replace("GuestSuccess", { intent: { ...intent, checkoutReturnReason: reason } });
        } else {
          navigation.replace("GuestGive", { joinCode: intent?.joinCode, fundCode: intent?.fundCode, amount: intent?.amount });
        }
        return;
      }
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
      if (isChurpayAppUrl(value)) {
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
        <GivingFlowProgress activeStep={3} />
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
  const { t } = useI18n();
  const { profile } = useContext(AuthContext);
  const intent = route.params?.intent || {};
  const pendingIntentKind = String(intent?.receiptKind || intent?.purpose || intent?.source || "").trim().toUpperCase();
  const isEventTicketIntent = pendingIntentKind === "EVENT_TICKET";
  const eventId = String(intent?.eventId || "").trim();
  const recipientChurchName = intent?.recipientChurchName || intent?.church?.name || profile?.churchName;
  const paymentIntentId = intent?.paymentIntentId || intent?.id || null;
  const fallbackRef = intent?.mPaymentId || intent?.m_payment_id || paymentIntentId || null;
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
    // Back from Safari (iPhone pays there): check at once instead of waiting for the next tick.
    const sub = AppState.addEventListener("change", (state) => {
      if (state === "active") checkStatus();
    });
    return () => {
      clearInterval(timer);
      sub.remove();
    };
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
    if (isEventTicketIntent) {
      navigation.navigate("ChurchLife", {
        openAction: "events",
        eventId: eventId || undefined,
        source: "ticket-payment",
      });
      return;
    }
    navigation.navigate("Give");
  };

  // A return link from Safari carries only the payment's id, so the amount also comes from the server's copy.
  const totalCharged = Number(intentContext?.pricing?.totalCharged || intent?.pricing?.totalCharged || intent?.totalCharged || intentContext?.amount_gross || intentContext?.amountGross || intent?.amount || intentContext?.amount || 0);
  const startedAt = intentContext?.created_at || intentContext?.createdAt || intent?.createdAt || intent?.created_at || null;
  const failed = status === "FAILED" || status === "CANCELLED";
  const providerWord = providerName === "paystack" ? "Paystack" : "the bank";
  const onShareReference = async () => {
    const message = [
      `Churpay payment · ${status.toLowerCase()}`,
      `Amount: ${money(totalCharged)}`,
      fundName ? `Fund: ${fundName}` : null,
      fallbackRef ? `Reference: ${fallbackRef}` : null,
      recipientChurchName ? `Church: ${recipientChurchName}` : null,
    ].filter(Boolean).join("\n");
    await Share.share({ title: "Churpay payment", message });
  };

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1 }}>
      <Ttl title={failed ? "Payment failed" : "Payment pending"} right={<Circ icon="close" label={t("Close")} onPress={onCancelAndReturn} />} />
      <BigObj id="ob-coins" wait={status === "PENDING"} fail={failed} />
      <Youre
        label={failed ? "Your gift didn't go through" : `Waiting for ${providerWord}`}
        amount={money(totalCharged)}
        sub={[fundName, fallbackRef].filter(Boolean).join(" · ")}
      />
      <SumRows
        rows={
          failed
            ? [
                { label: "Reason", value: status === "CANCELLED" ? "The payment was cancelled" : "The bank didn't approve it" },
                { label: "Charged", value: "Nothing" },
                recipientChurchName ? { label: "Church", value: recipientChurchName } : null,
              ]
            : [
                recipientChurchName ? { label: "Church", value: recipientChurchName } : null,
                startedAt ? { label: "Started", value: formatDateTimeLabel(startedAt) } : null,
                { label: "Status", value: status },
              ]
        }
      />
      <ErrorBanner message={error} />
      {notice ? <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), textAlign: "center" }}>{notice}</Text> : null}
      {status === "PENDING" && secondsWaiting >= 30 ? (
        <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), lineHeight: ui(17), textAlign: "center" }}>
          Still waiting. Don't pay again. You can leave and check your transactions later.
        </Text>
      ) : null}
      <View style={{ flex: 1 }} />
      {failed ? (
        <>
          <WideButton label={t("Try again")} onPress={() => (navigation.canGoBack() ? navigation.goBack() : navigation.navigate("Give"))} />
          <WideButton tone="ghost" label={t("Pay another way")} onPress={onCancelAndReturn} />
        </>
      ) : (
        <WideButton label={t("View transactions")} onPress={() => navigation.navigate("MemberTransactions")} />
      )}
      <AltRow
        actions={[
          failed && String(profile?.churchContactPhone || "").replace(/\D/g, "").length >= 9
            ? { label: "Get help on WhatsApp", onPress: () => Linking.openURL(`https://wa.me/${String(profile.churchContactPhone).replace(/\D/g, "").replace(/^0/, "27")}`).catch(() => {}) }
            : null,
          !failed ? { label: checking ? "Checking…" : "Check again", onPress: checkStatus } : null,
          fallbackRef ? { label: "Copy reference", onPress: onCopyReference } : null,
          { label: "Share receipt", onPress: onShareReference },
        ]}
      />
    </Screen>
  );
}

function SuccessScreen({ navigation, route }) {
  const { spacing, palette, radius, typography } = useTheme();
  const { t } = useI18n();
  const { profile } = useContext(AuthContext);
  const intent = route.params?.intent || {};
  const recipientChurchName = intent?.recipientChurchName || intent?.churchName || intent?.church?.name || profile?.churchName;
  const fundName = intent?.fundName || intent?.fund?.name || "";
  const isPaid = String(intent?.status || "").toUpperCase() === "PAID";
  const paymentRef = intent?.mPaymentId || intent?.m_payment_id || intent?.reference || intent?.provider_intent_ref || null;
  const isEventTicket = String(intent?.receiptKind || intent?.purpose || intent?.source || "").trim().toUpperCase() === "EVENT_TICKET";
  const eventTitle = String(intent?.eventTitle || intent?.event?.title || "").trim() || "Event";
  const eventId = String(intent?.eventId || intent?.event?.id || "").trim();
  const returnToPaymentContext = () => {
    if (isEventTicket) {
      navigation.navigate("ChurchLife", {
        openAction: "events",
        eventId: eventId || undefined,
        source: "ticket-payment-success",
      });
      return;
    }
    navigation.navigate("Give");
  };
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

  const firstName = String(profile?.firstName || profile?.fullName || "").trim().split(/\s+/)[0] || "";
  const fee = intent?.pricing?.churpayFee || intent?.processingFee || 0;
  const total = intent?.pricing?.totalCharged || intent?.totalCharged || intent?.amount || 0;
  const paidAt = intent?.paidAt || intent?.paid_at || intent?.createdAt || intent?.created_at || null;
  const goTransactions = () => {
    if (isStaffRole(profile?.role, profile)) {
      navigation.navigate("AdminTransactions");
    } else {
      navigation.navigate("MemberTransactions");
    }
  };

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1 }}>
      <Ttl title={isEventTicket ? "Ticket complete" : "Gift complete"} right={<Circ icon="share-outline" label={t("Share receipt")} onPress={onShareReceipt} />} />
      <BigObj id={isEventTicket ? "ob-tent" : "il-give"} />
      <Youre
        label={firstName ? `Thank you, ${firstName}` : "Thank you"}
        amount={money(intent?.amount || 0)}
        sub={[isEventTicket ? eventTitle : fundName, recipientChurchName].filter(Boolean).join(" · ")}
      />
      <SumRows
        rows={[
          { label: "Amount", value: money(intent?.amount || 0) },
          !isEventTicket ? { label: "Fee", value: money(fee) } : null,
          { label: isEventTicket ? "Event" : "Fund", value: isEventTicket ? eventTitle : fundName || "-" },
          paidAt ? { label: "Date", value: formatDateLabel(paidAt) } : null,
          { label: isEventTicket ? "Total paid" : "Total charged", value: money(total), total: true },
          paymentRef ? { label: "Reference", value: paymentRef } : null,
        ]}
      />
      {!isPaid ? (
        <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), textAlign: "center" }}>{t("Payment created. It shows in your transactions once it clears.")}</Text>
      ) : null}
      <View style={{ flex: 1 }} />
      <WideButton label={isEventTicket ? "Back to events" : "Back home"} onPress={returnToPaymentContext} />
      <AltRow actions={[{ label: "View transactions", onPress: goTransactions }, { label: "Share receipt", onPress: onShareReceipt }]} />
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

  const { t } = useI18n();
  const firstName = String(profile?.firstName || profile?.fullName || "").trim().split(/\s+/)[0] || "";
  const kind = status === "CONFIRMED" ? "ok" : status === "REJECTED" ? "fail" : "wait";
  const label = status === "CONFIRMED" ? (firstName ? `Thank you, ${firstName}` : "Thank you") : status === "PREPARED" ? "Ready for Sunday" : status === "REJECTED" ? "Not accepted" : "Counted at church";
  const statusWord = status === "CONFIRMED" ? "Confirmed" : status === "PREPARED" ? "Prepared" : status === "REJECTED" ? "Rejected" : "Recorded";
  const goTransactions = () => navigation.navigate(isStaffRole(profile?.role, profile) ? "AdminTransactions" : "MemberTransactions");
  const goHome = () => navigation.navigate(resolveMemberHomeRoute(profile));
  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1 }}>
      <Ttl title={status === "PREPARED" ? "Cash prepared" : status === "CONFIRMED" ? "Gift complete" : "Cash recorded"} right={<Circ icon="close" label={t("Close")} onPress={goHome} />} />
      <BigObj id="ob-coins" wait={kind === "wait"} fail={kind === "fail"} />
      <Youre label={label} amount={money(cash?.amount || 0)} sub={[fundName !== "-" ? fundName : null, reference].filter(Boolean).join(" · ")} />
      <SumRows
        rows={[
          { label: "Church", value: receiptChurchName || "-" },
          serviceDate ? { label: "Service date", value: formatDateLabel(serviceDate) } : null,
          { label: "Status", value: statusWord },
          reference ? { label: "Reference", value: reference } : null,
        ]}
      />
      {status === "RECORDED" ? (
        <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), textAlign: "center" }}>{t("Hand the envelope in at church. It shows in your transactions once the count is confirmed.")}</Text>
      ) : status === "PREPARED" ? (
        <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), textAlign: "center" }}>{t("Bring it on Sunday. The ushers will count it with the offering.")}</Text>
      ) : null}
      <View style={{ flex: 1 }} />
      <WideButton label={t("View transactions")} onPress={goTransactions} />
      <AltRow actions={[{ label: t("Back home"), onPress: goHome }, { label: t("Share receipt"), onPress: onShareReceipt }]} />
    </Screen>
  );
}

function MemberTransactionsScreen({ navigation }) {
  const isTabletLayout = useIsTablet();
  const { spacing, palette, art } = useTheme();
  const { t } = useI18n();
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

  const [fundFilter, setFundFilter] = useState("all");
  const receivedStatuses = ["PAID", "CONFIRMED", "COMPLETED", "SUCCESS", "SUCCESSFUL", "CLEARED", "SETTLED", "RECORDED", "VERIFIED"];
  const thisYear = new Date().getFullYear();
  const givenThisYear = txns.reduce((sum, t) => {
    const when = new Date(t?.serviceDate || t?.createdAt || 0);
    if (when.getFullYear() !== thisYear) return sum;
    if (!receivedStatuses.includes(String(t?.status || "").toUpperCase())) return sum;
    return sum + Number(t?.amount || 0);
  }, 0);
  const fundNames = Array.from(new Set(txns.map((t) => String(t?.fundName || t?.fundCode || "").trim()).filter(Boolean)));
  const fundChips = [{ key: "all", label: "All" }, ...fundNames.slice(0, 3).map((name) => ({ key: name, label: name }))];
  // A tablet has room beside the list for what the year actually looks like: where the giving went, fund by fund.
  const fundTotals = (() => {
    const totals = new Map();
    for (const row of txns) {
      if (!receivedStatuses.includes(String(row?.status || "").toUpperCase())) continue;
      const name = String(row?.fundName || row?.fundCode || "Gift").trim() || "Gift";
      totals.set(name, (totals.get(name) || 0) + Number(row?.amount || 0));
    }
    return Array.from(totals, ([name, total]) => ({ name, total })).sort((a, b) => b.total - a.total).slice(0, 6);
  })();
  const fundTotalMax = fundTotals.reduce((most, row) => Math.max(most, row.total), 0) || 1;
  const shownTxns = txns.filter((t) => fundFilter === "all" || String(t?.fundName || t?.fundCode || "").trim() === fundFilter);
  const monthOf = (t) => {
    const when = new Date(t?.serviceDate || t?.createdAt || 0);
    if (Number.isNaN(when.getTime())) return "Earlier";
    const label = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"][when.getMonth()];
    return when.getFullYear() === thisYear ? label : `${label} ${when.getFullYear()}`;
  };
  const groups = shownTxns.reduce((acc, t) => {
    const key = monthOf(t);
    const last = acc[acc.length - 1];
    if (last && last.key === key) last.items.push(t);
    else acc.push({ key, items: [t] });
    return acc;
  }, []);
  const providerWord = (t) => {
    const provider = String(t?.provider || "").toLowerCase();
    if (provider === "cash") return "Cash";
    if (provider === "paystack") return "Card";
    if (provider === "payfast") return "Card";
    if (provider === "eft") return "EFT";
    if (provider === "payshap") return "PayShap";
    return provider ? provider.charAt(0).toUpperCase() + provider.slice(1) : "Card";
  };

  const givenThisYearPanel = (
    <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(8), paddingHorizontal: ui(12) }}>
      <SunsetIllo id="ob-cert" width={ui(40)} />
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text style={{ color: palette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Given this year")}</Text>
        <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{money(givenThisYear)}</Text>
      </View>
      {givenThisYear > 0 ? <SunsetStatus kind="soft">18A in Feb</SunsetStatus> : null}
    </View>
  );
  const whereItWentPanel = fundTotals.length ? (
    <View style={{ backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(12), paddingHorizontal: ui(14), gap: ui(10) }}>
      <Text style={{ color: palette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Where it went")}</Text>
      {fundTotals.map((row) => (
        <View key={row.name} style={{ gap: ui(5) }}>
          <View style={{ flexDirection: "row", justifyContent: "space-between", gap: ui(8) }}>
            <Text numberOfLines={1} style={{ flex: 1, color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{row.name}</Text>
            <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{money(row.total)}</Text>
          </View>
          <View style={{ height: ui(7), borderRadius: 999, backgroundColor: art.pale2, overflow: "hidden" }}>
            <View style={{ width: `${Math.max(4, Math.round((row.total / fundTotalMax) * 100))}%`, height: "100%", borderRadius: 999, backgroundColor: art.art }} />
          </View>
        </View>
      ))}
    </View>
  ) : null;

  return (
    <Screen
      tabletWide
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      backgroundColor={palette.background}
      bottomBar={<MemberTabBar navigation={navigation} activeTab="Give" profile={profile} />}
    >
      <Ttl title={t("Transactions")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      <TwoColumns
        rightOnlyOnTablet
        left={
          <>
      {givenThisYearPanel}
      {fundChips.length > 1 ? <ChipRow options={fundChips} value={fundFilter} onChange={setFundFilter} /> : null}
      {loading ? <LoadingCards count={3} /> : null}
      {!loading
        ? groups.map((group) => (
            <View key={group.key} style={{ gap: ui(8) }}>
              <Mon>{group.key}</Mon>
              {group.items.map((t) => {
                const persona = resolveTransactionPersona(t);
                const word = statusWordFor(t?.status);
                const fundLabel = t?.fundName || t?.fundCode || "Gift";
                const extra = [];
                if (String(t?.paymentSource || "").toUpperCase() === "EXTERNAL_GIVE" && t?.churchName) extra.push(`to ${t.churchName}`);
                if (persona.onBehalf) extra.push(`for ${persona.beneficiaryLabel}`);
                return (
                  <TxRow
                    key={t.id}
                    icon={fundIconId({ name: t?.fundName, code: t?.fundCode })}
                    title={`${fundLabel} · ${money(t?.amount || 0)}`}
                    meta={[formatDateLabel(t?.serviceDate || t?.createdAt), providerWord(t), ...extra].join(" · ")}
                    trailing={word.word ? <SunsetStatus kind={word.kind}>{word.word}</SunsetStatus> : null}
                  />
                );
              })}
            </View>
          ))
        : null}
      {!loading && !txns.length && !error ? (
        <SunsetEmpty icon="ob-coins" title={t("No gifts yet")} text={t("Your gifts show here as soon as the first one lands.")} actionLabel={t("Give now")} onAction={() => navigation.navigate("Give")} />
      ) : null}
      {!loading && error ? <SunsetEmpty failed title={t("Couldn't load your transactions")} text={error} actionLabel={t("Try again")} onAction={load} /> : null}
          </>
        }
        right={
          <>
            {givenThisYearPanel}
            {whereItWentPanel}
          </>
        }
      />
    </Screen>
  );
}

function RecurringGivingsScreen({ navigation }) {
  const isTabletLayout = useIsTablet();
  const { spacing, palette, typography, radius } = useTheme();
  const { t } = useI18n();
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

  const planWord = (status) => {
    if (status === "ACTIVE") return { kind: "ok", word: "Active" };
    if (status === "PAUSED") return { kind: "off", word: "Paused" };
    if (status === "PENDING_SETUP") return { kind: "wait", word: "Needs setup" };
    if (status === "FAILED") return { kind: "late", word: "Didn't go through" };
    if (status === "CANCELLED") return { kind: "off", word: "Stopped" };
    return statusWordFor(status);
  };

  return (
    <Screen
      tabletWide
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      backgroundColor={palette.background}
      contentContainerStyle={{ flexGrow: 1 }}
      bottomBar={<MemberTabBar navigation={navigation} activeTab="Profile" profile={profile} />}
    >
      <Ttl title={t("Recurring plans")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      <TwoColumns
        left={<>
      {loading ? <LoadingCards count={3} /> : null}
      {!loading
        ? visibleItems.map((row) => {
            const status = String(row?.status || "").toUpperCase();
            const canCancel = status === "ACTIVE" || status === "PENDING_SETUP" || status === "PAUSED";
            const nextChargeDate = row?.nextBillingDate || row?.billingDate;
            const providerRaw = String(row?.provider || row?.paymentProvider || "").trim().toLowerCase();
            const provider = providerRaw === "cash" ? "Cash" : providerRaw === "eft" ? "EFT" : providerRaw === "payshap" ? "PayShap" : "Card";
            const word = planWord(status);
            const off = status !== "ACTIVE";
            return (
              <View key={row.id} style={{ backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(12), gap: ui(8) }}>
                <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
                  <View style={{ opacity: off ? 0.6 : 1 }}>
                    <SunsetIllo id={fundIconId({ name: row?.fundName, code: row?.fundCode })} width={ui(44)} />
                  </View>
                  <View style={{ flex: 1, minWidth: ui(0) }}>
                    <Text numberOfLines={1} style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(13) }}>
                      {row?.fundName || row?.fundCode || "Fund"} · {recurringFrequencyLabel(row?.frequency)}
                    </Text>
                    <Text numberOfLines={1} style={{ color: palette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>
                      {[money(row?.donationAmount || 0), status === "ACTIVE" && nextChargeDate ? `next ${formatDateLabel(nextChargeDate)}` : null, status === "PAUSED" || status === "CANCELLED" ? `${status === "PAUSED" ? "paused" : "stopped"} ${formatDateLabel(row?.updatedAt || row?.cancelledAt || nextChargeDate)}` : null, provider].filter(Boolean).join(" · ")}
                    </Text>
                  </View>
                  <SunsetStatus kind={word.kind}>{word.word}</SunsetStatus>
                </View>
                {row?.notes ? <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{row.notes}</Text> : null}
                {status === "PENDING_SETUP" || canCancel ? (
                  <View style={{ flexDirection: "row", gap: ui(6), justifyContent: "flex-end" }}>
                    {status === "PENDING_SETUP" ? <SmallButton label={t("Finish setup")} onPress={() => navigation.navigate("Give")} disabled={!!cancelingId} /> : null}
                    {canCancel ? <SmallButton tone="ghost" label={cancelingId === row.id ? "Stopping…" : "Stop"} onPress={() => onCancel(row)} disabled={!!cancelingId} /> : null}
                  </View>
                ) : null}
              </View>
            );
          })
        : null}
      {!loading && !visibleItems.length && !error ? (
        <SunsetEmpty icon="ob-coins" title={t("No recurring plans yet")} text={t("A monthly or weekly gift runs on its own. You can stop it any time.")} />
      ) : null}
      {!loading && error ? <SunsetEmpty failed title={t("Couldn't load your plans")} text={error} actionLabel={t("Try again")} onAction={load} /> : null}
      {isTabletLayout ? null : <View style={{ flex: 1 }} />}
        </>}
        right={<>
      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
        <SunsetIllo id="il-counter" width={ui(90)} />
        <Text style={{ flex: 1, color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>{t("Set the amount once. It goes out on the same day each time.")}</Text>
      </View>
      <WideButton icon="add" label={t("Create new setup")} onPress={() => navigation.navigate("Give")} />
        </>}
      />
    </Screen>
  );
}

function ProjectsScreen({ navigation, route }) {
  const isTabletLayout = useIsTablet();
  const { spacing, palette, radius, art } = useTheme();
  const { t } = useI18n();
  const windowWidth = useWindowWidth(); // live on a fold: see scale.js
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
  // The project you tapped, shown in full before you decide to give (founder: "projects have no modal in app").
  const [openProject, setOpenProject] = useState(null);
  const [openProjectPage, setOpenProjectPage] = useState(0);
  // a picture opened full screen from inside the project sheet, drawn in the sheet so iOS never stacks two modals
  const [projectPhotoAt, setProjectPhotoAt] = useState(null);
  // an iPad page sheet is narrower than the window, so the photo pager measures the sheet itself
  const [projectSheetWidth, setProjectSheetWidth] = useState(0);
  const closeProjectSheet = () => { setProjectPhotoAt(null); setOpenProject(null); };
  const galleryScrollRef = useRef(null);
  const galleryImages = Array.isArray(galleryViewer?.images) ? galleryViewer.images : [];
  const galleryIndex = Math.max(0, Math.min(Number(galleryViewer?.index || 0), Math.max(0, galleryImages.length - 1)));
  const galleryPageWidth = Math.max(1, contentWidthFor(windowWidth) - 32);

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

  const rands = (n) => `R${Math.round(Number(n || 0)).toLocaleString("en-ZA")}`;
  const projectFigures = (project) => {
    const raised = Number(project?.raisedAmount || 0);
    const target = Number(project?.targetAmount || 0);
    const pct = target > 0 ? Math.max(0, Math.min(100, Math.round((raised / target) * 100))) : 0;
    return { raised, target, pct, toGo: Math.max(0, target - raised) };
  };
  const projectImagesFor = (project) => {
    const projectImages = Array.isArray(project?.imageUrls) ? project.imageUrls.filter(Boolean).slice(0, 6) : [];
    if (projectImages.length) return projectImages;
    const cover = String(project?.coverImageUrl || "").trim();
    return cover ? [cover] : [];
  };
  const supportProject = async (project) => {
    if (USE_HOSTED_GIVING_IN_APP) {
      const churchJoinCode = String(profile?.churchJoinCode || profile?.joinCode || profile?.organizationJoinCode || "").trim().toUpperCase();
      const url = buildProjectShareUrl(project) || (churchJoinCode ? `https://churpay.com/g/${encodeURIComponent(churchJoinCode)}` : "");
      if (url) await openExternalDonationCheckout(url);
      return;
    }
    const stackNavigation = findStackNavigationWithRoute(navigation, "ExternalGiving") || navigation;
    stackNavigation.navigate("ExternalGiving", {
      joinCode: String(project?.joinCode || "").trim().toUpperCase() || undefined,
      fundCode: String(project?.fundCode || "").trim().toLowerCase() || undefined,
    });
  };
  const liveProjects = projectItems.filter((project) => !project?.fallback);
  const heroProject = liveProjects[0] || null;
  const heroFigures = heroProject ? projectFigures(heroProject) : null;
  const heroImages = heroProject ? projectImagesFor(heroProject) : [];
  const heroIlloWidth = Math.round((120 * 392) / 150);
  const supportLabel = USE_HOSTED_GIVING_IN_APP ? "Open giving website" : "Support a project";

  return (
    <Screen
      tabletWide
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<MemberTabBar navigation={navigation} activeTab="Projects" profile={profile} />}
      backgroundColor={palette.background}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      contentContainerStyle={{ paddingBottom: spacing.xl }}
    >
      <Ttl title={t("Projects")} right={heroProject ? <Circ icon="share-outline" label={t("Share project")} onPress={() => shareProject(heroProject)} /> : null} />

      {loading ? <LoadingCards count={3} /> : null}

      <TwoColumns
        left={<>
      {!loading && heroProject ? (
        <Pressable accessibilityRole="button" onPress={() => { setOpenProjectPage(0); setOpenProject(heroProject); }} style={({ pressed }) => ({ backgroundColor: palette.card, borderRadius: ui(20), padding: ui(10), opacity: pressed ? 0.92 : 1 })}>
          <Pressable
            accessibilityRole={heroImages.length ? "imagebutton" : "button"}
            accessibilityLabel={heroImages.length ? t("View pictures") : undefined}
            onPress={() => (heroImages.length ? openGallery(heroImages, 0) : (setOpenProjectPage(0), setOpenProject(heroProject)))}
            style={{ height: ui(120), borderRadius: ui(14), overflow: "hidden", backgroundColor: art.pale2, alignItems: "center", justifyContent: "center" }}
          >
            {heroImages.length ? (
              <Image source={{ uri: heroImages[0] }} style={{ width: "100%", height: "100%" }} resizeMode="cover" />
            ) : (
              <SunsetIllo id="il-builder" width={heroIlloWidth} />
            )}
            {heroImages.length > 1 ? (
              <View style={{ position: "absolute", right: ui(8), bottom: ui(8), paddingHorizontal: ui(8), paddingVertical: ui(3), borderRadius: 999, backgroundColor: "rgba(27,36,48,0.85)" }}>
                <Text style={{ color: "#fff", fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{`1 of ${heroImages.length}`}</Text>
              </View>
            ) : null}
          </Pressable>
          <Text numberOfLines={2} style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(13.5), marginTop: ui(10) }}>{heroProject.title}</Text>
          <SunsetBricks pct={heroFigures.pct} height={ui(9)} style={{ marginTop: ui(8) }} />
          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: ui(8), marginTop: ui(6) }}>
            <Text numberOfLines={1} style={{ flex: 1, color: palette.muted, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>
              {`${rands(heroFigures.raised)} ${t("raised")} · `}
              <Text style={{ color: palette.text }}>{`${rands(heroFigures.toGo)} ${t("to go")}`}</Text>
            </Text>
            <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{`${heroFigures.pct}% ${t("there")}`}</Text>
          </View>
          <View style={{ flexDirection: "row", gap: ui(6), marginTop: ui(10) }}>
            <SmallButton label={supportLabel} onPress={() => supportProject(heroProject)} />
            <SmallButton label={t("Share")} icon="share-outline" tone="ghost" onPress={() => shareProject(heroProject)} />
          </View>
        </Pressable>
      ) : null}

        </>}
        right={<>
      {!loading && liveProjects.length > 1 ? (
        <Text style={{ color: palette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Also being raised for")}</Text>
      ) : null}
      {!loading
        ? liveProjects.slice(1).map((project) => {
            const figures = projectFigures(project);
            return (
              <Pressable
                key={String(project.id || project.title)}
                accessibilityRole="button"
                onPress={() => { setOpenProjectPage(0); setOpenProject(project); }}
                style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: palette.card, borderRadius: ui(20), padding: ui(10), opacity: pressed ? 0.85 : 1 })}
              >
                <View style={{ width: ui(72), height: ui(64), borderRadius: ui(14), backgroundColor: art.pale2, alignItems: "center", justifyContent: "center" }}>
                  <SunsetIllo id={fundIconId({ name: project?.title })} width={ui(56)} />
                </View>
                <View style={{ flex: 1, minWidth: ui(0) }}>
                  <Text numberOfLines={1} style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12) }}>{project.title}</Text>
                  <SunsetBricks pct={figures.pct} height={ui(7)} style={{ marginTop: ui(5) }} />
                  <Text numberOfLines={1} style={{ color: palette.faint, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12), marginTop: ui(4) }}>
                    {`${rands(figures.raised)} ${t("raised")} · ${rands(figures.toGo)} ${t("to go")}`}
                  </Text>
                </View>
              </Pressable>
            );
          })
        : null}

      {!loading && !error && !heroProject ? (
        <SunsetEmpty
          icon="ob-roof"
          title={t("No projects yet")}
          text={t("Verified churches post building, camps and feeding here.")}
          actionLabel={t("Open giving website")}
          onAction={() => supportProject(null)}
        />
      ) : null}
        </>}
      />
      {!loading && error ? <SunsetEmpty failed title={t("Couldn't load projects")} text={error} actionLabel={t("Try again")} onAction={load} /> : null}
      <Modal visible={!!openProject} animationType="slide" presentationStyle="pageSheet" onRequestClose={() => (projectPhotoAt !== null ? setProjectPhotoAt(null) : closeProjectSheet())}>
        {openProject ? (() => {
          const figures = projectFigures(openProject);
          const images = projectImagesFor(openProject);
          const sheetWidth = projectSheetWidth || windowWidth;
          const pageWidth = Math.max(1, sheetWidth - ui(32));
          const endsAt = openProject?.endsAt ? new Date(openProject.endsAt) : null;
          const daysLeft = endsAt && !Number.isNaN(endsAt.getTime()) ? Math.max(0, Math.ceil((endsAt.getTime() - Date.now()) / 86400000)) : null;
          const givers = Number(openProject?.giverCount || 0);
          const facts = [
            { value: String(givers), label: givers === 1 ? t("person has given") : t("people have given") },
            daysLeft !== null ? { value: String(daysLeft), label: daysLeft === 1 ? t("day left") : t("days left") } : null,
            figures.target > 0 ? { value: rands(figures.target), label: t("the goal") } : null,
          ].filter(Boolean);
          const story = String(openProject?.story || "").trim();
          const summary = String(openProject?.summary || "").trim();
          return (
            <View onLayout={(e) => setProjectSheetWidth(Math.round(e.nativeEvent.layout.width))} style={{ flex: 1, backgroundColor: palette.background }}>
              <ScrollView contentContainerStyle={{ paddingHorizontal: ui(16), paddingTop: ui(14), paddingBottom: ui(24), gap: ui(12) }}>
                <Ttl
                  title={t("Project")}
                  left={<Circ icon="close" label={t("Close")} onPress={closeProjectSheet} />}
                  right={<Circ icon="share-outline" label={t("Share project")} onPress={() => shareProject(openProject)} />}
                />
                <View style={{ borderRadius: ui(20), overflow: "hidden", backgroundColor: art.pale2 }}>
                  {images.length ? (
                    <>
                      <ScrollView
                        horizontal
                        pagingEnabled
                        showsHorizontalScrollIndicator={false}
                        onMomentumScrollEnd={(e) => setOpenProjectPage(Math.round(e.nativeEvent.contentOffset.x / pageWidth))}
                      >
                        {images.map((uri, index) => (
                          <Pressable key={`${uri}-${index}`} accessibilityRole="imagebutton" accessibilityLabel={t("View pictures")} onPress={() => setProjectPhotoAt(index)}>
                            <Image source={{ uri }} style={{ width: pageWidth, height: ui(220) }} resizeMode="cover" />
                          </Pressable>
                        ))}
                      </ScrollView>
                      <View pointerEvents="none" style={{ position: "absolute", right: ui(10), bottom: ui(10), flexDirection: "row", alignItems: "center", gap: ui(5), paddingHorizontal: ui(9), paddingVertical: ui(4), borderRadius: 999, backgroundColor: "rgba(27,36,48,0.85)" }}>
                        <Ionicons name="expand-outline" size={ui(12)} color="#fff" />
                        <Text style={{ color: "#fff", fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{images.length > 1 ? `${openProjectPage + 1} of ${images.length}` : t("View")}</Text>
                      </View>
                    </>
                  ) : (
                    <View style={{ height: ui(180), alignItems: "center", justifyContent: "flex-end" }}>
                      <SunsetIllo id="il-builder" width={Math.round((150 * 392) / 150)} />
                    </View>
                  )}
                </View>
                <View style={{ gap: ui(3) }}>
                  <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(20), lineHeight: ui(25) }}>{openProject.title}</Text>
                  {[openProject?.churchName, openProject?.fundName].filter(Boolean).length ? (
                    <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12.5) }}>{[openProject?.churchName, openProject?.fundName].filter(Boolean).join(" \u00b7 ")}</Text>
                  ) : null}
                </View>
                <View style={{ backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(12), paddingHorizontal: ui(12), gap: ui(6) }}>
                  <SunsetBricks pct={figures.pct} height={ui(10)} />
                  <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: ui(8) }}>
                    <Text numberOfLines={1} style={{ flex: 1, color: palette.muted, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12.5) }}>
                      {`${rands(figures.raised)} ${t("raised")} \u00b7 `}
                      <Text style={{ color: palette.text }}>{`${rands(figures.toGo)} ${t("to go")}`}</Text>
                    </Text>
                    <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(12.5) }}>{`${figures.pct}% ${t("there")}`}</Text>
                  </View>
                </View>
                {facts.length ? (
                  <View style={{ flexDirection: "row", gap: ui(8) }}>
                    {facts.map((fact) => (
                      <View key={fact.label} style={{ flex: 1, backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
                        <Text numberOfLines={1} adjustsFontSizeToFit style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(18) }}>{fact.value}</Text>
                        <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(11.5) }}>{fact.label}</Text>
                      </View>
                    ))}
                  </View>
                ) : null}
                {summary || story ? (
                  <>
                    <Mon>{t("About this project")}</Mon>
                    <View style={{ backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(12), paddingHorizontal: ui(14), gap: ui(8) }}>
                      {summary ? <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14), lineHeight: ui(20) }}>{summary}</Text> : null}
                      {story ? <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(13.5), lineHeight: ui(20) }}>{story}</Text> : null}
                    </View>
                  </>
                ) : null}
              </ScrollView>
              <View style={{ paddingHorizontal: ui(16), paddingTop: ui(8), paddingBottom: ui(28), gap: ui(4), backgroundColor: palette.background }}>
                <WideButton label={t(supportLabel)} onPress={() => { const p = openProject; closeProjectSheet(); supportProject(p); }} />
                <AltRow actions={[{ label: t("Share"), onPress: () => shareProject(openProject) }]} />
              </View>
              {projectPhotoAt !== null && images.length ? (
                <View style={[StyleSheet.absoluteFillObject, { backgroundColor: "rgba(0,0,0,0.96)", paddingTop: ui(24), paddingBottom: ui(28) }]}>
                  <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", paddingHorizontal: ui(16), marginBottom: ui(14) }}>
                    <Text style={{ color: "#fff", fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{`${projectPhotoAt + 1} of ${images.length}`}</Text>
                    <Pressable onPress={() => setProjectPhotoAt(null)} style={{ borderRadius: radius.pill, borderWidth: 1, borderColor: "rgba(255,255,255,0.28)", paddingHorizontal: ui(16), paddingVertical: ui(9) }}>
                      <Text style={{ color: "#fff", fontFamily: Brand.fonts.bodyMedium, fontSize: ui(13) }}>{t("Close")}</Text>
                    </Pressable>
                  </View>
                  <ScrollView
                    horizontal
                    pagingEnabled
                    showsHorizontalScrollIndicator={false}
                    contentOffset={{ x: projectPhotoAt * sheetWidth, y: 0 }}
                    onMomentumScrollEnd={(e) => setProjectPhotoAt(Math.round(e.nativeEvent.contentOffset.x / sheetWidth))}
                    style={{ flex: 1 }}
                  >
                    {images.map((uri, index) => (
                      <View key={`full-${uri}-${index}`} style={{ width: sheetWidth, height: "100%", alignItems: "center", justifyContent: "center", paddingHorizontal: ui(12) }}>
                        <Image source={{ uri }} style={{ width: "100%", height: "88%" }} resizeMode="contain" />
                      </View>
                    ))}
                  </ScrollView>
                </View>
              ) : null}
            </View>
          );
        })() : null}
      </Modal>
      <Modal visible={!!galleryViewer} transparent animationType="fade" onRequestClose={closeGallery}>
        <View style={{ flex: 1, backgroundColor: "rgba(0,0,0,0.94)", paddingTop: ui(52), paddingHorizontal: ui(16), paddingBottom: ui(28) }}>
          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", marginBottom: ui(18) }}>
            <Text style={{ color: "#fff", fontFamily: Brand.fonts.bodyBold || Brand.fonts.body, fontSize: ui(14) }}>
              {galleryImages.length ? `${galleryIndex + 1} of ${galleryImages.length}` : "Pictures"}
            </Text>
            <Pressable
              onPress={closeGallery}
              style={{ borderRadius: radius.pill, borderWidth: 1, borderColor: "rgba(255,255,255,0.28)", paddingHorizontal: ui(16), paddingVertical: ui(9) }}
            >
              <Text style={{ color: "#fff", fontFamily: Brand.fonts.bodyBold || Brand.fonts.body, fontSize: ui(13) }}>{t("Close")}</Text>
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
            <View style={{ flexDirection: "row", gap: ui(7), alignItems: "center", justifyContent: "center", paddingTop: ui(14) }}>
              {galleryImages.map((uri, index) => (
                <View
                  key={`dot-${uri}-${index}`}
                  style={{
                    width: index === galleryIndex ? 18 : 7,
                    height: ui(7),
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
  const isTabletLayout = useIsTablet();
  const { spacing, palette, typography, radius } = useTheme();
  const { t } = useI18n();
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
    return { title: "Push alerts are on", on: true };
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

      // A reminder from last week must not still offer an answer. "Are you coming?" stops being answerable the
      // moment the service starts; check in and can't-attend stay useful while it is on, so they get until it ends.
      const openAction = normalizeServiceNotificationAction(data?.openAction || data?.action || "checkin");
      const startsAtMs = Date.parse(data?.startsAt || "");
      const now = Date.now();
      if (Number.isFinite(startsAtMs)) {
        const grace = openAction === "rsvp" ? 0 : 6 * 60 * 60 * 1000;
        if (now > startsAtMs + grace) return null;
      } else if (data?.serviceDate) {
        const dayMs = Date.parse(`${String(data.serviceDate).slice(0, 10)}T23:59:59`);
        if (Number.isFinite(dayMs) && now > dayMs) return null;
      }

      return {
        serviceId,
        serviceDate: data?.serviceDate || null,
        startsAt: data?.startsAt || null,
        openAction,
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
      // A day-before reminder asks whether you are coming; the day-of one asks you to check in. They are
      // different questions, so the two buttons carry the wording and the action of whichever this is.
      const openAction = normalizeServiceNotificationAction(data?.openAction || data?.action || "checkin");
      if (openAction === "rsvp") {
        return {
          primaryLabel: String(labels.coming || "I'm coming").trim() || "I'm coming",
          primaryAction: "rsvp",
          secondaryLabel: String(labels.not_coming || labels.notComing || "Can't make it").trim() || "Can't make it",
          secondaryAction: "rsvp",
        };
      }
      return {
        primaryLabel: String(labels.checkin || labels.checkIn || "Check in").trim() || "Check in",
        primaryAction: "checkin",
        secondaryLabel: String(labels.apologies || labels.apology || labels.cantAttend || "Can't attend").trim() || "Can't attend",
        secondaryAction: "apologies",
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
      { key: "week", label: "This week", rows: [] },
      { key: "earlier", label: "Earlier", rows: [] },
    ];
    (items || []).forEach((notification) => {
      const ts = Date.parse(notification?.createdAt || "");
      const age = Number.isFinite(ts) ? now - ts : Number.POSITIVE_INFINITY;
      if (age <= 7 * day) buckets[0].rows.push(notification);
      else buckets[1].rows.push(notification);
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
        if (openAction === "rsvp") {
          navigation.navigate("Calendar", { serviceId: serviceAction.serviceId, fromReminder: true });
          return;
        }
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

  const notificationIlloFor = (notification) => {
    if (serviceActionForNotification(notification)) return "ob-church";
    const data = notificationDataFor(notification);
    const key = String(notification?.type || data?.type || data?.kind || "").trim().toLowerCase();
    if (/recurring|receipt|18a|certificate|tax/.test(key)) return "ob-cert";
    if (/payment|donation|gift|tithe|offering|cash|giving/.test(key)) return "ob-coins";
    if (/child|pickup/.test(key)) return "ob-child";
    if (/volunteer|usher|roster|serve|followup|follow_up|connect_group|group/.test(key)) return "ob-people";
    if (/service|checkin|check_in|apology|sunday/.test(key)) return "ob-church";
    if (/event|ticket|camp/.test(key)) return "ob-tent";
    if (/help|need|community/.test(key)) return "ob-house";
    if (/calendar_activity|calendar/.test(key)) return "ob-cal";
    return "ob-bell";
  };
  const notificationMetaFor = (notification) => {
    const when = notificationRelativeTime(notification?.createdAt);
    const preview = String(notification?.body || "").trim();
    return [when, preview].filter(Boolean).join(" · ");
  };

  if (openedNotification) {
    const openedSender = senderDetailsForNotification(openedNotification);
    const openedServiceAction = serviceActionForNotification(openedNotification);
    const openedActionLabels = openedServiceAction ? serviceActionLabelsForNotification(openedNotification) : null;
    const openedBody = String(openedNotification?.body || "").trim();
    return (
      <Screen
        backgroundColor={palette.background}
        horizontalPadding={16}
        verticalPadding={12}
        sectionGap={12}
        contentContainerStyle={{ paddingBottom: spacing.xl }}
      >
        <Ttl title={t("Notification")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => setOpenedNotification(null)} />} />
        <View style={{ backgroundColor: palette.card, borderRadius: ui(18), padding: ui(14), gap: ui(8) }}>
          <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
            <SunsetIllo id={notificationIlloFor(openedNotification)} width={ui(46)} />
            <View style={{ flex: 1, minWidth: ui(0) }}>
              <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{openedNotification?.title || "Notification"}</Text>
              <Text numberOfLines={1} style={{ color: palette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>
                {[openedSender.label, notificationRelativeTime(openedNotification.createdAt)].filter(Boolean).join(" · ")}
              </Text>
            </View>
          </View>
          {openedBody ? <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(13), lineHeight: ui(19) }}>{openedBody}</Text> : null}
        </View>
        {openedServiceAction ? (
          <View style={{ gap: ui(8) }}>
            <WideButton label={openedActionLabels.primaryLabel} onPress={() => openServiceNotificationAction(openedNotification, openedActionLabels.primaryAction)} />
            <WideButton label={openedActionLabels.secondaryLabel} tone="ghost" onPress={() => openServiceNotificationAction(openedNotification, openedActionLabels.secondaryAction)} />
          </View>
        ) : null}
        {!openedServiceAction && String(openedNotification?.data?.kind || "").toLowerCase() === "calendar_activity_reminder" ? (
          <WideButton
            label={t("Open the calendar")}
            onPress={() => {
              setOpenedNotification(null);
              navigation.navigate("Calendar");
            }}
          />
        ) : null}
        <ErrorBanner message={error} />
      </Screen>
    );
  }

  const notificationStatusPanel = !loading && notificationStatusCard ? (
    <SunsetBanner
      icon={notificationStatusCard.on ? "notifications-outline" : "notifications-off-outline"}
      title={notificationStatusCard.title}
      actionLabel={notificationStatusCard.on ? undefined : notificationsEnabled ? "Open profile" : "Turn on"}
      onAction={notificationStatusCard.on ? undefined : () => navigation.navigate("Profile")}
    />
  ) : null;

  return (
    <Screen
      tabletWide
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="Notifications" profile={profile} /> : null}
      backgroundColor={palette.background}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      contentContainerStyle={{ paddingBottom: spacing.xl }}
    >
      <Ttl
        title={t("Notifications")}
        left={<Circ icon="refresh" label="Refresh" onPress={() => load()} />}
        right={<Circ icon="checkmark-done" label={t("Mark all as read")} dot={unreadCount > 0} onPress={onMarkAllRead} />}
      />
      <TwoColumns
        rightOnlyOnTablet
        left={<>
      {notificationStatusPanel}

      {loading ? <LoadingCards count={3} /> : null}

      {!loading && items?.length
        ? notificationBuckets.map((bucket) => (
            <View key={bucket.key} style={{ gap: ui(8) }}>
              <Mon>{t(bucket.label)}</Mon>
              {bucket.rows.map((n, index) => {
                const isUnread = !n.readAt && n.read !== true;
                const serviceAction = serviceActionForNotification(n);
                const serviceActionLabels = serviceAction ? serviceActionLabelsForNotification(n) : null;
                const data = notificationDataFor(n);
                const typeKey = String(n?.type || data?.type || data?.kind || "").trim().toLowerCase();
                const isLiveService = Boolean(serviceAction) && typeKey.includes("live");
                return (
                  <TxRow
                    key={String(n.id || `${bucket.key}-${index}`)}
                    icon={notificationIlloFor(n)}
                    title={n.title || "Notification"}
                    meta={notificationMetaFor(n)}
                    onPress={() => openNotification(n)}
                    trailing={
                      isUnread ? (
                        <Animated.View style={{ width: ui(8), height: ui(8), borderRadius: ui(4), backgroundColor: palette.brand, opacity: isLiveService ? liveDotPulse : 1 }} />
                      ) : null
                    }
                  >
                    {serviceAction ? (
                      <View style={{ flexDirection: "row", gap: ui(6), marginTop: ui(8) }}>
                        <SmallButton label={serviceActionLabels.primaryLabel} onPress={() => openServiceNotificationAction(n, serviceActionLabels.primaryAction)} />
                        <SmallButton label={serviceActionLabels.secondaryLabel} tone="ghost" onPress={() => openServiceNotificationAction(n, serviceActionLabels.secondaryAction)} />
                      </View>
                    ) : null}
                  </TxRow>
                );
              })}
            </View>
          ))
        : null}

      {!loading && !error && !items?.length ? (
        <SunsetEmpty icon="ob-bell" title={t("Nothing this week")} text={t("Service reminders and gifts land here.")} />
      ) : null}
      {!loading && error && !items?.length ? (
        <SunsetEmpty failed title={t("Couldn't load notifications")} text={error} actionLabel={t("Try again")} onAction={load} />
      ) : null}
      {!loading && error && items?.length ? <ErrorBanner message={error} /> : null}
        </>}
        right={<>
          {notificationStatusPanel}
        </>}
      />
    </Screen>
  );
}

function ProfileScreen({ navigation, route }) {
  const { spacing, palette, typography, radius } = useTheme();
  const { t } = useI18n();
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
  const [deleteAccountLoading, setDeleteAccountLoading] = useState(false);
  const requireCompletion = route?.params?.requireCompletion === true;
  const [completionAcceptTerms, setCompletionAcceptTerms] = useState(profile?.termsAcceptedAt ? true : false);
  const [completionAcceptCookies, setCompletionAcceptCookies] = useState(profile?.cookieConsentAt ? true : false);
  const [profileWorkspace, setProfileWorkspace] = useState(() => (route?.params?.requireCompletion === true ? "details" : "overview"));
  const isStaff = isStaffRole(profile?.role, profile);
  const isChurchAdmin = isAdminRole(profile?.role);
  // Founder 2026-09-23: pastors don't run the door. The kiosk and members' own family check-in do that, and the
  // pastor tabs already show attendance, visitors and converts, so the desk is for admins and the kids team.
  const canOpenStaffDesk =
    normalizeStaffRole(profile?.role) !== "pastor" &&
    (isStaffMemberCheckInRole(profile?.role, profile) || isStaffChildrenCheckInRole(profile?.role, profile));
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
    const previousValue = String(profilePhotoDataUrl || profile?.profilePhotoDataUrl || "").trim();
    try {
      setProfilePhotoLoading(true);
      setError("");
      setProfileNotice("");
      const nextValue = await pickProfilePhotoDataUrl();
      if (!nextValue) return;

      setProfilePhotoDataUrl(nextValue);
      const res = await updateProfile({ profilePhotoDataUrl: nextValue });
      const responseProfile = res?.member || res?.profile || null;
      if (responseProfile) {
        const normalizedResponseProfile = normalizeProfileOrganizationAliases(responseProfile);
        setProfile({
          ...normalizedResponseProfile,
          profilePhotoDataUrl: nextValue,
          profile_photo_data_url: nextValue,
        });
      } else {
        setProfile((current) =>
          current
            ? {
                ...current,
                profilePhotoDataUrl: nextValue,
                profile_photo_data_url: nextValue,
              }
            : current
        );
      }
      await refreshProfile();
      setProfileNotice("Profile photo updated.");
    } catch (e) {
      setProfilePhotoDataUrl(previousValue);
      setError(e?.message || "Could not load the selected photo.");
    } finally {
      setProfilePhotoLoading(false);
    }
  };

  const onRemoveProfilePhoto = async () => {
    const previousValue = String(profilePhotoDataUrl || profile?.profilePhotoDataUrl || "").trim();
    try {
      setProfilePhotoLoading(true);
      setError("");
      setProfileNotice("");
      setProfilePhotoDataUrl("");
      const res = await updateProfile({ profilePhotoDataUrl: null });
      const responseProfile = res?.member || res?.profile || null;
      if (responseProfile) {
        const normalizedResponseProfile = normalizeProfileOrganizationAliases(responseProfile);
        setProfile({
          ...normalizedResponseProfile,
          profilePhotoDataUrl: null,
          profile_photo_data_url: null,
        });
      } else {
        setProfile((current) =>
          current
            ? {
                ...current,
                profilePhotoDataUrl: null,
                profile_photo_data_url: null,
              }
            : current
        );
      }
      await refreshProfile();
      setProfileNotice("Profile photo removed.");
    } catch (e) {
      setProfilePhotoDataUrl(previousValue);
      setError(e?.message || "Could not remove the profile photo.");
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

  const onSignOutAllDevices = async () => {
    try {
      setLoading(true); setError("");
      await revokeSessions();
      await logout();
      navigation.reset({ index: 0, routes: [{ name: "Login" }] });
    } catch (err) { setError(err?.message || "Could not sign out devices. Please retry."); }
    finally { setLoading(false); }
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

  const onConfirmDeleteAccount = async () => {
    try {
      setDeleteAccountLoading(true);
      setError("");
      await deleteMyAccount();
      await logout();
      navigation.reset({
        index: 0,
        routes: [
          {
            name: "Login",
            params: {
              authNotice: "Your ChurPay account has been deleted.",
            },
          },
        ],
      });
    } catch (e) {
      setError(e?.message || "Could not delete your account");
    } finally {
      setDeleteAccountLoading(false);
    }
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

  const [givenThisYear, setGivenThisYear] = useState(null);
  useEffect(() => {
    let cancelled = false;
    if (!token || requireCompletion || !(profile?.organizationId || profile?.churchId)) return undefined;
    (async () => {
      const res = await safe(listTransactions({ limit: 200 }));
      if (cancelled || !res) return;
      const receivedStatuses = ["PAID", "CONFIRMED", "COMPLETED", "SUCCESS", "SUCCESSFUL", "CLEARED", "SETTLED", "RECORDED", "VERIFIED"];
      const thisYear = new Date().getFullYear();
      const total = (res?.transactions || []).reduce((sum, t) => {
        const when = new Date(t?.serviceDate || t?.createdAt || 0);
        if (when.getFullYear() !== thisYear) return sum;
        if (!receivedStatuses.includes(String(t?.status || "").toUpperCase())) return sum;
        return sum + Number(t?.amount || 0);
      }, 0);
      setGivenThisYear(total);
    })();
    return () => {
      cancelled = true;
    };
  }, [token, requireCompletion, profile?.organizationId, profile?.churchId]);

  const profileDisplayName = combineNameParts(firstName, lastName) || profile?.fullName || "Member";
  const profileChurchName = profile?.churchName || profile?.organizationName || "";
  const memberCardStats = [
    givenThisYear !== null ? { label: "Given this year", value: money(givenThisYear) } : null,
  ].filter(Boolean);
  const openOverview = () => setProfileWorkspace("overview");
  const profileFooter = requireCompletion ? (
    <View style={{ gap: ui(8) }}>
      <WideButton label={loading ? "Saving…" : "Complete profile"} onPress={onSave} disabled={loading} loading={loading} />
      <AltRow actions={[{ label: "Log out", onPress: onLogout }, { label: "Sign out all devices", onPress: onSignOutAllDevices, muted: true }]} />
    </View>
  ) : profileWorkspace === "details" ? (
    <WideButton label={t("Save changes")} onPress={onSave} disabled={loading} loading={loading} />
  ) : null;
  const workspaceTitle = ({ title }) => (
    <Ttl title={title} left={!requireCompletion ? <Circ icon="chevron-back" label={t("Back to profile")} onPress={openOverview} /> : null} />
  );

  if (deleteAccountConfirmOpen) {
    return (
      <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background}>
        <Ttl title={t("Delete account")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => setDeleteAccountConfirmOpen(false)} />} />
        <View style={{ flex: 1, justifyContent: "center", gap: ui(12) }}>
          <View style={{ backgroundColor: palette.card, borderRadius: ui(18), padding: ui(16), gap: ui(6) }}>
            <Text style={{ color: palette.text, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14.5) }}>{t("Delete my account")}</Text>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>
              This deletes your ChurPay login, profile details, saved payment methods, devices and notifications. Records needed for receipts, audit and legal obligations may be kept.
            </Text>
          </View>
          <ErrorBanner message={error} />
          <WideButton tone="action" label={t("Delete my account")} onPress={onConfirmDeleteAccount} disabled={deleteAccountLoading} loading={deleteAccountLoading} />
          <WideButton tone="ghost" label={t("Cancel")} onPress={() => setDeleteAccountConfirmOpen(false)} disabled={deleteAccountLoading} />
        </View>
      </Screen>
    );
  }

  return (
    <Screen
      tabletWide={profileWorkspace === "overview" && !requireCompletion}
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      footer={profileFooter}
      bottomBar={showMemberTabs ? <MemberTabBar navigation={navigation} activeTab="Profile" profile={profile} /> : null}
      backgroundColor={palette.background}
    >
      {profileWorkspace === "overview" && !requireCompletion ? (
        <Ttl
          title={t("Profile")}
          left={isChurchAdmin ? <Circ icon="chevron-back" label={t("Back")} onPress={() => adminBack(navigation)} /> : null}
          right={<Circ icon="create-outline" label={t("Edit personal details")} onPress={() => setProfileWorkspace("details")} />}
        />
      ) : profileWorkspace === "details" ? (
        workspaceTitle({ title: requireCompletion ? "Complete profile" : "Personal details" })
      ) : profileWorkspace === "communications" ? (
        workspaceTitle({ title: "Notifications" })
      ) : profileWorkspace === "security" ? (
        workspaceTitle({ title: "Security" })
      ) : profileWorkspace === "language" ? (
        workspaceTitle({ title: "Language" })
      ) : profileWorkspace === "shortcuts" ? (
        workspaceTitle({ title: "Login shortcuts" })
      ) : null}
      <ErrorBanner message={error} />
      {profileNotice ? <SunsetBanner icon="checkmark-circle-outline" title={profileNotice} /> : null}

      {!requireCompletion && profileWorkspace === "overview" ? (
        <TwoColumns
          left={<>
          <MemberCard
            name={profileDisplayName}
            church={profileChurchName}
            avatar={profilePhotoDataUrl || profile?.profilePhotoDataUrl ? <ProfilePhotoAvatar profilePhotoDataUrl={profilePhotoDataUrl || profile?.profilePhotoDataUrl} fullName={profileDisplayName} size={ui(56)} /> : <SunsetAvatar size={ui(56)} />}
            stats={memberCardStats.map((stat) => ({ ...stat, label: t(stat.label) }))}
          />

          <Mon>{t("Account")}</Mon>
          <View style={{ gap: ui(8) }}>
            <TxRow icon="ob-profile" title={t("Personal details")} onPress={() => setProfileWorkspace("details")} />
            <TxRow icon="ob-bell" title={t("Notifications")} onPress={() => setProfileWorkspace("communications")} />
            <TxRow icon="ob-qr" title={t("Security")} onPress={() => setProfileWorkspace("security")} />
          </View>
          <View style={{ gap: ui(8) }}>
            <TxRow icon="ob-globe" title={t("Language")} onPress={() => setProfileWorkspace("language")} />
            <TxRow icon="ob-more" title={t("Login shortcuts")} onPress={() => setProfileWorkspace("shortcuts")} />
          </View>

          </>}
          right={<>
          <Mon>{t("Church")}</Mon>
          <View style={{ gap: ui(8) }}>
            <TxRow icon="ob-coins" title={t("Recurring plans")} onPress={() => navigation.navigate("RecurringGivings")} />
            {isChurchAdmin ? <TxRow icon="ob-church" title={t("Church settings")} onPress={() => navigation.navigate("AdminChurch")} /> : null}
            {canOpenStaffDesk ? <TxRow icon="ob-qr" title={t("Check-ins desk")} onPress={() => navigation.navigate("AdminCheckIns")} /> : null}
          </View>

          <AltRow
            style={{ marginTop: ui(6) }}
            actions={[
              { label: "Log out", onPress: onLogout },
              { label: "Sign out all devices", onPress: onSignOutAllDevices, muted: true },
            ]}
          />
          </>}
        />
      ) : null}

      {profileWorkspace === "details" ? (
        <>
          {requireCompletion ? (
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>
              {completionMissingLabels.length ? `Still needed: ${completionMissingLabels.join(", ")}` : "Ready to save"}
            </Text>
          ) : null}
          <Mon>Photo</Mon>
          <View style={{ flexDirection: "row", alignItems: "center", gap: ui(12), backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
            <ProfilePhotoAvatar profilePhotoDataUrl={profilePhotoDataUrl} fullName={`${firstName} ${lastName}`.trim() || profile?.fullName} size={ui(56)} />
            <View style={{ flex: 1, flexDirection: "row", flexWrap: "wrap", gap: ui(8) }}>
              <SmallButton
                tone="action"
                label={profilePhotoLoading ? "Opening photos…" : profilePhotoDataUrl ? "Change photo" : "Add photo"}
                onPress={onPickProfilePhoto}
                disabled={profilePhotoLoading || loading}
              />
              {profilePhotoDataUrl ? <SmallButton tone="ghost" label={t("Remove photo")} onPress={onRemoveProfilePhoto} disabled={profilePhotoLoading || loading} /> : null}
            </View>
          </View>
          <Mon>{t("Basics")}</Mon>
          <View style={{ gap: ui(8) }}>
            <TextField label={t("Name")} value={firstName} onChangeText={setFirstName} />
            <TextField label={t("Surname")} value={lastName} onChangeText={setLastName} />
            <TextField label={t("Date of birth")} value={dateOfBirth} onChangeText={setDateOfBirth} placeholder="YYYY-MM-DD (or DD-MM-YYYY)" />
            <TextField label={t("Mobile number")} value={phone} onChangeText={setPhone} keyboardType="phone-pad" />
            <TextField label={t("Email")} value={email} onChangeText={setEmail} keyboardType="email-address" />
          </View>
          <Mon>{t("Address")}</Mon>
          <View style={{ gap: ui(8) }}>
            <TextField label={t("Address line 1")} value={addressLine1} onChangeText={setAddressLine1} placeholder={t("Street and number")} />
            <TextField label={t("Address line 2")} value={addressLine2} onChangeText={setAddressLine2} placeholder={t("Apartment, unit, building")} />
            <TextField label={t("Suburb")} value={suburb} onChangeText={setSuburb} placeholder="e.g. Morningside" />
            <TextField label={t("City")} value={city} onChangeText={setCity} placeholder="e.g. Johannesburg" />
            <TextField label={t("Province")} value={province} onChangeText={setProvince} placeholder="e.g. Gauteng" />
            <TextField label={t("Postal code")} value={postalCode} onChangeText={setPostalCode} keyboardType="numbers-and-punctuation" placeholder="e.g. 2000" />
            <TextField label={t("Country")} value={country} onChangeText={setCountry} placeholder="e.g. South Africa" />
          </View>
          <Mon>{t("Contact and care")}</Mon>
          <View style={{ gap: ui(8) }}>
            <TextField label={t("WhatsApp number")} value={whatsappNumber} onChangeText={setWhatsappNumber} keyboardType="phone-pad" />
            <TextField label={t("Alternate phone")} value={alternatePhone} onChangeText={setAlternatePhone} keyboardType="phone-pad" />
            <TextField label={t("Occupation")} value={occupation} onChangeText={setOccupation} placeholder="e.g. Teacher" />
            <TextField label={t("Emergency contact name")} value={emergencyContactName} onChangeText={setEmergencyContactName} placeholder="e.g. Nomusa Dlamini" />
            <TextField label={t("Emergency contact phone")} value={emergencyContactPhone} onChangeText={setEmergencyContactPhone} placeholder="e.g. 0712345678" keyboardType="phone-pad" />
            <TextField label={t("Emergency contact relationship")} value={emergencyContactRelation} onChangeText={setEmergencyContactRelation} placeholder="e.g. Sister" />
          </View>
          <Mon>{t("Church life")}</Mon>
          <View style={{ gap: ui(6) }}>
            <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{t("Have you been baptized?")}</Text>
            <ChipRow
              options={BAPTISM_STATUS_OPTIONS.map((option) => ({ key: option.value, label: option.label || option.value }))}
              value={baptismStatus}
              onChange={(next) => setBaptismStatus(normalizeBaptismStatus(next, "UNKNOWN"))}
            />
          </View>
          {requireCompletion ? (
            <>
              <Mon>{t("Terms and privacy")}</Mon>
              <View style={{ gap: ui(8) }}>
                <OptToggle title={t("I agree to the Terms and Conditions")} value={completionAcceptTerms} onValueChange={(value) => setCompletionAcceptTerms(!!value)} />
                <OptToggle title={t("I agree to cookie consent and the Privacy Policy")} value={completionAcceptCookies} onValueChange={(value) => setCompletionAcceptCookies(!!value)} />
                <AltRow
                  actions={[
                    { label: "Terms and Conditions", onPress: () => Linking.openURL("https://churpay.com/legal/terms"), muted: true },
                    { label: "Privacy Policy", onPress: () => Linking.openURL("https://churpay.com/legal/privacy"), muted: true },
                  ]}
                />
              </View>
            </>
          ) : null}
        </>
      ) : null}

      {profileWorkspace === "communications" ? (
        <>
          <Mon>{t("Alerts")}</Mon>
          <View style={{ gap: ui(8) }}>
            <OptToggle title={t("Push notifications")} text={pushStatusSummary} value={!!notificationsEnabled} disabled={notificationsSaving} onValueChange={onToggleNotifications} />
            {pushLastSeenLabel ? <Text style={{ color: palette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>Last seen {pushLastSeenLabel}</Text> : null}
            {pushRegistrationMessage && pushRegistrationStatus === "error" ? (
              <Text style={{ color: palette.faint, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>{pushRegistrationMessage}</Text>
            ) : null}
            <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(8) }}>
              {needsPushRetry ? (
                <SmallButton
                  label={pushStatusRefreshing || pushDiagnosticsLoading ? "Retrying…" : "Retry push setup"}
                  onPress={onRetryPushSetup}
                  disabled={pushStatusRefreshing || pushDiagnosticsLoading || notificationsSaving}
                />
              ) : null}
              <SmallButton
                tone="ghost"
                label={pushStatusRefreshing || pushDiagnosticsLoading ? "Refreshing…" : "Refresh push status"}
                onPress={onRefreshPushStatus}
                disabled={pushStatusRefreshing || pushDiagnosticsLoading || notificationsSaving}
              />
              {pushRegistrationStatus === "blocked" ? (
                <SmallButton
                  tone="ghost"
                  label={t("Open device settings")}
                  onPress={() => {
                    void openNotificationSystemSettings();
                  }}
                />
              ) : null}
            </View>
          </View>
          <Mon>WhatsApp</Mon>
          <View style={{ gap: ui(8) }}>
            <OptToggle
              title={t("WhatsApp updates")}
              value={!!whatsAppConsent.whatsappOptIn}
              disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
              onValueChange={(nextValue) => setWhatsAppConsent((prev) => ({ ...prev, whatsappOptIn: !!nextValue }))}
            />
            <OptToggle
              title={t("Contact consent")}
              value={!!whatsAppConsent.consentContact}
              disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
              onValueChange={(nextValue) => setWhatsAppConsent((prev) => ({ ...prev, consentContact: !!nextValue }))}
            />
            <OptToggle
              title={t("Data consent")}
              value={!!whatsAppConsent.consentData}
              disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
              onValueChange={(nextValue) => setWhatsAppConsent((prev) => ({ ...prev, consentData: !!nextValue }))}
            />
            <WideButton
              label={t("Save WhatsApp consent")}
              onPress={onSaveWhatsAppConsent}
              disabled={whatsAppConsentLoading || whatsAppConsentSaving || whatsAppConsentUnavailable}
              loading={whatsAppConsentSaving}
            />
          </View>
        </>
      ) : null}

      {profileWorkspace === "language" ? <LanguageWorkspace /> : null}
      {profileWorkspace === "shortcuts" ? <ShortcutsWorkspace onToast={(m) => Alert.alert(m)} /> : null}

      {profileWorkspace === "security" ? (
        <>
          <Mon>Unlock</Mon>
          <View style={{ gap: ui(8) }}>
            {biometricSupported ? (
              <OptToggle title={t("Biometric unlock")} text={t("Use your device biometrics when opening ChurPay.")} value={biometricEnabled} disabled={biometricLoading} onValueChange={onToggleBiometrics} />
            ) : (
              <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(12) }}>
                {biometricLoading ? "Checking device biometrics…" : biometricSupportReason || "Biometric unlock is not available on this device."}
              </Text>
            )}
            {!requireCompletion ? (
              <>
                <TxRow icon="ob-qr" title={t("Change password")} onPress={onOpenPasswordReset} />
                <TxRow icon="ob-more" title={t("Delete my account")} onPress={onOpenDeleteAccount} />
              </>
            ) : null}
          </View>
          <Mon>{t("Church")}</Mon>
          <View style={{ gap: ui(8) }}>
            <Opt items={[{ label: "Your church", value: profile?.churchName || "Not joined" }]} />
            {isChurchAdmin ? (
              <TxRow icon="ob-church" title={t("Church settings")} onPress={() => navigation.navigate("AdminChurch")} />
            ) : canOpenStaffDesk ? (
              <TxRow icon="ob-qr" title={t("Check-ins desk")} onPress={() => navigation.navigate("AdminCheckIns")} />
            ) : (
              <TxRow
                icon="ob-church"
                title={profile?.organizationId || profile?.churchId ? "Switch church" : "Join a church"}
                onPress={() => navigation.navigate("JoinChurch", { mode: profile?.organizationId || profile?.churchId ? "switch" : "join" })}
              />
            )}
          </View>
          <Mon>{t("App build")}</Mon>
          <SumRows
            rows={[
              { label: "Channel", value: String(Updates.channel || "-") },
              { label: "Runtime", value: String(Updates.runtimeVersion || "-") },
              { label: "Update ID", value: String(Updates.updateId || "-") },
              { label: "Embedded", value: Updates.isEmbeddedLaunch ? "yes" : "no" },
            ]}
          />
        </>
      ) : null}
    </Screen>
  );
}

// Admin pages sit one level under the admin workspace (Home · Money · People · Sunday · Setup): back returns
// there, even when a page was opened straight from a notification or a deep link.
const adminBack = (navigation) => {
  if (navigation.canGoBack()) navigation.goBack();
  else navigation.replace("AdminWorkspace");
};

function AdminChurchScreen({ navigation }) {
  const { palette, fonts } = useTheme();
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

  const caps = paystackStatus?.capabilities || {};

  return (
    <Screen
      tabletWide
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      backgroundColor={palette.background}
      footer={<WideButton label={saving ? "Saving\u2026" : churchExists ? "Save church profile" : "Create church"} onPress={onSave} disabled={saving} />}
    >
      <Ttl title="Church profile" left={<Circ icon="chevron-back" label="Back" onPress={() => adminBack(navigation)} />} />
      {loading ? (
        <LoadingCards count={2} />
      ) : (
        <TwoColumns
          left={<>
            <View style={{ flexDirection: "row", alignItems: "center", gap: ui(12), backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(12), paddingHorizontal: ui(14) }}>
              <ChurchLogoAvatar profile={{ logoUrl }} size={ui(56)} />
              <View style={{ flex: 1, minWidth: 0, gap: ui(6) }}>
                <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>{name || "Your church"}</Text>
                <View style={{ flexDirection: "row", gap: ui(8), flexWrap: "wrap" }}>
                  <SmallButton label={logoPicking ? "Opening\u2026" : logoUrl ? "Change logo" : "Upload logo"} tone="action" onPress={onPickChurchLogo} disabled={logoPicking || saving} />
                  {logoUrl ? <SmallButton label="Remove" tone="ghost" onPress={() => setLogoUrl("")} disabled={logoPicking || saving} /> : null}
                </View>
              </View>
            </View>
            <Mon>Church</Mon>
            <View style={{ gap: ui(8) }}>
              <SunsetField label="Church name" value={name} onChangeText={setName} placeholder="Great Commission Church of Christ" />
              <SunsetField label="Join code (optional)" value={joinCode} onChangeText={setJoinCode} placeholder="Made from the name, e.g. GCCOC-1234" autoCapitalize="characters" />
              <SunsetField label="Logo link" value={logoUrl} onChangeText={setLogoUrl} placeholder="https://example.com/church-logo.png" autoCapitalize="none" />
            </View>
            <Mon>Get paid \u00b7 Paystack</Mon>
            <SumRows rows={[
              { label: "Status", value: <SunsetStatus kind={paystackStatus?.connected ? "ok" : "wait"}>{paystackStatus?.connected ? "Connected" : "Not connected"}</SunsetStatus> },
              paystackStatus?.accountLast4 ? { label: "Account", value: `\u00b7\u00b7\u00b7\u00b7 ${paystackStatus.accountLast4}` } : null,
              { label: "Split settlement", value: caps.splitSettlement ? "Ready" : "Pending" },
              { label: "Saved cards", value: caps.savedCards ? "Ready" : "Pending" },
              { label: "Recurring giving", value: caps.recurringGiving ? "Ready" : "Pending" },
              { label: "Bank verification", value: caps.bankAccountVerification ? "Ready" : "Pending" },
            ]} />
            {!paystackStatus?.connected ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>Check the settlement account, then connect Paystack so gifts settle to the church.</Text> : null}
            <View style={{ gap: ui(8) }}>
              <SunsetField
                label="Paystack bank code"
                value={paystackBankCode}
                onChangeText={(value) => {
                  setPaystackBankCode(value);
                  setPaystackAccountName("");
                }}
                placeholder={paystackBanks[0]?.code ? `e.g. ${paystackBanks[0].code}` : "Bank code from Paystack"}
                autoCapitalize="none"
              />
              <SunsetField
                label="Settlement account number"
                value={paystackAccountNumber}
                onChangeText={(value) => {
                  setPaystackAccountNumber(value);
                  setPaystackAccountName("");
                }}
                placeholder="Account number"
                keyboardType="number-pad"
              />
              {paystackAccountName ? <Opt items={[{ label: "Account holder", value: paystackAccountName }]} trailing={<SunsetStatus kind="ok">Checked</SunsetStatus>} /> : null}
            </View>
            <View style={{ flexDirection: "row", gap: ui(8), flexWrap: "wrap" }}>
              <SmallButton label={paystackBusy ? "Checking\u2026" : "Check account"} tone="action" onPress={onVerifyPaystackAccount} disabled={paystackBusy || !paystackBankCode || !paystackAccountNumber} />
              <SmallButton
                label={paystackBusy ? "Saving\u2026" : paystackStatus?.connected ? "Disconnect Paystack" : "Connect Paystack"}
                tone={paystackStatus?.connected ? "ghost" : "primary"}
                onPress={paystackStatus?.connected ? onDisconnectPaystack : onConnectPaystack}
                disabled={paystackBusy}
              />
            </View>
          </>}
        />
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function AdminFundsScreen({ navigation }) {
  const { palette, fonts } = useTheme();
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

  const fundTile = (label, value) => (
    <View key={label} style={{ flex: 1, backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
      <Text numberOfLines={1} adjustsFontSizeToFit style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(20) }}>{value}</Text>
      <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>{label}</Text>
    </View>
  );

  return (
    <Screen
      tabletWide
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      backgroundColor={palette.background}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
    >
      <Ttl title="Funds" left={<Circ icon="chevron-back" label="Back" onPress={() => adminBack(navigation)} />} />
      <TwoColumns
        left={<>
          <View style={{ flexDirection: "row", gap: ui(8) }}>
            {fundTile("Funds active", String(summary.activeCount))}
            {fundTile("Last gift", summary.lastDonationAt ? formatDateLabel(summary.lastDonationAt) : "None yet")}
          </View>
          <Mon>Your funds</Mon>
          {loading ? <LoadingCards count={3} /> : null}
          {!loading ? funds.map((f) => {
            const fundGiveLink = buildFundGiveLink(f);
            return (
              <View key={f.id} style={{ backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(12), gap: ui(10) }}>
                <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
                  <SunsetIllo id={fundIconId(f)} width={ui(44)} />
                  <View style={{ flex: 1, minWidth: 0 }}>
                    <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{f.name}</Text>
                    <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>{f.code ? `Code ${String(f.code).toUpperCase()}` : "No code"}</Text>
                  </View>
                  <SunsetStatus kind={f.active ? "ok" : "off"}>{f.active ? "Active" : "Off"}</SunsetStatus>
                </View>
                <View style={{ alignItems: "center", gap: ui(8), paddingVertical: ui(4) }}>
                  {fundGiveLink ? (
                    <View style={{ backgroundColor: "#FFFFFF", borderRadius: ui(14), padding: ui(10) }}>
                      <QRCode value={fundGiveLink} size={ui(112)} />
                    </View>
                  ) : (
                    <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), textAlign: "center" }}>{"Set your church join code in Church settings to get this fund\u2019s QR."}</Text>
                  )}
                </View>
                <AltRow actions={[
                  fundGiveLink ? { label: "Share QR", onPress: () => shareFundQr(f) } : null,
                  fundGiveLink ? { label: "Copy give link", onPress: () => copyFundPayload(f) } : null,
                  { label: f.active ? "Turn off" : "Turn on", muted: true, onPress: () => toggleActive(f) },
                ]} />
              </View>
            );
          }) : null}
          {!loading && funds.length === 0 ? <SunsetEmpty icon="ob-coins" title="No funds yet" text="Add your first fund below so people can choose where their gift goes." /> : null}
          <Mon>New fund</Mon>
          <View style={{ gap: ui(8) }}>
            <SunsetField label="Fund name" value={name} onChangeText={setName} placeholder="Building Project" />
            <SunsetField label="Code (optional)" value={code} onChangeText={setCode} placeholder="BLDG" autoCapitalize="characters" />
            <WideButton label={creating ? "Creating\u2026" : "Create fund"} onPress={onCreate} disabled={!name || creating} />
          </View>
        </>}
      />
      <ErrorBanner message={error} />
    </Screen>
  );
}

function AdminCheckInsScreen({ navigation, route }) {
  const { spacing, palette, typography, radius, fonts } = useTheme();
  const viewportHeight = useWindowHeight(); // live on a fold or a turn: see scale.js
  const viewportWidth = useWindowWidth(); // live on a fold or a turn: see scale.js
  const { profile, logout } = useContext(AuthContext);
  const roleKey = normalizeStaffRole(profile?.role);
  const kioskMode = isKioskMode(profile);
  const kioskRedesignEnabled = kioskMode;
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
  const requestedDeskMode = String(route?.params?.mode || route?.params?.deskMode || "")
    .trim()
    .toLowerCase();
  // Locked kiosk: every tablet shows Check in, Kids church and I'm new here; only the door tablet counts the offering.
  const kioskAllowsMembers = !kioskMode || kioskDeviceMode === "DOOR" || kioskDeviceMode === "VISITOR" || kioskDeviceMode === "KIDS";
  const kioskAllowsChildren = !kioskMode || kioskDeviceMode === "KIDS" || kioskDeviceMode === "DOOR";
  const kioskAllowsEvents = !kioskMode || kioskDeviceMode === "DOOR" || kioskDeviceMode === "VISITOR";
  const kioskVisitorOnly = kioskMode && kioskDeviceMode === "VISITOR";
  const canAccessStaffPortal = isStaffRole(profile?.role, profile);
  const baseCanMemberCheckIn = isStaffMemberCheckInRole(profile?.role, profile);
  const baseCanChildrenCheckIn = isStaffChildrenCheckInRole(profile?.role, profile);
  const canMemberCheckIn = baseCanMemberCheckIn && kioskAllowsMembers;
  const canMemberLive = (baseCanMemberCheckIn || roleKey === "finance") && (!kioskMode || kioskDeviceMode === "DOOR" || kioskDeviceMode === "KIDS");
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
  const roleSurface = kioskMode ? "kiosk" : ["teacher", "kids_team"].includes(roleKey) ? "children" : operationsHomeEnabled ? "admin" : "desk";
  const [services, setServices] = useState([]);
  const [selectedServiceId, setSelectedServiceId] = useState("");
  const [activeMode, setActiveMode] = useState(defaultCheckInMode);
  // Stable key: the kiosk relayouts itself on rotation. Keying by orientation/size used to remount the
  // whole tablet UI (every illustration, image and state) on each turn, which is what made rotation lag.
  const kioskLayoutKey = kioskMode ? "kiosk" : "desk";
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
  const [visitorAppInvite, setVisitorAppInvite] = useState(false);
  const [notes, setNotes] = useState("");
  const [memberSearchQuery, setMemberSearchQuery] = useState("");
  const [memberSearchResults, setMemberSearchResults] = useState([]);
  const [memberSearchLoading, setMemberSearchLoading] = useState(false);
  const [selectedDoorMember, setSelectedDoorMember] = useState(null);
  const memberSearchSeqRef = useRef(0);
  const [doorCashFunds, setDoorCashFunds] = useState([]);
  const [doorGivingMode, setDoorGivingMode] = useState("none");
  const [doorEnvelopeTally, setDoorEnvelopeTally] = useState({ count: 0, cents: 0 });
  const [doorSelectedKidIds, setDoorSelectedKidIds] = useState([]);
  const [doorCashAmount, setDoorCashAmount] = useState("");
  const [doorCashFundId, setDoorCashFundId] = useState("");
  const [doorCashFlow, setDoorCashFlow] = useState("received");
  const [doorTerminalResult, setDoorTerminalResult] = useState(null);
  const [doorTerminalSubmitting, setDoorTerminalSubmitting] = useState(false);
  const [kioskDoorEntryMethod, setKioskDoorEntryMethod] = useState("TAP");
  const [kioskDoorConfirmation, setKioskDoorConfirmation] = useState(null);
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
  const [selectedKioskChildIds, setSelectedKioskChildIds] = useState([]);
  const [walkInChildName, setWalkInChildName] = useState("");
  const [walkInGuardianExpanded, setWalkInGuardianExpanded] = useState(false);
  const [walkInGuardianName, setWalkInGuardianName] = useState("");
  const [walkInGuardianPhone, setWalkInGuardianPhone] = useState("");
  const [childrenRosterSearch, setChildrenRosterSearch] = useState("");
  const [childrenMethod, setChildrenMethod] = useState(["teacher", "kids_team"].includes(roleKey) ? "TEACHER" : "USHER");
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
  const [registerCameWith, setRegisterCameWith] = useState("");
  const [registerNewConvert, setRegisterNewConvert] = useState(false);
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
      // Kids desk operators must see child names to run check-in safely.
      if (!kioskMode || ["teacher", "kids_team"].includes(roleKey)) return plain;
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
  const resetKioskChildren = useCallback(() => {
    setChildrenParentRef("");
    setChildrenRosterMode("");
    setChildrenHousehold([]);
    setSelectedHouseholdChildId("");
    setSelectedKioskChildIds([]);
    setWalkInChildName("");
    setWalkInGuardianName("");
    setWalkInGuardianPhone("");
    setWalkInGuardianExpanded(false);
    setPickupResult(null);
    setPickupManualCode("");
  }, []);
  const toggleKioskChild = useCallback((selectionKey) => {
    const key = String(selectionKey || "").trim();
    if (!key) return;
    setSelectedKioskChildIds((current) =>
      current.includes(key) ? current.filter((item) => item !== key) : [...current, key]
    );
  }, []);
  const clearDoorConfirmation = useCallback(() => {
    setKioskDoorConfirmation(null);
    setMemberSearchQuery("");
    setMemberSearchResults([]);
    setSelectedDoorMember(null);
    setMemberRef("");
  }, []);
  useEffect(() => {
    if (!kioskDoorConfirmation) return undefined;
    const startedAt = Date.now();
    const interval = setInterval(() => {
      const remaining = Math.max(0, 4 - Math.floor((Date.now() - startedAt) / 1000));
      setKioskDoorConfirmation((current) => (current ? { ...current, countdown: remaining } : current));
    }, 250);
    const timeout = setTimeout(clearDoorConfirmation, 4000);
    return () => {
      clearInterval(interval);
      clearTimeout(timeout);
    };
  }, [clearDoorConfirmation, kioskDoorConfirmation?.name, kioskDoorConfirmation?.serviceName]);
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
    setDoorSelectedKidIds([]);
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
    if (kioskMode && kioskDeviceMode === "DOOR") allowedModes.push("cashCount");
    const nextMode = allowedModes.includes(activeMode) ? activeMode : allowedModes[0] || "members";
    if (nextMode !== activeMode) setActiveMode(nextMode);
    setChildrenMethod(["teacher", "kids_team"].includes(roleKey) ? "TEACHER" : "USHER");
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
    kioskDeviceMode,
    kioskMode,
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
    const requestedMode = requestedDeskMode;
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

    if (["members", "events", "children", "register", "cashcount"].includes(requestedMode)) {
      const normalizedRequestedMode = requestedMode === "cashcount" ? "cashCount" : requestedMode;
      const allowedModes = [];
      if (canMemberMode) allowedModes.push("members");
      if (canEventDeskCheckIn) allowedModes.push("events");
      if (canChildrenCheckIn) allowedModes.push("children");
      if (canProvisionMembers) allowedModes.push("register");
      if (kioskMode && kioskDeviceMode === "DOOR") allowedModes.push("cashCount");
      if (allowedModes.includes(normalizedRequestedMode) && normalizedRequestedMode !== activeMode) {
        setOperationsView("desk");
        setActiveMode(normalizedRequestedMode);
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
    kioskDeviceMode,
    kioskMode,
    navigation,
    requestedDeskMode,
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
    async ({ parentRef = "", includeAll = false, announce = false, source = "HOUSEHOLD" } = {}) => {
      const ref = String(parentRef || "").trim();
      const rosterSource = ["WALK_IN", "HOUSEHOLD"].includes(String(source || "").trim().toUpperCase())
        ? String(source || "").trim().toUpperCase()
        : "HOUSEHOLD";
      const shouldIncludeAll = includeAll === true;
      if (!ref && !shouldIncludeAll) {
        setChildrenRosterMode(rosterSource);
        setChildrenHousehold([]);
        setSelectedHouseholdChildId("");
        if (announce) setFeedback(rosterSource === "WALK_IN" ? "Enter a child or guardian name first." : "Search parent first.");
        return { children: [] };
      }
      setChildrenRosterLoading(true);
      try {
        const res = await getAdminChurchLifeChildrenHousehold({
          parentRef: shouldIncludeAll ? "" : ref,
          includeAll: shouldIncludeAll,
          limit: 500,
          source: rosterSource,
        });
        const rows = Array.isArray(res?.children) ? res.children : [];
        setChildrenRosterMode(rosterSource);
        setChildrenHousehold(rows);
        setSelectedHouseholdChildId("");
        if (announce) {
          if (rosterSource === "WALK_IN") {
            setFeedback(rows.length ? `Found ${rows.length} match${rows.length === 1 ? "" : "es"}.` : "No matches.");
          } else {
            const parentLabel = formatPersonName(res?.parent?.fullName || res?.parent?.memberId || ref) || ref;
            setFeedback(rows.length ? `Found ${rows.length} child${rows.length === 1 ? "" : "ren"} for ${parentLabel}.` : "No child profiles matched.");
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
      setServices(sortServicesNearestFirst(openRows));

      const keepCurrent = openRows.some((service) => String(service?.id || "") === String(selectedServiceId || ""));
      // today's service first (the API used to hand back the newest date first, which put next Saturday on the tablet)
      const fallbackServiceId = String((pickPreferredCheckInService(openRows) || sortServicesNearestFirst(openRows)[0])?.id || "");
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
              includeAll: false,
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
      const typedLookup = visitorMode ? "" : String(memberSearchQuery || "").trim();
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
              mode: kioskMode || doorCashFlow === "expected" ? "CASH_EXPECTED" : "CASH_RECEIVED",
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
        visitorAppInvite: visitorMode && visitorAppInvite && visitorPhoneValue ? true : undefined,
        notes: String(notes || "").trim() || undefined,
        givingCapture,
        checkInMethod: kioskMode && ["TAP", "QR", "USHER"].includes(kioskDoorEntryMethod) ? kioskDoorEntryMethod : "USHER",
      });
      if (kioskMode) {
        setKioskDoorConfirmation({
          name: visitorMode ? visitorNameValue : selectedDoorMember?.fullName || res?.checkIn?.fullName || member || typedLookup,
          serviceName: selectedService?.serviceName || selectedService?.name || "today’s service",
          envelopeNoted: doorGivingMode === "cash" && Number(String(doorCashAmount || "").replace(",", ".")) > 0,
          householdChildren: Array.isArray(selectedDoorMember?.householdChildren) ? selectedDoorMember.householdChildren : [],
          countdown: 4,
        });
        if (doorGivingMode === "cash" && Number(String(doorCashAmount || "").replace(",", ".")) > 0) {
          const noted = Math.round(Number(String(doorCashAmount || "").replace(",", ".")) * 100);
          setDoorEnvelopeTally((current) => ({ count: current.count + 1, cents: current.cents + noted }));
        }
        // Kids ticked on the door side go straight into Kids church on one family code.
        if (!visitorMode && doorSelectedKidIds.length) {
          const kidNames = [];
          let kidsCode = "";
          let kidsWarning = "";
          for (const householdChildId of doorSelectedKidIds) {
            try {
              const kidRes = await createAdminChurchLifeChildCheckIn({ serviceId, householdChildId, checkInMethod: "USHER", pickupToken: kidsCode || undefined });
              kidsCode = kidsCode || String(kidRes?.checkIn?.pickup?.token || kidRes?.checkIn?.pickupToken || "").trim();
              kidNames.push(formatPersonName(kidRes?.checkIn?.childName || ""));
            } catch (kidError) {
              const code = String(kidError?.code || "").trim().toUpperCase();
              if (code === "CHILD_ALREADY_CHECKED_IN") {
                kidsCode = kidsCode || String(kidError?.data?.checkIn?.pickup?.token || "").trim();
                kidNames.push(formatPersonName(kidError?.data?.checkIn?.childName || ""));
              } else {
                kidsWarning = kidError?.message || "A child could not be checked in.";
              }
            }
          }
          setKioskDoorConfirmation((current) => (current ? { ...current, kidsCheckedIn: kidNames.filter(Boolean), kidsCode, kidsWarning } : current));
          setDoorSelectedKidIds([]);
        }
      }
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
      const appInviteNote = res?.appInvite
        ? res.appInvite.sent
          ? ` App link sent on ${res.appInvite.channel === "WHATSAPP" ? "WhatsApp" : "SMS"}.`
          : " App link could not be sent."
        : "";
      if (kioskMode) {
        if (visitorMode) {
          setFeedback(`${res?.idempotent ? "Visitor was already checked in." : "Visitor checked in successfully."}${visitorPrinterWarning}${appInviteNote}`);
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
          setFeedback(`${visitorLabel} ${actionLabel}.${visitorPrinterWarning}${appInviteNote}`);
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
      setVisitorAppInvite(false);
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
      if (String(registerDateOfBirth || "").trim() && !normalizedDateOfBirth) throw new Error("Enter a valid date of birth (DD-MM-YYYY), or leave it blank.");
      if (!kioskMode && !country) throw new Error("Country is required.");
      if (!kioskMode && !emergencyContactName) throw new Error("Emergency contact name is required.");
      if (!kioskMode && !emergencyContactPhone) throw new Error("Emergency contact phone is required.");
      if (!kioskMode && !emergencyContactRelation) throw new Error("Emergency contact relationship is required.");
      if (!kioskMode && !occupation) throw new Error("Occupation is required.");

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
        newConvert: kioskMode && registerNewConvert,
        decisionDate: todayIso,
        serviceId: kioskMode ? selectedServiceId : undefined,
        // Locked kiosk: "I'm new here" registers a visitor (typed VISITOR, welcome follow-up), never a member.
        personType: kioskMode ? "VISITOR" : "MEMBER",
        cameWith: kioskMode ? String(registerCameWith || "").trim() || undefined : undefined,
      });
      const memberLabel =
        String(response?.member?.fullName || response?.member?.memberId || fullName).trim() || "Member";
      let kioskCheckInWarning = "";
      if (kioskMode && selectedServiceId) {
        const registeredMemberRef = String(response?.member?.id || response?.member?.memberId || "").trim();
        if (!registeredMemberRef) throw new Error("Member was registered but could not be checked in. Ask a staff member for help.");
        try {
          await createAdminChurchLifeUsherCheckIn({
            serviceId: selectedServiceId,
            checkInSubject: "MEMBER",
            memberRef: registeredMemberRef,
            checkInMethod: "USHER",
            notes: registerCameWith ? `Came with ${String(registerCameWith).trim()}.` : undefined,
          });
          setKioskDoorConfirmation({
            kind: "visitor",
            name: memberLabel,
            phone: String(registerPhone || "").trim(),
            newConvert: !!registerNewConvert,
            cameWith: String(registerCameWith || "").trim(),
            serviceName: selectedService?.serviceName || selectedService?.name || "today’s service",
            countdown: 4,
          });
        } catch (checkInError) {
          kioskCheckInWarning = `${memberLabel} was registered, but check-in failed: ${checkInError?.message || "ask a staff member for help"}`;
          if (kioskRedesignEnabled) {
            setKioskDoorConfirmation({
              kind: "visitor",
              name: memberLabel,
              phone: String(registerPhone || "").trim(),
              newConvert: !!registerNewConvert,
              cameWith: String(registerCameWith || "").trim(),
              serviceName: selectedService?.serviceName || selectedService?.name || "today’s service",
              warning: kioskCheckInWarning,
              countdown: 6,
            });
          }
        }
      }
      setFeedback(
        kioskCheckInWarning ||
          (kioskMode && !selectedServiceId
            ? `${memberLabel} was registered successfully. No open service was available, so check-in was skipped.`
            : response?.existing
              ? `${memberLabel} already existed. Profile refreshed and ready for app activation.`
              : `${memberLabel} captured successfully. Ask them to create password in the app and verify email.`)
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
      setRegisterCameWith("");
      setRegisterNewConvert(false);
      return { ok: true, memberLabel, warning: kioskCheckInWarning };
    } catch (e) {
      const message = e?.message || "Could not register member";
      setError(message);
      return { ok: false, error: message };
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
        const res = await verifyAdminChurchLifeChildPickupToken({ ...pickupPayload, verifyOnly: true });
        const child = res?.child || {};
        setPickupResult({ ...child, siblings: Array.isArray(res?.children) ? res.children : [child] });
        setPickupManualCode("");
        setFeedback(`Verified pickup for ${child?.childName || "child"}. Confirm the guardian before release.`);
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
      if (!ref) {
        setChildrenRosterMode(rosterSource);
        setChildrenHousehold([]);
        setSelectedHouseholdChildId("");
        setFeedback(rosterSource === "WALK_IN" ? "Enter a child or guardian name first." : "Search parent first.");
        return;
      }
      await loadChildrenHouseholdRoster({
        parentRef: ref,
        includeAll: false,
        announce: true,
        source: rosterSource,
      });
    } catch (e) {
      setChildrenHousehold([]);
      setSelectedHouseholdChildId("");
      setError(e?.message || "Could not load parent household");
    }
  };

  const onChildCheckIn = async (overrideChildRef = "", sharedPickupToken = "", { batch = false } = {}) => {
    let throttleKey = "";
    let submittedAt = 0;
    try {
      if (!batch) { setError(""); setFeedback(""); }
      if (!canChildrenCheckIn) throw new Error("Your role cannot perform children check-ins.");
      const serviceId = String(selectedServiceId || "").trim();
      const selectedChildRef = String(typeof overrideChildRef === "string" && overrideChildRef ? overrideChildRef : selectedHouseholdChildId || "").trim();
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
      if (!batch) setChildrenSubmitting(true);
      const res = await createAdminChurchLifeChildCheckIn({
        serviceId,
        householdChildId: householdChildId || undefined,
        householdChildIds: householdChildCandidates.length ? householdChildCandidates : undefined,
        childName: !householdChildId ? effectiveChildName : undefined,
        parentName: effectiveParentName || undefined,
        parentPhone: effectiveParentPhone || undefined,
        parentEmail: !householdChildId && effectiveParentEmail ? effectiveParentEmail : undefined,
        pickupToken: sharedPickupToken || undefined,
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
          roomName: res?.checkIn?.roomName || selectedService?.roomName || "",
          allergyStatus: res?.checkIn?.allergyStatus || "UNKNOWN",
          allergyNotes: res?.checkIn?.allergyNotes || "",
          qrPayload: pickupQrPayload,
          token: pickupToken,
          churchName: profile?.churchName || profile?.organizationName || "",
        };
        if (printerConfig) {
          const printResult = await printKioskLabel({ template: "KIDS_PICKUP", data: labelData });
          if (!printResult?.ok) {
            childPrinterWarning = ` Printer not reachable — give the parent the pickup code: ${pickupToken}.`;
          }
        }
        if (kioskMode || !printerConfig || childPrinterWarning) {
          setPickupCodeModal({ token: pickupToken, qrPayload: pickupQrPayload, childName: childLabel, labelData });
        }
      }
      setChildrenNotes("");
      if (!householdChildId) {
        setWalkInChildName("");
        setWalkInGuardianName("");
        setWalkInGuardianPhone("");
        setWalkInGuardianExpanded(false);
      }
      if (!batch) setFeedback(`${kioskMode ? "Child checked in successfully." : `${childLabel} checked in successfully.`}${childPrinterWarning}`);
      const tasks = [loadChildrenCheckIns(serviceId, childrenStatusFilter)];
      if (childrenRosterMode) {
        tasks.push(
          loadChildrenHouseholdRoster({
            parentRef: childrenRosterMode === "WALK_IN" ? "" : childrenParentRef,
            includeAll: false,
            source: childrenRosterMode,
          })
        );
      }
      if (canMemberLive) tasks.push(loadLiveCheckIns(serviceId));
      await Promise.allSettled(tasks);
      return { ok: true, printerWarning: childPrinterWarning, checkIn: res?.checkIn || null, pickup: { token: pickupToken, qrPayload: pickupQrPayload, childName: childLabel } };
    } catch (e) {
      if (throttleKey) {
        recentChildCheckInSubmissionsRef.current.delete(throttleKey);
      }
      const duplicateCode = String(e?.code || "").trim().toUpperCase();
      if (duplicateCode === "CHILD_ALREADY_CHECKED_IN" || duplicateCode === "WALK_IN_CHILD_ALREADY_CHECKED_IN") {
        const duplicateLabel =
          formatPersonName(e?.data?.checkIn?.childName || e?.data?.checkIn?.childMemberId || "Child") || "Child";
        if (!batch) setFeedback(`${duplicateLabel} is already checked in for this service.`);
        if (selectedServiceId) {
          await loadChildrenCheckIns(selectedServiceId, childrenStatusFilter).catch(() => { /* best-effort refresh after duplicate — feedback already shown */ });
        }
        return { ok: true, alreadyCheckedIn: true, checkIn: e?.data?.checkIn, pickup: { childName: duplicateLabel } };
      }
      const message = e?.message || "Could not check in child";
      if (!batch) setError(message);
      return { ok: false, error: message };
    } finally {
      const cutoff = (submittedAt || Date.now()) - CHURCH_LIFE_CHECKIN_SUBMIT_THROTTLE_MS * 6;
      for (const [key, timestamp] of recentChildCheckInSubmissionsRef.current.entries()) {
        if (Number(timestamp || 0) < cutoff) {
          recentChildCheckInSubmissionsRef.current.delete(key);
        }
      }
      if (!batch) setChildrenSubmitting(false);
    }
  };

  const childCheckInBatchInFlight = useRef(false);
  const onKioskChildrenCheckIn = async () => {
    if (childCheckInBatchInFlight.current) return;
    const selected = [...selectedKioskChildIds];
    if (!selected.length) { setError("Select at least one child."); return; }
    childCheckInBatchInFlight.current = true;
    setChildrenSubmitting(true); setError(""); setFeedback("");
    let sharedPickupToken = "";
    const checkedInNames = [], unfinished = [], failures = [], printerWarnings = [], existingCheckIns = [];
    try {
      for (const selectionKey of selected) {
        const result = await onChildCheckIn(selectionKey, sharedPickupToken, { batch: true });
        if (!result?.ok) { unfinished.push(selectionKey); failures.push(result?.error || "Could not check in child"); continue; }
        if (result.alreadyCheckedIn && result.checkIn) existingCheckIns.push(result.checkIn);
        if (!sharedPickupToken && result?.pickup?.token) sharedPickupToken = result.pickup.token;
        if (result?.pickup?.childName && !result.alreadyCheckedIn) checkedInNames.push(result.pickup.childName);
        if (result.printerWarning) printerWarnings.push(result.printerWarning);
      }
      if (checkedInNames.length > 1) setPickupCodeModal(current => current ? { ...current, childName: checkedInNames.join(", ") } : current);
      if (kioskRedesignEnabled && !checkedInNames.length && !unfinished.length && existingCheckIns.length) {
        const existing = existingCheckIns.find((row) => String(row?.pickup?.token || row?.pickupToken || "").trim()) || existingCheckIns[0];
        setPickupCodeModal({
          token: String(existing?.pickup?.token || existing?.pickupToken || "").trim(),
          qrPayload: String(existing?.pickup?.qrPayload || existing?.pickupTokenQrPayload || "").trim(),
          childName: existingCheckIns.map((row) => formatPersonName(row?.childName || "Child")).join(", "),
          parentName: existing?.parentName || "",
          parentPhone: existing?.parentPhone || "",
          alreadyPresent: true,
          labelData: null,
        });
      }
      setSelectedKioskChildIds(unfinished);
      const completed = selected.length - unfinished.length;
      if (unfinished.length) setError(`${completed} of ${selected.length} checked in. ${unfinished.length} still selected for retry: ${[...new Set(failures)].join("; ")}`);
      else setFeedback(`${completed} child${completed === 1 ? "" : "ren"} checked in or already present.${printerWarnings.join(" ")}`);
    } finally {
      childCheckInBatchInFlight.current = false;
      setChildrenSubmitting(false);
    }
  };

  const onReprintPickupLabel = async () => {
    const labelData = pickupCodeModal?.labelData;
    if (!labelData) {
      setError("Pickup label details are unavailable.");
      return;
    }
    const result = await printKioskLabel({ template: "KIDS_PICKUP", data: labelData });
    setPrinterStatusMessage(result?.ok ? "Pickup label sent." : result?.error || "Printer not reachable.");
  };

  const pickupReleaseInFlight = useRef(false);
  const onChildPickup = async (checkInId, childLabel, { batch = false } = {}) => {
    if (!batch) { setError(""); setFeedback(""); setChildrenSubmitting(true); }
    try {
      if (!canChildrenCheckIn) throw new Error("Your role cannot process children pickup.");
      const id = String(checkInId || "").trim();
      if (!id) throw new Error("Child check-in record is missing.");
      await pickupAdminChurchLifeChildCheckIn(id, { checkoutMethod: ["teacher", "kids_team"].includes(roleKey) ? "TEACHER" : "USHER" });
      if (!batch) {
        setFeedback(`${childLabel || "Child"} checked out successfully.`);
        await loadChildrenCheckIns(selectedServiceId, childrenStatusFilter).catch(() => {});
      }
      return { ok: true, checkInId: id };
    } catch (e) {
      const message = e?.message || "Could not complete child pickup";
      if (!batch) setError(message);
      return { ok: false, checkInId, error: message };
    } finally {
      if (!batch) setChildrenSubmitting(false);
    }
  };

  const onReleaseVerifiedPickup = async () => {
    if (pickupReleaseInFlight.current) return;
    const matches = (Array.isArray(pickupResult?.siblings) && pickupResult.siblings.length ? pickupResult.siblings : [pickupResult])
      .filter(row => String(row?.checkinId || "").trim());
    if (!matches.length) { setError("Verify the pickup code first."); return; }
    pickupReleaseInFlight.current = true;
    setChildrenSubmitting(true); setError(""); setFeedback("");
    const unfinished = [];
    try {
      for (const match of matches) {
        const result = await onChildPickup(match.checkinId, match.childName, { batch: true });
        if (!result.ok) unfinished.push({ ...match, pickupError: result.error });
      }
      const completed = matches.length - unfinished.length;
      if (unfinished.length) {
        setPickupResult({ ...unfinished[0], siblings: unfinished });
        setError(`${completed} of ${matches.length} released. Still pending: ${unfinished.map(row => `${row.childName || "Child"}: ${row.pickupError}`).join("; ")}. Retry the remaining children.`);
      } else {
        setPickupResult(null); setPickupManualCode("");
        setFeedback(`${completed} child${completed === 1 ? "" : "ren"} checked out successfully.`);
      }
      await loadChildrenCheckIns(selectedServiceId, childrenStatusFilter).catch(() => {});
    } finally {
      pickupReleaseInFlight.current = false;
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
  const effectiveChildrenTotal = kioskMode && Number.isFinite(Number(childrenSummary?.presentCount))
    ? Math.max(Number(childrenSummary.presentCount || 0), 0)
    : Math.max(Number(childrenSummary.checkedInCount || 0), recordedServiceChildrenTotal, 0);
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
  const roleBadge = ["teacher", "kids_team"].includes(roleKey) ? "Kids Team Workspace" : "Staff Workspace";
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
      disableScroll={kioskRedesignEnabled && activeMode !== "events"}
      horizontalPadding={kioskRedesignEnabled ? 0 : kioskLandscape ? spacing.md : 16}
      verticalPadding={kioskRedesignEnabled ? 0 : kioskLandscape ? spacing.sm : 12}
      sectionGap={kioskRedesignEnabled ? 0 : kioskLandscape ? spacing.sm : 12}
      maxWidth={kioskRedesignEnabled ? viewportWidth : kioskLandscape ? Math.max(720, viewportWidth - spacing.md * 2) : undefined}
      backgroundColor={kioskRedesignEnabled ? (kioskDoorConfirmation && activeMode !== "cashCount" ? "#1B2430" : "#F7F8F8") : palette.background}
      safeAreaEdges={kioskRedesignEnabled ? ["left", "right"] : undefined}
      footerAvoidsKeyboard={!kioskMode}
      disableKeyboardAvoiding={kioskMode}
      footerContainerStyle={kioskLandscape ? { paddingVertical: spacing.sm } : undefined}
      overlay={kioskRedesignEnabled && activeMode !== "events" ? null : checkInsNoticeOverlay}
      footer={null}
    >
      {!kioskMode ? (
        <Ttl
          title={
            roleSurface === "admin" && operationsView === "overview"
              ? "Today in church life"
              : roleSurface === "children"
              ? "Kids desk"
              : activeDeskCard?.heroTitle || "Check-ins"
          }
          left={
            roleSurface === "admin" || navigation.canGoBack() ? (
              <Circ icon="chevron-back" label="Back" onPress={() => (roleSurface === "admin" ? adminBack(navigation) : navigation.goBack())} />
            ) : null
          }
          right={<Circ icon="refresh" label="Refresh" onPress={refreshing || submitting || childrenSubmitting || eventSubmitting || registerSubmitting ? undefined : onRefresh} />}
        />
      ) : null}

      {roleSurface === "admin" && operationsView === "overview" ? (
        <View style={{ gap: ui(12) }}>
          <View style={{ flexDirection: "row", gap: ui(8) }}>
            {adminOverviewStats.map((item) => (
              <View key={item.label} style={{ flex: 1, backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
                <Text numberOfLines={1} adjustsFontSizeToFit style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(20) }}>{item.value}</Text>
                <Text numberOfLines={2} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>{item.label}</Text>
              </View>
            ))}
          </View>
          <Mon>Current task</Mon>
          <View style={{ gap: ui(8) }}>
            <TxRow icon="ob-people" title={adminCurrentTaskRows[0].title} meta={adminCurrentTaskRows[0].meta} trailing={<SunsetStatus kind={adminCurrentTaskRows[0].value === "Open" ? "ok" : "wait"}>{adminCurrentTaskRows[0].value}</SunsetStatus>} onPress={() => setOperationsView("desk")} />
            <TxRow icon="ob-cert" title={adminCurrentTaskRows[1].title} meta={adminCurrentTaskRows[1].meta} trailing={<SunsetStatus kind="soft">{adminCurrentTaskRows[1].value}</SunsetStatus>} onPress={() => { setOperationsView("desk"); setActiveMode("children"); }} />
            <TxRow icon="ob-cal" title={adminCurrentTaskRows[2].title} meta={adminCurrentTaskRows[2].meta} trailing={<SunsetStatus kind="soft">{adminCurrentTaskRows[2].value}</SunsetStatus>} onPress={() => { setOperationsView("desk"); setActiveMode(canProvisionMembers ? "register" : "events"); }} />
          </View>
          <WideButton label="Open the desk" tone="action" onPress={() => setOperationsView("desk")} />
          <AltRow actions={[
            { label: "Church setup", onPress: () => navigation.navigate("AdminChurch") },
            { label: "Funds", onPress: () => navigation.navigate("AdminFunds") },
            { label: "QR", onPress: () => navigation.navigate("AdminQr") },
            { label: "Transactions", onPress: () => navigation.navigate("AdminTransactions") },
          ]} />
        </View>
      ) : null}

      {kioskRedesignEnabled && activeMode !== "events" ? (
        <ChurchLifeKioskRedesign
          kioskLandscape={kioskLandscape}
          kioskDeviceMode={kioskDeviceMode}
          kioskModeLabel={kioskModeLabel}
          directMode={requestedDeskMode}
          doorEnvelopeTally={doorEnvelopeTally}
          doorSelectedKidIds={doorSelectedKidIds}
          setDoorSelectedKidIds={setDoorSelectedKidIds}
          kioskServices={services}
          profile={profile}
          selectedService={selectedService}
          effectiveAttendanceTotal={effectiveAttendanceTotal}
          effectiveChildrenTotal={effectiveChildrenTotal}
          activeMode={activeMode}
          setActiveMode={setActiveMode}
          onRefresh={onRefresh}
          signOutTablet={() => void signOutTablet()}
          memberSearchQuery={memberSearchQuery}
          runDoorMemberSearch={runDoorMemberSearch}
          memberSearchLoading={memberSearchLoading}
          memberSearchResults={memberSearchResults}
          selectedDoorMember={selectedDoorMember}
          selectDoorMember={selectDoorMember}
          entryMethod={kioskDoorEntryMethod}
          setEntryMethod={setKioskDoorEntryMethod}
          doorGivingMode={doorGivingMode}
          setDoorGivingMode={(next) => {
            setDoorGivingMode(next);
            if (next === "cash") setDoorCashFlow("expected");
          }}
          doorCashAmount={doorCashAmount}
          setDoorCashAmount={setDoorCashAmount}
          activeDoorCashFunds={activeDoorCashFunds}
          selectedDoorCashFund={selectedDoorCashFund}
          setDoorCashFundId={setDoorCashFundId}
          submitting={submitting}
          onCheckIn={onCheckIn}
          kioskDoorConfirmation={kioskDoorConfirmation}
          clearDoorConfirmation={clearDoorConfirmation}
          childrenParentRef={childrenParentRef}
          setChildrenParentRef={setChildrenParentRef}
          childrenRosterLoading={childrenRosterLoading}
          onFindChildrenHousehold={onFindChildrenHousehold}
          childrenHousehold={filteredChildrenHousehold}
          selectedKioskChildIds={selectedKioskChildIds}
          toggleKioskChild={toggleKioskChild}
          childrenMethod={childrenMethod}
          setChildrenMethod={setChildrenMethod}
          childrenSubmitting={childrenSubmitting}
          onChildrenCheckIn={onKioskChildrenCheckIn}
          childrenDeskFlow={childrenDeskFlow}
          setChildrenDeskFlow={setChildrenDeskFlow}
          resetKioskChildren={resetKioskChildren}
          onOpenWalkIn={() => {
            setChildrenDeskFlow("WALK_IN");
            setWalkInGuardianExpanded(true);
          }}
          walkInChildName={walkInChildName}
          setWalkInChildName={setWalkInChildName}
          walkInGuardianName={walkInGuardianName}
          setWalkInGuardianName={setWalkInGuardianName}
          walkInGuardianPhone={walkInGuardianPhone}
          setWalkInGuardianPhone={setWalkInGuardianPhone}
          onWalkInChildrenCheckIn={() => onChildCheckIn()}
          pickupCodeModal={pickupCodeModal}
          setPickupCodeModal={setPickupCodeModal}
          printerConfig={printerConfig}
          onReprintPickupLabel={() => void onReprintPickupLabel()}
          pickupManualCode={pickupManualCode}
          setPickupManualCode={setPickupManualCode}
          pickupResult={pickupResult}
          onVerify={(code) => void submitPickupToken(code)}
          onScan={() => void onOpenPickupScanner()}
          onReleaseVerifiedPickup={() => void onReleaseVerifiedPickup()}
          registerFullName={registerFullName}
          setRegisterFullName={setRegisterFullName}
          registerPhone={registerPhone}
          setRegisterPhone={setRegisterPhone}
          registerEmail={registerEmail}
          setRegisterEmail={setRegisterEmail}
          registerDateOfBirth={registerDateOfBirth}
          setRegisterDateOfBirth={setRegisterDateOfBirth}
          registerAddressLine1={registerAddressLine1}
          setRegisterAddressLine1={setRegisterAddressLine1}
          registerCameWith={registerCameWith}
          setRegisterCameWith={setRegisterCameWith}
          registerNewConvert={registerNewConvert}
          setRegisterNewConvert={setRegisterNewConvert}
          visitorDetailsExpanded={visitorDetailsExpanded}
          setVisitorDetailsExpanded={setVisitorDetailsExpanded}
          registerSubmitting={registerSubmitting}
          error={error}
          feedback={feedback}
          onRegister={onRegisterDeskMember}
          setPrinterSettingsOpen={setPrinterSettingsOpen}
        />
      ) : null}
      {kioskRedesignEnabled && activeMode !== "events" && printerSettingsOpen ? renderKioskPrinterSettingsCard() : null}

      {roleSurface === "kiosk" && activeMode === "events" ? (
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

      {operationsView !== "overview" && activeMode === "members" && kioskMode && !kioskRedesignEnabled ? (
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
                  {String(visitorPhone || "").trim() ? (
                    <View
                      style={{
                        borderWidth: 1,
                        borderColor: visitorAppInvite ? (kioskMode ? kioskTeal : palette.primary) : palette.border,
                        borderRadius: kioskMode ? 22 : radius.lg,
                        backgroundColor: kioskMode ? palette.elevated : palette.card,
                        paddingHorizontal: spacing.md,
                        paddingVertical: spacing.sm,
                        flexDirection: "row",
                        alignItems: "center",
                        justifyContent: "space-between",
                        gap: spacing.md,
                      }}
                    >
                      <View style={{ flex: 1, gap: 2 }}>
                        <Text
                          style={{
                            color: palette.text,
                            fontFamily: Brand.fonts.bodyStrong || Brand.fonts.bodyMedium || Brand.fonts.body,
                            fontSize: typography.body,
                          }}
                        >
                          Send them the Churpay app link
                        </Text>
                        <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: typography.small }}>
                          Ask first. Goes to their phone on WhatsApp, or SMS if they are not on WhatsApp.
                        </Text>
                      </View>
                      <Switch
                        value={!!visitorAppInvite}
                        onValueChange={(value) => setVisitorAppInvite(!!value)}
                        trackColor={{ false: palette.border, true: kioskMode ? kioskTeal : palette.primary }}
                      />
                    </View>
                  ) : null}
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

      {operationsView !== "overview" && activeMode === "children" && (!kioskMode || !kioskRedesignEnabled) ? (
        <>
          {(childrenProfiledFlowActive || childrenWalkInFlowActive) ? (
            <Card style={{ gap: spacing.md }}>
              <SectionTitle
                title={childrenProfiledFlowActive ? "Profiled child" : "Walk-in child"}
                subtitle={childrenProfiledFlowActive ? "Search parent first." : "Add by name."}
              />
              {childrenProfiledFlowActive ? (
                <>
                  <TextField
                    label="Search parent"
                    value={childrenParentRef}
                    onChangeText={setChildrenParentRef}
                    placeholder="Phone, email, member ID, or name"
                    autoCapitalize="none"
                  />
                  <View style={{ flexDirection: "row", gap: spacing.sm }}>
                    <View style={{ flex: 1 }}>
                      <PrimaryButton
                        label={childrenRosterLoading && childrenRosterMode === "HOUSEHOLD" ? "Searching..." : "Search"}
                        variant="secondary"
                        onPress={() => {
                          void onFindChildrenHousehold("HOUSEHOLD");
                        }}
                        disabled={childrenSubmitting || childrenRosterLoading || !String(childrenParentRef || "").trim()}
                      />
                    </View>
                    {String(childrenParentRef || "").trim() ? (
                      <View style={{ flex: 1 }}>
                        <PrimaryButton
                          label="Clear"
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
                  <TextField
                    label="Child name"
                    value={walkInChildName}
                    onChangeText={(value) => {
                      setWalkInChildName(value);
                      if (String(value || "").trim()) setSelectedHouseholdChildId("");
                    }}
                    placeholder="e.g. Sipho Dlamini"
                  />
                  <PrimaryButton
                    label={walkInGuardianExpanded ? "Hide guardian" : "Add guardian"}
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

              {childrenProfiledRosterVisible ? (
                <>
                  <TextField
                    label="Filter results"
                    value={childrenRosterSearch}
                    onChangeText={setChildrenRosterSearch}
                    placeholder="Child, parent, or age group"
                  />
                  {selectedRosterChild ? (
                    <Text style={{ color: palette.primary, fontSize: typography.small, fontWeight: "700" }}>
                      {`Selected child: ${formatPersonName(selectedRosterChild?.childName || selectedRosterChild?.childMemberName || "Child")}`}
                    </Text>
                  ) : (
                    <Body muted>Select a child.</Body>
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
                  {childrenProfiledFlowActive ? "Search parent to link a saved child." : "Enter the child name to check in."}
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
                    {formatPickupCollectorDisplayName(pickupResult) ? (
                      <Text style={{ color: palette.muted, fontSize: typography.small }}>
                        Collected by: {formatPickupCollectorDisplayName(pickupResult)}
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
                    const collectorLabel = formatPickupCollectorDisplayName(row);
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
                            {collectorLabel ? (
                              <Text style={{ color: palette.muted, fontSize: typography.small }}>
                                Collected by: {collectorLabel}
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
                  setChildrenHousehold([]);
                  setChildrenRosterMode("");
                }
              }}
            />
            <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
              {[
                {
                  key: "PROFILED",
                  label: "Profiled child",
                  meta: "Search parent first.",
                },
                {
                  key: "WALK_IN",
                  label: "Walk-in child",
                  meta: "Add by name.",
                },
                {
                  key: "PICKUP",
                  label: "Pickup",
                  meta: "Open check-outs.",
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
                        setChildrenHousehold([]);
                        setChildrenRosterMode("");
                      } else if (tile.key === "WALK_IN") {
                        setSelectedHouseholdChildId("");
                        setChildrenHousehold([]);
                        setChildrenRosterMode("");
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

      {operationsView !== "overview" && activeMode === "register" && kioskMode && !kioskRedesignEnabled ? (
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
        visible={!!pickupCodeModal && !kioskRedesignEnabled}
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

function AdminQrScreen({ navigation, route }) {
  const { palette, fonts } = useTheme();
  const { profile } = useContext(AuthContext);
  const [funds, setFunds] = useState([]);
  const [selectedFundId, setSelectedFundId] = useState("");
  const [amount, setAmount] = useState("");
  const requestedCheckInServiceId = String(route?.params?.serviceId || "").trim();
  const [qrMode, setQrMode] = useState(route?.params?.mode === "checkin" || requestedCheckInServiceId ? "checkin" : "fund");
  const [services, setServices] = useState([]);
  const [selectedServiceId, setSelectedServiceId] = useState(requestedCheckInServiceId);
  const [checkInResult, setCheckInResult] = useState(null);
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

  useEffect(() => {
    if (!isAdmin || qrMode !== "checkin") return;
    let active = true;
    listAdminChurchLifeServices({ limit: 80, activeOnly: true })
      .then((response) => {
        if (!active) return;
        const today = formatDateInput(new Date());
        const rows = (Array.isArray(response?.services) ? response.services : [])
          .filter((service) => service?.published !== false && String(service?.serviceDate || "").slice(0, 10) >= today)
          .sort((left, right) => String(left?.serviceDate || "").localeCompare(String(right?.serviceDate || "")));
        setServices(sortServicesNearestFirst(rows));
        setSelectedServiceId((current) => rows.some((service) => String(service?.id) === String(current)) ? current : String(rows[0]?.id || ""));
      })
      .catch((loadError) => setError(loadError?.message || "Could not load services."));
    return () => { active = false; };
  }, [isAdmin, qrMode]);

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

  const onGenerateCheckIn = async () => {
    try {
      setGenerating(true);
      setError("");
      if (!selectedServiceId) throw new Error("Select an open service.");
      const response = await getAdminChurchLifeServiceCheckInLink(selectedServiceId);
      const value = String(response?.checkIn?.qrValue || response?.qr?.value || response?.checkIn?.link || "").trim();
      if (!value) throw new Error("Check-in QR was not returned.");
      setCheckInResult({ ...response?.checkIn, value, service: response?.service || services.find((service) => String(service?.id) === String(selectedServiceId)) });
      setQrValue("");
      setTerminalResult(null);
    } catch (generateError) {
      setError(generateError?.message || "Could not generate the service check-in QR.");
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
    const message = checkInResult?.value || terminalResult?.shareUrl || webLink || deepLink || qrValue;
    if (!message) return;
    await Share.share({ title: qrMode === "checkin" ? "Church service check-in" : qrMode === "terminal" ? "Churpay terminal payment" : "Churpay QR", message });
  };

  const openTerminalLink = async () => {
    const url = terminalResult?.shareUrl || "";
    if (!url) return;
    await Linking.openURL(url);
  };

  const qrModes = [
    { key: "checkin", label: "Service check-in" },
    { key: "fund", label: "Fund QR" },
    { key: "terminal", label: "Virtual terminal" },
  ];
  const qrModeHint = { checkin: "Attendance posters and the welcome desk.", fund: "Reusable, for posters and giving stations.", terminal: "One payment, and it expires fast." }[qrMode];
  const qrCard = (children) => (
    <View style={{ backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(14), paddingHorizontal: ui(14), alignItems: "center", gap: ui(8) }}>{children}</View>
  );
  const qrTitle = (title, sub) => (
    <View style={{ alignItems: "center", gap: ui(2) }}>
      <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(16), textAlign: "center" }}>{title}</Text>
      {sub ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), textAlign: "center" }}>{sub}</Text> : null}
    </View>
  );
  const qrImage = (value, size) => (
    <View style={{ padding: ui(12), backgroundColor: "#FFFFFF", borderRadius: ui(16) }}><QRCode value={value} size={ui(size)} /></View>
  );

  return (
    <Screen
      tabletWide
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      backgroundColor={palette.background}
    >
      <Ttl title="QR codes" left={<Circ icon="chevron-back" label="Back" onPress={() => adminBack(navigation)} />} />
      <TwoColumns
        left={<>
          <ChipRow options={qrModes} value={qrMode} onChange={(key) => { setQrMode(key); setCheckInResult(null); setError(""); }} />
          <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{qrModeHint}</Text>

          {qrMode === "checkin" ? (
            <>
              <Mon>Choose a service</Mon>
              {services.length ? (
                <ChipRow
                  options={services.map((service) => ({ key: String(service.id), label: `${service.serviceName || "Service"} \u00b7 ${formatDateLabel(service.serviceDate)}` }))}
                  value={String(selectedServiceId || "")}
                  onChange={(key) => { setSelectedServiceId(key); setCheckInResult(null); }}
                />
              ) : <SunsetEmpty icon="ob-cal" title="No open service" text="Publish an upcoming service first, then make its check-in QR here." />}
              <WideButton label={generating ? "Making the QR\u2026" : "Make check-in QR"} onPress={onGenerateCheckIn} disabled={generating || !selectedServiceId} />
            </>
          ) : loading ? (
            <LoadingCards count={2} />
          ) : (
            <>
              <Mon>Choose a fund</Mon>
              {funds.length ? (
                <ChipRow options={funds.map((f) => ({ key: f.id, label: f.name }))} value={selectedFundId} onChange={setSelectedFundId} />
              ) : <SunsetEmpty icon="ob-coins" title="No active funds" text="Turn on a fund under Money \u203a Funds first." />}
              <SunsetField
                label={qrMode === "terminal" ? "Amount" : "Amount (optional)"}
                value={amount}
                onChangeText={setAmount}
                keyboardType="decimal-pad"
                placeholder="10.00"
              />
              <WideButton
                label={generating ? "Making the QR\u2026" : qrMode === "terminal" ? "Create terminal checkout" : "Make fund QR"}
                onPress={qrMode === "terminal" ? onGenerateTerminal : onGenerate}
                disabled={generating || !selectedFundId}
              />
            </>
          )}

          {checkInResult?.value ? qrCard(<>
            {qrTitle(profile?.churchName || "Church", `${checkInResult?.service?.serviceName || "Service check-in"} \u00b7 ${formatDateLabel(checkInResult?.service?.serviceDate)}`)}
            {qrImage(checkInResult.value, 220)}
            <AltRow actions={[
              { label: "Share poster", onPress: shareLink },
              { label: "Copy link", onPress: () => copyValue("Check-in link", checkInResult.value) },
            ]} />
          </>) : null}

          {terminalResult?.shareUrl ? qrCard(<>
            {qrTitle("Virtual terminal", `One-use Paystack checkout \u00b7 ${selectedFund?.name || "selected fund"} \u00b7 ${money(terminalResult.amount || amount || 0)}`)}
            {qrImage(terminalResult.shareUrl, 200)}
            <SmallButton label="Open checkout" tone="primary" onPress={openTerminalLink} />
            <AltRow actions={[
              { label: "Share link", onPress: shareLink },
              { label: "Copy link", onPress: () => copyValue("Terminal link", terminalResult.shareUrl) },
            ]} />
            <Text numberOfLines={2} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11) }}>{terminalResult.shareUrl}</Text>
          </>) : null}

          {qrValue ? qrCard(<>
            {qrTitle(profile?.churchName || "Church", [selectedFund?.name || "Selected fund", amount ? money(amount) : null].filter(Boolean).join(" \u00b7 "))}
            {qrImage(qrValue, 180)}
            <AltRow actions={[
              { label: "Share link", onPress: shareLink },
              { label: "Copy web link", onPress: () => copyValue("Web link", webLink) },
              { label: "Copy QR data", muted: true, onPress: () => copyValue("QR data", JSON.stringify(qrPayload || {})) },
            ]} />
            {deepLink ? <Text numberOfLines={2} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11) }}>{deepLink}</Text> : null}
          </>) : null}
        </>}
      />
      <ErrorBanner message={error} />
    </Screen>
  );
}

function AdminTransactionsScreen({ navigation }) {
  const { palette, fonts } = useTheme();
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

  const channelOptions = [
    { key: "", label: "All methods" },
    { key: "paystack", label: "Paystack" },
    { key: "cash", label: "Cash" },
  ];
  const fundOptions = [{ key: "", label: "All funds" }, ...funds.map((f) => ({ key: f.id, label: f.name }))];
  const quickOptions = [
    { key: 1, label: "Today" },
    { key: 7, label: "7 days" },
    { key: 30, label: "30 days" },
  ];
  const activeQuick = quickOptions.find((option) => hasQuickRange(option.key))?.key ?? null;
  const detail = selectedTxn ? resolveTransactionPersona(selectedTxn) : null;

  return (
    <Screen
      tabletWide
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      backgroundColor={palette.background}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
    >
      <Ttl
        title="Transactions"
        left={<Circ icon="chevron-back" label="Back" onPress={() => adminBack(navigation)} />}
        right={<Circ icon="share-outline" label="Export CSV" onPress={exporting ? undefined : onExportCsv} />}
      />
      <TwoColumns
        left={<>
          <Youre label="Total received" amount={money(grandTotal)} sub={fromDate || toDate ? `${fromDate || "Start"} to ${toDate || "today"}` : "All time"} />
          <Mon>Paystack reconciliation</Mon>
          <SumRows rows={[
            { label: "Paystack gifts", value: String(reconciliation.paystackCount) },
            { label: "Paystack paid", value: money(reconciliation.paystackPaidAmount) },
            { label: "Pending", value: `${reconciliation.pendingCount} \u00b7 ${money(reconciliation.pendingAmount)}` },
            { label: "Churpay fees", value: money(reconciliation.churpayFees) },
            { label: "Provider fees", value: money(reconciliation.providerFees) },
            { label: "Church net", value: money(reconciliation.churchNet), total: true },
          ]} />
          <Mon>Filter</Mon>
          <ChipRow options={quickOptions} value={activeQuick} onChange={(days) => applyQuickRange(days)} />
          <ChipRow options={channelOptions} value={channel} onChange={setChannel} />
          {funds.length ? <ChipRow options={fundOptions} value={fundId} onChange={setFundId} /> : null}
          <View style={{ flexDirection: "row", gap: ui(8) }}>
            <SunsetField style={{ flex: 1 }} label="From" value={fromDate} onChangeText={setFromDate} placeholder="2026-02-01" />
            <SunsetField style={{ flex: 1 }} label="To" value={toDate} onChangeText={setToDate} placeholder="2026-02-28" />
          </View>
          <SmallButton label="Apply filters" tone="action" onPress={applyFilters} />
          <Mon>Gifts</Mon>
          {loading ? <LoadingCards count={4} /> : null}
          {!loading ? txns.map((row) => {
            const persona = resolveTransactionPersona(row);
            const word = statusWordFor(row?.status || "PAID");
            const who = persona.onBehalf ? `for ${persona.beneficiaryLabel}` : persona.visitor ? `Visitor ${persona.payerLabel}` : persona.payerLabel;
            return (
              <TxRow
                key={row.id}
                icon={fundIconId({ name: row?.fundName, code: row?.fundCode })}
                title={`${row.fundName || row.fundCode || "Fund"} \u00b7 ${money(row.amount)}`}
                meta={[who, String(row.provider || row.channel || "app").toLowerCase(), formatDateTimeLabel(row.createdAt)].filter(Boolean).join(" \u00b7 ")}
                trailing={word.word ? <SunsetStatus kind={word.kind}>{word.word}</SunsetStatus> : null}
                onPress={() => setSelectedTxn(row)}
              />
            );
          }) : null}
          {!loading && txns.length === 0 ? (
            <SunsetEmpty icon="ob-coins" title="No transactions found" text="Nothing matches these filters." actionLabel={fundId ? "Clear fund filter" : undefined} onAction={fundId ? () => setFundId("") : undefined} />
          ) : null}
        </>}
      />
      <ErrorBanner message={error} />

      <Modal visible={!!selectedTxn} animationType="slide" presentationStyle="pageSheet" onRequestClose={closeSelectedTxn}>
        {selectedTxn ? (
          <View style={{ flex: 1, backgroundColor: palette.background }}>
            <ScrollView contentContainerStyle={{ paddingHorizontal: ui(16), paddingTop: ui(14), paddingBottom: ui(28), gap: ui(12) }}>
              <Ttl title={detail?.tag || "Gift"} left={<Circ icon="close" label="Close" onPress={closeSelectedTxn} />} />
              <Youre label={selectedTxn?.fundName || selectedTxn?.fundCode || "Fund"} amount={money(selectedTxn?.amount)} sub={formatDateTimeLabel(selectedTxn?.createdAt)} />
              <SumRows rows={[
                detail?.onBehalf ? { label: "Paid for", value: detail.beneficiaryLabel } : null,
                { label: detail?.onBehalf ? "Payer" : detail?.visitor ? "Visitor" : "Member", value: detail?.payerLabel || "-" },
                { label: "Method", value: String(selectedTxn?.provider || selectedTxn?.channel || "app").toUpperCase() },
                { label: "Status", value: String(selectedTxn?.status || "PAID").toUpperCase() },
                { label: "Reference", value: selectedTxn?.reference || "-" },
              ]} />
              <Mon>Reconciliation</Mon>
              <SumRows rows={[
                { label: "Gross charged", value: money(selectedTxn?.amountGross || selectedTxn?.amount || 0) },
                { label: "Gift", value: money(selectedTxn?.amount || 0) },
                { label: "Churpay fee", value: money(selectedTxn?.platformFeeAmount || 0) },
                { label: "Provider fee", value: money(selectedTxn?.payfastFeeAmount || 0) },
                selectedTxn?.providerPaymentId ? { label: "Provider payment", value: selectedTxn.providerPaymentId } : null,
                selectedTxn?.paymentIntentId ? { label: "Payment intent", value: selectedTxn.paymentIntentId } : null,
                { label: "Church net", value: money(selectedTxn?.churchNetAmount || selectedTxn?.amount || 0), total: true },
              ]} />
              {isCashPending(selectedTxn) ? (
                <>
                  <Mon>Cash approval</Mon>
                  <View style={{ backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(12), paddingHorizontal: ui(14), gap: ui(10) }}>
                    <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>Confirm after counting the cash, or reject it with a note.</Text>
                    <View style={{ flexDirection: "row", gap: ui(8) }}>
                      <SmallButton label={cashActionLoading ? "Confirming\u2026" : "Confirm cash"} tone="primary" onPress={onConfirmCash} disabled={cashActionLoading} />
                      <SmallButton label="Reject" tone="ghost" onPress={onOpenRejectCash} disabled={cashActionLoading} />
                    </View>
                  </View>
                </>
              ) : null}
              <AltRow actions={[{ label: "Copy reference", onPress: () => copyReference(selectedTxn?.reference) }]} />
            </ScrollView>
          </View>
        ) : null}
      </Modal>

      <Modal visible={rejectCashOpen} animationType="slide" presentationStyle="pageSheet" onRequestClose={cashActionLoading ? undefined : closeRejectCash}>
        <View style={{ flex: 1, backgroundColor: palette.background }}>
          <ScrollView keyboardShouldPersistTaps="handled" contentContainerStyle={{ paddingHorizontal: ui(16), paddingTop: ui(14), paddingBottom: ui(28), gap: ui(12) }}>
            <Ttl title="Reject cash" left={<Circ icon="close" label="Close" onPress={cashActionLoading ? undefined : closeRejectCash} />} />
            {rejectCashTxn ? <Youre label={rejectCashTxn?.fundName || rejectCashTxn?.fundCode || "Fund"} amount={money(rejectCashTxn?.amount)} /> : null}
            <SunsetField label="Why is it rejected?" value={rejectCashNote} onChangeText={setRejectCashNote} placeholder="e.g. Amount does not match the counting sheet" multiline minHeight={ui(96)} />
            <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>The member sees this note, so say what to fix.</Text>
            <WideButton label={cashActionLoading ? "Rejecting\u2026" : "Reject cash"} tone="action" onPress={onRejectCash} disabled={cashActionLoading} />
            <AltRow actions={[{ label: "Cancel", muted: true, onPress: cashActionLoading ? undefined : closeRejectCash }]} />
          </ScrollView>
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
  const { palette, spacing, typography, scheme } = useTheme();
  const { token, profile, booting, logout } = useContext(AuthContext);
  const sessionToken = token || getToken();
  // The church's illustration palette from Admin › Branding. The member record carries no church details, so it is
  // read from /auth/church/me once a church member is signed in; Soweto sunset until then and for everyone else.
  const [churchPalette, setChurchPalette] = useState("soweto-sunset");
  const paletteChurchId = profile?.organizationId || profile?.churchId || null;
  useEffect(() => {
    let cancelled = false;
    if (!token || !paletteChurchId) {
      setChurchPalette("soweto-sunset");
      return undefined;
    }
    getMyChurchProfile()
      .then((res) => {
        const next = res?.church?.illustrationPalette || res?.organization?.illustrationPalette || "soweto-sunset";
        if (!cancelled) setChurchPalette(next);
      })
      .catch(() => {});
    return () => {
      cancelled = true;
    };
  }, [token, paletteChurchId]);
  const navigationRef = useRef(null);
  const pendingGiveLinkRef = useRef(null);
  const pendingProjectLinkRef = useRef(null);
  const pendingCheckInLinkRef = useRef(null);
  const pendingEventLinkRef = useRef(null);
  const pendingEventTicketLinkRef = useRef(null);
  const pendingPaymentLinkRef = useRef(null);
  const handledNotificationResponseRef = useRef("");
  const inactivityTimerRef = useRef(null);
  const inactivityWarningTimerRef = useRef(null);
  const lastActivityRef = useRef(Date.now());
  const backgroundAtRef = useRef(null);
  const autoLogoutInProgressRef = useRef(false);
  const appStateRef = useRef(AppState.currentState || "active");
  const inactivityWatchdogRef = useRef(null);
  const [inactivityMessage, setInactivityMessage] = useState(null);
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
  // A staff session can see the whole church's money, so it stays tight. A member is looking at their own
  // giving history and their family — signing them out after ten minutes punished them for being
  // interrupted, which on a phone is most of the time. Kiosk sessions are exempt from idle logout entirely.
  const IDLE_TIMEOUT_MINUTES = isPrivilegedSession ? 15 : 45;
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
    const iosJoinCode = joinCode || getProfileJoinCode(profile);

    if (USE_HOSTED_GIVING_IN_APP) {
      if (!iosJoinCode) return false;
      const publicGivingUrl = buildPublicGivingUrl({ joinCode: iosJoinCode, fundCode, amount });
      if (!publicGivingUrl) return false;
      void openExternalDonationCheckout(publicGivingUrl).catch(() => {});
      return true;
    }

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
  }, [kioskSession, profile, profile?.organizationId || profile?.churchId, sessionToken]);

  const applyProjectLink = useCallback((payload) => {
    if (!payload || !navigationRef.current) return false;
    if (kioskSession) return false;

    const joinCode = payload.joinCode ? String(payload.joinCode).trim().toUpperCase() : "";
    const fundCode = payload.fundCode ? String(payload.fundCode).trim() : "";
    const projectValue = payload.projectSlug || payload.projectId || payload.project;
    const projectSlug = projectValue ? String(projectValue).trim() : "";
    const amount = payload.amount;

    if (!projectSlug) return false;

    if (USE_HOSTED_GIVING_IN_APP && joinCode) {
      const publicGivingUrl = buildPublicGivingUrl({
        joinCode,
        fundCode,
        amount,
        project: projectSlug,
      });
      if (!publicGivingUrl) return false;
      void openExternalDonationCheckout(publicGivingUrl).catch(() => {});
      return true;
    }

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
    const churchId = String(payload.churchId || payload.organizationId || "").trim();
    const campusId = String(payload.campusId || "").trim();
    const normalizedAction = normalizeServiceNotificationAction(payload.openAction || payload.action || "checkin");
    const normalizedMethod = normalizeUpperToken(payload.checkInMethod || payload.method || "");
    const checkInMethod = normalizedAction === "checkin" && normalizedMethod === "QR" ? "QR" : undefined;
    const hasServiceId = UUID_REGEX.test(serviceId);
    const hasChurchContext = UUID_REGEX.test(churchId) || UUID_REGEX.test(campusId);
    if (!hasServiceId && (!hasChurchContext || normalizedAction !== "checkin")) return false;

    if (!sessionToken) {
      pendingCheckInLinkRef.current = {
        serviceId: hasServiceId ? serviceId : "",
        churchId: UUID_REGEX.test(churchId) ? churchId : "",
        campusId: UUID_REGEX.test(campusId) ? campusId : "",
        openAction: normalizedAction,
        checkInMethod,
      };
      navigationRef.current.navigate("Login");
      return true;
    }

    if (!(profile?.organizationId || profile?.churchId)) {
      pendingCheckInLinkRef.current = {
        serviceId: hasServiceId ? serviceId : "",
        churchId: UUID_REGEX.test(churchId) ? churchId : "",
        campusId: UUID_REGEX.test(campusId) ? campusId : "",
        openAction: normalizedAction,
        checkInMethod,
      };
      navigationRef.current.navigate("JoinChurch", { mode: "join" });
      return true;
    }

    pendingCheckInLinkRef.current = null;
    navigationRef.current.navigate("ChurchLife", {
      openAction: normalizedAction,
      serviceId: hasServiceId ? serviceId : undefined,
      churchId: UUID_REGEX.test(churchId) ? churchId : undefined,
      campusId: UUID_REGEX.test(campusId) ? campusId : undefined,
      source: normalizedAction === "apologies" ? "service_apology_link" : checkInMethod === "QR" ? "service_qr_checkin_link" : "service_checkin_link",
      checkInMethod,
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

  const applyPaymentCallbackLink = useCallback((payload) => {
    if (!payload) return false;

    const paymentIntentId = String(payload.paymentIntentId || "").trim();
    const mPaymentId = String(payload.mPaymentId || "").trim();
    const provider = String(payload.provider || "paystack").trim().toLowerCase() || "paystack";
    const isCancel = payload.isCancel === true;

    if (!sessionToken || !navigationRef.current) {
      pendingPaymentLinkRef.current = { paymentIntentId, mPaymentId, provider, isCancel };
      if (sessionToken && !navigationRef.current) {
        setTimeout(() => applyPaymentCallbackLink({ paymentIntentId, mPaymentId, provider, isCancel }), 250);
      }
      return true;
    }

    pendingPaymentLinkRef.current = null;

    if (isCancel) {
      navigationRef.current.navigate("Give");
      return true;
    }

    if (!paymentIntentId) return false;

    navigationRef.current.navigate("Pending", {
      intent: {
        paymentIntentId,
        mPaymentId: mPaymentId || null,
        provider,
      },
    });
    return true;
  }, [sessionToken]);

  useEffect(() => {
    if (!sessionToken) return;
    if (!pendingPaymentLinkRef.current) return;
    const payload = pendingPaymentLinkRef.current;
    const timer = setTimeout(() => {
      applyPaymentCallbackLink(payload);
    }, 0);
    return () => clearTimeout(timer);
  }, [applyPaymentCallbackLink, sessionToken, navKey]);

  const handleIncomingUrl = useCallback((url) => {
    if (!url) return;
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
      const paymentIntentId = parsed.searchParams.get("pi");
      const mPaymentId = parsed.searchParams.get("mp");
      const provider = "paystack";
      const isCancel = path.endsWith("/cancel") || path === "/cancel";
      applyPaymentCallbackLink({ paymentIntentId, mPaymentId, provider, isCancel });
      return;
    }

    const isCustomEventLink = isChurpayAppProtocol(proto) && (host === "event-register" || host === "event" || host === "events");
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
      isChurpayAppProtocol(proto) && (host === "event-ticket" || host === "eventticket" || host === "ticket");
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

    if (isChurpayAppProtocol(proto) && host === "household") {
      // "Sipho added you to the Dlamini household" push → straight to the Household screen once signed in
      if (navigationRef.current?.navigate) {
        setTimeout(() => navigationRef.current?.navigate("Household"), 50);
      }
      return;
    }

    const isCustomCheckInLink = isChurpayAppProtocol(proto) && (host === "checkin" || host === "check-in");
    const isUniversalCheckInLink =
      proto === "https:" &&
      APP_EVENT_DEEP_LINK_HOSTS.has(host) &&
      (
        path === "/checkin" ||
        path === "/check-in" ||
        path === "/check-in.html" ||
        path === "/church-life/check-in" ||
        path === "/church-life/check-in.html" ||
        path === "/public/church-life/check-in" ||
        path === "/public/check-in.html"
      );
    const checkInServiceId = String(parsed.searchParams.get("serviceId") || parsed.searchParams.get("service") || "").trim();
    const checkInChurchId = String(parsed.searchParams.get("churchId") || parsed.searchParams.get("organizationId") || "").trim();
    const checkInCampusId = String(parsed.searchParams.get("campusId") || "").trim();
    if (
      (isCustomCheckInLink || isUniversalCheckInLink) &&
      (UUID_REGEX.test(checkInServiceId) || UUID_REGEX.test(checkInChurchId) || UUID_REGEX.test(checkInCampusId))
    ) {
      const checkInAction = String(parsed.searchParams.get("openAction") || parsed.searchParams.get("action") || "checkin").trim().toLowerCase();
      const checkInMethod = normalizeUpperToken(parsed.searchParams.get("checkInMethod") || parsed.searchParams.get("method") || "");
      if (normalizeServiceNotificationAction(checkInAction) === "rsvp") {
        if (navigationRef.current?.navigate) {
          setTimeout(() => navigationRef.current?.navigate("Calendar", { serviceId: checkInServiceId, fromReminder: true }), 50);
        }
        return;
      }
      applyServiceActionLink({
        serviceId: checkInServiceId,
        churchId: checkInChurchId,
        campusId: checkInCampusId,
        openAction: checkInAction,
        checkInMethod,
      });
      return;
    }

    const isCustomGiveLink = isChurpayAppProtocol(proto) && host === "give";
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
  }, [applyEventLink, applyEventTicketLink, applyGiveLink, applyPaymentCallbackLink, applyProjectLink, applyServiceActionLink]);

  // iPhone: how Paystack's page opens (Safari's sheet, or the Safari app) is the server's choice. Read at start and whenever
  // the app comes back to the front, so a change on the server reaches phones without a new build.
  useEffect(() => {
    if (!usesPaymentSheet) return undefined;
    loadCheckoutPresentation();
    const sub = AppState.addEventListener("change", (state) => {
      if (state === "active") loadCheckoutPresentation();
    });
    return () => sub.remove();
  }, []);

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
      // calendar activity reminders (prayer and fasting, meetings, outreach) have no service: open the calendar
      if (String(payload?.kind || "").trim().toLowerCase() === "calendar_activity_reminder") {
        const calendarKey = `${requestId}:calendar`;
        if (handledNotificationResponseRef.current === calendarKey) return true;
        handledNotificationResponseRef.current = calendarKey;
        setTimeout(() => {
          try {
            navigationRef.current?.navigate("Calendar");
          } catch (_err) {}
        }, 350);
        return true;
      }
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

  const handleAutoLogout = useCallback(async () => {
    if (!token || autoLogoutInProgressRef.current) return;
    if (__DEV__) console.log("[idle] auto logout", { sinceActivityMs: Date.now() - lastActivityRef.current, backgroundAt: backgroundAtRef.current });
    autoLogoutInProgressRef.current = true;
    clearInactivityTimer();
    clearInactivityWarningTimer();
    try {
      await logout();
      try {
        await AsyncStorage.setItem("churpay.session.ended", JSON.stringify({ minutes: IDLE_TIMEOUT_MINUTES, at: Date.now() }));
      } catch (_flagErr) {}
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
    lastActivityRef.current = Date.now();
    scheduleInactivityTimer();
  }, [scheduleInactivityTimer, token]);

  useEffect(() => {
    if (!token) {
      backgroundAtRef.current = null;
      appStateRef.current = AppState.currentState || "active";
      setInactivityMessage(null);
      clearInactivityTimer();
      clearInactivityWarningTimer();
      clearInactivityWatchdog();
      return undefined;
    }

    recordActivity();
    clearInactivityWatchdog();
    inactivityWatchdogRef.current = setInterval(() => {
      if (!token) return;
      if (appStateRef.current !== "active") return;
      const elapsed = Date.now() - lastActivityRef.current;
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
        return;
      }

      if (nextState === "background" || nextState === "inactive") {
        backgroundAtRef.current = Date.now();
        clearInactivityTimer();
        clearInactivityWarningTimer();
      }
    });

    return () => {
      subscription.remove();
      clearInactivityTimer();
      clearInactivityWarningTimer();
      clearInactivityWatchdog();
    };
  }, [
    clearInactivityTimer,
    clearInactivityWarningTimer,
    clearInactivityWatchdog,
    handleAutoLogout,
    kioskSession,
    recordActivity,
    token,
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
      <I18nProvider>
      {/* The church's Branding choice (Admin › Branding in the portal) colours every illustration once a member is
          signed in; Soweto sunset stays the default. Only the sign-in screen used it before. */}
      <IllustrationProvider palette={churchPalette}>
      <NavigationContainer ref={navigationRef} key={navKey} theme={navTheme}>
        <Stack.Navigator initialRouteName={initialRoute} screenOptions={{ headerShown: false, gestureEnabled: true, fullScreenGestureEnabled: true }}>
          <Stack.Screen name="Welcome" component={WelcomeScreen} />
          <Stack.Screen name="Login" component={LoginHomeScreen} />
          <Stack.Screen name="LoginForm" component={LoginScreen} />
          <Stack.Screen name="GuestGive" component={GuestGiveScreen} />
          <Stack.Screen name="GuestDetails" component={GuestDetailsScreen} />
          <Stack.Screen name="GuestSuccess" component={GuestSuccessScreen} />
          <Stack.Screen name="Scan" component={ScanScreen} />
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
          <Stack.Screen name="EventHousehold" component={EventHouseholdScreen} />
          <Stack.Screen name="GroupWorkspace" component={GroupWorkspaceScreen} />
          <Stack.Screen name="ChildSafety" component={ChildSafetyScreen} />
          <Stack.Screen name="Household" component={HouseholdScreen} />
          <Stack.Screen name="Calendar" component={CalendarScreen} />
          <Stack.Screen name="HelpNeeded" component={HelpNeededScreen} />
          <Stack.Screen name="ServingSchedule" component={ServingScheduleScreen} />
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
          <Stack.Screen name="ServiceComposerScreen" component={ServiceComposerScreen} options={{ headerShown: false }} />
          <Stack.Screen name="PastorFinance" component={PastorFinanceScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="PastorCare" component={PastorCareScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="PastorComms" component={PastorCommsScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="PastorMore" component={PastorMoreScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="PastorVolunteers" component={PastorVolunteersScreen} options={{ headerShown: false }} />
          <Stack.Screen name="PastorDiary" component={PastorDiaryScreen} options={{ headerShown: false }} />
          <Stack.Screen name="BroadcastComposerScreen" component={BroadcastComposerScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="CareDetailScreen" component={CareDetailScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="AdminWorkspace" component={AdminWorkspaceScreen} options={{ headerShown: false, animation: "fade" }} />
          <Stack.Screen name="AdminChurch" component={AdminChurchScreen} />
          <Stack.Screen name="AdminFunds" component={AdminFundsScreen} />
          <Stack.Screen name="AdminCheckIns" component={AdminCheckInsScreen} />
          <Stack.Screen name="AdminQr" component={AdminQrScreen} />
          <Stack.Screen name="AdminTransactions" component={AdminTransactionsScreen} />
        </Stack.Navigator>
      </NavigationContainer>
      </IllustrationProvider>
      </I18nProvider>

      <Modal
        transparent
        animationType="fade"
        visible={!kioskSession && !!inactivityMessage && inactivityMessage?.type !== "expired"}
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

    </View>
  );
}

class AppErrorBoundary extends React.Component {
  constructor(props) {
    super(props);
    this.state = { hasError: false, message: "" };
  }

  static getDerivedStateFromError(error) {
    return {
      hasError: true,
      message: String(error?.message || "Something went wrong."),
    };
  }

  componentDidCatch(error, info) {
    console.error("[app-error-boundary]", error, info);
  }

  render() {
    if (!this.state.hasError) return this.props.children;
    return (
      <GestureHandlerRootView style={{ flex: 1 }}>
        <SafeAreaProvider>
          <View
            style={{
              flex: 1,
              backgroundColor: "#050505",
              justifyContent: "center",
              padding: 28,
              gap: 18,
            }}
          >
            <BrandMark size={56} />
            <RNText style={{ color: "#ffffff", fontSize: 28, fontFamily: Brand.fonts.display, fontWeight: "800" }}>
              Churpay needs a quick refresh
            </RNText>
            <RNText style={{ color: "#a3a3a3", fontSize: 15, lineHeight: 22, fontFamily: Brand.fonts.body }}>
              We caught the error before the app could white-screen. Your data is safe.
            </RNText>
            {this.state.message ? (
              <RNText style={{ color: "#ef4444", fontSize: 13, lineHeight: 20, fontFamily: Brand.fonts.body }}>
                {this.state.message}
              </RNText>
            ) : null}
            <Pressable
              onPress={() => {
                this.setState({ hasError: false, message: "" });
              }}
              style={{
                minHeight: 54,
                borderRadius: 999,
                alignItems: "center",
                justifyContent: "center",
                backgroundColor: Brand.colors.dark.primary,
                paddingHorizontal: 22,
              }}
            >
              <RNText style={{ color: "#ffffff", fontWeight: "800", fontFamily: Brand.fonts.body }}>Try again</RNText>
            </Pressable>
          </View>
        </SafeAreaProvider>
      </GestureHandlerRootView>
    );
  }
}

export default function App() {
  if (__DEV__) console.log("[boot] App render");

  // Folding phones: re-render everything when the window changes size, so ui() sizes follow a fold or unfold.
  useLayoutWidth();

  const [fontsLoaded] = useFonts({
    Figtree_300Light,
    Figtree_400Regular,
    Figtree_400Regular_Italic,
    Figtree_500Medium,
    Figtree_600SemiBold,
    Figtree_700Bold,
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
    <AppErrorBoundary>
      <GestureHandlerRootView style={{ flex: 1 }}>
        {/* the root view's own width is the app's window width: see scale.js */}
        <View style={{ flex: 1 }} onLayout={(event) => setMeasuredWindowWidth(event.nativeEvent.layout.width, event.nativeEvent.layout.height)}>
          <SafeAreaProvider>
            <AuthProvider>
              <RootNavigator />
            </AuthProvider>
          </SafeAreaProvider>
        </View>
      </GestureHandlerRootView>
    </AppErrorBoundary>
  );
}
