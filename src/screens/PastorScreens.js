import React, { useState, useEffect, useMemo, useCallback, useContext } from "react";
import {
  View,
  Text as RNText,
  Pressable,
  ScrollView,
  FlatList,
  Switch,
  RefreshControl,
  useWindowDimensions,
  Alert,
  StyleSheet,
} from "react-native";
import AsyncStorage from "@react-native-async-storage/async-storage";
import { Ionicons } from "@expo/vector-icons";
import Svg, { Path, Circle, Rect, Text as SvgText, G, Line } from "react-native-svg";
import { useTheme } from "../components/ui/theme";
import { Screen } from "../components/ui/Screen";
import { Card } from "../components/ui/Card";
import { PrimaryButton } from "../components/ui/PrimaryButton";
import { TextField } from "../components/ui/TextField";
import { AuthContext } from "../context/AuthContext";
import {
  getPastorOverview,
  getPastorFinanceOverview,
  listAdminExpenses,
  createAdminExpense,
  listAdminChurchLifeServices,
  listChurchLifeVolunteerSchedules,
  listAdminChurchLifeFollowups,
  updateAdminChurchLifeFollowup,
  listAdminChurchLifePrayerRequests,
  replyAdminChurchLifePrayerRequest,
  listAdminChurchLifeApologies,
  acknowledgeAdminChurchLifeApology,
  listAdminChurchLifeBroadcasts,
  listAdminChurchLifeBroadcastAudiences,
  listAdminChurchLifeBroadcastTemplates,
  createAdminChurchLifeService,
  createAdminChurchLifeBroadcast,
  closePrayerRequest,
  getToken,
} from "../api";

// ---------------------------------------------------------------------------
// Inlined dependency stubs
// ---------------------------------------------------------------------------
const firstNameFromFullName = (name) =>
  String(name || "")
    .trim()
    .split(/\s+/)[0] || "";

const getProfilePhotoInitials = (profile) => {
  const name = String(profile?.fullName || profile?.name || "").trim();
  const parts = name.split(/\s+/).filter(Boolean);
  return parts.length >= 2
    ? (parts[0][0] + parts[parts.length - 1][0]).toUpperCase()
    : name.slice(0, 2).toUpperCase() || "?";
};

const formatDateLabel = (d) => {
  try {
    return new Date(d).toLocaleDateString("en-ZA", { weekday: "short", month: "short", day: "numeric" });
  } catch {
    return String(d || "");
  }
};

const normalizeStaffRole = (r) => {
  const key = String(r || "")
    .toLowerCase()
    .trim();
  if (key === "accountant") return "finance";
  if (["kids", "kids_church", "children", "children_team"].includes(key)) return "kids_team";
  if (["connect_leader", "group_leader"].includes(key)) return "connect_group_leader";
  if (key === "communications") return "comms";
  return key;
};
const isAdminRole = (r) => ["admin", "super"].includes(normalizeStaffRole(r));
const hasChurchMembership = (p) => !!(p?.churchId || p?.organizationId);
const normalizeAccountType = (value) => {
  const key = String(value || "")
    .trim()
    .toUpperCase();
  if (!key) return "";
  if (key === "DEVICE" || key === "PERSONAL") return key;
  return "";
};
const isKioskMode = (profile) => {
  if (!profile) return false;
  if (profile?.capabilities?.kioskMode) return true;
  return normalizeAccountType(profile?.accountType || profile?.account_type) === "DEVICE";
};
const isStaffRole = (role, profile) => {
  const key = normalizeStaffRole(role);
  if (!key) return false;
  if (["volunteer", "usher", "teacher"].includes(key)) return isKioskMode(profile);
  return ["admin", "super", "finance", "pastor", "kids_team", "connect_group_leader", "comms", "prayer_team_lead"].includes(key);
};

// ---------------------------------------------------------------------------
// Pastor helpers (verbatim from App.js)
// ---------------------------------------------------------------------------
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
  const luminance = 0.2126 * transform(channels.r) + 0.7152 * transform(channels.g) + 0.0722 * transform(channels.b);
  return luminance < 0.45;
};
const isPastorAppRole = (profile) => {
  const key = normalizeStaffRole(profile?.role);
  return isStaffRole(profile?.role, profile) && key !== "admin" && key !== "super";
};
const getPastorGreeting = () => {
  const hour = new Date().getHours();
  if (hour < 12) return "Good morning";
  if (hour < 18) return "Good afternoon";
  return "Good evening";
};
const getPastorFirstName = (profile) =>
  firstNameFromFullName(profile?.fullName || profile?.name || "Pastor") || "Pastor";
const getPastorAvatarInitials = (profile) => getProfilePhotoInitials(profile) || "P";
const readPastorScreenData = async (reader, fallback) => {
  try {
    return await reader();
  } catch (err) {
    const statusCode = Number(err?.status || 0);
    if (statusCode === 404) return fallback;
    throw err;
  }
};
const formatPastorServiceDateTime = (row) => {
  const parts = [];
  if (row?.serviceDate) parts.push(formatDateLabel(row.serviceDate));
  if (row?.startTime) parts.push(String(row.startTime).trim());
  return parts.filter(Boolean).join(" · ");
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
const resolveStaffHomeRoute = (profile) => {
  if (!hasChurchMembership(profile)) return isAdminRole(profile?.role) ? "AdminChurch" : "JoinChurch";
  const key = normalizeStaffRole(profile?.role);
  if (key !== "admin" && key !== "super") return "PastorHome";
  return "AdminCheckIns";
};

// ---------------------------------------------------------------------------
// Shared helpers used in pastor screen render code
// ---------------------------------------------------------------------------
const CHURCH_LIFE_PRAYER_URGENT_CATEGORIES = new Set(["MENTAL_HEALTH", "ADDICTION", "GRIEF", "HEALTH"]);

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

const excerptText = (value, max = 80) => {
  const normalized = String(value || "")
    .trim()
    .replace(/\s+/g, " ");
  if (!normalized) return "";
  if (normalized.length <= max) return normalized;
  return `${normalized.slice(0, Math.max(0, max - 1)).trim()}…`;
};

const resolveBroadcastTemplateBody = (template) =>
  String(template?.body || template?.message || template?.content || template?.text || "").trim();

const resolveBroadcastTemplateTitle = (template) =>
  String(template?.title || template?.subject || template?.name || "").trim();

const resolveBroadcastChannel = (row) => {
  const raw = [row?.channel, row?.deliveryChannel, row?.deliveryMethod, row?.medium, row?.segmentKey, row?.audience]
    .map((value) =>
      String(value || "")
        .trim()
        .toLowerCase()
    )
    .filter(Boolean)
    .join(" ");
  return raw.includes("whatsapp") ? "whatsapp" : "push";
};

const averagePastorTrendValue = (rows, key) => {
  const list = Array.isArray(rows) ? rows : [];
  if (!list.length) return 0;
  const total = list.reduce((sum, row) => sum + Number(row?.[key] || 0), 0);
  return Math.round(total / list.length);
};

const pickPastorMetricNumber = (row, keys) => {
  for (const key of keys) {
    const value = Number(row?.[key]);
    if (Number.isFinite(value) && value > 0) return value;
  }
  return 0;
};

const PASTOR_ATTENDANCE_KEYS = ["attendanceTotal", "totalAttendance", "totalCheckInsCount", "checkInsCount", "attendanceCount"];
const PASTOR_VISITOR_KEYS = ["firstTimeGuests", "firstTimeVisitors", "firstTimeVisitorsCount", "visitorsCount", "visitorCount"];
const PASTOR_CONVERT_KEYS = [
  "careResponses",
  "apologiesCount",
  "newConverts",
  "newConvertsCount",
  "convertsCount",
  "salvations",
  "salvationCount",
];

const serviceDateTime = (service) => {
  const raw = service?.serviceDate || service?.startsAt || service?.createdAt;
  const date = raw ? new Date(raw) : null;
  return date && Number.isFinite(date.getTime()) ? date.getTime() : NaN;
};

const summarizePastorServices = (services, todayIso) => {
  const today = new Date(`${todayIso}T23:59:59`).getTime();
  const thirtyDaysAgo = today - 30 * 24 * 60 * 60 * 1000;
  const pastRows = (Array.isArray(services) ? services : [])
    .map((service) => ({ service, time: serviceDateTime(service) }))
    .filter((item) => Number.isFinite(item.time) && item.time <= today)
    .sort((a, b) => b.time - a.time);
  const lastService = pastRows[0]?.service || null;
  const last30 = pastRows.filter((item) => item.time >= thirtyDaysAgo).map((item) => item.service);
  const sum = (list, keys) => list.reduce((total, row) => total + pickPastorMetricNumber(row, keys), 0);
  return {
    lastService,
    lastServiceName: lastService?.serviceName || "Last service",
    lastServiceDate: lastService?.serviceDate || lastService?.startsAt || null,
    lastAttendance: pickPastorMetricNumber(lastService, PASTOR_ATTENDANCE_KEYS),
    lastVisitors: pickPastorMetricNumber(lastService, PASTOR_VISITOR_KEYS),
    lastConverts: pickPastorMetricNumber(lastService, PASTOR_CONVERT_KEYS),
    days30Attendance: sum(last30, PASTOR_ATTENDANCE_KEYS),
    days30Visitors: sum(last30, PASTOR_VISITOR_KEYS),
    days30Converts: sum(last30, PASTOR_CONVERT_KEYS),
  };
};

// ---------------------------------------------------------------------------
// PASTOR_TABS / storage key
// ---------------------------------------------------------------------------
const PASTOR_TABS = [
  { key: "home", label: "Home", screen: "PastorHome", icon: "home-outline", iconActive: "home" },
  { key: "services", label: "Services", screen: "PastorServices", icon: "calendar-outline", iconActive: "calendar" },
  { key: "finance", label: "Finance", screen: "PastorFinance", icon: "bar-chart-outline", iconActive: "bar-chart" },
  { key: "care", label: "Care", screen: "PastorCare", icon: "heart-outline", iconActive: "heart" },
  { key: "comms", label: "Comms", screen: "PastorComms", icon: "mail-outline", iconActive: "mail" },
  { key: "more", label: "More", screen: "PastorMore", icon: "ellipsis-horizontal", iconActive: "ellipsis-horizontal" },
];
const PASTOR_PRIVACY_MODE_STORAGE_KEY = "churpay.pastor.privacyMode";

// ---------------------------------------------------------------------------
// usePastorScreenAccess hook
// ---------------------------------------------------------------------------
const usePastorScreenAccess = (navigation) => {
  const { profile, token, booting } = useContext(AuthContext);
  const sessionToken = token || getToken();

  useEffect(() => {
    if (booting) return;
    if (!sessionToken) {
      navigation.replace("Login");
      return;
    }
    if (profile && !isPastorAppRole(profile)) {
      navigation.replace(resolveStaffHomeRoute(profile));
    }
  }, [booting, navigation, profile, sessionToken]);

  return {
    profile,
    booting,
    sessionToken,
    ready: !!sessionToken && !!profile && isPastorAppRole(profile),
  };
};

// ---------------------------------------------------------------------------
// UI components
// ---------------------------------------------------------------------------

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
          <Path
            d="M18 16H6l1.3-1.7A3.2 3.2 0 0 0 8 12.38V10a4 4 0 1 1 8 0v2.38c0 .7.23 1.39.7 1.92L18 16Z"
            stroke={color}
            strokeWidth={1.85}
            strokeLinejoin="round"
          />
          <Path d="M12 4.2v1" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "PastorServices":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Path
            d="M4.5 8A2.5 2.5 0 0 1 7 5.5h10A2.5 2.5 0 0 1 19.5 8v10A2.5 2.5 0 0 1 17 20.5H7A2.5 2.5 0 0 1 4.5 18Z"
            stroke={color}
            strokeWidth={1.85}
            strokeLinejoin="round"
          />
          <Path d="M8 3.5v4M16 3.5v4M4.5 10.5h15" stroke={color} strokeWidth={1.85} strokeLinecap="round" />
        </Svg>
      );
    case "PastorCare":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Path
            d="M12 20.5S3.5 15 3.5 8.5A4.5 4.5 0 0 1 12 6.27a4.5 4.5 0 0 1 8.5 2.23c0 6.5-8.5 12-8.5 12Z"
            stroke={color}
            strokeWidth={1.85}
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        </Svg>
      );
    case "PastorComms":
      return (
        <Svg width={18} height={18} viewBox="0 0 24 24" fill="none">
          <Path
            d="M3.5 6.5h17A1.5 1.5 0 0 1 22 8v9a1.5 1.5 0 0 1-1.5 1.5h-17A1.5 1.5 0 0 1 2 17V8a1.5 1.5 0 0 1 1.5-1.5Z"
            stroke={color}
            strokeWidth={1.85}
            strokeLinejoin="round"
          />
          <Path
            d="M2 8.5l10 6.5 10-6.5"
            stroke={color}
            strokeWidth={1.85}
            strokeLinecap="round"
            strokeLinejoin="round"
          />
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
          <Path
            d="M18 21v-1.5A4.5 4.5 0 0 0 13.5 15h-3A4.5 4.5 0 0 0 6 19.5V21"
            stroke={color}
            strokeWidth={1.85}
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        </Svg>
      );
  }
};

const ChoicePillRow = ({
  options = [],
  value,
  onChange,
  mapLabel = (option) => option.label || option.value || String(option),
  activeFillColor,
  activeTextColor,
  activeBorderColor,
  inactiveFillColor,
  inactiveTextColor,
  inactiveBorderColor,
}) => {
  const { spacing, palette, typography, fonts, radius } = useTheme();
  return (
    <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.sm }}>
      {options.map((option, index) => {
        const rawValue =
          typeof option === "string" ? option : (option?.value ?? option?.key ?? option?.label ?? `option-${index}`);
        const selected = String(value || "") === String(rawValue || "");
        const selectedFill = activeFillColor || palette.text;
        const selectedText = activeTextColor || palette.background;
        const idleFill = inactiveFillColor || palette.focus;
        const idleText = inactiveTextColor || palette.text;
        return (
          <Pressable
            key={String(rawValue)}
            onPress={() => onChange(rawValue)}
            style={({ pressed }) => ({
              minHeight: 36,
              paddingVertical: spacing.sm,
              paddingHorizontal: spacing.md,
              borderRadius: radius.pill,
              borderWidth: 1,
              borderColor: selected ? activeBorderColor || selectedFill : inactiveBorderColor || idleFill,
              backgroundColor: selected ? selectedFill : idleFill,
              justifyContent: "center",
              opacity: pressed ? 0.88 : 1,
            })}
          >
            <RNText
              style={{
                color: selected ? selectedText : idleText,
                fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                fontSize: typography.small,
              }}
            >
              {mapLabel(option)}
            </RNText>
          </Pressable>
        );
      })}
    </ScrollView>
  );
};

const StatusChip = ({ label, active = true, tone }) => {
  const { palette, spacing, typography, fonts } = useTheme();
  const toneKey = tone || (active ? "success" : "warning");
  const toneColor =
    toneKey === "danger"
      ? palette.danger || "#EF4444"
      : toneKey === "warning"
        ? "#E89C1D"
        : toneKey === "neutral"
          ? palette.muted
          : palette.success || "#22C55E";
  return (
    <View
      style={{
        paddingVertical: 4,
        paddingHorizontal: spacing.md,
        borderRadius: 999,
        backgroundColor: withAlpha(toneColor, 0.14),
        borderWidth: 1,
        borderColor: toneColor,
      }}
    >
      <RNText
        style={{
          color: toneColor,
          fontSize: typography.small - 1,
          fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
        }}
      >
        {label}
      </RNText>
    </View>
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
      <RNText style={{ color: palette.danger, fontFamily: fonts.bodyMedium || fonts.body, fontSize: typography.small }}>
        Please check this
      </RNText>
      <RNText style={{ color: palette.danger, fontFamily: fonts.body, fontSize: typography.small }}>{message}</RNText>
    </Card>
  );
};

const Body = ({ children, muted }) => {
  const { palette, typography } = useTheme();
  return (
    <RNText style={{ lineHeight: 22, color: muted ? palette.muted : palette.text, fontSize: typography.body }}>
      {children}
    </RNText>
  );
};

// RoleActionRow — used in PastorCareScreen
const RoleActionRow = ({ actions = [] }) => {
  const { spacing, palette, radius, typography, fonts } = useTheme();
  return (
    <View style={{ flexDirection: "row", gap: spacing.sm }}>
      {actions.map((action, index) => (
        <Pressable
          key={action.label}
          onPress={action.disabled ? undefined : action.onPress}
          disabled={!!action.disabled}
          style={({ pressed }) => ({
            flex: 1,
            minHeight: 42,
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "center",
            borderWidth: 1,
            borderColor: index === 0 ? palette.primary : palette.border,
            borderRadius: radius.pill,
            paddingVertical: spacing.sm,
            paddingHorizontal: spacing.md,
            backgroundColor: index === 0 ? palette.primary : palette.focus,
            opacity: action.disabled ? 0.45 : pressed ? 0.88 : 1,
          })}
        >
          <RNText
            style={{
              color: index === 0 ? palette.onPrimary || palette.background : palette.text,
              fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
              fontSize: typography.small,
            }}
            numberOfLines={1}
          >
            {action.label}
          </RNText>
        </Pressable>
      ))}
    </View>
  );
};

// TopHeroHeader — used in ServiceComposerScreen, BroadcastComposerScreen, CareDetailScreen
const TopHeroHeader = ({ title, subtitle, churchName, badge, actions = [] }) => {
  const { palette, spacing, typography, radius, fonts } = useTheme();
  const { width: viewportWidth } = useWindowDimensions();
  const compact = viewportWidth < 380;
  const backgroundColor = palette.card;
  const borderColor = palette.border;
  const badgeBackground = palette.elevated || palette.card;
  const badgeColor = palette.primary;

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
          backgroundColor: withAlpha(palette.primary, 0.12),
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
          backgroundColor: withAlpha(palette.primary, 0.06),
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
            <RNText
              style={{
                color: badgeColor,
                fontSize: typography.small - 1,
                fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                letterSpacing: 0.2,
              }}
            >
              {badge}
            </RNText>
          </View>
        ) : null}
        <RNText
          style={{
            color: palette.text,
            fontSize: compact ? typography.h1 - 1 : typography.h1,
            fontFamily: fonts.display,
            letterSpacing: -0.66,
            lineHeight: Math.round((compact ? typography.h1 - 1 : typography.h1) * 1.15),
          }}
        >
          {title}
        </RNText>
        {subtitle ? (
          <RNText style={{ color: palette.muted, fontSize: typography.body, lineHeight: 20, fontFamily: fonts.body }}>
            {subtitle}
          </RNText>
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
            backgroundColor: withAlpha(palette.text, 0.06),
          }}
        >
          <RNText
            style={{
              color: palette.primary,
              fontSize: typography.small,
              fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
            }}
          >
            {churchName}
          </RNText>
        </View>
      ) : null}

      {actions.length ? (
        <ScrollView
          horizontal
          showsHorizontalScrollIndicator={false}
          contentContainerStyle={{ gap: spacing.xs, paddingBottom: 2 }}
        >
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
              <RNText
                style={{
                  color: action.highlight ? palette.onPrimary : palette.text,
                  fontSize: typography.small,
                  fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                }}
              >
                {action.label}
              </RNText>
            </Pressable>
          ))}
        </ScrollView>
      ) : null}
    </Card>
  );
};

// ---------------------------------------------------------------------------
// Pastor tab-bar components
// ---------------------------------------------------------------------------
const PastorTabBar = ({ navigation, activeTab }) => {
  const { palette, spacing, radius, fonts } = useTheme();
  const activeColor = palette.onPrimary || "#FFFFFF";
  const inactiveColor = palette.muted;

  return (
    <View style={{ paddingTop: spacing.sm }}>
      <View
        style={{
          flexDirection: "row",
          gap: spacing.xs,
          backgroundColor: palette.card,
          borderRadius: radius.pill,
          borderWidth: 1,
          borderColor: palette.border,
          padding: spacing.sm,
        }}
      >
        {PASTOR_TABS.map((tab) => {
          const active = tab.key === activeTab;
          return (
            <Pressable
              key={tab.key}
              onPress={() => {
                if (active) return;
                const stackNavigation = findStackNavigationWithRoute(navigation, tab.screen) || navigation;
                stackNavigation.replace(tab.screen);
              }}
              style={({ pressed }) => ({
                flex: 1,
                alignItems: "center",
                justifyContent: "center",
                gap: 4,
                paddingVertical: spacing.sm,
                paddingHorizontal: spacing.xs,
                borderRadius: radius.pill,
                backgroundColor: active ? palette.primary : "transparent",
                opacity: pressed ? 0.86 : 1,
              })}
            >
              <Ionicons
                name={active ? tab.iconActive : tab.icon}
                size={18}
                color={active ? activeColor : inactiveColor}
              />
              <RNText
                style={{
                  color: active ? activeColor : inactiveColor,
                  fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                  fontSize: 11,
                  fontWeight: "700",
                }}
              >
                {tab.label}
              </RNText>
            </Pressable>
          );
        })}
      </View>
    </View>
  );
};

const PastorHeaderRow = ({ title, subtitle, profile }) => {
  const { palette, spacing, typography, radius, fonts } = useTheme();
  return (
    <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: spacing.md }}>
      <View style={{ flex: 1, gap: spacing.xs }}>
        <RNText
          style={{
            color: palette.text,
            fontSize: typography.h1,
            fontFamily: fonts.display,
            fontWeight: "800",
          }}
        >
          {title}
        </RNText>
        <RNText style={{ color: palette.muted, fontSize: 13, fontFamily: fonts.body }}>{subtitle}</RNText>
      </View>
      <View
        style={{
          width: 42,
          height: 42,
          borderRadius: radius.md,
          backgroundColor: palette.primary,
          alignItems: "center",
          justifyContent: "center",
        }}
      >
        <RNText
          style={{
            color: palette.onPrimary || palette.background,
            fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
            fontSize: typography.body,
          }}
        >
          {getPastorAvatarInitials(profile)}
        </RNText>
      </View>
    </View>
  );
};

const PastorActionCard = ({ title, description, onPress }) => {
  const { palette, spacing, radius, typography, fonts } = useTheme();
  return (
    <Pressable
      onPress={onPress}
      style={({ pressed }) => ({
        minHeight: 66,
        flexDirection: "row",
        alignItems: "center",
        gap: spacing.md,
        paddingVertical: spacing.md,
        paddingHorizontal: spacing.md,
        borderBottomWidth: StyleSheet.hairlineWidth,
        borderBottomColor: palette.border,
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
          backgroundColor: palette.focus,
        }}
      >
        <Ionicons name="chevron-forward" size={18} color={palette.primary} />
      </View>
      <View style={{ flex: 1, gap: 2 }}>
        <RNText
          style={{
            color: palette.text,
            fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
            fontSize: typography.body,
          }}
        >
          {title}
        </RNText>
        <RNText style={{ color: palette.muted, fontSize: 12, lineHeight: 18, fontFamily: fonts.body }}>
          {description}
        </RNText>
      </View>
    </Pressable>
  );
};

// ---------------------------------------------------------------------------
// Pastor screens
// ---------------------------------------------------------------------------
function PastorHomeScreen({ navigation }) {
  const { spacing, palette, typography, radius, fonts, scheme } = useTheme();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [overview, setOverview] = useState({ attention: {}, snapshot: {}, generatedAt: null });
  const [services, setServices] = useState([]);
  const [schedules, setSchedules] = useState([]);
  const [followups, setFollowups] = useState([]);
  const [prayerRequests, setPrayerRequests] = useState([]);
  const todayIso = useMemo(() => new Date().toISOString().slice(0, 10), []);
  const pastorFirstName = useMemo(() => getPastorFirstName(profile), [profile]);
  const pastorGreeting = useMemo(() => getPastorGreeting(), []);

  const loadScreen = useCallback(
    async ({ silent = false } = {}) => {
      if (!ready) return;
      try {
        if (!silent) setLoading(true);
        setError("");
        const [overviewRes, servicesRes, schedulesRes, followupsRes, prayerRes] = await Promise.all([
          readPastorScreenData(() => getPastorOverview(), { attention: {}, snapshot: {}, generatedAt: null }),
          readPastorScreenData(() => listAdminChurchLifeServices({ limit: 120 }), { services: [] }),
          readPastorScreenData(() => listChurchLifeVolunteerSchedules({ limit: 40, fromDate: todayIso }), {
            schedules: [],
          }),
          readPastorScreenData(() => listAdminChurchLifeFollowups({ limit: 40 }), { followups: [] }),
          readPastorScreenData(() => listAdminChurchLifePrayerRequests({ limit: 40 }), { prayerRequests: [] }),
        ]);
        setOverview({
          attention: overviewRes?.attention || {},
          snapshot: overviewRes?.snapshot || {},
          generatedAt: overviewRes?.generatedAt || null,
        });
        setServices(Array.isArray(servicesRes?.services) ? servicesRes.services : []);
        setSchedules(Array.isArray(schedulesRes?.schedules) ? schedulesRes.schedules : []);
        setFollowups(Array.isArray(followupsRes?.followups) ? followupsRes.followups : []);
        setPrayerRequests(Array.isArray(prayerRes?.prayerRequests) ? prayerRes.prayerRequests : []);
      } catch (err) {
        setError(err?.message || "Could not load Pastor Home");
      } finally {
        if (!silent) setLoading(false);
      }
    },
    [ready, todayIso]
  );

  useEffect(() => {
    if (!ready) return;
    loadScreen();
    const unsubscribe = navigation.addListener("focus", () => {
      loadScreen({ silent: true });
    });
    return unsubscribe;
  }, [loadScreen, navigation, ready]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadScreen({ silent: true });
    setRefreshing(false);
  }, [loadScreen]);


  const nextService = useMemo(() => {
    const rows = Array.isArray(services) ? services : [];
    return (
      rows
        .filter((row) => String(row?.serviceDate || "") >= todayIso)
        .sort((a, b) => String(a?.serviceDate || "").localeCompare(String(b?.serviceDate || "")))[0] || null
    );
  }, [services, todayIso]);

  const todayScheduleSummary = useMemo(() => {
    const rows = (Array.isArray(schedules) ? schedules : []).filter(
      (row) => String(row?.scheduleDate || "") === todayIso
    );
    return rows.reduce(
      (acc, row) => {
        acc.assignments += Number(row?.assignmentCount || 0);
        acc.served += Number(row?.servedCount || 0);
        return acc;
      },
      { assignments: 0, served: 0 }
    );
  }, [schedules, todayIso]);

  const openFollowups = useMemo(
    () =>
      (Array.isArray(followups) ? followups : []).filter((row) => {
        const status = String(row?.status || "")
          .trim()
          .toUpperCase();
        return !["DONE", "CLOSED", "COMPLETED", "CANCELLED", "CANCELED"].includes(status);
      }).length,
    [followups]
  );
  const openPrayer = useMemo(
    () =>
      (Array.isArray(prayerRequests) ? prayerRequests : []).filter((row) => {
        const status = String(row?.status || "")
          .trim()
          .toUpperCase();
        return status === "NEW" || status === "ASSIGNED" || status === "IN_PROGRESS";
      }).length,
    [prayerRequests]
  );

  const attentionChips = useMemo(
    () =>
      [
        {
          key: "urgent-followups",
          label: "Urgent follow-ups",
          count: Number(overview?.attention?.urgentFollowups || overview?.attention?.followupsDue || 0),
          tone: palette.danger,
        },
        {
          key: "care-needs",
          label: "Care needs",
          count: Number(overview?.attention?.careNeeds || openFollowups + openPrayer || 0),
          tone: palette.text,
        },
        {
          key: "volunteers-confirmed",
          label: "Volunteers confirmed",
          count: Number(overview?.attention?.volunteersConfirmed || 0),
          tone: palette.success,
        },
      ].filter((chip) => chip.count > 0),
    [
      openFollowups,
      openPrayer,
      overview?.attention?.careNeeds,
      overview?.attention?.followupsDue,
      overview?.attention?.urgentFollowups,
      overview?.attention?.volunteersConfirmed,
      palette.danger,
      palette.success,
      palette.text,
    ]
  );

  const sundayHeroStats = useMemo(
    () => [
      {
        label: "Expected attendance",
        value: String(
          Number(
            overview?.snapshot?.attendanceThisSunday ||
              nextService?.totalCheckInsCount ||
              nextService?.attendanceTotal ||
              0
          )
        ),
      },
      {
        label: "First-time guests",
        value: String(Number(overview?.attention?.firstTimeGuests || overview?.snapshot?.newPeopleThisSunday || 0)),
      },
      {
        label: "Open serving gaps",
        value: String(
          Math.max(Number(todayScheduleSummary.assignments || 0) - Number(todayScheduleSummary.served || 0), 0)
        ),
      },
      { label: "Care follow-ups", value: String(openFollowups + openPrayer) },
    ],
    [
      openFollowups,
      openPrayer,
      overview?.attention?.firstTimeGuests,
      overview?.snapshot?.attendanceThisSunday,
      overview?.snapshot?.newPeopleThisSunday,
      nextService?.attendanceTotal,
      nextService?.totalCheckInsCount,
      todayScheduleSummary.assignments,
      todayScheduleSummary.served,
    ]
  );
  const pastorServiceSummary = useMemo(() => summarizePastorServices(services, todayIso), [services, todayIso]);
  const pastorPulseCards = useMemo(
    () => [
      {
        key: "last-service",
        title: "Last Sunday",
        meta: pastorServiceSummary.lastServiceDate
          ? `${pastorServiceSummary.lastServiceName} · ${formatDateLabel(pastorServiceSummary.lastServiceDate)}`
          : "No past service data yet",
        stats: [
          { label: "Attendance", value: pastorServiceSummary.lastAttendance },
          { label: "Visitors", value: pastorServiceSummary.lastVisitors },
          { label: "Care responses", value: pastorServiceSummary.lastConverts },
        ],
      },
      {
        key: "last-30-days",
        title: "Last 30 days",
        meta: "Pastoral pulse from recorded services",
        stats: [
          { label: "Attendance", value: pastorServiceSummary.days30Attendance },
          { label: "Visitors", value: pastorServiceSummary.days30Visitors },
          { label: "Care responses", value: pastorServiceSummary.days30Converts },
        ],
      },
    ],
    [pastorServiceSummary]
  );
  const sundayCardBackground = scheme === "dark" ? withAlpha(palette.primary, 0.16) : palette.text;
  const sundayCardBorder = scheme === "dark" ? withAlpha(palette.primary, 0.34) : palette.text;
  const sundayCardText = scheme === "dark" ? palette.text : palette.background;
  const sundayCardMuted = withAlpha(sundayCardText, 0.68);
  const quickActions = useMemo(
    () => [
      {
        key: "services",
        title: "Services",
        description: "Plan the next service",
        icon: "calendar-outline",
        onPress: () => navigation.navigate("PastorServices"),
      },
      {
        key: "care",
        title: "Care",
        description: "Work through follow-ups",
        icon: "heart-outline",
        onPress: () => navigation.navigate("PastorCare"),
      },
      {
        key: "comms",
        title: "Comms",
        description: "Review broadcasts",
        icon: "mail-outline",
        onPress: () => navigation.navigate("PastorComms"),
      },
      {
        key: "checkins",
        title: "Check-ins",
        description: "Open desk mode",
        icon: "qr-code-outline",
        onPress: () => navigation.navigate("AdminCheckIns"),
      },
    ],
    [navigation]
  );

  return (
    <Screen
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="home" />}
    >
      {booting || (loading && !ready) ? (
        <LoadingCards count={3} />
      ) : (
        <View style={{ gap: spacing.md }}>
          <PastorHeaderRow title="Home" subtitle={`${pastorGreeting}, Pastor ${pastorFirstName}`} profile={profile} />

          {attentionChips.length ? (
            <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.sm }}>
              {attentionChips.map((chip) => (
                <View
                  key={chip.key}
                  style={{
                    paddingVertical: spacing.xs,
                    paddingHorizontal: spacing.md,
                    borderRadius: radius.pill,
                    backgroundColor: withAlpha(chip.tone, 0.12),
                  }}
                >
                  <RNText
                    style={{
                      color: chip.tone,
                      fontSize: 12,
                      fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                    }}
                  >
                    {`${chip.label} · ${chip.count}`}
                  </RNText>
                </View>
              ))}
            </ScrollView>
          ) : null}

          <Card style={{ gap: spacing.md, backgroundColor: sundayCardBackground, borderColor: sundayCardBorder }}>
            <View style={{ gap: spacing.xs }}>
              <RNText
                style={{
                  color: sundayCardText,
                  fontSize: typography.body,
                  fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                }}
              >
                This Sunday
              </RNText>
              <RNText style={{ color: sundayCardMuted, fontSize: 12, fontFamily: fonts.body }}>
                11:00 AM service pulse
              </RNText>
            </View>
            <View style={{ gap: spacing.xs }}>
              <RNText style={{ color: sundayCardText, fontSize: typography.h2, fontFamily: fonts.display }}>
                {nextService
                  ? String(nextService?.serviceName || "Sunday Celebration").trim() || "Sunday Celebration"
                  : "No upcoming service yet"}
              </RNText>
              <RNText style={{ color: sundayCardMuted, fontSize: 12, fontFamily: fonts.body }}>
                {nextService
                  ? formatPastorServiceDateTime(nextService) || "Next service"
                  : "Create the next service to keep the team aligned."}
              </RNText>
            </View>
            <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
              {sundayHeroStats.map((item) => (
                <View
                  key={item.label}
                  style={{
                    width: "47%",
                    minHeight: 64,
                    gap: spacing.xs,
                  }}
                >
                  <RNText style={{ color: sundayCardText, fontSize: 24, fontFamily: fonts.display, fontWeight: "800" }}>
                    {item.value}
                  </RNText>
                  <RNText style={{ color: sundayCardMuted, fontSize: 12, fontFamily: fonts.body }}>{item.label}</RNText>
                </View>
              ))}
            </View>
          </Card>

          <View style={{ flexDirection: "row", flexWrap: "wrap", gap: spacing.sm }}>
            {quickActions.map((action) => (
              <Pressable
                key={action.key}
                onPress={action.onPress}
                style={({ pressed }) => ({
                  width: "48%",
                  opacity: pressed ? 0.86 : 1,
                })}
              >
                <Card
                  style={{
                    minHeight: 112,
                    gap: spacing.sm,
                    backgroundColor: palette.card,
                    borderColor: withAlpha(palette.primary, scheme === "dark" ? 0.26 : 0.16),
                  }}
                >
                  <View
                    style={{
                      width: 34,
                      height: 34,
                      borderRadius: radius.md,
                      alignItems: "center",
                      justifyContent: "center",
                      backgroundColor: withAlpha(palette.primary, 0.14),
                    }}
                  >
                    <Ionicons name={action.icon} size={18} color={palette.primary} />
                  </View>
                  <RNText
                    style={{
                      color: palette.text,
                      fontSize: typography.body,
                      fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                    }}
                  >
                    {action.title}
                  </RNText>
                  <RNText style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body }}>
                    {action.description}
                  </RNText>
                </Card>
              </Pressable>
            ))}
          </View>
        </View>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function PastorServicesScreen({ navigation }) {
  const { spacing, palette, typography, radius, fonts } = useTheme();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [view, setView] = useState("Upcoming");
  const [services, setServices] = useState([]);
  const [overview, setOverview] = useState({ attention: {}, snapshot: {}, trend: { weeks: [] }, generatedAt: null });
  const todayIso = useMemo(() => new Date().toISOString().slice(0, 10), []);

  const loadScreen = useCallback(
    async ({ silent = false } = {}) => {
      if (!ready) return;
      try {
        if (!silent) setLoading(true);
        setError("");
        const [servicesRes, overviewRes] = await Promise.all([
          readPastorScreenData(() => listAdminChurchLifeServices({ limit: 120 }), { services: [] }),
          readPastorScreenData(() => getPastorOverview(), {
            attention: {},
            snapshot: {},
            trend: { weeks: [] },
            generatedAt: null,
          }),
        ]);
        setServices(Array.isArray(servicesRes?.services) ? servicesRes.services : []);
        setOverview({
          attention: overviewRes?.attention || {},
          snapshot: overviewRes?.snapshot || {},
          trend: overviewRes?.trend || { weeks: [] },
          generatedAt: overviewRes?.generatedAt || null,
        });
      } catch (err) {
        setError(err?.message || "Could not load Services");
      } finally {
        if (!silent) setLoading(false);
      }
    },
    [ready, view]
  );

  useEffect(() => {
    if (!ready) return;
    loadScreen();
  }, [loadScreen, ready]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadScreen({ silent: true });
    setRefreshing(false);
  }, [loadScreen]);

  const serviceRows = useMemo(() => {
    const rows = Array.isArray(services) ? services : [];
    if (view === "Upcoming") {
      return rows
        .filter((row) => String(row?.serviceDate || "") >= todayIso)
        .sort((a, b) => String(a?.serviceDate || "").localeCompare(String(b?.serviceDate || "")));
    }
    if (view === "Past") {
      return rows
        .filter((row) => String(row?.serviceDate || "") < todayIso)
        .sort((a, b) => String(b?.serviceDate || "").localeCompare(String(a?.serviceDate || "")));
    }
    return [];
  }, [services, todayIso, view]);

  const overviewTrendWeeks = Array.isArray(overview?.trend?.weeks) ? overview.trend.weeks : [];
  const insightsTiles = useMemo(
    () => [
      {
        key: "services",
        label: "Services tracked",
        value: String(Number(overview?.snapshot?.servicesToday || services.length || 0)),
      },
      {
        key: "attendance",
        label: "Attendance avg",
        value: String(averagePastorTrendValue(overviewTrendWeeks, "attendance")),
      },
      {
        key: "guests",
        label: "First-time avg",
        value: String(averagePastorTrendValue(overviewTrendWeeks, "firstTimeVisitors")),
      },
    ],
    [overview?.snapshot?.servicesToday, overviewTrendWeeks, services.length]
  );

  return (
    <Screen
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="services" />}
    >
      {booting || (loading && !ready) ? (
        <LoadingCards count={3} />
      ) : (
        <View style={{ gap: spacing.md }}>
          <PastorHeaderRow title="Services" subtitle="Dedicated planning screen" profile={profile} />
          <ChoicePillRow
            options={["Upcoming", "Past", "Insights"]}
            value={view}
            onChange={setView}
            activeFillColor={palette.text}
            activeTextColor={palette.background}
            activeBorderColor={palette.text}
            inactiveFillColor={palette.focus}
            inactiveTextColor={palette.text}
            inactiveBorderColor={palette.focus}
          />
          <Card style={{ gap: spacing.sm }}>
            {view === "Insights" ? (
              <View style={{ gap: spacing.sm }}>
                {insightsTiles.map((tile, index) => (
                  <View
                    key={tile.key}
                    style={{
                      minHeight: 58,
                      flexDirection: "row",
                      alignItems: "center",
                      justifyContent: "space-between",
                      gap: spacing.md,
                      padding: spacing.md,
                      borderRadius: radius.lg,
                      backgroundColor: palette.focus,
                      marginBottom: index === insightsTiles.length - 1 ? 0 : spacing.sm,
                    }}
                  >
                    <RNText style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body }}>{tile.label}</RNText>
                    <RNText style={{ color: palette.text, fontFamily: fonts.display, fontSize: typography.h2 }}>
                      {tile.value}
                    </RNText>
                  </View>
                ))}
              </View>
            ) : serviceRows.length ? (
              <FlatList
                data={serviceRows.slice(0, 12)}
                scrollEnabled={false}
                keyExtractor={(row, index) => String(row?.id || `${row?.serviceDate}-${row?.serviceName}-${index}`)}
                ItemSeparatorComponent={() => <View style={{ height: spacing.sm }} />}
                renderItem={({ item: row }) => {
                  const needsTeam =
                    Number(row?.openRoleCount || row?.openServingGaps || 0) > 0 || row?.published === false;
                  return (
                    <View
                      style={{
                        flexDirection: "row",
                        justifyContent: "space-between",
                        alignItems: "center",
                        gap: spacing.md,
                        padding: spacing.md,
                        borderRadius: radius.lg,
                        backgroundColor: palette.focus,
                      }}
                    >
                      <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.sm, flex: 1 }}>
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
                          <Ionicons name="calendar-outline" size={18} color={palette.primary} />
                        </View>
                        <View style={{ flex: 1, gap: 4 }}>
                          <RNText
                            style={{
                              color: palette.text,
                              fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                              fontSize: typography.body,
                            }}
                          >
                            {String(row?.serviceName || "Service").trim() || "Service"}
                          </RNText>
                          <RNText style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body }}>
                            {[
                              formatPastorServiceDateTime(row),
                              row?.campusName || row?.location || "",
                              `${Number(row?.attendanceTotal || row?.totalCheckInsCount || row?.checkInsCount || 0)} attended`,
                              Number(row?.firstTimeGuests || 0) > 0 ? `${Number(row.firstTimeGuests)} first-time` : "",
                            ]
                              .filter(Boolean)
                              .join(" · ")}
                          </RNText>
                        </View>
                      </View>
                      <StatusChip label={needsTeam ? "Needs team" : "Ready"} tone={needsTeam ? "warning" : "success"} />
                    </View>
                  );
                }}
              />
            ) : (
              <View style={{ paddingVertical: spacing.lg }}>
                <Body muted>{view === "Past" ? "Past services will appear here after your first service." : "Create the next service to start planning."}</Body>
              </View>
            )}
          </Card>
          <PrimaryButton label="Create new service" onPress={() => navigation.navigate("ServiceComposerScreen")} />
        </View>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function PastorCareScreen({ navigation }) {
  const { spacing, palette, typography, radius, fonts } = useTheme();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [view, setView] = useState("All");
  const [closingId, setClosingId] = useState(null);
  const [closingFollowupId, setClosingFollowupId] = useState(null);
  const [followups, setFollowups] = useState([]);
  const [prayerRequests, setPrayerRequests] = useState([]);
  const [apologies, setApologies] = useState([]);
  const todayIso = useMemo(() => new Date().toISOString().slice(0, 10), []);

  const loadScreen = useCallback(
    async ({ silent = false } = {}) => {
      if (!ready) return;
      try {
        if (!silent) setLoading(true);
        setError("");
        const [followupsRes, prayerRes, apologiesRes] = await Promise.all([
          readPastorScreenData(() => listAdminChurchLifeFollowups({ limit: 80 }), { followups: [] }),
          readPastorScreenData(() => listAdminChurchLifePrayerRequests({ limit: 80 }), { prayerRequests: [] }),
          readPastorScreenData(() => listAdminChurchLifeApologies({ limit: 80 }), { apologies: [] }),
        ]);
        setFollowups(Array.isArray(followupsRes?.followups) ? followupsRes.followups : []);
        setPrayerRequests(Array.isArray(prayerRes?.prayerRequests) ? prayerRes.prayerRequests : []);
        setApologies(Array.isArray(apologiesRes?.apologies) ? apologiesRes.apologies : []);
      } catch (err) {
        setError(err?.message || "Could not load Care");
      } finally {
        if (!silent) setLoading(false);
      }
    },
    [ready]
  );

  useEffect(() => {
    if (!ready) return;
    loadScreen();
  }, [loadScreen, ready]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadScreen({ silent: true });
    setRefreshing(false);
  }, [loadScreen]);

  const handleClosePrayer = useCallback(
    async (item) => {
      if (!item?.rawId) return;
      setClosingId(item.rawId);
      try {
        await closePrayerRequest(item.rawId);
        setPrayerRequests((prev) => prev.filter((r) => r.id !== item.rawId));
      } catch (err) {
        Alert.alert("Error", err?.message || "Could not close prayer request.");
      } finally {
        setClosingId(null);
      }
    },
    []
  );

  const mergedItems = useMemo(() => {
    const rows = [];
    (Array.isArray(followups) ? followups : []).forEach((row, index) => {
      const status = String(row?.status || "OPEN")
        .trim()
        .toUpperCase();
      if (["DONE", "CLOSED", "COMPLETED", "CANCELLED", "CANCELED"].includes(status)) return;
      const priority = String(row?.priority || "")
        .trim()
        .toUpperCase();
      const dueAt = row?.dueAt || row?.createdAt || null;
      const dueDateIso = dueAt ? new Date(dueAt).toISOString().slice(0, 10) : "";
      rows.push({
        id: row?.id || `followup-${index}`,
        rawId: row?.id || null,
        type: "followup",
        title: String(row?.personName || row?.visitorName || row?.memberName || "Member").trim() || "Member",
        subtitle: String(row?.title || row?.followupType || "Follow-up").trim() || "Follow-up",
        body: String(row?.details || row?.notes || row?.description || "").trim(),
        meta: dueAt ? formatDateTimeLabel(dueAt) : "Open",
        statusLabel:
          priority === "URGENT" || priority === "HIGH"
            ? "Urgent"
            : dueDateIso === todayIso
              ? "Due today"
              : status.replace(/_/g, " "),
        urgent: priority === "URGENT" || priority === "HIGH",
        dueToday: dueDateIso === todayIso,
        assignedToMe: String(row?.assignedMemberId || "") === String(profile?.id || ""),
        timestamp: dueAt ? new Date(dueAt).getTime() : Number.MAX_SAFE_INTEGER,
      });
    });
    (Array.isArray(prayerRequests) ? prayerRequests : []).forEach((row, index) => {
      const status = String(row?.status || "NEW")
        .trim()
        .toUpperCase();
      if (["DONE", "CLOSED", "COMPLETED", "CANCELLED", "CANCELED", "ANSWERED", "DISMISSED"].includes(status)) return;
      const category = String(row?.category || "")
        .trim()
        .toUpperCase();
      const createdAt = row?.createdAt || row?.updatedAt || null;
      const createdDateIso = createdAt ? new Date(createdAt).toISOString().slice(0, 10) : "";
      rows.push({
        id: row?.id || `prayer-${index}`,
        rawId: row?.id || null,
        type: "prayer",
        title: String(row?.memberName || row?.memberId || "Member").trim() || "Member",
        subtitle: String(row?.subject || row?.message || "Prayer request").trim() || "Prayer request",
        body: String(row?.message || row?.subject || "").trim(),
        meta: createdAt ? formatDateTimeLabel(createdAt) : "New",
        statusLabel:
          CHURCH_LIFE_PRAYER_URGENT_CATEGORIES.has(category) || status === "NEW"
            ? "Urgent"
            : createdDateIso === todayIso
              ? "Due today"
              : status.replace(/_/g, " "),
        urgent: CHURCH_LIFE_PRAYER_URGENT_CATEGORIES.has(category) || status === "NEW",
        dueToday: createdDateIso === todayIso,
        assignedToMe: String(row?.assignedToUserId || "") === String(profile?.id || ""),
        timestamp: createdAt ? new Date(createdAt).getTime() : Number.MAX_SAFE_INTEGER,
      });
    });
    (Array.isArray(apologies) ? apologies : []).forEach((row, index) => {
      const status = String(row?.status || "OPEN")
        .trim()
        .toUpperCase();
      if (["DONE", "CLOSED", "COMPLETED", "CANCELLED", "CANCELED", "RESOLVED"].includes(status)) return;
      const createdAt = row?.createdAt || row?.updatedAt || null;
      const createdDateIso = createdAt ? new Date(createdAt).toISOString().slice(0, 10) : "";
      const serviceLine = [row?.serviceName, row?.serviceDate ? formatDateLabel(row.serviceDate) : ""]
        .filter(Boolean)
        .join(" · ");
      const reason = String(row?.reason || "Apology").trim();
      const message = String(row?.message || "").trim();
      rows.push({
        id: row?.id || `apology-${index}`,
        rawId: row?.id || null,
        type: "apology",
        title: String(row?.memberName || row?.memberId || "Member").trim() || "Member",
        subtitle: serviceLine || reason || "Apology",
        body: [reason, message].filter(Boolean).join("\n\n"),
        meta: createdAt ? formatDateTimeLabel(createdAt) : "Open",
        statusLabel: createdDateIso === todayIso ? "New apology" : "Apology",
        urgent: false,
        dueToday: createdDateIso === todayIso,
        assignedToMe: false,
        timestamp: createdAt ? new Date(createdAt).getTime() : Number.MAX_SAFE_INTEGER,
      });
    });
    return rows
      .filter((item) => {
        if (view === "All") return true;
        if (view === "Follow-ups") return item.type === "followup";
        if (view === "Prayer") return item.type === "prayer";
        if (view === "My assigned") return item.assignedToMe;
        return true;
      })
      .sort((a, b) => {
        const rank = (item) => (item.urgent ? 0 : item.dueToday ? 1 : 2);
        return rank(a) - rank(b) || a.timestamp - b.timestamp;
      });
  }, [apologies, followups, prayerRequests, profile?.id, todayIso, view]);

  const attentionChips = useMemo(
    () =>
      [
        {
          key: "urgent",
          label: "Urgent",
          count: mergedItems.filter((item) => item.urgent).length,
          tone: palette.danger,
        },
        {
          key: "due",
          label: "Due today",
          count: mergedItems.filter((item) => item.dueToday).length,
          tone: palette.primary,
        },
        { key: "open", label: "Open", count: mergedItems.length, tone: palette.text },
      ].filter((chip) => chip.count > 0),
    [mergedItems, palette.danger, palette.primary, palette.text]
  );

  const handleCloseFollowup = useCallback(async (item) => {
    if (!item?.rawId) return;
    setClosingFollowupId(item.rawId);
    try {
      await updateAdminChurchLifeFollowup(item.rawId, { status: "CLOSED" });
      setFollowups((prev) => prev.filter((row) => row.id !== item.rawId));
    } catch (err) {
      Alert.alert("Error", err?.message || "Could not close follow-up.");
    } finally {
      setClosingFollowupId(null);
    }
  }, []);

  return (
    <Screen
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="care" />}
    >
      {booting || (loading && !ready) ? (
        <LoadingCards count={3} />
      ) : (
        <View style={{ gap: spacing.md }}>
          <PastorHeaderRow title="Care" subtitle="Follow-ups and prayer" profile={profile} />
          <ChoicePillRow
            options={["All", "Follow-ups", "Prayer", "My assigned"]}
            value={view}
            onChange={setView}
            activeFillColor={palette.text}
            activeTextColor={palette.background}
            activeBorderColor={palette.text}
            inactiveFillColor={palette.focus}
            inactiveTextColor={palette.text}
            inactiveBorderColor={palette.focus}
          />
          {attentionChips.length ? (
            <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.sm }}>
              {attentionChips.map((chip) => (
                <View
                  key={chip.key}
                  style={{
                    paddingVertical: spacing.xs,
                    paddingHorizontal: spacing.md,
                    borderRadius: radius.pill,
                    backgroundColor: withAlpha(chip.tone, 0.12),
                  }}
                >
                  <RNText
                    style={{
                      color: chip.tone,
                      fontSize: 12,
                      fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                    }}
                  >
                    {`${chip.label} · ${chip.count}`}
                  </RNText>
                </View>
              ))}
            </ScrollView>
          ) : null}
          <Card style={{ gap: 0, paddingVertical: spacing.sm }}>
            {mergedItems.slice(0, 2).map((item, index) => (
              <View
                key={item.id}
                style={{
                  gap: spacing.sm,
                  paddingVertical: spacing.md,
                  paddingHorizontal: spacing.md,
                  borderBottomWidth:
                    index === Math.min(mergedItems.length, 2) - 1 && mergedItems.length <= 2
                      ? 0
                      : StyleSheet.hairlineWidth,
                  borderBottomColor: palette.border,
                }}
              >
                <Pressable
                  onPress={() => navigation.navigate("CareDetailScreen", { item })}
                  style={({ pressed }) => ({ opacity: pressed ? 0.9 : 1 })}
                >
                  <View style={{ gap: spacing.xs }}>
                    <View
                      style={{
                        flexDirection: "row",
                        justifyContent: "space-between",
                        alignItems: "center",
                        gap: spacing.md,
                      }}
                    >
                      <View style={{ flex: 1, gap: 4 }}>
                        <RNText
                          style={{
                            color: palette.text,
                            fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                            fontSize: typography.body,
                          }}
                        >
                          {item.title}
                        </RNText>
                        <RNText
                          style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body }}
                        >{`${item.subtitle} · ${item.meta}`}</RNText>
                      </View>
                      <StatusChip
                        label={item.statusLabel}
                        tone={item.urgent ? "danger" : item.dueToday ? "warning" : "neutral"}
                      />
                    </View>
                  </View>
                </Pressable>
                <RoleActionRow
                  actions={
                    item.type === "prayer"
                      ? [
                          {
                            label: closingId === item.rawId ? "Closing…" : "Pray & log",
                            onPress: () => handleClosePrayer(item),
                            disabled: !!closingId,
                          },
                          {
                            label: "Assign",
                            onPress: () => navigation.navigate("CareDetailScreen", { item }),
                            disabled: !!closingId,
                          },
                        ]
                      : item.type === "apology"
                        ? [
                            {
                              label: "Log call",
                              onPress: () => navigation.navigate("CareDetailScreen", { item }),
                            },
                            {
                              label: "Snooze",
                              onPress: () => navigation.navigate("CareDetailScreen", { item }),
                            },
                          ]
                      : [
                          {
                            label: closingFollowupId === item.rawId ? "Closing…" : "Log call",
                            onPress: () => handleCloseFollowup(item),
                            disabled: !!closingFollowupId,
                          },
                          {
                            label: "Snooze",
                            onPress: () => navigation.navigate("CareDetailScreen", { item }),
                            disabled: !!closingFollowupId,
                          },
                        ]
                  }
                />
              </View>
            ))}
              {mergedItems.slice(2).length ? (
                mergedItems.slice(2).map((item, index, rows) => (
                  <Pressable
                    key={item.id}
                    onPress={() => navigation.navigate("CareDetailScreen", { item })}
                    style={({ pressed }) => ({
                      flexDirection: "row",
                      justifyContent: "space-between",
                      alignItems: "center",
                      gap: spacing.md,
                      paddingVertical: spacing.md,
                      paddingHorizontal: spacing.md,
                      borderBottomWidth: index === rows.length - 1 ? 0 : StyleSheet.hairlineWidth,
                      borderBottomColor: palette.border,
                      opacity: pressed ? 0.88 : 1,
                    })}
                  >
                    <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.sm, flex: 1 }}>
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
                        <Ionicons
                          name={
                            item.type === "prayer"
                              ? "heart-outline"
                              : item.type === "apology"
                                ? "mail-open-outline"
                                : "call-outline"
                          }
                          size={18}
                          color={palette.primary}
                        />
                      </View>
                      <View style={{ flex: 1, gap: 2 }}>
                        <RNText
                          style={{
                            color: palette.text,
                            fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                            fontSize: typography.body,
                          }}
                        >
                          {item.title}
                        </RNText>
                        <RNText
                          style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body }}
                        >{`${item.subtitle} · ${item.meta}`}</RNText>
                      </View>
                    </View>
                    <StatusChip
                      label={item.statusLabel}
                      tone={item.urgent ? "danger" : item.dueToday ? "warning" : "neutral"}
                    />
                  </Pressable>
                ))
              ) : (
                mergedItems.length ? null : <Body muted>No care items are waiting right now.</Body>
              )}
          </Card>
        </View>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function PastorCommsScreen({ navigation }) {
  const { spacing, palette, typography, radius, fonts } = useTheme();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [view, setView] = useState("All");
  const [broadcasts, setBroadcasts] = useState([]);

  const loadScreen = useCallback(
    async ({ silent = false } = {}) => {
      if (!ready) return;
      try {
        if (!silent) setLoading(true);
        setError("");
        const broadcastsRes = await readPastorScreenData(() => listAdminChurchLifeBroadcasts({ limit: 30 }), {
          broadcasts: [],
        });
        setBroadcasts(Array.isArray(broadcastsRes?.broadcasts) ? broadcastsRes.broadcasts : []);
      } catch (err) {
        setError(err?.message || "Could not load Comms");
      } finally {
        if (!silent) setLoading(false);
      }
    },
    [ready]
  );

  useEffect(() => {
    if (!ready) return;
    loadScreen();
  }, [loadScreen, ready]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadScreen({ silent: true });
    setRefreshing(false);
  }, [loadScreen]);

  const filteredBroadcasts = useMemo(() => {
    const rows = Array.isArray(broadcasts) ? broadcasts : [];
    if (view === "All") return rows;
    return rows.filter((row) => resolveBroadcastChannel(row) === view.toLowerCase());
  }, [broadcasts, view]);

  const describeBroadcastAuthor = useCallback((row) => {
    const createdByName = String(row?.createdByName || "").trim();
    if (createdByName) return `Sent by ${createdByName}`;
    return "Automated";
  }, []);

  return (
    <Screen
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="comms" />}
      overlay={
        <Pressable
          onPress={() => navigation.navigate("BroadcastComposerScreen")}
          style={({ pressed }) => ({
            position: "absolute",
            bottom: 88,
            right: spacing.lg,
            width: 52,
            height: 52,
            borderRadius: 26,
            alignItems: "center",
            justifyContent: "center",
            backgroundColor: palette.primary,
            opacity: pressed ? 0.88 : 1,
          })}
        >
          <Ionicons name="create-outline" size={22} color={palette.onPrimary || palette.background} />
        </Pressable>
      }
    >
      {booting || (loading && !ready) ? (
        <LoadingCards count={3} />
      ) : (
        <View style={{ gap: spacing.md }}>
          <PastorHeaderRow title="Comms" subtitle="Broadcasts and announcements" profile={profile} />
          <ChoicePillRow
            options={["All", "Push", "WhatsApp"]}
            value={view}
            onChange={setView}
            activeFillColor={palette.text}
            activeTextColor={palette.background}
            activeBorderColor={palette.text}
            inactiveFillColor={palette.focus}
            inactiveTextColor={palette.text}
            inactiveBorderColor={palette.focus}
          />
          <Card style={{ gap: 0, paddingVertical: spacing.sm }}>
            {filteredBroadcasts.length ? (
              <FlatList
                data={filteredBroadcasts}
                scrollEnabled={false}
                keyExtractor={(row, index) => String(row?.id || `${row?.createdAt}-${row?.title}-${index}`)}
                renderItem={({ item: row, index }) => (
                  <View
                    style={{
                      paddingVertical: spacing.md,
                      paddingHorizontal: spacing.md,
                      borderBottomWidth: index === filteredBroadcasts.length - 1 ? 0 : StyleSheet.hairlineWidth,
                      borderBottomColor: palette.border,
                      flexDirection: "row",
                      alignItems: "flex-start",
                      gap: spacing.sm,
                    }}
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
                      <Ionicons
                        name={resolveBroadcastChannel(row) === "whatsapp" ? "logo-whatsapp" : "notifications-outline"}
                        size={18}
                        color={palette.primary}
                      />
                    </View>
                    <View style={{ flex: 1, gap: spacing.xs }}>
                      <RNText
                        style={{
                          color: palette.text,
                          fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                          fontSize: typography.body,
                        }}
                      >
                        {String(row?.title || "Broadcast").trim() || "Broadcast"}
                      </RNText>
                      <RNText style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body }}>
                        {excerptText(row?.body || row?.message || row?.content || "", 80)}
                      </RNText>
                      <View
                        style={{
                          flexDirection: "row",
                          justifyContent: "space-between",
                          alignItems: "center",
                          gap: spacing.md,
                        }}
                      >
                        <View
                          style={{
                            paddingVertical: spacing.xs,
                            paddingHorizontal: spacing.md,
                            borderRadius: radius.pill,
                            backgroundColor: palette.focus,
                          }}
                        >
                          <RNText
                            style={{
                              color: palette.primary,
                              fontSize: 12,
                              fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                            }}
                          >
                            {resolveBroadcastChannel(row) === "whatsapp" ? "WhatsApp" : "Push"}
                          </RNText>
                        </View>
                        <View style={{ alignItems: "flex-end", gap: 2 }}>
                          <RNText style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body }}>
                            {describeBroadcastAuthor(row)}
                          </RNText>
                          <RNText style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body }}>
                            {formatDateTimeLabel(row?.sentAt || row?.createdAt || row?.updatedAt)}
                          </RNText>
                        </View>
                      </View>
                    </View>
                  </View>
                )}
              />
            ) : (
              <View style={{ gap: spacing.sm }}>
                <Body muted>No broadcasts found for this channel yet.</Body>
                <PrimaryButton
                  label="Create broadcast"
                  onPress={() => navigation.navigate("BroadcastComposerScreen")}
                  variant="secondary"
                />
              </View>
            )}
          </Card>
        </View>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function PastorMoreScreen({ navigation }) {
  const { spacing, palette, typography, radius, fonts } = useTheme();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [privacyMode, setPrivacyMode] = useState(false);
  const [overview, setOverview] = useState({ attention: {}, snapshot: {} });

  const loadScreen = useCallback(
    async ({ silent = false } = {}) => {
      if (!ready) return;
      try {
        if (!silent) setLoading(true);
        setError("");
        const [privacyValue, overviewRes] = await Promise.all([
          AsyncStorage.getItem(PASTOR_PRIVACY_MODE_STORAGE_KEY),
          readPastorScreenData(() => getPastorOverview(), { attention: {}, snapshot: {} }),
        ]);
        setPrivacyMode(privacyValue === "1");
        setOverview({
          attention: overviewRes?.attention || {},
          snapshot: overviewRes?.snapshot || {},
        });
      } catch (err) {
        setError(err?.message || "Could not load More");
      } finally {
        if (!silent) setLoading(false);
      }
    },
    [ready]
  );

  useEffect(() => {
    if (!ready) return;
    loadScreen();
  }, [loadScreen, ready]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadScreen({ silent: true });
    setRefreshing(false);
  }, [loadScreen]);

  const togglePrivacyMode = useCallback(async (nextValue) => {
    const enabled = !!nextValue;
    setPrivacyMode(enabled);
    try {
      await AsyncStorage.setItem(PASTOR_PRIVACY_MODE_STORAGE_KEY, enabled ? "1" : "0");
    } catch (err) {
      setError(err?.message || "Could not save privacy mode");
    }
  }, []);

  return (
    <Screen
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="more" />}
    >
      {booting || (loading && !ready) ? (
        <LoadingCards count={3} />
      ) : (
        <View style={{ gap: spacing.md }}>
          <PastorHeaderRow title="More" subtitle="Settings, desk tools, and profile" profile={profile} />
          <Card style={{ gap: spacing.sm }}>
            <View
              style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: spacing.md }}
            >
              <View style={{ flex: 1, gap: spacing.xs }}>
                <RNText
                  style={{
                    color: palette.text,
                    fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                    fontSize: typography.body,
                  }}
                >
                  Privacy mode
                </RNText>
                <RNText style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body }}>
                  Hide sensitive member details in shared spaces
                </RNText>
              </View>
              <Switch
                value={privacyMode}
                onValueChange={togglePrivacyMode}
                trackColor={{ false: palette.border, true: palette.primary }}
              />
            </View>
          </Card>
          <Card style={{ gap: spacing.sm }}>
            <RNText style={{ color: palette.text, fontFamily: fonts.display, fontSize: typography.h2 }}>Tools</RNText>
            {[
              {
                key: "checkins",
                title: "Check-ins desk",
                meta: "Jump into service desk mode",
                badge: "Open",
                badgeTone: "success",
                onPress: () => navigation.navigate("AdminCheckIns"),
              },
              {
                key: "volunteers",
                title: "Volunteers",
                meta: "Review team attention and role gaps",
                badge: String(Number(overview?.attention?.openServingGaps || overview?.snapshot?.openServingGaps || 0)),
                badgeTone:
                  Number(overview?.attention?.openServingGaps || overview?.snapshot?.openServingGaps || 0) > 0
                    ? "warning"
                    : "neutral",
                onPress: () => navigation.navigate("AdminChurch"),
              },
              {
                key: "profile",
                title: "Profile & church",
                meta: "Account, church identity, switch to member view",
                badge: "Manage",
                badgeTone: "neutral",
                onPress: () => {
                  const stackNavigation = findStackNavigationWithRoute(navigation, "MemberTabs") || navigation;
                  stackNavigation.navigate("MemberTabs", { screen: "Profile" });
                },
              },
            ].map((tool, index, rows) => (
              <Pressable
                key={tool.key}
                onPress={tool.onPress}
                style={({ pressed }) => ({
                  flexDirection: "row",
                  justifyContent: "space-between",
                  alignItems: "center",
                  gap: spacing.md,
                  padding: spacing.md,
                  borderRadius: radius.lg,
                  backgroundColor: palette.focus,
                  marginBottom: index === rows.length - 1 ? 0 : spacing.sm,
                  opacity: pressed ? 0.88 : 1,
                })}
              >
                <View style={{ flex: 1, gap: 4 }}>
                  <RNText
                    style={{
                      color: palette.text,
                      fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                      fontSize: typography.body,
                    }}
                  >
                    {tool.title}
                  </RNText>
                  <RNText style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body }}>{tool.meta}</RNText>
                </View>
                <StatusChip label={tool.badge} tone={tool.badgeTone} />
              </Pressable>
            ))}
          </Card>
        </View>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

const todayISO = () => {
  const d = new Date();
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
};

const combineServiceDateAndTime = (dateValue, timeValue) => {
  const date = String(dateValue || "").trim();
  const time = String(timeValue || "").trim();
  if (!time) return undefined;
  const match = time.match(/^([01]?\d|2[0-3]):([0-5]\d)$/);
  if (!match) return null;
  return `${date}T${match[1].padStart(2, "0")}:${match[2]}:00`;
};

function ServiceComposerScreen({ navigation }) {
  const { spacing, palette, typography, fonts, radius } = useTheme();
  const [serviceName, setServiceName] = useState("");
  const [serviceDate, setServiceDate] = useState(todayISO);
  const [startsAt, setStartsAt] = useState("");
  const [endsAt, setEndsAt] = useState("");
  const [location, setLocation] = useState("");
  const [notes, setNotes] = useState("");
  const [published, setPublished] = useState(true);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState("");

  const handleSubmit = useCallback(async () => {
    const name = serviceName.trim();
    const date = serviceDate.trim();
    if (!name) { setError("Service name is required."); return; }
    if (!date) { setError("Date is required (YYYY-MM-DD)."); return; }
    if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) { setError("Date must be YYYY-MM-DD."); return; }
    const startsAtValue = combineServiceDateAndTime(date, startsAt);
    if (startsAtValue === null) { setError("Start time must be HH:MM, for example 09:00."); return; }
    const endsAtValue = combineServiceDateAndTime(date, endsAt);
    if (endsAtValue === null) { setError("End time must be HH:MM, for example 10:30."); return; }
    setError("");
    setSubmitting(true);
    try {
      await createAdminChurchLifeService({
        serviceName: name,
        serviceDate: date,
        startsAt: startsAtValue,
        endsAt: endsAtValue,
        location: location.trim() || undefined,
        notes: notes.trim() || undefined,
        published,
      });
      navigation.navigate("PastorServices");
    } catch (err) {
      setError(err?.message || "Failed to create service. Please try again.");
    } finally {
      setSubmitting(false);
    }
  }, [serviceName, serviceDate, startsAt, endsAt, location, notes, published, navigation]);

  return (
    <Screen footer={<PrimaryButton label={submitting ? "Creating…" : "Create service"} onPress={handleSubmit} disabled={submitting} />}>
      <View style={{ gap: spacing.xs }}>
        <Pressable onPress={() => navigation.navigate("PastorServices")} style={({ pressed }) => ({ opacity: pressed ? 0.8 : 1 })}>
          <RNText style={{ color: palette.primary, fontSize: typography.small, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
            Back to Services
          </RNText>
        </Pressable>
        <RNText style={{ color: palette.text, fontSize: typography.h1, fontFamily: fonts.display }}>
          New service
        </RNText>
        <RNText style={{ color: palette.muted, fontSize: typography.body, fontFamily: fonts.body }}>
          Schedule a service for your congregation.
        </RNText>
      </View>
      <View style={{ gap: spacing.md }}>
        <TextField
          label="Service name *"
          value={serviceName}
          onChangeText={(v) => { setServiceName(v); setError(""); }}
          placeholder="Sunday Morning Service"
          autoFocus
        />
        <TextField
          label="Date *"
          value={serviceDate}
          onChangeText={(v) => { setServiceDate(v); setError(""); }}
          placeholder="YYYY-MM-DD"
          keyboardType="numbers-and-punctuation"
        />
        <TextField
          label="Start time"
          value={startsAt}
          onChangeText={setStartsAt}
          placeholder="09:00"
          keyboardType="numbers-and-punctuation"
        />
        <TextField
          label="End time"
          value={endsAt}
          onChangeText={setEndsAt}
          placeholder="10:30"
          keyboardType="numbers-and-punctuation"
        />
        <TextField
          label="Location"
          value={location}
          onChangeText={setLocation}
          placeholder="Main hall, online, etc."
        />
        <TextField
          label="Pastor notes"
          value={notes}
          onChangeText={setNotes}
          placeholder="Sermon theme, leaders, service details"
          multiline
          numberOfLines={4}
          inputStyle={{ height: 96, textAlignVertical: "top", paddingTop: 12 }}
        />
        <View
          style={{
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            gap: spacing.md,
            padding: spacing.md,
            borderRadius: radius.md,
            backgroundColor: palette.focus,
          }}
        >
          <View style={{ flex: 1, gap: 3 }}>
            <RNText style={{ color: palette.text, fontSize: typography.body, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
              Publish for check-in
            </RNText>
            <RNText style={{ color: palette.muted, fontSize: typography.small, fontFamily: fonts.body }}>
              Visible to kiosk, members, and service desk.
            </RNText>
          </View>
          <Switch value={published} onValueChange={setPublished} trackColor={{ true: palette.primary, false: palette.border }} />
        </View>
        {error ? (
          <RNText style={{ color: palette.danger, fontSize: typography.small, fontFamily: fonts.body }}>
            {error}
          </RNText>
        ) : null}
      </View>
    </Screen>
  );
}

function BroadcastComposerScreen({ navigation }) {
  const { spacing, palette, typography, fonts, radius } = useTheme();
  const [title, setTitle] = useState("");
  const [body, setBody] = useState("");
  const [audiences, setAudiences] = useState([]);
  const [templates, setTemplates] = useState([]);
  const [selectedAudienceId, setSelectedAudienceId] = useState("");
  const [selectedTemplateId, setSelectedTemplateId] = useState("");
  const [libraryLoading, setLibraryLoading] = useState(true);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    let mounted = true;
    (async () => {
      try {
        const [audiencesRes, templatesRes] = await Promise.all([
          readPastorScreenData(() => listAdminChurchLifeBroadcastAudiences({ limit: 40 }), { audiences: [] }),
          readPastorScreenData(() => listAdminChurchLifeBroadcastTemplates({ limit: 40 }), { templates: [] }),
        ]);
        if (!mounted) return;
        setAudiences(Array.isArray(audiencesRes?.audiences) ? audiencesRes.audiences : []);
        setTemplates(Array.isArray(templatesRes?.templates) ? templatesRes.templates : []);
      } catch (err) {
        if (mounted) setError(err?.message || "Could not load broadcast library.");
      } finally {
        if (mounted) setLibraryLoading(false);
      }
    })();
    return () => {
      mounted = false;
    };
  }, []);

  const applyTemplate = useCallback((template) => {
    if (!template) return;
    setSelectedTemplateId(String(template?.id || ""));
    setTitle(resolveBroadcastTemplateTitle(template));
    setBody(resolveBroadcastTemplateBody(template));
    if (template?.defaultSegmentKey === "TAG" || template?.defaultSegmentTag) {
      setSelectedAudienceId("");
    }
    setError("");
  }, []);

  const handleSubmit = useCallback(async () => {
    const t = title.trim();
    const b = body.trim();
    if (!t) { setError("Title is required."); return; }
    if (!b) { setError("Message body is required."); return; }
    setError("");
    setSubmitting(true);
    try {
      await createAdminChurchLifeBroadcast({
        title: t,
        body: b,
        templateId: selectedTemplateId || undefined,
        audienceId: selectedAudienceId || undefined,
      });
      navigation.navigate("PastorComms");
    } catch (err) {
      setError(err?.message || "Failed to send broadcast. Please try again.");
    } finally {
      setSubmitting(false);
    }
  }, [title, body, selectedAudienceId, selectedTemplateId, navigation]);

  return (
    <Screen footer={<PrimaryButton label={submitting ? "Sending…" : "Send broadcast"} onPress={handleSubmit} disabled={submitting} />}>
      <TopHeroHeader
        title="New broadcast"
        subtitle="Send a message to your congregation."
        badge="Pastor"
        actions={[{ label: "Back to Comms", onPress: () => navigation.navigate("PastorComms") }]}
      />
      <Card style={{ gap: spacing.md }}>
        <View style={{ gap: spacing.sm }}>
          <RNText style={{ color: palette.text, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
            Templates
          </RNText>
          <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.sm }}>
            {libraryLoading ? (
              <RNText style={{ color: palette.muted, fontSize: typography.small, fontFamily: fonts.body }}>
                Loading templates...
              </RNText>
            ) : templates.length ? (
              templates.map((template) => {
                const active = selectedTemplateId && String(template?.id || "") === selectedTemplateId;
                return (
                  <Pressable
                    key={String(template?.id || template?.name || template?.title)}
                    onPress={() => applyTemplate(template)}
                    style={({ pressed }) => ({
                      minWidth: 180,
                      borderRadius: radius.lg,
                      borderWidth: 1,
                      borderColor: active ? palette.primary : palette.border,
                      backgroundColor: active ? withAlpha(palette.primary, 0.12) : palette.focus,
                      padding: spacing.md,
                      gap: 4,
                      opacity: pressed ? 0.88 : 1,
                    })}
                  >
                    <RNText style={{ color: palette.text, fontSize: typography.small, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
                      {String(template?.name || template?.title || "Template").trim() || "Template"}
                    </RNText>
                    <RNText style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body }} numberOfLines={2}>
                      {excerptText(resolveBroadcastTemplateBody(template), 72) || "Reusable broadcast message"}
                    </RNText>
                  </Pressable>
                );
              })
            ) : (
              <RNText style={{ color: palette.muted, fontSize: typography.small, fontFamily: fonts.body }}>
                No saved templates yet.
              </RNText>
            )}
          </ScrollView>
        </View>
        <View style={{ gap: spacing.sm }}>
          <RNText style={{ color: palette.text, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
            Audience
          </RNText>
          <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.sm }}>
            <Pressable
              onPress={() => setSelectedAudienceId("")}
              style={({ pressed }) => ({
                borderRadius: radius.pill,
                borderWidth: 1,
                borderColor: selectedAudienceId ? palette.border : palette.primary,
                backgroundColor: selectedAudienceId ? palette.focus : withAlpha(palette.primary, 0.12),
                paddingVertical: spacing.sm,
                paddingHorizontal: spacing.md,
                opacity: pressed ? 0.88 : 1,
              })}
            >
              <RNText style={{ color: selectedAudienceId ? palette.text : palette.primary, fontSize: typography.small, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
                All members
              </RNText>
            </Pressable>
            {audiences.map((audience) => {
              const id = String(audience?.id || "");
              const active = id && id === selectedAudienceId;
              return (
                <Pressable
                  key={id || String(audience?.name)}
                  onPress={() => setSelectedAudienceId(id)}
                  style={({ pressed }) => ({
                    borderRadius: radius.pill,
                    borderWidth: 1,
                    borderColor: active ? palette.primary : palette.border,
                    backgroundColor: active ? withAlpha(palette.primary, 0.12) : palette.focus,
                    paddingVertical: spacing.sm,
                    paddingHorizontal: spacing.md,
                    opacity: pressed ? 0.88 : 1,
                  })}
                >
                  <RNText style={{ color: active ? palette.primary : palette.text, fontSize: typography.small, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
                    {String(audience?.name || "Audience").trim() || "Audience"}
                  </RNText>
                </Pressable>
              );
            })}
          </ScrollView>
        </View>
        <TextField
          label="Title *"
          value={title}
          onChangeText={(v) => { setTitle(v); setError(""); }}
          placeholder="Sunday service reminder"
          autoFocus
        />
        <TextField
          label="Message *"
          value={body}
          onChangeText={(v) => { setBody(v); setError(""); }}
          placeholder="Write your message to the congregation…"
          multiline
          numberOfLines={5}
          inputStyle={{ height: 120, textAlignVertical: "top", paddingTop: 12 }}
        />
        {error ? (
          <RNText style={{ color: palette.danger, fontSize: typography.small, fontFamily: fonts.body }}>
            {error}
          </RNText>
        ) : null}
      </Card>
    </Screen>
  );
}

function CareDetailScreen({ navigation, route }) {
  const { spacing, palette, typography, fonts, radius } = useTheme();
  const item = route?.params?.item || null;
  const isPrayer = item?.type === "prayer";
  const isApology = item?.type === "apology";
  const statusColor = item?.urgent ? palette.danger : palette.primary;
  const [submitting, setSubmitting] = useState(false);
  const [replying, setReplying] = useState(false);
  const [replyMessage, setReplyMessage] = useState("");
  const [error, setError] = useState("");

  const handleComplete = useCallback(async () => {
    if (!item?.rawId || isApology) return;
    setSubmitting(true);
    setError("");
    try {
      if (isPrayer) {
        await closePrayerRequest(item.rawId);
      } else {
        await updateAdminChurchLifeFollowup(item.rawId, { status: "CLOSED" });
      }
      navigation.navigate("PastorCare");
    } catch (err) {
      setError(err?.message || "Could not update care item.");
    } finally {
      setSubmitting(false);
    }
  }, [isApology, isPrayer, item?.rawId, navigation]);

  const handleReply = useCallback(async () => {
    if (!item?.rawId || (!isPrayer && !isApology)) return;
    const message = String(replyMessage || "").trim();
    if (!message) {
      setError("Write a reply first.");
      return;
    }
    setReplying(true);
    setError("");
    try {
      if (isPrayer) {
        await replyAdminChurchLifePrayerRequest(item.rawId, { message, status: "IN_PROGRESS" });
      } else {
        await acknowledgeAdminChurchLifeApology(item.rawId, { message });
      }
      navigation.navigate("PastorCare");
    } catch (err) {
      setError(err?.message || "Could not send reply.");
    } finally {
      setReplying(false);
    }
  }, [isApology, isPrayer, item?.rawId, navigation, replyMessage]);

  return (
    <Screen
      footer={
        <View style={{ gap: spacing.sm }}>
          {item?.rawId && (isPrayer || isApology) ? (
            <PrimaryButton
              label={replying ? "Sending…" : isPrayer ? "Reply to prayer" : "Reply to apology"}
              onPress={handleReply}
              disabled={replying || submitting}
            />
          ) : null}
          {item?.rawId && !isApology ? (
            <PrimaryButton
              label={submitting ? "Saving..." : isPrayer ? "Pray & close" : "Close follow-up"}
              onPress={handleComplete}
              disabled={submitting}
            />
          ) : null}
          <PrimaryButton label="Back to Care" variant="secondary" onPress={() => navigation.goBack()} />
        </View>
      }
    >
      <TopHeroHeader
        title={item?.title || "Care item"}
        subtitle={item?.subtitle || ""}
        badge={isPrayer ? "Prayer" : isApology ? "Apology" : "Follow-up"}
        actions={[{ label: "Back to Care", onPress: () => navigation.goBack() }]}
      />
      {item ? (
        <Card style={{ gap: spacing.md }}>
          {item.meta ? (
            <View style={{ gap: 4 }}>
              <RNText style={{ color: palette.muted, fontSize: typography.small, fontFamily: fonts.bodyMedium || fonts.body }}>
                Details
              </RNText>
              <RNText style={{ color: palette.text, fontSize: typography.body, fontFamily: fonts.body, lineHeight: 20 }}>
                {item.meta}
              </RNText>
            </View>
          ) : null}
          {item.body ? (
            <View style={{ gap: 4 }}>
              <RNText style={{ color: palette.muted, fontSize: typography.small, fontFamily: fonts.bodyMedium || fonts.body }}>
                Message
              </RNText>
              <RNText style={{ color: palette.text, fontSize: typography.body, fontFamily: fonts.body, lineHeight: 20 }}>
                {item.body}
              </RNText>
            </View>
          ) : null}
          {isPrayer || isApology ? (
            <TextField
              label={isPrayer ? "Pastoral reply" : "Apology reply"}
              value={replyMessage}
              onChangeText={(value) => {
                setReplyMessage(value);
                setError("");
              }}
              placeholder={isPrayer ? "Write a short prayer or follow-up note" : "Write a short acknowledgement"}
              multiline
              numberOfLines={4}
              inputStyle={{ height: 104, textAlignVertical: "top", paddingTop: 12 }}
            />
          ) : null}
          <View
            style={{
              alignSelf: "flex-start",
              paddingVertical: 4,
              paddingHorizontal: spacing.md,
              borderRadius: radius.pill,
              backgroundColor: palette.focus,
              borderWidth: 1,
              borderColor: statusColor,
            }}
          >
            <RNText style={{ color: statusColor, fontSize: typography.small, fontFamily: fonts.bodyMedium || fonts.body }}>
              {item.statusLabel || String(item.status || "NEW").toUpperCase()}
            </RNText>
          </View>
          {error ? (
            <RNText style={{ color: palette.danger, fontSize: typography.small, fontFamily: fonts.body }}>
              {error}
            </RNText>
          ) : null}
        </Card>
      ) : (
        <Card>
          <Body muted>No details available.</Body>
        </Card>
      )}
    </Screen>
  );
}

// ---------------------------------------------------------------------------
// Finance helpers
// ---------------------------------------------------------------------------

const fmtZar = (n) => {
  const num = Number(n || 0);
  if (num >= 1000000) return `R ${(num / 1000000).toFixed(1)}M`;
  if (num >= 1000) return `R ${(num / 1000).toFixed(1)}k`;
  return `R ${num.toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
};

const fmtZarFull = (n) =>
  `R ${Number(n || 0).toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;

const EXPENSE_CATEGORIES = [
  "Salaries", "Utilities", "Rent", "Equipment", "Events",
  "Outreach", "Maintenance", "Travel", "Admin", "Other",
];

// ---------------------------------------------------------------------------
// MonthlyBarChart — 12-month SVG bar chart
// ---------------------------------------------------------------------------
function MonthlyBarChart({ data = [], color, height = 160 }) {
  const { palette, fonts, typography } = useTheme();
  const { width: screenWidth } = useWindowDimensions();
  const chartWidth = screenWidth - 32 - 32; // card padding
  const labelHeight = 18;
  const barAreaHeight = height - labelHeight;
  const maxVal = Math.max(...data.map((d) => d.amount), 1);
  const barCount = data.length;
  const gap = 4;
  const barWidth = Math.max((chartWidth - gap * (barCount - 1)) / barCount, 4);
  const barColor = color || palette.primary;
  const currentMonth = new Date().toISOString().slice(0, 7);

  return (
    <Svg width={chartWidth} height={height}>
      <G>
        {data.map((item, i) => {
          const barH = Math.max((item.amount / maxVal) * (barAreaHeight - 4), item.amount > 0 ? 3 : 1);
          const x = i * (barWidth + gap);
          const y = barAreaHeight - barH;
          const isCurrent = item.month === currentMonth;
          return (
            <G key={item.month || i}>
              <Rect
                x={x}
                y={y}
                width={barWidth}
                height={barH}
                rx={3}
                fill={isCurrent ? barColor : barColor + "66"}
              />
              <SvgText
                x={x + barWidth / 2}
                y={height - 2}
                fontSize={9}
                textAnchor="middle"
                fill={palette.muted}
                fontFamily={fonts.body}
              >
                {item.label}
              </SvgText>
            </G>
          );
        })}
      </G>
    </Svg>
  );
}

// ---------------------------------------------------------------------------
// AddExpenseModal
// ---------------------------------------------------------------------------
function AddExpenseModal({ visible, onClose, onSaved }) {
  const { spacing, palette, typography, radius, fonts } = useTheme();
  const [amount, setAmount] = useState("");
  const [payee, setPayee] = useState("");
  const [category, setCategory] = useState("Other");
  const [description, setDescription] = useState("");
  const [expenseDate, setExpenseDate] = useState(() => new Date().toISOString().slice(0, 10));
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");

  const reset = () => {
    setAmount(""); setPayee(""); setCategory("Other");
    setDescription(""); setExpenseDate(new Date().toISOString().slice(0, 10));
    setError("");
  };

  const handleSave = async () => {
    const parsed = parseFloat(String(amount).replace(/[^0-9.]/g, ""));
    if (!parsed || parsed <= 0) { setError("Enter a valid amount"); return; }
    if (!payee.trim()) { setError("Enter a payee name"); return; }
    setSaving(true); setError("");
    try {
      await createAdminExpense({ amount: parsed, category, payee: payee.trim(), description: description.trim(), expenseDate });
      reset(); onSaved();
    } catch (err) {
      setError(err?.message || "Could not save expense");
    } finally {
      setSaving(false);
    }
  };

  if (!visible) return null;

  return (
    <View
      style={{
        position: "absolute", top: 0, left: 0, right: 0, bottom: 0,
        backgroundColor: "rgba(0,0,0,0.5)", justifyContent: "flex-end", zIndex: 100,
      }}
    >
      <View style={{ backgroundColor: palette.background, borderTopLeftRadius: radius.lg, borderTopRightRadius: radius.lg, padding: spacing.lg, gap: spacing.md }}>
        <RNText style={{ color: palette.text, fontFamily: fonts.display, fontSize: typography.h2 }}>Log Expense</RNText>
        <TextField
          label="Amount (R)"
          value={amount}
          onChangeText={setAmount}
          keyboardType="decimal-pad"
          placeholder="0.00"
        />
        <TextField
          label="Payee / Supplier"
          value={payee}
          onChangeText={setPayee}
          placeholder="Who was paid?"
        />
        <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: spacing.xs }}>
          {EXPENSE_CATEGORIES.map((cat) => (
            <Pressable
              key={cat}
              onPress={() => setCategory(cat)}
              style={{
                paddingVertical: 6, paddingHorizontal: spacing.md,
                borderRadius: radius.pill,
                backgroundColor: category === cat ? palette.primary : palette.card,
                borderWidth: 1, borderColor: category === cat ? palette.primary : palette.border,
              }}
            >
              <RNText style={{ color: category === cat ? "#fff" : palette.text, fontSize: 12, fontFamily: fonts.body }}>
                {cat}
              </RNText>
            </Pressable>
          ))}
        </ScrollView>
        <TextField
          label="Description (optional)"
          value={description}
          onChangeText={setDescription}
          placeholder="What was this for?"
        />
        <TextField
          label="Date"
          value={expenseDate}
          onChangeText={setExpenseDate}
          placeholder="YYYY-MM-DD"
        />
        {error ? <RNText style={{ color: palette.danger, fontSize: 12, fontFamily: fonts.body }}>{error}</RNText> : null}
        <View style={{ flexDirection: "row", gap: spacing.sm }}>
          <Pressable
            onPress={() => { reset(); onClose(); }}
            style={{ flex: 1, paddingVertical: 12, borderRadius: radius.md, borderWidth: 1, borderColor: palette.border, alignItems: "center" }}
          >
            <RNText style={{ color: palette.muted, fontFamily: fonts.bodyMedium || fonts.body, fontSize: typography.body }}>Cancel</RNText>
          </Pressable>
          <PrimaryButton label={saving ? "Saving…" : "Save Expense"} onPress={handleSave} style={{ flex: 2 }} />
        </View>
      </View>
    </View>
  );
}

// ---------------------------------------------------------------------------
// StatementUploadSheet — shows what CSV/bank statement import looks like
// ---------------------------------------------------------------------------
function StatementUploadSheet({ visible, onClose }) {
  const { spacing, palette, typography, radius, fonts } = useTheme();

  const previewRows = [
    { date: "2025-05-01", description: "PAYSTACK SETTLEMENT", amount: 12450.00, type: "income" },
    { date: "2025-05-03", description: "ESKOM ELECTRICITY", amount: -1800.00, type: "expense" },
    { date: "2025-05-07", description: "PAYFAST PAYOUT", amount: 8700.00, type: "income" },
    { date: "2025-05-10", description: "CLEANING SERVICES", amount: -600.00, type: "expense" },
    { date: "2025-05-12", description: "ONLINE GIVING TRANSFER", amount: 5500.00, type: "income" },
  ];

  if (!visible) return null;

  return (
    <View
      style={{
        position: "absolute", top: 0, left: 0, right: 0, bottom: 0,
        backgroundColor: "rgba(0,0,0,0.5)", justifyContent: "flex-end", zIndex: 100,
      }}
    >
      <View style={{ backgroundColor: palette.background, borderTopLeftRadius: radius.lg, borderTopRightRadius: radius.lg, padding: spacing.lg, gap: spacing.md, maxHeight: "80%" }}>
        <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
          <RNText style={{ color: palette.text, fontFamily: fonts.display, fontSize: typography.h2 }}>Upload Bank Statement</RNText>
          <Pressable onPress={onClose}>
            <Ionicons name="close" size={22} color={palette.muted} />
          </Pressable>
        </View>

        <View style={{ backgroundColor: palette.card, borderRadius: radius.md, borderWidth: 1, borderColor: palette.border, borderStyle: "dashed", padding: spacing.xl, alignItems: "center", gap: spacing.sm }}>
          <Ionicons name="document-text-outline" size={32} color={palette.primary} />
          <RNText style={{ color: palette.text, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body, fontSize: typography.body }}>
            Drop a CSV or OFX file
          </RNText>
          <RNText style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.body, textAlign: "center" }}>
            We{"'"}ll detect income, expenses and flag unreconciled items
          </RNText>
          <Pressable
            onPress={() =>
              Alert.alert(
                "Statement Import",
                "Supports CSV exports from FNB, Nedbank, Standard Bank, Absa and most South African banks.\n\nChurpay will:\n• Auto-categorise transactions\n• Match giving deposits to your records\n• Flag unexplained items for review",
                [{ text: "Got it" }]
              )
            }
            style={{ marginTop: 4, paddingVertical: 8, paddingHorizontal: spacing.lg, borderRadius: radius.pill, backgroundColor: palette.primary }}
          >
            <RNText style={{ color: "#fff", fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body, fontSize: 13 }}>
              Choose File
            </RNText>
          </Pressable>
        </View>

        <RNText style={{ color: palette.muted, fontSize: 12, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
          PREVIEW — detected transactions
        </RNText>
        <ScrollView style={{ maxHeight: 220 }}>
          {previewRows.map((row, i) => (
            <View
              key={i}
              style={{
                flexDirection: "row", justifyContent: "space-between", alignItems: "center",
                paddingVertical: spacing.sm,
                borderBottomWidth: i < previewRows.length - 1 ? StyleSheet.hairlineWidth : 0,
                borderColor: palette.border,
              }}
            >
              <View style={{ flex: 1, gap: 2 }}>
                <RNText style={{ color: palette.text, fontSize: 12, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
                  {row.description}
                </RNText>
                <RNText style={{ color: palette.muted, fontSize: 11, fontFamily: fonts.body }}>{row.date}</RNText>
              </View>
              <RNText
                style={{
                  fontFamily: fonts.display,
                  fontSize: 13,
                  color: row.type === "income" ? "#09A895" : palette.danger,
                }}
              >
                {row.type === "income" ? "+" : ""}R {Math.abs(row.amount).toLocaleString("en-ZA", { minimumFractionDigits: 2 })}
              </RNText>
            </View>
          ))}
        </ScrollView>

        <View style={{ flexDirection: "row", gap: spacing.sm }}>
          <Pressable
            onPress={onClose}
            style={{ flex: 1, paddingVertical: 12, borderRadius: radius.md, borderWidth: 1, borderColor: palette.border, alignItems: "center" }}
          >
            <RNText style={{ color: palette.muted, fontFamily: fonts.bodyMedium || fonts.body, fontSize: typography.body }}>Cancel</RNText>
          </Pressable>
          <Pressable
            onPress={() => { Alert.alert("Import", "Statement import coming soon — backend parsing will auto-match to your funds and flag discrepancies."); onClose(); }}
            style={{ flex: 2, paddingVertical: 12, borderRadius: radius.md, backgroundColor: palette.primary, alignItems: "center" }}
          >
            <RNText style={{ color: "#fff", fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body, fontSize: typography.body }}>
              Import Transactions
            </RNText>
          </Pressable>
        </View>
      </View>
    </View>
  );
}

// ---------------------------------------------------------------------------
// PastorFinanceScreen
// ---------------------------------------------------------------------------
function PastorFinanceScreen({ navigation }) {
  const { spacing, palette, typography, radius, fonts } = useTheme();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [overview, setOverview] = useState(null);
  const [expenses, setExpenses] = useState([]);
  const [showAddExpense, setShowAddExpense] = useState(false);
  const [showStatement, setShowStatement] = useState(false);
  const [activeTab, setActiveTab] = useState("income"); // "income" | "expenses"

  const loadScreen = useCallback(
    async ({ silent = false } = {}) => {
      if (!ready) return;
      try {
        if (!silent) setLoading(true);
        setError("");
        const [finRes, expRes] = await Promise.all([
          readPastorScreenData(() => getPastorFinanceOverview(), null),
          readPastorScreenData(() => listAdminExpenses({ limit: 20 }), { expenses: [] }),
        ]);
        setOverview(finRes);
        setExpenses(Array.isArray(expRes?.expenses) ? expRes.expenses : []);
      } catch (err) {
        setError(err?.message || "Could not load Finance");
      } finally {
        if (!silent) setLoading(false);
      }
    },
    [ready]
  );

  useEffect(() => {
    if (!ready) return;
    loadScreen();
    const unsubscribe = navigation.addListener("focus", () => loadScreen({ silent: true }));
    return unsubscribe;
  }, [loadScreen, navigation, ready]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await loadScreen({ silent: true });
    setRefreshing(false);
  }, [loadScreen]);

  const monthlyData = useMemo(() => {
    if (!overview?.monthlyGiving?.length) {
      const months = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
      const now = new Date();
      return Array.from({ length: 12 }, (_, i) => {
        const d = new Date(now.getFullYear(), now.getMonth() - 11 + i, 1);
        return {
          month: `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}`,
          label: months[d.getMonth()].slice(0, 3),
          amount: 0,
        };
      });
    }
    return overview.monthlyGiving;
  }, [overview]);

  const chartPeak = useMemo(() => Math.max(...monthlyData.map((d) => d.amount), 1), [monthlyData]);

  const netThisMonth = useMemo(
    () => Number(overview?.thisMonthGiving || 0) - Number(overview?.thisMonthExpenses || 0),
    [overview]
  );

  return (
    <View style={{ flex: 1 }}>
      <Screen
        refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
        bottomBar={<PastorTabBar navigation={navigation} activeTab="finance" />}
      >
        {booting || (loading && !ready) ? (
          <LoadingCards count={3} />
        ) : (
          <View style={{ gap: spacing.md }}>
            <PastorHeaderRow title="Finance" subtitle="Church accounting & giving overview" profile={profile} />

            {/* Summary tiles */}
            <View style={{ flexDirection: "row", gap: spacing.sm }}>
              <Card style={{ flex: 1, gap: 4, paddingVertical: spacing.md }}>
                <RNText style={{ color: palette.muted, fontSize: 11, fontFamily: fonts.body }}>Today{"'"}s Giving</RNText>
                <RNText style={{ color: "#09A895", fontSize: 20, fontFamily: fonts.display }}>
                  {fmtZar(overview?.todayGiving)}
                </RNText>
              </Card>
              <Card style={{ flex: 1, gap: 4, paddingVertical: spacing.md }}>
                <RNText style={{ color: palette.muted, fontSize: 11, fontFamily: fonts.body }}>This Month</RNText>
                <RNText style={{ color: palette.text, fontSize: 20, fontFamily: fonts.display }}>
                  {fmtZar(overview?.thisMonthGiving)}
                </RNText>
              </Card>
            </View>
            <View style={{ flexDirection: "row", gap: spacing.sm }}>
              <Card style={{ flex: 1, gap: 4, paddingVertical: spacing.md }}>
                <RNText style={{ color: palette.muted, fontSize: 11, fontFamily: fonts.body }}>Expenses MTD</RNText>
                <RNText style={{ color: palette.danger, fontSize: 20, fontFamily: fonts.display }}>
                  {fmtZar(overview?.thisMonthExpenses)}
                </RNText>
              </Card>
              <Card style={{ flex: 1, gap: 4, paddingVertical: spacing.md }}>
                <RNText style={{ color: palette.muted, fontSize: 11, fontFamily: fonts.body }}>Net MTD</RNText>
                <RNText style={{ color: netThisMonth >= 0 ? "#09A895" : palette.danger, fontSize: 20, fontFamily: fonts.display }}>
                  {fmtZar(netThisMonth)}
                </RNText>
              </Card>
            </View>

            {/* 12-month chart */}
            <Card style={{ gap: spacing.md }}>
              <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "flex-end" }}>
                <View style={{ gap: 2 }}>
                  <RNText style={{ color: palette.text, fontFamily: fonts.display, fontSize: typography.h2 }}>
                    12-Month Giving
                  </RNText>
                  <RNText style={{ color: palette.muted, fontSize: 11, fontFamily: fonts.body }}>
                    Peak {fmtZar(chartPeak)}
                  </RNText>
                </View>
                <View
                  style={{
                    paddingHorizontal: spacing.sm, paddingVertical: 3,
                    borderRadius: radius.pill,
                    backgroundColor: withAlpha(palette.primary, 0.1),
                  }}
                >
                  <RNText style={{ color: palette.primary, fontSize: 11, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
                    Rolling year
                  </RNText>
                </View>
              </View>
              <MonthlyBarChart data={monthlyData} color={palette.primary} height={160} />
            </Card>

            {/* Income / Expenses toggle */}
            <View style={{ flexDirection: "row", gap: spacing.xs }}>
              {["income", "expenses"].map((t) => (
                <Pressable
                  key={t}
                  onPress={() => setActiveTab(t)}
                  style={{
                    flex: 1, paddingVertical: 9, borderRadius: radius.md, alignItems: "center",
                    backgroundColor: activeTab === t ? palette.primary : palette.card,
                    borderWidth: 1,
                    borderColor: activeTab === t ? palette.primary : palette.border,
                  }}
                >
                  <RNText
                    style={{
                      color: activeTab === t ? "#fff" : palette.muted,
                      fontSize: 13,
                      fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body,
                    }}
                  >
                    {t === "income" ? "Giving" : "Expenses"}
                  </RNText>
                </Pressable>
              ))}
            </View>

            {activeTab === "income" ? (
              <Card style={{ gap: 0, padding: 0 }}>
                <View style={{ padding: spacing.md, gap: 2 }}>
                  <RNText style={{ color: palette.text, fontFamily: fonts.display, fontSize: typography.h2 }}>
                    Monthly breakdown
                  </RNText>
                  <RNText style={{ color: palette.muted, fontSize: 11, fontFamily: fonts.body }}>
                    Last 12 months · confirmed giving only
                  </RNText>
                </View>
                {[...monthlyData].reverse().map((item, index, arr) => (
                  <View
                    key={item.month}
                    style={{
                      flexDirection: "row", justifyContent: "space-between", alignItems: "center",
                      paddingHorizontal: spacing.md, paddingVertical: spacing.sm,
                      borderTopWidth: StyleSheet.hairlineWidth, borderColor: palette.border,
                    }}
                  >
                    <View style={{ flex: 1, gap: 2 }}>
                      <RNText style={{ color: palette.text, fontSize: typography.body, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
                        {item.label} {item.month?.slice(0, 4)}
                      </RNText>
                      <View style={{ height: 4, borderRadius: 2, backgroundColor: palette.border, overflow: "hidden", width: "80%" }}>
                        <View
                          style={{
                            height: 4,
                            borderRadius: 2,
                            backgroundColor: palette.primary,
                            width: `${chartPeak > 0 ? Math.round((item.amount / chartPeak) * 100) : 0}%`,
                          }}
                        />
                      </View>
                    </View>
                    <RNText style={{ color: item.amount > 0 ? palette.text : palette.muted, fontSize: typography.body, fontFamily: fonts.display }}>
                      {item.amount > 0 ? fmtZarFull(item.amount) : "—"}
                    </RNText>
                  </View>
                ))}
              </Card>
            ) : (
              <Card style={{ gap: 0, padding: 0 }}>
                <View style={{ padding: spacing.md, flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
                  <View style={{ gap: 2 }}>
                    <RNText style={{ color: palette.text, fontFamily: fonts.display, fontSize: typography.h2 }}>Expenses</RNText>
                    <RNText style={{ color: palette.muted, fontSize: 11, fontFamily: fonts.body }}>
                      {overview?.thisMonthExpenseCount || 0} logged this month
                    </RNText>
                  </View>
                  <Pressable
                    onPress={() => setShowAddExpense(true)}
                    style={{
                      flexDirection: "row", alignItems: "center", gap: 4,
                      paddingVertical: 6, paddingHorizontal: spacing.sm,
                      borderRadius: radius.pill,
                      backgroundColor: withAlpha(palette.primary, 0.1),
                    }}
                  >
                    <Ionicons name="add" size={16} color={palette.primary} />
                    <RNText style={{ color: palette.primary, fontSize: 12, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
                      Log
                    </RNText>
                  </Pressable>
                </View>
                {expenses.length === 0 ? (
                  <View style={{ padding: spacing.lg, alignItems: "center" }}>
                    <RNText style={{ color: palette.muted, fontSize: typography.body, fontFamily: fonts.body }}>
                      No expenses logged yet
                    </RNText>
                  </View>
                ) : (
                  expenses.map((exp, i) => (
                    <View
                      key={exp.id || i}
                      style={{
                        flexDirection: "row", justifyContent: "space-between", alignItems: "center",
                        paddingHorizontal: spacing.md, paddingVertical: spacing.sm,
                        borderTopWidth: StyleSheet.hairlineWidth, borderColor: palette.border,
                      }}
                    >
                      <View style={{ flex: 1, gap: 2 }}>
                        <RNText style={{ color: palette.text, fontSize: typography.body, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body }}>
                          {exp.payee || "Unknown"}
                        </RNText>
                        <RNText style={{ color: palette.muted, fontSize: 11, fontFamily: fonts.body }}>
                          {exp.category || "Other"} · {exp.expenseDate || ""}
                        </RNText>
                      </View>
                      <RNText style={{ color: palette.danger, fontSize: typography.body, fontFamily: fonts.display }}>
                        {fmtZarFull(exp.amount)}
                      </RNText>
                    </View>
                  ))
                )}
              </Card>
            )}

            {/* Statement upload */}
            <Card style={{ gap: spacing.sm }}>
              <View style={{ gap: 2 }}>
                <RNText style={{ color: palette.text, fontFamily: fonts.display, fontSize: typography.h2 }}>
                  Bank Statement
                </RNText>
                <RNText style={{ color: palette.muted, fontSize: 11, fontFamily: fonts.body }}>
                  Import CSV to reconcile and categorise transactions
                </RNText>
              </View>
              <Pressable
                onPress={() => setShowStatement(true)}
                style={{
                  flexDirection: "row", alignItems: "center", justifyContent: "center", gap: spacing.sm,
                  paddingVertical: 12, borderRadius: radius.md,
                  borderWidth: 1, borderColor: palette.primary,
                }}
              >
                <Ionicons name="cloud-upload-outline" size={18} color={palette.primary} />
                <RNText style={{ color: palette.primary, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body, fontSize: typography.body }}>
                  Upload Statement
                </RNText>
              </Pressable>
            </Card>
          </View>
        )}
        <ErrorBanner message={error} />
      </Screen>

      <AddExpenseModal
        visible={showAddExpense}
        onClose={() => setShowAddExpense(false)}
        onSaved={() => { setShowAddExpense(false); loadScreen({ silent: true }); }}
      />
      <StatementUploadSheet
        visible={showStatement}
        onClose={() => setShowStatement(false)}
      />
    </View>
  );
}

export {
  PastorHomeScreen,
  PastorServicesScreen,
  PastorFinanceScreen,
  PastorCareScreen,
  PastorCommsScreen,
  PastorMoreScreen,
  ServiceComposerScreen,
  BroadcastComposerScreen,
  CareDetailScreen,
  PastorTabBar,
  MemberTabIcon,
};
