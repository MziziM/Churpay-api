import { isoDateFieldProps, typeIsoDate } from "../utils/dateTyping";
import { readMoney } from "../utils/money";
import React, { useState, useEffect, useMemo, useCallback, useContext } from "react";
import { SkeletonCards } from "../components/ui/skeleton";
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
  Linking,
  Modal,
  KeyboardAvoidingView,
  Platform,
  Keyboard,
  BackHandler,
} from "react-native";
import { Ionicons } from "@expo/vector-icons";
import Svg, { Path, Circle, Rect, Text as SvgText, G, Line } from "react-native-svg";
import { useTheme } from "../components/ui/theme";
import { Screen, TwoColumns } from "../components/ui/Screen";
import { Card } from "../components/ui/Card";
import { PrimaryButton } from "../components/ui/PrimaryButton";
import { TextField } from "../components/ui/TextField";
import { LiquidGlassSurface } from "../components/ui/LiquidGlassSurface";
import { AuthContext } from "../context/AuthContext";
import { Illo, Bricks, StatusWord, Avatar, Circ, SmallButton, AltRow, Field, OptToggle, servingIllo } from "../components/ui/sunset";
// tr() reads the language in use; every component below also calls useI18n() so it redraws when the language changes.
import { tr as t, tk, useI18n } from "../lib/i18n";
import { TeamPeopleCard, VolunteerDetail } from "./VolunteerDetail";
import { ui, useWindowWidth } from "../components/ui/scale";
import {
  getPastorDiary,
  createPastorEngagement,
  updatePastorEngagement,
  deletePastorEngagement,
  getPastorOverview,
  getPastorFinanceOverview,
  listAdminChurchLifeCashCounts,
  confirmAdminChurchLifeCashCount,
  getAdminRecentTransactions,
  listAdminCashGivings,
  listAdminExpenses,
  createAdminExpense,
  listAdminChurchLifeServices,
  getChurchLifeServicePlan,
  getAdminServicePlanning,
  getAdminServing,
  listAdminTestimonies,
  approveTestimony,
  declineTestimony,
  getServingRatings,
  rateVolunteer,
  listChurchLifeVolunteerSchedules,
  listAdminChurchLifeSchedules,
  listAdminScheduleAssignments,
  listAdminChurchLifeFollowups,
  updateAdminChurchLifeFollowup,
  listAdminChurchLifePrayerRequests,
  replyAdminChurchLifePrayerRequest,
  listAdminChurchLifeApologies,
  listChurchHelpRequests,
  acknowledgeAdminChurchLifeApology,
  listAdminChurchLifeBroadcasts,
  listAdminChurchLifeBroadcastAudiences,
  listAdminChurchLifeBroadcastTemplates,
  createAdminChurchLifeService,
  createAdminChurchLifeBroadcast,
  closePrayerRequest,
  getToken,
  searchAdminChurchLifeCheckInMembers,
  recordChurchLifeNewConvertDecision,
  getPurchase,
  getMyChurchProfile,
} from "../api";
import { appAlert } from "../components/ui/notice";
import { ChurchHeader, useChurchLook } from "../components/ui/ChurchHeader";
import * as NL from "../components/newlook";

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
  if (hour < 12) return t("Good morning");
  if (hour < 18) return t("Good afternoon");
  return t("Good evening");
};
const PASTOR_NAME_PREFIXES = new Set(["pastor", "ps", "ps.", "rev", "rev.", "reverend", "dr", "dr.", "bishop", "apostle", "prophet", "elder"]);
const getPastorFirstName = (profile) => {
  const parts = String(profile?.fullName || profile?.name || "").trim().split(/\s+/).filter(Boolean);
  while (parts.length > 1 && PASTOR_NAME_PREFIXES.has(parts[0].toLowerCase())) parts.shift();
  return parts[0] || t("Pastor");
};
const getPastorAvatarInitials = (profile) => getProfilePhotoInitials(profile) || "P";
// Church Life on Starter (2026-11-10): a Growth-only part answers 402 growthOnly. It becomes an empty part marked
// growthOnly, so the rest of the screen still loads, and the screen shows one quiet "On Churpay Growth" note.
export const GROWTH_ONLY_MESSAGE = "This is part of Churpay Growth.";
export const isGrowthOnlyError = (err) => Number(err?.status || 0) === 402 && (err?.data?.growthOnly === true || err?.code === "CHURPAY_GROWTH_ACTIVE_REQUIRED");
const anyGrowthOnly = (results) => (Array.isArray(results) ? results : []).some((r) => r && r.growthOnly === true);
const readPastorScreenData = async (reader, fallback) => {
  try {
    return await reader();
  } catch (err) {
    const statusCode = Number(err?.status || 0);
    if (statusCode === 404) return fallback;
    if (isGrowthOnlyError(err)) return { ...(fallback || {}), growthOnly: true };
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
    lastServiceName: lastService?.serviceName || t("Last service"),
    lastServiceDate: lastService?.serviceDate || lastService?.startsAt || null,
    lastAttendance: pickPastorMetricNumber(lastService, PASTOR_ATTENDANCE_KEYS),
    lastVisitors: pickPastorMetricNumber(lastService, PASTOR_VISITOR_KEYS),
    lastConverts: pickPastorMetricNumber(lastService, PASTOR_CONVERT_KEYS),
    days30Attendance: sum(last30, PASTOR_ATTENDANCE_KEYS),
    days30Visitors: sum(last30, PASTOR_VISITOR_KEYS),
    days30Converts: sum(last30, PASTOR_CONVERT_KEYS),
  };
};

// The portal saves each item's illustration (picked, or matched from its name); older items fall back to their kind.
const PASTOR_PLAN_ILLOS = { SONG: "ob-piano", READING: "ob-statement", PRAYER: "ob-pray", MESSAGE: "ob-mic", TESTIMONY: "ob-mic", OTHER: "ob-cal" };
const planItemIllo = (item) => (/^ob-[a-z-]+$/.test(String(item?.illo || "")) ? item.illo : PASTOR_PLAN_ILLOS[item?.kind] || "ob-cal");
const PASTOR_PLAN_LABELS = { SONG: tk("Song"), READING: tk("Reading"), PRAYER: tk("Prayer"), MESSAGE: tk("Message"), TESTIMONY: tk("Testimony"), OTHER: tk("Other") };
const PASTOR_FOLLOWUP_LABELS = {
  NEW_CONVERTS: tk("New convert welcome"),
  NEW_CONVERT: tk("New convert welcome"),
  FIRST_TIME_VISITOR: tk("First-time visitor call"),
  FIRST_TIME_VISITORS: tk("First-time visitor call"),
  VISITOR: tk("Visitor follow-up"),
  HOSPITAL: tk("Hospital visit"),
  HOSPITAL_VISIT: tk("Hospital visit"),
  BEREAVEMENT: tk("Bereavement visit"),
  MISSED_SUNDAYS: tk("Missed Sundays"),
  ABSENTEE: tk("Missed Sundays"),
  APOLOGY: tk("Apology follow-up"),
  PRAYER: tk("Prayer"),
  BIRTHDAY: tk("Birthday call"),
};
const CLOSED_PASTOR_STATUSES = new Set(["DONE", "CLOSED", "COMPLETED", "CANCELLED", "CANCELED", "ANSWERED", "DISMISSED"]);
const PASTOR_TEAL = "#09A895";

const pastorDate = (value) => {
  const date = value ? new Date(value) : null;
  return date && Number.isFinite(date.getTime()) ? date : null;
};
const pastorWeekBounds = (anchor = new Date()) => {
  const start = new Date(anchor);
  start.setHours(0, 0, 0, 0);
  start.setDate(start.getDate() - start.getDay());
  const end = new Date(start);
  end.setDate(end.getDate() + 7);
  return { start, end };
};
const isPastorThisWeek = (value, anchor = new Date()) => {
  const date = pastorDate(value);
  if (!date) return false;
  const { start, end } = pastorWeekBounds(anchor);
  return date >= start && date < end;
};
const isPastorThisMonth = (value, anchor = new Date()) => {
  const date = pastorDate(value);
  return !!date && date.getFullYear() === anchor.getFullYear() && date.getMonth() === anchor.getMonth();
};
const formatPastorDay = (value) => {
  const date = pastorDate(value);
  if (!date) return t("This week");
  return date.toLocaleDateString("en-ZA", { weekday: "short", day: "numeric", month: "short" });
};
const formatPastorCurrency = (value) => `R${Math.round(Number(value || 0)).toLocaleString("en-ZA").replace(/,/g, " ")}`;
const formatPastorMoney = (value) => {
  const number = Number(value || 0);
  const [whole, dec] = Math.abs(number).toFixed(2).split(".");
  return `${number < 0 ? "-" : ""}R${whole.replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${dec}`;
};
const formatPastorLongDate = (date = new Date()) => date.toLocaleDateString("en-ZA", { weekday: "long", day: "numeric", month: "long" }).replace(/,/g, "");
const formatPastorShortDate = (value) => { const d = pastorDate(value); return d ? d.toLocaleDateString("en-ZA", { day: "numeric", month: "short" }).replace(/,/g, "") : ""; };
// "This Sunday" was printed for whatever service came next, even a Saturday one: name the service's real day
const pastorServiceDayLabel = (value) => {
  const d = pastorDate(value);
  if (!d) return t("This Sunday");
  const day = new Date(d.getFullYear(), d.getMonth(), d.getDate());
  const now = new Date(); const today = new Date(now.getFullYear(), now.getMonth(), now.getDate());
  const diff = Math.round((day - today) / 86400000);
  if (diff === 0) return t("Today");
  if (diff === 1) return t("Tomorrow");
  const name = [t("Sunday"), t("Monday"), t("Tuesday"), t("Wednesday"), t("Thursday"), t("Friday"), t("Saturday")][day.getDay()];
  return diff > 1 && diff < 7 ? t("This {day}", { day: name }) : name;
};
// Built-in groups the broadcast server understands (segmentKey). The Comms chips used to show made-up
// "Members" / "Volunteers" options that were never sent anywhere; these are real.
const PASTOR_BROADCAST_SEGMENTS = [
  { id: "segment:FIRST_TIME_VISITORS", name: tk("Visitors"), segmentKey: "FIRST_TIME_VISITORS" },
  { id: "segment:NEW_MEMBERS_30D", name: tk("New members"), segmentKey: "NEW_MEMBERS_30D" },
  { id: "segment:MISSED_3_WEEKS", name: tk("Missed 3 weeks"), segmentKey: "MISSED_3_WEEKS" },
];
const pastorSegmentFor = (id) => PASTOR_BROADCAST_SEGMENTS.find((row) => row.id === id) || null;
const formatPastorTime = (row) => {
  const raw = row?.startTime || row?.startsAt || "";
  if (/^\d{1,2}:\d{2}/.test(String(raw))) return String(raw).slice(0, 5);
  const d = pastorDate(raw);
  return d ? `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}` : "09:00";
};
const pastorServiceIllo = (name) => {
  const key = String(name || "").toLowerCase();
  if (/youth|camp|teen/.test(key)) return "ob-tent";
  if (/kids|children|sunday school/.test(key)) return "ob-child";
  if (/baptism|prayer|family|people/.test(key)) return "ob-people";
  if (/mission|outreach/.test(key)) return "ob-globe";
  return "ob-church";
};
const percentChange = (current, previous) => {
  const now = Number(current || 0);
  const before = Number(previous || 0);
  if (!before) return now > 0 ? 100 : 0;
  return Math.round(((now - before) / before) * 100);
};
const initialsForName = (value) => {
  const parts = String(value || "").trim().split(/\s+/).filter(Boolean);
  return (parts.length > 1 ? `${parts[0][0]}${parts[parts.length - 1][0]}` : parts[0]?.slice(0, 2) || "?").toUpperCase();
};
const readPastorOptionalFeature = async (reader, fallback) => {
  try {
    return await reader();
  } catch (err) {
    if ([403, 404, 503].includes(Number(err?.status || 0))) return fallback;
    if (isGrowthOnlyError(err)) return fallback;
    throw err;
  }
};

const PastorSectionLabel = ({ children }) => {
  const { palette, fonts } = useTheme();
  useI18n();
  return (
    <RNText style={{ color: withAlpha(palette.text, 0.36), fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body, fontSize: 12, letterSpacing: 1.44, textTransform: "uppercase" }}>
      {children}
    </RNText>
  );
};

// Locked pastors app (pastor-sunset.html, 2026-09-11): sizes are the prototype's pixels through ui() (392pt base).
const P_TEAL_DEEP = "#087F73";
// new look (pastor app demo 6ZCYcboMeuQZvUpgg8M6Xs, founder 2026-11-11): small mono caps above a block
const PMon = ({ children, style }) => {
  useI18n();
  return <NL.Label style={[{ marginTop: ui(2) }, style]}>{children}</NL.Label>;
};
// Every tab and page opens with the demo's header card (.k-ah): back circle, the page's drawing, its name in bold,
// then the page's own round button on the right.
const PTTL_ILLO = [
  [/servic|plan/i, "ob-church"], [/care|prayer|apolog/i, "ob-heart"], [/comms|broadcast|message/i, "ob-bell"],
  [/financ|giving|expense/i, "ob-bank"], [/volunteer|serving|team/i, "ob-greeter"], [/testimon/i, "ob-heart"],
  [/diary/i, "il-notes"], [/decision|convert/i, "ob-heart"], [/more/i, "ob-more"],
  [/money|transaction|fund/i, "ob-bank"], [/people|member/i, "ob-people"], [/setup|setting/i, "ob-switch"], [/sunday/i, "ob-church"],
];
const PTtl = ({ title, right = null, left = null, illo }) => {
  useI18n();
  const art = illo || (PTTL_ILLO.find(([re]) => re.test(String(title || ""))) || [null, "ob-church"])[1];
  return (
    <View style={{ flexDirection: "row", alignItems: "center", gap: NL.s(12), backgroundColor: NL.C.white, borderWidth: 1, borderColor: NL.C.line, borderRadius: NL.s(18), paddingVertical: NL.s(10), paddingHorizontal: NL.s(12) }}>
      {left}
      <NL.Drawing id={art} width={NL.s(40)} paper={NL.C.white} />
      <RNText numberOfLines={1} style={{ flex: 1, color: NL.C.ink, fontFamily: NL.F.semibold, fontSize: NL.s(21), letterSpacing: -NL.s(21) * 0.02 }}>{title}</RNText>
      {right}
    </View>
  );
};
const PChurchHd = ({ eyebrow, title, name }) => {
  const { palette, fonts } = useTheme();
  useI18n();
  return (
    <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(14) }}>
      <View style={{ flex: 1, minWidth: 0 }}>
        <RNText style={{ color: palette.faint || palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{eyebrow}</RNText>
        <RNText numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>{title}</RNText>
      </View>
      <Avatar size={ui(38)} name={name} />
    </View>
  );
};
// This Sunday (.k-next): the label, the service in bold, where and when, a teal bar for who has said yes, then
// "Open the plan" as the one black button
const PSundayCard = ({ eyebrow, title, meta, pct = 0, readiness, onPress }) => {
  useI18n();
  return (
    <Pressable accessibilityRole="button" onPress={onPress} style={({ pressed }) => ({ backgroundColor: NL.C.white, borderWidth: 1, borderColor: NL.C.line, borderRadius: NL.s(18), padding: NL.s(14), gap: NL.s(4), opacity: pressed ? 0.92 : 1 })}>
      <NL.Label>{eyebrow}</NL.Label>
      <RNText style={{ color: NL.C.ink, fontFamily: NL.F.semibold, fontSize: NL.s(22) }}>{title}</RNText>
      {meta ? <RNText style={{ color: NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(13) }}>{meta}</RNText> : null}
      <View style={{ height: NL.s(10), borderRadius: 999, backgroundColor: NL.C.soft, overflow: "hidden", marginVertical: NL.s(6) }}>
        <View style={{ width: `${Math.max(0, Math.min(100, Number(pct) || 0))}%`, height: "100%", borderRadius: 999, backgroundColor: NL.C.teal }} />
      </View>
      {readiness ? <RNText style={{ color: NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(13) }}>{readiness}</RNText> : null}
      {onPress ? <NL.SmallButton solid onPress={onPress} style={{ marginTop: NL.s(6) }}>{t("Open the plan")}</NL.SmallButton> : null}
    </Pressable>
  );
};
// Rows (.k-row): the drawing in a soft square, the title, then the status word in the small line; a row that opens
// something ends in a pill button (black when someone is waiting). Inside a PGroup the rows share one white card
// with hairlines between them; on its own a row is its own card.
const PGroupCtx = React.createContext(false);
const P_NEED = new Set(["late", "wait", "new"]);
// a fall is warm and a rise is teal (kept from the lock, founder 2026-10-19)
const P_FALL = "#B3261E";
const PRow = ({ icon = "ob-more", title, meta, status, kind = "ok", trailing, onPress, action }) => {
  useI18n();
  const inGroup = useContext(PGroupCtx);
  const need = P_NEED.has(kind);
  // a word to do something is a pill button (black when someone is waiting); a plain way into a page is a ›
  const end = trailing !== undefined ? trailing : onPress && (action || (need && status)) ? <NL.SmallButton solid={need && !!status} onPress={onPress}>{action || t("Open")}</NL.SmallButton> : onPress ? <RNText style={{ color: NL.C.faint, fontSize: NL.s(18) }}>›</RNText> : null;
  const row = <NL.Row illo={icon} title={title} detail={meta} word={status} need={need && !!status} right={end} onPress={onPress} />;
  return inGroup ? row : <NL.Card style={{ paddingVertical: 0 }}><PGroupClip>{row}</PGroupClip></NL.Card>;
};
// the first row's top hairline is clipped so a card never opens with a line
const PGroupClip = ({ children }) => (
  <View style={{ overflow: "hidden" }}>
    <View style={{ marginTop: -1 }}>{children}</View>
  </View>
);
// A card of rows (.k-card), with an optional heading and one button on its right (.k-ch)
const PGroup = ({ title, link, onLink, children, style }) => {
  const rows = React.Children.toArray(children).filter(Boolean);
  if (!rows.length) return null;
  return (
    <NL.Card style={style}>
      {title ? (
        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", paddingTop: NL.s(10), paddingBottom: NL.s(4) }}>
          <RNText style={{ color: NL.C.ink, fontFamily: NL.F.bold, fontSize: NL.s(15) }}>{title}</RNText>
          {link ? <NL.SmallButton onPress={onLink}>{link}</NL.SmallButton> : null}
        </View>
      ) : null}
      <PGroupCtx.Provider value={true}>
        <PGroupClip>{rows}</PGroupClip>
      </PGroupCtx.Provider>
    </NL.Card>
  );
};
// One team on a service, as on the portal's service plan: the team, then each person with the instrument or job of
// their role (Drums → drum kit, Keys, Choir…) and their answer (founder 2026-09-28).
const PTeamCard = ({ team }) => {
  const { palette, fonts } = useTheme();
  useI18n();
  const people = Array.isArray(team?.people) ? team.people : [];
  const going = people.filter((p) => p?.status !== "DECLINED");
  const accepted = people.filter((p) => p?.status === "CONFIRMED" || p?.status === "SERVED").length;
  const published = team?.status === "PUBLISHED";
  return (
    <View style={{ backgroundColor: NL.C.white, borderWidth: 1, borderColor: NL.C.line, borderRadius: NL.s(18), paddingVertical: ui(9), paddingHorizontal: ui(12) }}>
      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
        <Illo id={servingIllo({ teamName: team?.ministry_name, teamIllo: team?.illo, fallback: "ob-people" })} width={ui(44)} />
        <View style={{ flex: 1, minWidth: 0 }}>
          <RNText numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{team?.ministry_name || t("Team")}</RNText>
          <RNText numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>
            {people.length ? (published ? t("{a} of {b} accepted", { a: accepted, b: going.length }) : t(people.length === 1 ? tk("1 person · not asked yet") : tk("{n} people · not asked yet"), { n: people.length })) : t("Nobody on it yet")}
          </RNText>
        </View>
      </View>
      {people.map((p) => {
        const role = /^(member|volunteer)$/i.test(String(p?.role_name || "").trim()) ? "" : String(p?.role_name || "").trim();
        const [kind, word] = p?.status === "CONFIRMED" ? ["ok", t("Accepted")] : p?.status === "SERVED" ? ["ok", t("Served")] : p?.status === "DECLINED" ? ["late", t("Can't make it")] : published ? ["wait", t("Asked")] : ["off", t("Not asked yet")];
        return (
          <View key={String(p?.id)} style={{ flexDirection: "row", alignItems: "center", gap: ui(10), paddingTop: ui(7), marginTop: ui(7), borderTopWidth: 1, borderTopColor: palette.border, paddingLeft: ui(8) }}>
            <Illo id={servingIllo({ roleName: role, fallback: "ob-profile" })} width={ui(30)} />
            <View style={{ flex: 1, minWidth: 0 }}>
              <RNText numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.body, fontSize: ui(12.5) }}>{p?.full_name || t("Someone")}</RNText>
              {role || (p?.status === "DECLINED" && p?.reason) ? (
                <RNText numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11) }}>{[role, p?.status === "DECLINED" && p?.reason ? `“${p.reason}”` : null].filter(Boolean).join(" · ")}</RNText>
              ) : null}
            </View>
            <StatusWord kind={kind} size={ui(11.5)}>{word}</StatusWord>
          </View>
        );
      })}
    </View>
  );
};
const PPersonRow = ({ name, meta, status, kind = "wait", onPress }) => {
  useI18n();
  const inGroup = useContext(PGroupCtx);
  const need = P_NEED.has(kind);
  const row = (
    <Pressable accessibilityRole="button" onPress={onPress} style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: NL.s(12), paddingVertical: NL.s(10), borderTopWidth: 1, borderTopColor: NL.C.line, opacity: pressed ? 0.85 : 1 })}>
      <Avatar size={NL.s(40)} name={name} />
      <View style={{ flex: 1, minWidth: 0 }}>
        <RNText numberOfLines={1} style={{ color: NL.C.ink, fontFamily: NL.F.semibold, fontSize: NL.s(16) }}>{name}</RNText>
        {meta || status ? (
          <RNText numberOfLines={2} style={{ color: NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(13.5) }}>
            {status ? <NL.StatusWord need={need}>{status}</NL.StatusWord> : null}
            {status && meta ? " · " : null}
            {meta}
          </RNText>
        ) : null}
      </View>
      {onPress ? <NL.SmallButton solid={need && !!status} onPress={onPress}>{t("Open")}</NL.SmallButton> : null}
    </Pressable>
  );
  return inGroup ? row : <NL.Card style={{ paddingVertical: 0 }}><PGroupClip>{row}</PGroupClip></NL.Card>;
};
// Automatic follow-ups carry a machine note for the server's own bookkeeping ("[AUTO_RULE:AT_RISK_PREDICTED]
// RiskScore=65.29 Band=HIGH …"); pastors saw it as-is (2026-11-09 audit). Show it as a plain sentence instead.
const careNoteDate = (iso) => {
  const d = new Date(`${iso}T12:00:00`);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleDateString("en-ZA", { day: "numeric", month: "short", year: "numeric" });
};
function readableCareDetails(text) {
  const raw = String(text || "").trim();
  const m = raw.match(/^\[AUTO_RULE:([A-Z0-9_]+)\]\s*([\s\S]*)$/);
  if (!m) return raw;
  const [, rule, rest] = m;
  const date = (re) => (rest.match(re) || [])[1] || "";
  if (rule === "AT_RISK_PREDICTED") {
    const last = date(/LastService=(\d{4}-\d{2}-\d{2})/);
    return last ? t("Coming less often than before. Last at a service on {date}.", { date: careNoteDate(last) }) : t("Coming less often than before.");
  }
  if (rule === "MISSED_3_WEEKS") {
    const last = date(/Last check-in on (\d{4}-\d{2}-\d{2})/);
    return last ? t("Missed the last three weeks. Last checked in on {date}.", { date: careNoteDate(last) }) : t("Missed the last three weeks.");
  }
  if (rule === "FIRST_TIME_VISITOR") {
    const first = date(/First service on (\d{4}-\d{2}-\d{2})/);
    return first ? t("First service on {date}.", { date: careNoteDate(first) }) : "";
  }
  return rest.trim();
}
// Figures (.k-stats): white boxes with a hairline, the label, the number, one small line
const PStatBox = ({ label, value, small, smallColor, onPress }) => {
  const box = (
    <View style={{ backgroundColor: NL.C.white, borderWidth: 1, borderColor: NL.C.line, borderRadius: NL.s(14), paddingVertical: NL.s(10), paddingHorizontal: NL.s(12) }}>
      <RNText numberOfLines={1} style={{ color: NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(12) }}>{label}</RNText>
      <RNText adjustsFontSizeToFit numberOfLines={1} style={{ color: NL.C.ink, fontFamily: NL.F.medium, fontSize: NL.s(24), letterSpacing: -NL.s(24) * 0.02 }}>{value}</RNText>
      {small ? <RNText numberOfLines={1} style={{ color: smallColor || NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(11.5) }}>{small}</RNText> : null}
    </View>
  );
  return onPress ? <Pressable accessibilityRole="button" onPress={onPress} style={({ pressed }) => ({ flex: 1, opacity: pressed ? 0.88 : 1 })}>{box}</Pressable> : <View style={{ flex: 1 }}>{box}</View>;
};
const PTwo = ({ items = [] }) => {
  useI18n();
  return (
    <View style={{ flexDirection: "row", gap: NL.s(8) }}>
      {items.slice(0, 2).map((item, index) => (
        <PStatBox key={`${item.label}-${index}`} label={String(item.label || "").replace(/\s*·\s*$/, "")} value={item.value} small={[item.em, item.tail ? String(item.tail).trim() : null].filter(Boolean).join(" ")} smallColor={item.em ? (item.down ? P_FALL : NL.C.tealInk) : undefined} />
      ))}
    </View>
  );
};
const PTrio = ({ attendance = 0, delta = 0, visitors = 0, converts = 0, onPressConverts }) => {
  useI18n();
  const d = Number(delta || 0);
  return (
    <View style={{ flexDirection: "row", gap: NL.s(8) }}>
      <PStatBox label={t("Attended")} value={String(Number(attendance || 0))} small={d ? `${d > 0 ? "+" : "−"}${Math.abs(d)}` : null} smallColor={d < 0 ? P_FALL : NL.C.tealInk} />
      <PStatBox label={t("Visitors")} value={String(Number(visitors || 0))} />
      <PStatBox label={t("New converts")} value={String(Number(converts || 0))} onPress={onPressConverts} />
    </View>
  );
};
const PMonthBars = ({ data = [], currentIndex = -1 }) => {
  useI18n();
  const chartMax = Math.max(1, ...data.map((row) => Number(row?.amount || 0)));
  const isOn = (index) => index === currentIndex || (currentIndex < 0 && index === data.length - 1);
  return (
    <View>
      <View style={{ flexDirection: "row", alignItems: "flex-end", gap: NL.s(5), height: NL.s(70), marginTop: NL.s(10) }}>
        {data.map((row, index) => { const h = Math.max(NL.s(6), Math.round((Number(row?.amount || 0) / chartMax) * NL.s(70))); return <View key={String(row?.month || index)} style={{ flex: 1, height: h, borderTopLeftRadius: NL.s(4), borderTopRightRadius: NL.s(4), backgroundColor: isOn(index) ? NL.C.teal : NL.C.plate }} />; })}
      </View>
      <View style={{ flexDirection: "row", justifyContent: "space-between", paddingTop: NL.s(4), marginBottom: NL.s(8) }}>
        {data.map((row, index) => { const on = isOn(index); const show = on || index % 3 === 0; return <RNText key={String(row?.month || index)} style={{ flex: 1, textAlign: index === 0 ? "left" : index === data.length - 1 ? "right" : "center", color: on ? NL.C.ink : NL.C.faint, fontFamily: on ? NL.F.medium : NL.F.regular, fontSize: NL.s(10.5) }}>{show ? String(row?.label || "").slice(0, 3) : ""}</RNText>; })}
      </View>
    </View>
  );
};
// Pill buttons, the same AltRow the member app uses: a word between dots looked like a label (founder 2026-10-27).
const PAlt = ({ actions = [], style }) => (
  <AltRow actions={actions.map((action) => ({ ...action, danger: action.tone === "danger" }))} style={[{ marginBottom: ui(14) }, style]} />
);
// Purchase (founder 2026-10-27): on Home only when something waits for the pastor's yes; it loads itself and says
// nothing on a plan without Purchase or when the request fails
const PPurchaseWaiting = ({ navigation }) => {
  const { t } = useI18n();
  const [waiting, setWaiting] = useState([]);
  useEffect(() => {
    let live = true;
    getPurchase()
      .then((d) => {
        if (!live) return;
        const role = String(d?.me?.role || "").toLowerCase();
        setWaiting((Array.isArray(d?.requests) ? d.requests : []).filter((x) => x.status === "AWAITING_APPROVAL" && (x.waitingRoles || []).includes(role)));
      })
      .catch(() => {});
    return () => { live = false; };
  }, []);
  if (!waiting.length) return null;
  const first = waiting[0];
  const amount = "R" + Math.round(Number(first.amount) || 0).toLocaleString("en-ZA").replace(/[\u00a0\u202f,]/g, "\u00a0");
  return (
    <PRow
      icon="ob-checklist"
      title={waiting.length === 1 ? `${first.title} · ${amount}` : t("{n} purchases wait for your yes", { n: waiting.length })}
      meta={waiting.length === 1 ? t("Purchase · waiting for your yes") : t("Purchase · tap to see them")}
      status={t("Your turn")}
      kind="wait"
      onPress={() => navigation.navigate("Purchase", waiting.length === 1 ? { openId: first.id } : undefined)}
    />
  );
};
// the page's one main action: the demo's big black pill (.k-cta)
const PWideButton = ({ label, icon, onPress, disabled }) => {
  useI18n();
  return <NL.Button onPress={onPress} disabled={disabled}>{label}</NL.Button>;
};
const PastorScreenTitle = ({ children, profile }) => {
  const { palette, fonts } = useTheme();
  useI18n();
  return (
    <View style={{ flexDirection: "row", alignItems: "flex-start", justifyContent: "space-between", gap: 16 }}>
      <RNText style={{ flex: 1, color: palette.text, fontFamily: fonts.display, fontSize: 30, lineHeight: 34, letterSpacing: -0.8 }}>{children}</RNText>
      <View style={{ width: 46, height: 46, borderRadius: 23, alignItems: "center", justifyContent: "center", backgroundColor: withAlpha(PASTOR_TEAL, 0.12) }}>
        <RNText style={{ color: PASTOR_TEAL, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body, fontSize: 15 }}>{getPastorAvatarInitials(profile)}</RNText>
      </View>
    </View>
  );
};

const PastorDarkCard = ({ title, meta, action, onPress, progress }) => {
  const { palette, fonts, art } = useTheme();
  useI18n();
  const pct = typeof progress === "number" ? Math.round(Math.max(0, Math.min(1, progress)) * 100) : null;
  return (
    <Pressable onPress={onPress} style={({ pressed }) => ({ borderRadius: 22, overflow: "hidden", backgroundColor: palette.action, opacity: pressed ? 0.92 : 1 })}>
      <View style={{ height: 96, backgroundColor: art.sky, justifyContent: "flex-end", overflow: "hidden" }}>
        <Illo id="il-sunday" width={400} style={{ alignSelf: "center" }} />
      </View>
      <View style={{ padding: 16, gap: 4 }}>
        <RNText style={{ color: palette.onAction, fontFamily: fonts.display, fontSize: 20, lineHeight: 24, letterSpacing: -0.3 }}>{title}</RNText>
        {meta ? <RNText style={{ color: withAlpha(palette.onAction, 0.7), fontFamily: fonts.body, fontSize: 12.5, lineHeight: 17 }}>{meta}</RNText> : null}
        {pct !== null ? <Bricks pct={pct} style={{ marginTop: 8 }} /> : null}
        {action ? <RNText style={{ color: palette.onAction, fontFamily: fonts.bodyMedium, fontSize: 13, marginTop: 6 }}>{action}</RNText> : null}
      </View>
    </Pressable>
  );
};

const PastorListRow = ({ title, meta, right, tone = "neutral", initials, onPress, last = false, icon }) => {
  const { palette, fonts, radius } = useTheme();
  useI18n();
  const kind = tone === "danger" ? "late" : tone === "warning" ? "wait" : tone === "teal" ? "new" : "off";
  return (
    <Pressable onPress={onPress} style={({ pressed }) => ({ minHeight: 60, paddingVertical: 10, paddingHorizontal: 12, marginBottom: last ? 0 : 8, flexDirection: "row", alignItems: "center", gap: 12, borderRadius: radius.md, backgroundColor: palette.card, opacity: pressed ? 0.85 : 1 })}>
      {icon ? <Illo id={icon} width={40} /> : initials ? <View style={{ width: 40, height: 40, borderRadius: 20, backgroundColor: "#C98A5B", alignItems: "center", justifyContent: "center" }}><RNText style={{ color: "#fff", fontFamily: fonts.bodyMedium, fontSize: 13 }}>{initials}</RNText></View> : null}
      <View style={{ flex: 1, gap: 2 }}>
        <RNText numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: 14.5, lineHeight: 19 }}>{title}</RNText>
        {meta ? <RNText numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: 12.5, lineHeight: 17 }}>{meta}</RNText> : null}
      </View>
      {right ? (tone === "neutral" ? <RNText style={{ color: palette.muted, fontFamily: fonts.bodyMedium, fontSize: 12.5 }}>{right}</RNText> : <StatusWord kind={kind}>{right}</StatusWord>) : null}
    </Pressable>
  );
};

const PastorMetricBlock = ({ value, label, tone = "teal" }) => {
  const { palette, fonts } = useTheme();
  useI18n();
  const tones = {
    teal: { background: withAlpha(PASTOR_TEAL, 0.11), value: PASTOR_TEAL, label: PASTOR_TEAL },
    gold: { background: "rgba(212,147,37,0.14)", value: "#A86E13", label: "#8D611D" },
    neutral: { background: withAlpha(palette.text, 0.06), value: palette.text, label: palette.muted },
  };
  const colors = tones[tone] || tones.neutral;
  return (
    <LiquidGlassSurface fallbackColor={colors.background} tintColor={withAlpha(colors.value, 0.12)} style={{ flex: 1, minHeight: 112, borderRadius: 18, padding: 14, justifyContent: "space-between", borderWidth: StyleSheet.hairlineWidth, borderColor: "rgba(255,255,255,0.62)" }}>
      <RNText adjustsFontSizeToFit minimumFontScale={0.68} numberOfLines={1} style={{ color: colors.value, fontFamily: fonts.display, fontSize: 21 }}>
        {value}
      </RNText>
      <RNText style={{ color: colors.label, fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body, fontSize: 12, lineHeight: 16 }}>
        {label}
      </RNText>
    </LiquidGlassSurface>
  );
};

// ---------------------------------------------------------------------------
// PASTOR_TABS / storage key
// ---------------------------------------------------------------------------
const PASTOR_TABS = [
  { key: "home", label: tk("Home"), screen: "PastorHome", icon: "home-outline", iconActive: "home" },
  { key: "services", label: tk("Services"), screen: "PastorServices", icon: "business-outline", iconActive: "business" },
  { key: "finance", label: tk("Finance"), screen: "PastorFinance", icon: "cash-outline", iconActive: "cash" },
  { key: "care", label: tk("Care"), screen: "PastorCare", icon: "heart-outline", iconActive: "heart" },
  { key: "comms", label: tk("Comms"), screen: "PastorComms", icon: "chatbubble-ellipses-outline", iconActive: "chatbubble-ellipses" },
  { key: "more", label: tk("More"), screen: "PastorMore", icon: "ellipsis-horizontal", iconActive: "ellipsis-horizontal" },
];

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
  useI18n();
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
  useI18n();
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

// the shared skeleton (src/components/ui/skeleton.js): a card shape that breathes, instead of blank boxes
const LoadingCards = ({ count = 3 }) => <SkeletonCards count={count} />;

const ErrorBanner = ({ message }) => {
  const { palette, spacing, typography, fonts } = useTheme();
  useI18n();
  if (!message) return null;
  if (message === GROWTH_ONLY_MESSAGE || message === t(GROWTH_ONLY_MESSAGE)) return <GrowthNote />;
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

/** The quiet card a Starter church sees where a Growth part would be (2026-11-10), instead of a red error. */
export const GrowthNote = () => {
  const { palette, fonts } = useTheme();
  useI18n();
  return (
    <View style={{ flexDirection: "row", alignItems: "center", gap: ui(12), backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(12), paddingHorizontal: ui(14) }}>
      <Illo id="il-growth" width={ui(52)} />
      <View style={{ flex: 1, minWidth: ui(0), gap: ui(2) }}>
        <RNText style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{t("On Churpay Growth")}</RNText>
        <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>
          {t("Rosters, care follow-ups, events, groups and reports come with Churpay Growth. Your church admin can start a 30-day trial in the portal.")}
        </RNText>
      </View>
    </View>
  );
};

const Body = ({ children, muted }) => {
  const { palette, typography } = useTheme();
  useI18n();
  return (
    <RNText style={{ lineHeight: 22, color: muted ? palette.muted : palette.text, fontSize: typography.body }}>
      {children}
    </RNText>
  );
};

// RoleActionRow — used in PastorCareScreen
const RoleActionRow = ({ actions = [] }) => {
  const { spacing, palette, radius, typography, fonts } = useTheme();
  useI18n();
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
  useI18n();
  const viewportWidth = useWindowWidth(); // live on a fold: see scale.js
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
// Any staff tab set (pastor, admin workspace) draws this bar: the member app's MemberTabBar, measure for measure.
const StaffPillBar = ({ tabs, active, onChange }) => {
  const { palette, fonts, scheme } = useTheme();
  useI18n();
  return (
    <View
      style={{
        // new look (artifact .k-tab): the member bar's white pill with a hairline
        height: ui(60),
        borderRadius: 999,
        backgroundColor: palette.card,
        borderWidth: 1,
        borderColor: palette.border,
        padding: ui(5),
        flexDirection: "row",
        alignItems: "center",
        gap: ui(2),
      }}
    >
      {tabs.map((tab) => {
        const selected = tab.key === active;
        const color = selected ? palette.onAction : palette.muted;
        return (
          <Pressable
            key={tab.key}
            accessibilityRole="tab"
            accessibilityState={{ selected }}
            onPress={() => { if (!selected) onChange(tab.key); }}
            style={({ pressed }) => ({
              flex: selected ? 1.2 : 1,
              height: ui(48),
              borderRadius: 999,
              alignItems: "center",
              justifyContent: "center",
              gap: ui(3),
              backgroundColor: selected ? palette.action : "transparent",
              opacity: pressed ? 0.86 : 1,
            })}
          >
            <MemberTabIcon tabKey={tab.icon} color={color} />
            <RNText numberOfLines={1} adjustsFontSizeToFit minimumFontScale={0.75} style={{ color, fontFamily: fonts.bodyMedium || fonts.body, fontSize: ui(10), letterSpacing: -0.1 }}>
              {tab.label}
            </RNText>
          </Pressable>
        );
      })}
    </View>
  );
};

const PASTOR_TAB_ICON = { home: "PastorHome", services: "PastorServices", finance: "Give", care: "PastorCare", comms: "PastorComms", more: "PastorMore" };

const PastorTabBar = ({ navigation, activeTab }) => (
  <StaffPillBar
    tabs={PASTOR_TABS.map((tab) => ({ ...tab, label: t(tab.label), icon: PASTOR_TAB_ICON[tab.key] }))}
    active={activeTab}
    onChange={(key) => {
      const tab = PASTOR_TABS.find((row) => row.key === key);
      if (!tab) return;
      const stackNavigation = findStackNavigationWithRoute(navigation, tab.screen) || navigation;
      stackNavigation.replace(tab.screen);
    }}
  />
);

const PastorHeaderRow = ({ title, subtitle, profile }) => {
  const { palette, spacing, typography, radius, fonts } = useTheme();
  useI18n();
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
  useI18n();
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
  const { spacing, palette, fonts } = useTheme();
  useI18n();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [overview, setOverview] = useState({ attention: {}, snapshot: {}, generatedAt: null });
  const [finance, setFinance] = useState(null);
  const [services, setServices] = useState([]);
  const [schedules, setSchedules] = useState([]);
  const [followups, setFollowups] = useState([]);
  const [prayerRequests, setPrayerRequests] = useState([]);
  const todayIso = useMemo(() => new Date().toISOString().slice(0, 10), []);
  const pastorFirstName = useMemo(() => getPastorFirstName(profile), [profile]);
  const pastorGreeting = useMemo(() => getPastorGreeting(), []);
  const churchLook = useChurchLook(profile, getMyChurchProfile);
  const pastorLogo = String(profile?.churchLogoUrl || profile?.organizationLogoUrl || profile?.logoUrl || "").trim();
  const pastorHasLook = !!(churchLook?.coverUrl || pastorLogo);

  const loadScreen = useCallback(
    async ({ silent = false } = {}) => {
      if (!ready) return;
      try {
        if (!silent) setLoading(true);
        setError("");
        const [overviewRes, financeRes, servicesRes, schedulesRes, followupsRes, prayerRes] = await Promise.all([
          readPastorScreenData(() => getPastorOverview(), { attention: {}, snapshot: {}, generatedAt: null }),
          readPastorOptionalFeature(() => getPastorFinanceOverview(), null),
          readPastorScreenData(() => listAdminChurchLifeServices({ limit: 120 }), { services: [] }),
          readPastorScreenData(() => listAdminChurchLifeSchedules({ limit: 40, fromDate: todayIso }), {
            schedules: [],
          }),
          readPastorScreenData(() => listAdminChurchLifeFollowups({ limit: 80 }), { followups: [], featureUnavailable: true }),
          readPastorScreenData(() => listAdminChurchLifePrayerRequests({ limit: 40 }), { prayerRequests: [] }),
        ]);
        setOverview({
          attention: overviewRes?.attention || {},
          snapshot: overviewRes?.snapshot || {},
          generatedAt: overviewRes?.generatedAt || null,
        });
        setFinance(financeRes);
        setServices(Array.isArray(servicesRes?.services) ? servicesRes.services : []);
        setSchedules(Array.isArray(schedulesRes?.schedules) ? schedulesRes.schedules : []);
        setFollowups(Array.isArray(followupsRes?.followups) ? followupsRes.followups : []);
        setPrayerRequests(Array.isArray(prayerRes?.prayerRequests) ? prayerRes.prayerRequests : []);
        if (anyGrowthOnly([servicesRes, schedulesRes, followupsRes, prayerRes])) setError(GROWTH_ONLY_MESSAGE);
      } catch (err) {
        setError(err?.message || t("Could not load Pastor Home"));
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

  const nextServiceSchedule = useMemo(() => {
    const rows = (Array.isArray(schedules) ? schedules : []).filter((row) =>
      nextService?.id
        ? String(row?.serviceId || "") === String(nextService.id)
        : String(row?.scheduleDate || "") === String(nextService?.serviceDate || "")
    );
    const summary = rows.reduce((acc, row) => ({ assignments: acc.assignments + Number(row?.assignmentCount || 0), confirmed: acc.confirmed + Number(row?.confirmedCount || 0) }), { assignments: 0, confirmed: 0 });
    const gaps = Math.max(Number(nextService?.openRoleCount || nextService?.openServingGaps || 0), summary.assignments - summary.confirmed, 0);
    return { ...summary, gaps };
  }, [nextService, schedules]);

  const pastServices = useMemo(() => (Array.isArray(services) ? services : []).filter((row) => String(row?.serviceDate || "") < todayIso).sort((a, b) => String(b?.serviceDate || "").localeCompare(String(a?.serviceDate || ""))), [services, todayIso]);
  const lastService = pastServices[0] || null;
  const priorService = pastServices[1] || null;
  const lastAttendance = pickPastorMetricNumber(lastService, PASTOR_ATTENDANCE_KEYS) || Number(overview?.snapshot?.attendanceThisSunday || 0);
  const priorAttendance = pickPastorMetricNumber(priorService, PASTOR_ATTENDANCE_KEYS);
  const attendanceDelta = lastAttendance - priorAttendance;
  const lastVisitors = pickPastorMetricNumber(lastService, PASTOR_VISITOR_KEYS) || Number(overview?.attention?.firstTimeGuests || 0);
  const lastConverts = Number(overview?.snapshot?.newConvertsThisSunday || 0) || (Array.isArray(followups) ? followups : []).filter((row) => String(row?.followupType || "").toUpperCase() === "NEW_CONVERTS" && (!lastService?.serviceDate || String(row?.serviceDate || "").slice(0, 10) === String(lastService.serviceDate).slice(0, 10))).length;
  const attentionRows = useMemo(() => {
    const now = new Date();
    const overdue = (Array.isArray(followups) ? followups : []).filter((row) => !CLOSED_PASTOR_STATUSES.has(String(row?.status || "").toUpperCase()) && String(row?.assignedMemberId || "") === String(profile?.id || "") && pastorDate(row?.dueAt) && pastorDate(row.dueAt) < now);
    const newPrayer = (Array.isArray(prayerRequests) ? prayerRequests : []).filter((row) => String(row?.status || "NEW").toUpperCase() === "NEW");
    return [overdue.length ? { key: "overdue", title: overdue[0]?.title || t("Visit {name}", { name: overdue[0]?.personName || t("member") }), meta: t("Overdue · assigned to you"), color: palette.danger } : null, newPrayer.length ? { key: "prayer", title: t(newPrayer.length === 1 ? tk("1 new prayer request") : tk("{n} new prayer requests"), { n: newPrayer.length }), meta: t("Needs care this week"), color: PASTOR_TEAL } : null].filter(Boolean).slice(0, 2);
  }, [followups, palette.danger, prayerRequests, profile?.id]);
  const currentMonthIndex = (finance?.monthlyGiving || []).findIndex((row) => String(row?.month || "") === todayIso.slice(0, 7));
  const currentMonthGiving = Number(finance?.thisMonthGiving || 0);
  const previousMonthGiving = Number(finance?.monthlyGiving?.[currentMonthIndex - 1]?.amount || 0);
  const monthVisitors = (Array.isArray(services) ? services : []).filter((row) => String(row?.serviceDate || "").startsWith(todayIso.slice(0, 7))).reduce((sum, row) => sum + pickPastorMetricNumber(row, PASTOR_VISITOR_KEYS), 0);
  const monthConverts = Number(overview?.snapshot?.newConverts || 0) || (Array.isArray(followups) ? followups : []).filter((row) => ["NEW_CONVERT", "NEW_CONVERTS"].includes(String(row?.followupType || "").toUpperCase())).length;
  const monthName = new Date().toLocaleDateString("en-ZA", { month: "long" });
  const previousMonthName = new Date(new Date().getFullYear(), new Date().getMonth() - 1, 1).toLocaleDateString("en-ZA", { month: "long" });
  const givingDelta = percentChange(currentMonthGiving, previousMonthGiving);
  const readinessPct = nextServiceSchedule.assignments ? Math.round((nextServiceSchedule.confirmed / nextServiceSchedule.assignments) * 100) : 0;
  const readinessLine = !nextService ? "" : nextServiceSchedule.assignments ? t("{a} of {b} confirmed", { a: nextServiceSchedule.confirmed, b: nextServiceSchedule.assignments }) + (nextServiceSchedule.gaps ? " · " + t(nextServiceSchedule.gaps === 1 ? tk("1 role still open") : tk("{n} roles still open"), { n: nextServiceSchedule.gaps }) : "") : t("No team scheduled yet");
  const oldestNewPrayer = (Array.isArray(prayerRequests) ? prayerRequests : []).filter((row) => String(row?.status || "NEW").toUpperCase() === "NEW").map((row) => pastorDate(row?.createdAt)).filter(Boolean).sort((a, b) => a - b)[0];
  const homeSummary = [
    attentionRows.find((row) => row.key === "overdue") ? t("Overdue · assigned to you") : null,
    attentionRows.find((row) => row.key === "prayer")?.title || null,
    nextService && nextServiceSchedule.assignments ? t("{a} of {b} confirmed", { a: nextServiceSchedule.confirmed, b: nextServiceSchedule.assignments }) : null,
  ].filter(Boolean).join(" · ");

  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="home" />}
    >
      {booting || loading || !ready ? (
        <LoadingCards count={3} />
      ) : (
        <View style={{ gap: ui(12) }}>
          {/* pastor app demo (founder 2026-11-11): Home is one card — the church's cover, logo and name, then the
              greeting and what needs the pastor today */}
          <NL.HomeCard
            coverUri={churchLook?.coverUrl}
            coverFocus={churchLook?.coverFocus}
            logoUri={pastorLogo}
            initials={initialsForName(profile?.churchName || profile?.organization?.name)}
            churchName={profile?.churchName || profile?.organization?.name || t("Your church")}
            place={formatPastorLongDate()}
            greeting={t(new Date().getHours() < 12 ? tk("Morning, Pastor {name}.") : new Date().getHours() < 18 ? tk("Afternoon, Pastor {name}.") : tk("Evening, Pastor {name}."), { name: pastorFirstName })}
          >
            {homeSummary ? <RNText style={{ color: NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(13) }}>{homeSummary}</RNText> : null}
          </NL.HomeCard>
          <TwoColumns
          left={<>
          <PGroup title={t("This Sunday")}>
            <PRow
              icon="ob-church"
              title={nextService ? `${formatPastorTime(nextService)} ${nextService.serviceName || t("Celebration")}` : t("No service scheduled")}
              meta={nextService ? [`${pastorServiceDayLabel(nextService.serviceDate)} · ${formatPastorShortDate(nextService.serviceDate)}`, readinessLine].filter(Boolean).join(" · ") : t("Plan the next service under Services.")}
              action={t("Open")}
              onPress={() => navigation.navigate("PastorServices")}
            />
            {nextService && nextServiceSchedule.gaps ? (
              <PRow icon="ob-greeter" title={t(nextServiceSchedule.gaps === 1 ? tk("1 role still open") : tk("{n} roles still open"), { n: nextServiceSchedule.gaps })} status={t("Open")} kind="wait" meta={t("Volunteers")} onPress={() => navigation.navigate("PastorVolunteers")} />
            ) : null}
          </PGroup>
          <PGroup title={t("Needs you")}>
            <PPurchaseWaiting navigation={navigation} />
            {attentionRows.map((item) => (
              <PRow key={item.key} icon={item.key === "overdue" ? "ob-medical" : "ob-pray"} title={item.title} meta={item.key === "overdue" ? t("Follow-up · assigned to you") : oldestNewPrayer ? t("Since {day}", { day: oldestNewPrayer.toLocaleDateString("en-ZA", { weekday: "long" }) }) : t("This week")} status={item.key === "overdue" ? t("Overdue") : t("New")} kind={item.key === "overdue" ? "late" : "new"} onPress={() => navigation.navigate("PastorCare")} />
            ))}
          </PGroup>
          </>}
          right={<>
          <PMon>{t("Last Sunday")}</PMon>
          <PTrio attendance={lastAttendance} delta={attendanceDelta} visitors={lastVisitors} converts={lastConverts} onPressConverts={() => navigation.navigate("PastorCare")} />
          <PGroup title={t("This month")}>
            <PRow icon="ob-coins" title={t("Given in {month}", { month: monthName })} status={formatPastorCurrency(currentMonthGiving)} meta={`${givingDelta >= 0 ? "▲" : "▼"}${Math.abs(givingDelta)}% ${t("vs {month}", { month: previousMonthName })}`} onPress={() => navigation.navigate("PastorFinance")} />
            <PRow icon="ob-greeter" title={t("First-time visitors")} status={String(monthVisitors)} onPress={() => navigation.navigate("PastorCare")} />
          </PGroup>
          </>}
          />
        </View>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function PastorServicesScreen({ navigation }) {
  const { spacing, palette, fonts, scheme } = useTheme();
  useI18n();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [showPast, setShowPast] = useState(false);
  const [services, setServices] = useState([]);
  const [schedules, setSchedules] = useState([]);
  const [overview, setOverview] = useState({ attention: {}, snapshot: {}, trend: { weeks: [] }, generatedAt: null });
  const todayIso = useMemo(() => new Date().toISOString().slice(0, 10), []);

  const loadScreen = useCallback(
    async ({ silent = false } = {}) => {
      if (!ready) return;
      try {
        if (!silent) setLoading(true);
        setError("");
        const [servicesRes, schedulesRes, overviewRes] = await Promise.all([
          readPastorScreenData(() => listAdminChurchLifeServices({ limit: 120 }), { services: [] }),
          // the CHURCH's schedules. listChurchLifeVolunteerSchedules is the signed-in person's own roster, so a
          // pastor only ever saw the teams they personally serve on, and the counts below read zero.
          readPastorScreenData(() => listAdminChurchLifeSchedules({ limit: 120, fromDate: todayIso }), { schedules: [] }),
          readPastorScreenData(() => getPastorOverview(), {
            attention: {},
            snapshot: {},
            trend: { weeks: [] },
            generatedAt: null,
          }),
        ]);
        setServices(Array.isArray(servicesRes?.services) ? servicesRes.services : []);
        setSchedules(Array.isArray(schedulesRes?.schedules) ? schedulesRes.schedules : []);
        setOverview({
          attention: overviewRes?.attention || {},
          snapshot: overviewRes?.snapshot || {},
          trend: overviewRes?.trend || { weeks: [] },
          generatedAt: overviewRes?.generatedAt || null,
        });
        if (anyGrowthOnly([servicesRes, schedulesRes, overviewRes])) setError(GROWTH_ONLY_MESSAGE);
      } catch (err) {
        setError(err?.message || t("Could not load Services"));
      } finally {
        if (!silent) setLoading(false);
      }
    },
    [ready, todayIso]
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

  const upcoming = useMemo(() => (Array.isArray(services) ? services : []).filter((row) => String(row?.serviceDate || "") >= todayIso).sort((a, b) => String(a?.serviceDate || "").localeCompare(String(b?.serviceDate || ""))), [services, todayIso]);
  const thisSunday = upcoming[0] || null;
  const [plan, setPlan] = useState({ items: [], notes: "", serviceId: null });
  const [planTeams, setPlanTeams] = useState([]);
  useEffect(() => {
    let cancelled = false;
    if (!ready || !thisSunday?.id) { setPlanTeams([]); return undefined; }
    // who is serving: the office's plan view (a church without service plans, or a failed read, just shows no team)
    getAdminServicePlanning(thisSunday.id)
      .then((res) => { if (!cancelled) setPlanTeams(Array.isArray(res?.teams) ? res.teams : []); })
      .catch(() => { if (!cancelled) setPlanTeams([]); });
    return () => { cancelled = true; };
  }, [ready, thisSunday?.id]);
  useEffect(() => {
    let cancelled = false;
    if (!ready || !thisSunday?.id) { setPlan({ items: [], notes: "", serviceId: null }); return undefined; }
    readPastorScreenData(() => getChurchLifeServicePlan(thisSunday.id), { plan: { items: [] } })
      .then((res) => { if (!cancelled) setPlan({ items: Array.isArray(res?.plan?.items) ? res.plan.items : [], notes: res?.plan?.notes || "", serviceId: thisSunday.id }); })
      .catch(() => { if (!cancelled) setPlan({ items: [], notes: "", serviceId: thisSunday.id }); });
    return () => { cancelled = true; };
  }, [ready, thisSunday?.id]);
  const laterThisMonth = useMemo(() => upcoming.slice(1).filter((row) => String(row?.serviceDate || "").slice(0, 7) === todayIso.slice(0, 7)), [todayIso, upcoming]);
  const pastServices = useMemo(() => (Array.isArray(services) ? services : []).filter((row) => String(row?.serviceDate || "") < todayIso).sort((a, b) => String(b?.serviceDate || "").localeCompare(String(a?.serviceDate || ""))), [services, todayIso]);
  const readinessFor = useCallback((service) => {
    const rows = (Array.isArray(schedules) ? schedules : []).filter((row) => String(row?.serviceId || "") === String(service?.id || "") || (!row?.serviceId && String(row?.scheduleDate || "") === String(service?.serviceDate || "")));
    const totals = rows.reduce((acc, row) => ({ assigned: acc.assigned + Number(row?.assignmentCount || 0), confirmed: acc.confirmed + Number(row?.confirmedCount || 0) }), { assigned: 0, confirmed: 0 });
    const gaps = Math.max(Number(service?.openRoleCount || service?.openServingGaps || 0), totals.assigned - totals.confirmed, 0);
    return { ...totals, gaps, ready: gaps === 0 && service?.published !== false };
  }, [schedules]);

  const overviewTrendWeeks = Array.isArray(overview?.trend?.weeks) ? overview.trend.weeks : [];
  const insightsTiles = useMemo(
    () => [
      {
        key: "services",
        label: t("Services tracked"),
        value: String(Number(overview?.snapshot?.servicesToday || services.length || 0)),
      },
      {
        key: "attendance",
        label: t("Attendance avg"),
        value: String(averagePastorTrendValue(overviewTrendWeeks, "attendance")),
      },
      {
        key: "guests",
        label: t("First-time avg"),
        value: String(averagePastorTrendValue(overviewTrendWeeks, "firstTimeVisitors")),
      },
    ],
    [overview?.snapshot?.servicesToday, overviewTrendWeeks, services.length]
  );

  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="services" />}
    >
      {booting || loading || !ready ? (
        <LoadingCards count={3} />
      ) : showPast ? (
        <View style={{ gap: ui(12) }}>
          <PTtl title={t("Past services")} right={<Circ icon="close" size={ui(38)} onPress={() => setShowPast(false)} />} />
          <PTwo items={insightsTiles.slice(1).map((tile) => ({ value: tile.value, label: tile.label }))} />
          <PGroup>
            {pastServices.slice(0, 30).map((row, index) => <PRow key={String(row?.id || index)} icon={row?.illo || pastorServiceIllo(row?.serviceName)} title={row?.serviceName || t("Service")} meta={`${formatPastorDay(row?.serviceDate)} · ${t("{n} attended", { n: pickPastorMetricNumber(row, PASTOR_ATTENDANCE_KEYS) })}`} />)}
          </PGroup>
        </View>
      ) : (
        <View style={{ gap: ui(12) }}>
          <PTtl title={t("Services")} right={<Circ icon="add" size={ui(38)} onPress={() => navigation.navigate("ServiceComposerScreen")} />} />
          <TwoColumns
          left={<>
          <PMon>{t("Next service")}</PMon>
          <PSundayCard
            eyebrow={thisSunday ? `${pastorServiceDayLabel(thisSunday.serviceDate)} · ${formatPastorShortDate(thisSunday.serviceDate)}` : t("This Sunday")}
            title={thisSunday ? `${formatPastorTime(thisSunday)} ${thisSunday.serviceName || t("Celebration")}` : t("No service scheduled")}
            meta={thisSunday ? [thisSunday.location || thisSunday.campusName || profile?.churchName, thisSunday.doorsOpenAt ? t("doors {time}", { time: thisSunday.doorsOpenAt }) : null].filter(Boolean).join(" · ") : t("Tap + to plan the next service.")}
            pct={thisSunday && readinessFor(thisSunday).assigned ? Math.round((readinessFor(thisSunday).confirmed / readinessFor(thisSunday).assigned) * 100) : 0}
            readiness={thisSunday ? (readinessFor(thisSunday).assigned ? t("{a} of {b} confirmed", { a: readinessFor(thisSunday).confirmed, b: readinessFor(thisSunday).assigned }) + (readinessFor(thisSunday).gaps ? " · " + t("{n} still needed", { n: readinessFor(thisSunday).gaps }) : "") : t("No team scheduled yet")) : ""}
            onPress={() => (thisSunday ? setShowPast(true) : navigation.navigate("ServiceComposerScreen"))}
          />
          <PMon>{t("Running order")}</PMon>
          {plan.items.length ? (
            <PGroup>
              {(() => { let elapsed = 0; return plan.items.map((item, index) => { const start = `${Math.floor(elapsed / 60)}:${String(elapsed % 60).padStart(2, "0")}`; elapsed += Number(item?.durationSeconds || 0); const mins = Math.round(Number(item?.durationSeconds || 0) / 60); return <PRow key={`${index}-${item?.title || ""}`} icon={planItemIllo(item)} title={`${start}  ${item?.title || t("Item")}`} meta={[t("{n} min", { n: mins }), item?.leader || null, item?.key ? t("key {key}", { key: item.key }) : null].filter(Boolean).join(" · ")} status={PASTOR_PLAN_LABELS[item?.kind] || t("Other")} kind={item?.kind === "SONG" ? "new" : item?.kind === "OTHER" ? "off" : "ok"} />; }); })()}
              {plan.notes ? <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5), paddingHorizontal: ui(4) }}>{plan.notes}</RNText> : null}
            </PGroup>
          ) : (
            <PRow icon="ob-cal" title={t("No running order yet")} meta={t("The office builds it under Church Life › Service plans")} status={t("Not yet")} kind="off" />
          )}
          {planTeams.length ? (
            <>
              <PMon>{t("Team")}</PMon>
              <View style={{ gap: ui(8) }}>
                {planTeams.map((team) => <PTeamCard key={String(team?.id)} team={team} />)}
              </View>
            </>
          ) : null}
          </>}
          right={<>
          <PMon>{t("Later this month")}</PMon>
          {laterThisMonth.length ? (
            <PGroup>
              {laterThisMonth.map((row, index) => { const readiness = readinessFor(row); return <PRow key={String(row?.id || index)} icon={row?.illo || pastorServiceIllo(row?.serviceName)} title={row?.serviceName || t("Service")} meta={[formatPastorDay(row?.serviceDate), row?.location || row?.campusName].filter(Boolean).join(" · ")} status={readiness.ready ? t("Ready") : t("Needs team")} kind={readiness.ready ? "ok" : "wait"} />; })}
            </PGroup>
          ) : (
            <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5), paddingVertical: ui(8) }}>{t("Nothing else scheduled this month.")}</RNText>
          )}
          <PAlt actions={[{ label: t("Past services and insights"), onPress: () => setShowPast(true) }]} style={{ marginTop: ui(12) }} />
          </>}
          />
        </View>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function PastorCareScreen({ navigation }) {
  const { spacing, palette, fonts } = useTheme();
  useI18n();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [closingId, setClosingId] = useState(null);
  const [closingFollowupId, setClosingFollowupId] = useState(null);
  const [showAllCare, setShowAllCare] = useState(false);
  const [decisionOpen, setDecisionOpen] = useState(false);
  const [followups, setFollowups] = useState([]);
  const [prayerRequests, setPrayerRequests] = useState([]);
  const [apologies, setApologies] = useState([]);
  // members' "Someone needs help" reports (founder 2026-10-04: "not show on pastor app")
  const [helpNeeds, setHelpNeeds] = useState([]);
  const todayIso = useMemo(() => new Date().toISOString().slice(0, 10), []);

  const loadScreen = useCallback(
    async ({ silent = false } = {}) => {
      if (!ready) return;
      try {
        if (!silent) setLoading(true);
        setError("");
        const [followupsRes, prayerRes, apologiesRes, helpRes] = await Promise.all([
          readPastorScreenData(() => listAdminChurchLifeFollowups({ limit: 80 }), { followups: [] }),
          readPastorScreenData(() => listAdminChurchLifePrayerRequests({ limit: 80 }), { prayerRequests: [] }),
          readPastorScreenData(() => listAdminChurchLifeApologies({ limit: 80 }), { apologies: [] }),
          readPastorScreenData(() => listChurchHelpRequests(), { requests: [] }),
        ]);
        setHelpNeeds(Array.isArray(helpRes?.requests) ? helpRes.requests : []);
        setFollowups(Array.isArray(followupsRes?.followups) ? followupsRes.followups : []);
        setPrayerRequests(Array.isArray(prayerRes?.prayerRequests) ? prayerRes.prayerRequests : []);
        setApologies(Array.isArray(apologiesRes?.apologies) ? apologiesRes.apologies : []);
        if (anyGrowthOnly([followupsRes, prayerRes, apologiesRes, helpRes])) setError(GROWTH_ONLY_MESSAGE);
      } catch (err) {
        setError(err?.message || t("Could not load Care"));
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

  // coming back from a closed follow-up or a prayer reply: show the list as it is now, not as it was
  useEffect(() => {
    if (!ready) return undefined;
    const unsubscribe = navigation.addListener("focus", () => loadScreen({ silent: true }));
    return unsubscribe;
  }, [loadScreen, navigation, ready]);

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
        appAlert(t("Error"), err?.message || t("Could not close prayer request."));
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
      const createdAt = row?.createdAt || row?.updatedAt || dueAt;
      const dueDateIso = dueAt ? new Date(dueAt).toISOString().slice(0, 10) : "";
      const followupKind = String(row?.followupType || "").trim().toUpperCase();
      const followupLabel = t(PASTOR_FOLLOWUP_LABELS[followupKind] || "") || String(row?.title || "").replace(/:\s*.*$/, "").trim() || t("Follow-up");
      const assigneeName = String(row?.assignedMemberName || row?.assigneeName || row?.assignedToName || "").trim();
      const assigneeLabel = String(row?.assignedMemberId || "") === String(profile?.id || "") ? "you" : firstNameFromFullName(assigneeName) ? assigneeName.split(/\s+/).slice(-1)[0] && assigneeName.split(/\s+/).length > 1 ? `${assigneeName.split(/\s+/)[0]}` : assigneeName : "";
      rows.push({
        id: row?.id || `followup-${index}`,
        rawId: row?.id || null,
        type: "followup",
        phone: String(row?.memberPhone || (/\d{7,}/.test(String(row?.visitorContact || "").replace(/\D/g, "")) ? row?.visitorContact : "") || "").trim(),
        title: String(row?.personName || row?.visitorName || row?.memberName || t("Member")).trim() || t("Member"),
        subtitle: [followupLabel, assigneeLabel].filter(Boolean).join(" · "),
        body: readableCareDetails(row?.details || row?.notes || row?.description),
        meta: dueAt ? formatDateTimeLabel(dueAt) : t("Open"),
        statusLabel:
          dueDateIso && dueDateIso < todayIso
            ? tk("Overdue")
            : dueDateIso === todayIso
              ? tk("Today")
              : String(row?.followupType || "").toUpperCase() === "NEW_CONVERTS"
                ? tk("New")
                : dueAt ? formatPastorDay(dueAt).split(",")[0] : tk("New"),
        urgent: !!dueDateIso && dueDateIso < todayIso,
        dueToday: dueDateIso === todayIso,
        assignedToMe: String(row?.assignedMemberId || "") === String(profile?.id || ""),
        timestamp: dueAt ? new Date(dueAt).getTime() : Number.MAX_SAFE_INTEGER,
        monthTimestamp: createdAt ? new Date(createdAt).getTime() : NaN,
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
        title: String(row?.memberName || row?.memberId || t("Member")).trim() || t("Member"),
        subtitle: String(row?.subject || row?.message || t("Prayer request")).trim() || t("Prayer request"),
        body: String(row?.message || row?.subject || "").trim(),
        meta: createdAt ? formatDateTimeLabel(createdAt) : t("New"),
        statusLabel: status === "NEW" ? tk("New") : createdDateIso === todayIso ? tk("Today") : formatPastorDay(createdAt).split(",")[0],
        urgent: CHURCH_LIFE_PRAYER_URGENT_CATEGORIES.has(category),
        dueToday: createdDateIso === todayIso,
        assignedToMe: String(row?.assignedToUserId || "") === String(profile?.id || ""),
        timestamp: createdAt ? new Date(createdAt).getTime() : Number.MAX_SAFE_INTEGER,
        monthTimestamp: createdAt ? new Date(createdAt).getTime() : NaN,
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
      const reason = String(row?.reason || t("Apology")).trim();
      const message = String(row?.message || "").trim();
      rows.push({
        id: row?.id || `apology-${index}`,
        rawId: row?.id || null,
        type: "apology",
        title: String(row?.memberName || row?.memberId || t("Member")).trim() || t("Member"),
        subtitle: serviceLine || reason || t("Apology"),
        body: [reason, message].filter(Boolean).join("\n\n"),
        meta: createdAt ? formatDateTimeLabel(createdAt) : t("Open"),
        statusLabel: createdDateIso === todayIso ? tk("New apology") : tk("Apology"),
        urgent: false,
        dueToday: createdDateIso === todayIso,
        assignedToMe: false,
        timestamp: createdAt ? new Date(createdAt).getTime() : Number.MAX_SAFE_INTEGER,
        monthTimestamp: createdAt ? new Date(createdAt).getTime() : NaN,
      });
    });
    return rows
      .filter((item) => isPastorThisMonth(item.monthTimestamp))
      .sort((a, b) => {
        const rank = (item) => (item.urgent ? 0 : item.dueToday ? 1 : 2);
        return rank(a) - rank(b) || a.timestamp - b.timestamp;
      });
  }, [apologies, followups, prayerRequests, profile?.id, todayIso]);

  const attentionChips = useMemo(
    () =>
      [
        {
          key: "urgent",
          label: t("Urgent"),
          count: mergedItems.filter((item) => item.urgent).length,
          tone: palette.danger,
        },
        {
          key: "due",
          label: t("Due today"),
          count: mergedItems.filter((item) => item.dueToday).length,
          tone: palette.primary,
        },
        { key: "open", label: t("Open"), count: mergedItems.length, tone: palette.text },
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
      appAlert(t("Error"), err?.message || t("Could not close follow-up."));
    } finally {
      setClosingFollowupId(null);
    }
  }, []);

  const completedThisMonth = useMemo(() => (Array.isArray(followups) ? followups : []).filter((row) => CLOSED_PASTOR_STATUSES.has(String(row?.status || "").toUpperCase()) && isPastorThisMonth(row?.completedAt || row?.updatedAt)).length, [followups]);
  const prayersAnsweredThisMonth = useMemo(() => (Array.isArray(prayerRequests) ? prayerRequests : []).filter((row) => String(row?.status || "").toUpperCase() === "ANSWERED" && isPastorThisMonth(row?.updatedAt || row?.answeredAt)).length, [prayerRequests]);
  const careRows = showAllCare ? mergedItems : mergedItems.slice(0, 8);

  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      contentContainerStyle={{ flexGrow: 1 }}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="care" />}
    >
      {booting || loading || !ready ? (
        <LoadingCards count={3} />
      ) : (
        <View style={{ flex: 1, gap: ui(12) }}>
          <PTtl title={showAllCare ? t("Care queue") : t("Care")} right={<Circ icon={showAllCare ? "close" : "search"} size={ui(38)} onPress={() => setShowAllCare((value) => !value)} />} />
          {/* after the altar call, or from a decision card: someone already on Churpay made a first-time decision */}
          <PWideButton label={t("Record a first-time decision")} icon="heart-outline" onPress={() => setDecisionOpen(true)} />
          <DecisionSheet visible={decisionOpen} onClose={() => setDecisionOpen(false)} onSaved={() => { setDecisionOpen(false); loadScreen({ silent: true }); }} />
          <TwoColumns
          left={<>
          <PMon>{t("This week · {n} need someone", { n: careRows.length })}</PMon>
          {careRows.length ? (
            <PGroup>
              {careRows.map((item) => <PPersonRow key={item.id} name={item.title} meta={item.type === "followup" ? item.subtitle : `${item.subtitle}${item.assignedToMe ? " · you" : ""}`} status={item.statusLabel} kind={item.urgent ? "late" : item.statusLabel === "New" ? "new" : "wait"} onPress={() => navigation.navigate("CareDetailScreen", { item })} />)}
            </PGroup>
          ) : (
            <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5), paddingVertical: ui(8) }}>{t("Nobody is waiting on care this week.")}</RNText>
          )}
          {helpNeeds.length ? (
            <>
              <PMon>{t("Someone needs help · {n}", { n: helpNeeds.length })}</PMon>
              <PGroup>
                {helpNeeds.slice(0, showAllCare ? 50 : 5).map((r) => (
                  <PPersonRow
                    key={r.id}
                    name={String(r.title || t("Someone needs help"))}
                    meta={[r.raisedByName ? t("from {name}", { name: r.raisedByName }) : null, r.suburb || r.area, r.assignedName ? t("Going: {name}", { name: r.assignedName }) : null].filter(Boolean).join(" · ")}
                    status={r.status === "NEW" ? (r.urgency === "URGENT" ? t("Urgent") : tk("New")) : t("Someone is going")}
                    kind={r.status === "NEW" ? (r.urgency === "URGENT" ? "late" : "new") : "wait"}
                    onPress={() => navigation.navigate("HelpNeeded", { openId: r.id })}
                  />
                ))}
              </PGroup>
            </>
          ) : null}
          </>}
          right={!showAllCare ? (
            <>
              <PMon>{t("This month")}</PMon>
              <PTwo items={[{ value: String(completedThisMonth), label: t("Visits and calls made") }, { value: String(prayersAnsweredThisMonth), label: t("Prayers answered") }]} />
              <View style={{ flex: 1 }} />
              <PWideButton label={t("Log a visit or call")} icon="call-outline" disabled={!careRows.length} onPress={() => careRows[0] && navigation.navigate("CareDetailScreen", { item: careRows[0], logMode: true })} />
            </>
          ) : null}
          />
        </View>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

function PastorCommsScreen({ navigation }) {
  const { spacing, palette, fonts } = useTheme();
  useI18n();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [broadcasts, setBroadcasts] = useState([]);
  const [audiences, setAudiences] = useState([]);
  const [selectedAudienceId, setSelectedAudienceId] = useState("");

  const loadScreen = useCallback(
    async ({ silent = false } = {}) => {
      if (!ready) return;
      try {
        if (!silent) setLoading(true);
        setError("");
        const [broadcastsRes, audiencesRes] = await Promise.all([
          readPastorScreenData(() => listAdminChurchLifeBroadcasts({ limit: 30 }), { broadcasts: [] }),
          readPastorScreenData(() => listAdminChurchLifeBroadcastAudiences({ limit: 40 }), { audiences: [] }),
        ]);
        setBroadcasts(Array.isArray(broadcastsRes?.broadcasts) ? broadcastsRes.broadcasts : []);
        setAudiences(Array.isArray(audiencesRes?.audiences) ? audiencesRes.audiences : []);
        if (anyGrowthOnly([broadcastsRes, audiencesRes])) setError(GROWTH_ONLY_MESSAGE);
      } catch (err) {
        setError(err?.message || t("Could not load Comms"));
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

  const filteredBroadcasts = useMemo(() => (Array.isArray(broadcasts) ? broadcasts : []).filter((row) => isPastorThisWeek(row?.sentAt || row?.createdAt)), [broadcasts]);
  const audienceOptions = useMemo(() => {
    const everyone = { id: "", name: "Everyone", count: Number(audiences.reduce((sum, row) => sum + Number(row?.memberCount || row?.count || 0), 0)) };
    const named = audiences.slice(0, 2);
    if (named.length >= 2) return [everyone, ...named];
    const fallback = PASTOR_BROADCAST_SEGMENTS.filter((row) => !named.some((item) => String(item?.name || "").toLowerCase() === row.name.toLowerCase()));
    return [everyone, ...named, ...fallback].slice(0, 3);
  }, [audiences]);
  const openComposer = useCallback(() => navigation.navigate("BroadcastComposerScreen", { audienceId: selectedAudienceId }), [navigation, selectedAudienceId]);

  const monthBroadcasts = useMemo(() => (Array.isArray(broadcasts) ? broadcasts : []).filter((row) => isPastorThisMonth(row?.sentAt || row?.createdAt)), [broadcasts]);
  const readRateOf = (row) => {
    const rate = Number(row?.readRate ?? row?.openRate ?? NaN);
    if (Number.isFinite(rate)) return rate <= 1 ? Math.round(rate * 100) : Math.round(rate);
    const read = Number(row?.readCount ?? row?.openedCount ?? NaN);
    const sent = Number(row?.sentCount ?? row?.deliveredCount ?? row?.audienceCount ?? NaN);
    if (Number.isFinite(read) && Number.isFinite(sent) && sent > 0) return Math.round((read / sent) * 100);
    return null;
  };
  const monthReadRates = monthBroadcasts.map(readRateOf).filter((value) => value !== null);
  const averageReadRate = monthReadRates.length ? Math.round(monthReadRates.reduce((sum, value) => sum + value, 0) / monthReadRates.length) : null;
  const commsIllos = ["ob-cal", "ob-tent", "ob-gift", "ob-people"];

  const describeBroadcastAuthor = useCallback((row) => {
    const createdByName = String(row?.createdByName || "").trim();
    if (createdByName) return t("Sent by {name}", { name: createdByName });
    return t("Automated");
  }, []);

  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      contentContainerStyle={{ flexGrow: 1 }}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="comms" />}
    >
      {booting || loading || !ready ? (
        <LoadingCards count={3} />
      ) : error === GROWTH_ONLY_MESSAGE ? (
        // Starter: this whole tab is Growth, so just the title and the note (no empty controls that lead nowhere)
        <View style={{ flex: 1, gap: ui(12) }}>
          <PTtl title={t("Comms")} />
          <GrowthNote />
        </View>
      ) : (
        <View style={{ flex: 1, gap: ui(12) }}>
          <PTtl title={t("Comms")} right={<Circ icon="time-outline" size={ui(38)} onPress={() => navigation.navigate("BroadcastComposerScreen", { history: true })} />} />
          <TwoColumns
          left={<>
          <PMon>{t("Say it once")}</PMon>
          <Pressable onPress={openComposer} style={({ pressed }) => ({ flexDirection: "row", gap: ui(12), backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(12), paddingHorizontal: ui(14), opacity: pressed ? 0.88 : 1 })}>
            <Illo id="ob-more" width={ui(44)} />
            <View style={{ flex: 1, minWidth: 0 }}>
              <RNText style={{ color: palette.faint || palette.muted, fontFamily: fonts.body, fontSize: ui(14), marginBottom: ui(8) }}>{t("Message your church…")}</RNText>
              <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(6) }}>
                {audienceOptions.map((audience) => { const id = String(audience?.id || ""); const active = id === selectedAudienceId; const count = Number(audience?.count || audience?.memberCount || 0); return <Pressable key={id || "everyone"} onPress={() => setSelectedAudienceId(id)} style={{ paddingVertical: ui(6), paddingHorizontal: ui(10), borderRadius: 999, backgroundColor: active ? palette.action : palette.card, borderWidth: active ? 0 : 1, borderColor: palette.border }}><RNText style={{ color: active ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(11.5) }}>{String(audience?.name || t("Audience"))}{count > 0 ? ` · ${count}` : ""}</RNText></Pressable>; })}
              </View>
            </View>
          </Pressable>
          </>}
          right={<>
          <PMon>{t("This week")}</PMon>
          {filteredBroadcasts.length ? (
            <PGroup>
              {filteredBroadcasts.map((row, index) => { const day = pastorDate(row?.sentAt || row?.createdAt)?.toLocaleDateString("en-ZA", { weekday: "short" }) || t("This week"); const rate = readRateOf(row); const sent = Number(row?.sentCount || row?.audienceCount || 0); return <PRow key={String(row?.id || index)} icon={commsIllos[index % commsIllos.length]} title={String(row?.title || t("Broadcast"))} meta={`${day} · ${rate !== null ? t("{n}% read", { n: rate }) : t("{n} delivered", { n: sent })}`} status={t("Sent")} kind="ok" onPress={() => navigation.navigate("BroadcastComposerScreen", { broadcastId: row?.id })} />; })}
            </PGroup>
          ) : (
            <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5), paddingVertical: ui(8) }}>{t("No messages sent this week.")}</RNText>
          )}
          <PMon>{t("This month")}</PMon>
          <PTwo items={[{ value: String(monthBroadcasts.length), label: t("Messages sent") }, { value: averageReadRate !== null ? `${averageReadRate}%` : "—", label: t("Average read rate") }]} />
          <View style={{ flex: 1 }} />
          <PAlt actions={[{ label: t("All broadcasts"), onPress: () => navigation.navigate("BroadcastComposerScreen", { history: true }) }, { label: t("Automated messages"), onPress: () => navigation.navigate("BroadcastComposerScreen", { automated: true }) }]} />
          </>}
          />
        </View>
      )}
      <ErrorBanner message={error === GROWTH_ONLY_MESSAGE ? "" : error} />
    </Screen>
  );
}

function PastorMoreScreen({ navigation }) {
  const { palette, fonts, scheme } = useTheme();
  useI18n();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const { logout } = useContext(AuthContext);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    setRefreshing(false);
  }, []);
  const switchToMember = useCallback((screen = "ChurchLife") => {
    const stackNavigation = findStackNavigationWithRoute(navigation, "MemberTabs") || navigation;
    stackNavigation.navigate("MemberTabs", { screen });
  }, [navigation]);
  const signOut = useCallback(async () => {
    try {
      await logout();
      navigation.replace("Login");
    } catch (err) {
      setError(err?.message || t("Could not sign out"));
    }
  }, [logout, navigation]);
  const roleLabel = String(profile?.role || t("Pastor")).replace(/_/g, " ").replace(/\b\w/g, (char) => char.toUpperCase());

  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      contentContainerStyle={{ flexGrow: 1 }}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="more" />}
    >
      {booting || !ready ? (
        <LoadingCards count={3} />
      ) : (
        <View style={{ flex: 1, gap: ui(12) }}>
          {/* pastor app demo: More opens with the pastor's own card (.k-me) — white, avatar, name, church and role, Edit */}
          <TwoColumns
          left={<>
          <View style={{ flexDirection: "row", alignItems: "center", gap: NL.s(12), backgroundColor: NL.C.white, borderWidth: 1, borderColor: NL.C.line, borderRadius: NL.s(20), padding: NL.s(14) }}>
            <Avatar size={NL.s(52)} name={profile?.fullName || profile?.name} />
            <View style={{ flex: 1, minWidth: 0 }}>
              <RNText numberOfLines={1} style={{ color: NL.C.ink, fontFamily: NL.F.bold, fontSize: NL.s(17) }}>{profile?.fullName || profile?.name || t("Pastor")}</RNText>
              <RNText numberOfLines={1} style={{ color: NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(12.5) }}>{`${profile?.churchName || profile?.organizationName || t("Your church")} · ${roleLabel}`}</RNText>
            </View>
            <NL.SmallButton onPress={() => switchToMember("Profile")}>{t("Edit")}</NL.SmallButton>
          </View>
          </>}
          right={<>
          <PGroup>
            <PRow icon="ob-cal" title={t("My diary")} meta={t("Your engagements, public or private")} onPress={() => navigation.navigate("PastorDiary")} />
            <PRow icon="ob-mic" title={t("Testimonies")} meta={t("Read and accept or decline")} onPress={() => navigation.navigate("PastorTestimonies")} />
            <PRow icon="ob-checklist" title={t("Purchase")} meta={String(profile?.role || "").toLowerCase() === "pastor" ? t("Ask to buy, and give your yes") : t("Something your ministry needs")} onPress={() => navigation.navigate("Purchase")} />
            <PRow icon="ob-shirt" title={t("Volunteers")} meta={t("Who is serving, and who has confirmed")} onPress={() => navigation.navigate("PastorVolunteers")} />
            {/* Church details is an admin screen: it sent a pastor straight to the member Home. Only admins see it. */}
            {isAdminRole(profile?.role) ? (
              <PRow icon="ob-church" title={t("Church details")} meta={t("Name, logo, join code, payouts")} onPress={() => navigation.navigate("AdminChurch")} />
            ) : null}
            <PRow icon="ob-profile" title={t("My profile")} meta={t("Your own details and settings")} onPress={() => switchToMember("Profile")} />
            <PRow icon="ob-switch" title={t("Switch to member view")} meta={t("Give and check in as yourself")} onPress={() => switchToMember("ChurchLife")} />
          </PGroup>
          <View style={{ flex: 1 }} />
          <PAlt actions={[{ label: t("Sign out"), tone: "danger", onPress: signOut }]} />
          </>}
          />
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

// Volunteers for the pastor: every team scheduled from today, grouped by day, with how many have confirmed.
// The More screen's "Volunteers" row used to open Church settings, so there was nowhere to see this at all.
const dayLabel = (iso) => {
  const d = new Date(`${String(iso || "").slice(0, 10)}T00:00:00`);
  if (Number.isNaN(d.getTime())) return t("Date to be set");
  return `${["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"][d.getDay()]} ${d.getDate()} ${["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"][d.getMonth()]}`;
};
function PastorVolunteersScreen({ navigation }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const { booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [schedules, setSchedules] = useState([]);
  const [serving, setServing] = useState(null);
  const [view, setView] = useState("teams");
  const [picked, setPicked] = useState(null);
  // one roster opened: who serves, in what role, who confirmed (founder 2026-10-04: "roster pastor cant [be] clicked to view")
  const [roster, setRoster] = useState(null);
  const [rosterPeople, setRosterPeople] = useState(null);
  const [rosterError, setRosterError] = useState("");
  const todayIso = useMemo(() => new Date().toISOString().slice(0, 10), []);
  const openRoster = useCallback((row) => {
    setRoster(row); setRosterPeople(null); setRosterError("");
    listAdminScheduleAssignments(row?.id)
      .then((res) => setRosterPeople(Array.isArray(res?.assignments) ? res.assignments : []))
      .catch((err) => { setRosterPeople([]); setRosterError(err?.message || t("Could not load who is serving.")); });
  }, []);
  useEffect(() => {
    if (!roster) return undefined;
    const sub = BackHandler.addEventListener("hardwareBackPress", () => { setRoster(null); return true; });
    return () => sub.remove();
  }, [roster]);

  const load = useCallback(async ({ silent = false } = {}) => {
    if (!ready) return;
    try {
      if (!silent) setLoading(true);
      setError("");
      const [res, teamsRes] = await Promise.all([
        readPastorScreenData(() => listAdminChurchLifeSchedules({ fromDate: todayIso, limit: 120 }), { schedules: [] }),
        readPastorScreenData(() => getAdminServing(), { teams: [] }).catch(() => ({ teams: [] })),
      ]);
      setSchedules(Array.isArray(res?.schedules) ? res.schedules : []);
      setServing(teamsRes || { teams: [] });
      if (anyGrowthOnly([res, teamsRes])) setError(GROWTH_ONLY_MESSAGE);
    } catch (err) {
      setError(err?.message || t("Could not load volunteers"));
    } finally {
      if (!silent) setLoading(false);
    }
  }, [ready, todayIso]);
  useEffect(() => { if (ready) load(); }, [load, ready]);
  const onRefresh = useCallback(async () => { setRefreshing(true); await load({ silent: true }); setRefreshing(false); }, [load]);

  const days = useMemo(() => {
    const byDay = new Map();
    for (const row of schedules) {
      const key = String(row?.scheduleDate || "").slice(0, 10) || "tbc";
      if (!byDay.has(key)) byDay.set(key, []);
      byDay.get(key).push(row);
    }
    return Array.from(byDay.entries()).sort(([a], [b]) => a.localeCompare(b));
  }, [schedules]);

  if (roster) {
    const people = Array.isArray(rosterPeople) ? rosterPeople : [];
    const word = (status) => {
      const s = String(status || "").toUpperCase();
      if (s === "CONFIRMED") return [t("Confirmed"), "ok"];
      if (s === "SERVED") return [t("Served"), "ok"];
      if (s === "DECLINED") return [t("Can't make it"), "late"];
      if (s === "NO_SHOW") return [t("Did not come"), "late"];
      return [t("Asked"), "wait"];
    };
    const confirmed = people.filter((p) => /CONFIRMED|SERVED/i.test(String(p?.status || ""))).length;
    return (
      <Screen tabletWide horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)} bottomBar={<PastorTabBar navigation={navigation} activeTab="more" />}>
        <PTtl title={roster?.ministryName || roster?.title || t("Serving team")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => setRoster(null)} />} />
        <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>
          {[roster?.serviceName, roster?.scheduleDate ? dayLabel(String(roster.scheduleDate).slice(0, 10)) : null, rosterPeople ? t("{a} of {b} confirmed", { a: confirmed, b: people.length }) : null].filter(Boolean).join(" \u00b7 ")}
        </RNText>
        {rosterPeople === null ? (
          <LoadingCards count={3} />
        ) : people.length ? (
          <PGroup>
            {people.map((p) => {
              const [label, kind] = word(p?.status);
              return <PPersonRow key={String(p?.id || p?.memberPk)} name={p?.memberName || t("Member")} meta={p?.ministryRoleName || roster?.ministryName || ""} status={label} kind={kind} />;
            })}
          </PGroup>
        ) : (
          <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5), paddingVertical: ui(8) }}>{t("Nobody scheduled yet")}</RNText>
        )}
        <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5), textAlign: "center" }}>{t("People are put on a service in the portal under Service plans.")}</RNText>
        <ErrorBanner message={rosterError} />
      </Screen>
    );
  }
  if (picked) {
    return (
      <Screen tabletWide horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)} bottomBar={<PastorTabBar navigation={navigation} activeTab="more" />}>
        <VolunteerDetail
          person={picked.person}
          teamName={picked.teamName}
          loadRatings={getServingRatings}
          saveRating={rateVolunteer}
          onBack={() => setPicked(null)}
          onSaved={() => load({ silent: true })}
        />
      </Screen>
    );
  }
  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="more" />}
    >
      <PTtl title={t("Volunteers")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      <View style={{ flexDirection: "row", gap: ui(6) }}>
        {[["teams", t("Teams")], ["rosters", t("Rosters")]].map(([key, label]) => (
          <Pressable key={key} accessibilityRole="button" accessibilityState={{ selected: view === key }} onPress={() => setView(key)} style={({ pressed }) => ({ paddingVertical: ui(7), paddingHorizontal: ui(14), borderRadius: 999, backgroundColor: view === key ? palette.action : palette.card, opacity: pressed ? 0.88 : 1 })}>
            <RNText style={{ color: view === key ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{label}</RNText>
          </Pressable>
        ))}
      </View>
      {booting || !ready || loading ? (
        <LoadingCards count={3} />
      ) : view === "teams" ? (
        (() => {
          const teams = Array.isArray(serving?.teams) ? serving.teams.filter((team) => team?.active !== false) : [];
          const volunteers = new Set(teams.flatMap((team) => (team?.members || []).map((m) => m?.member_pk))).size;
          const reviews = Array.isArray(serving?.needs?.reviews) ? serving.needs.reviews.length : 0;
          const stretched = Array.isArray(serving?.needs?.stretched) ? serving.needs.stretched : [];
          return teams.length ? (
            <View style={{ gap: ui(8) }}>
              <PTwo items={[{ value: String(volunteers), label: t("Volunteers") }, { value: String(teams.length), label: t("Teams") }]} />
              {reviews ? <PRow icon="ob-cert" title={t(reviews === 1 ? tk("1 review due") : tk("{n} reviews due"), { n: reviews })} meta={t("Due now or within a month")} status={t("Review")} kind="wait" /> : null}
              {stretched.slice(0, 3).map((p) => (
                <PRow key={String(p?.name)} icon="ob-medical" title={p?.name || t("Someone")} meta={t("Serves on {n} teams: {teams}", { n: (p?.teams || []).length, teams: (p?.teams || []).join(", ") })} status={t("Watch")} kind="wait" />
              ))}
              <PMon>{t("Teams")}</PMon>
              {teams.filter((team) => team?.kind !== "LEADERSHIP").map((team) => <TeamPeopleCard key={String(team?.id)} team={team} todayIso={todayIso} onPick={(person, team_) => setPicked({ person, teamName: team_?.name })} />)}
              {teams.some((team) => team?.kind === "LEADERSHIP") ? <PMon>{t("Committees and boards")}</PMon> : null}
              {teams.filter((team) => team?.kind === "LEADERSHIP").map((team) => <TeamPeopleCard key={String(team?.id)} team={team} todayIso={todayIso} onPick={(person, team_) => setPicked({ person, teamName: team_?.name })} />)}
            </View>
          ) : (
            <View style={{ alignItems: "center", gap: ui(8), paddingVertical: ui(24) }}>
              <Illo id="ob-shirt" width={ui(90)} />
              <RNText style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>{t("No serving teams yet")}</RNText>
              <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), textAlign: "center" }}>{t("Teams and their people are added in the portal under Church Life › Serving.")}</RNText>
            </View>
          );
        })()
      ) : days.length ? (
        days.map(([day, rows]) => (
          <View key={day} style={{ gap: ui(8) }}>
            <PMon>{dayLabel(day)}</PMon>
            {rows.map((row) => {
              const assigned = Number(row?.assignmentCount || 0);
              const confirmed = Number(row?.confirmedCount || 0);
              const ready_ = assigned > 0 && confirmed >= assigned;
              return (
                <PRow
                  key={String(row?.id)}
                  icon={servingIllo({ teamName: row?.ministryName || row?.title })}
                  title={row?.ministryName || row?.title || t("Serving team")}
                  meta={[row?.serviceName, assigned ? t("{a} of {b} confirmed", { a: confirmed, b: assigned }) : t("Nobody scheduled yet")].filter(Boolean).join(" \u00b7 ")}
                  status={ready_ ? t("Ready") : assigned ? t("{n} to confirm", { n: assigned - confirmed }) : t("Empty")}
                  kind={ready_ ? "ok" : assigned ? "wait" : "late"}
                  onPress={() => openRoster(row)}
                />
              );
            })}
          </View>
        ))
      ) : (
        <View style={{ alignItems: "center", gap: ui(8), paddingVertical: ui(24) }}>
          <Illo id="ob-shirt" width={ui(90)} />
          <RNText style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>{t("No teams scheduled yet")}</RNText>
          <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), textAlign: "center" }}>{t("Schedules made in the portal under Church Life appear here with who has confirmed.")}</RNText>
        </View>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}

// ---------------------------------------------------------------------------
// PastorDiaryScreen — the pastor's own engagements. Private unless made public; public ones show to members in
// Church Life. The church secretary can add to it from the portal ("added by …").
// ---------------------------------------------------------------------------
const diaryIllo = (e) => {
  const words = String(e?.title || "").toLowerCase();
  if (/hospital|sick|clinic|visit/.test(words)) return "ob-medical";
  if (/wedding|marriage|anniversary/.test(words)) return "ob-gift";
  if (/funeral|memorial|burial/.test(words)) return "ob-pray";
  if (/radio|tv|interview|podcast|online|zoom/.test(words) || e?.isOnline) return "ob-globe";
  if (/counsel|meeting|couple|family/.test(words)) return "ob-people";
  if (/preach|conference|service|crusade|revival/.test(words)) return "ob-church";
  return "ob-cal";
};
const isoPlusDays = (days) => { const d = new Date(Date.now() + 2 * 3600 * 1000); d.setUTCDate(d.getUTCDate() + days); return d.toISOString().slice(0, 10); };
// The diary as a week and a day (founder 2026-11-24: "i want calender on member to be more visual and pastor diary").
// The week runs Monday to Sunday; a day's entries are laid out by their time, with the free time between them said.
const diaryAddDays = (iso, n) => { const d = new Date(`${iso}T12:00:00Z`); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
export const diaryWeekOf = (iso) => { const d = new Date(`${iso}T12:00:00Z`); const start = diaryAddDays(iso, -((d.getUTCDay() + 6) % 7)); return [0, 1, 2, 3, 4, 5, 6].map((i) => diaryAddDays(start, i)); };
const diaryMinutes = (hhmm) => { const m = /^(\d{1,2}):(\d{2})/.exec(String(hhmm || "")); return m ? Number(m[1]) * 60 + Number(m[2]) : null; };
/** A day's entries by time, with a { free: true, from, to } line wherever an hour or more is open between two of them. */
export function diaryDayLines(rows) {
  const timed = rows.filter((r) => diaryMinutes(r.startTime) != null && r.status !== "CANCELLED").sort((a, b) => diaryMinutes(a.startTime) - diaryMinutes(b.startTime));
  const rest = rows.filter((r) => !timed.includes(r));
  const out = [];
  timed.forEach((row, i) => {
    out.push(row);
    const next = timed[i + 1];
    if (!next) return;
    const ends = diaryMinutes(row.endTime) != null ? diaryMinutes(row.endTime) : diaryMinutes(row.startTime) + 60;
    const gap = diaryMinutes(next.startTime) - ends;
    const hm = (m) => `${String(Math.floor(m / 60)).padStart(2, "0")}:${String(m % 60).padStart(2, "0")}`;
    if (gap >= 60) out.push({ free: true, id: `free-${row.id}`, from: hm(ends), to: next.startTime.slice(0, 5) });
  });
  return out.concat(rest);
}

// Testimonies (founder 2026-09-29: "for pastor to see them and accept or decline"): what members sent from Church
// Life, waiting first. Open one to read it, move it to another free service if needed, and accept (it joins that
// service's running order) or decline with a reason the member sees.
const pTestimonyDay = (iso) => {
  const d = new Date(`${String(iso || "").slice(0, 10)}T12:00:00`);
  return Number.isFinite(d.getTime()) ? d.toLocaleDateString("en-ZA", { weekday: "short", day: "numeric", month: "short" }).replace(/,/g, "") : "";
};
function PastorTestimoniesScreen({ navigation }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const { booting, ready } = usePastorScreenAccess(navigation);
  const [data, setData] = useState(null);
  const [tab, setTab] = useState("PENDING");
  const [openId, setOpenId] = useState("");
  const [serviceId, setServiceId] = useState(null);
  const [reason, setReason] = useState("");
  const [minutes, setMinutes] = useState(5);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [refreshing, setRefreshing] = useState(false);
  const load = useCallback(async () => {
    if (!ready) return;
    try {
      setError("");
      const testimoniesRes = await readPastorScreenData(() => listAdminTestimonies(), { testimonies: [], services: [] });
      setData(testimoniesRes);
      if (testimoniesRes?.growthOnly) setError(GROWTH_ONLY_MESSAGE);
    } catch (err) {
      setData((prev) => prev || { testimonies: [], services: [] });
      setError(err?.message || t("Could not load testimonies."));
    }
  }, [ready]);
  useEffect(() => { if (ready) load(); }, [load, ready]);
  const onRefresh = useCallback(async () => { setRefreshing(true); await load(); setRefreshing(false); }, [load]);
  const all = Array.isArray(data?.testimonies) ? data.testimonies : [];
  const services = Array.isArray(data?.services) ? data.services : [];
  const shown = all.filter((x) => x.status === tab);
  const count = (s) => all.filter((x) => x.status === s).length;
  const openOne = (x) => { if (openId === x.id) { setOpenId(""); return; } setOpenId(x.id); setServiceId(x.serviceId || null); setReason(x.declineReason || ""); setError(""); };
  const act = async (x, kind) => {
    setBusy(true); setError("");
    try {
      if (kind === "approve") await approveTestimony(x.id, { serviceId: serviceId || null, minutes });
      else await declineTestimony(x.id, { reason: reason.trim() || undefined });
      setOpenId("");
      await load();
    } catch (err) {
      setError(err?.message || t("Could not save that."));
    } finally {
      setBusy(false);
    }
  };
  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="more" />}
    >
      <PTtl title={t("Testimonies")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      <View style={{ flexDirection: "row", gap: ui(6), flexWrap: "wrap" }}>
        {[["PENDING", t("Waiting")], ["APPROVED", t("Approved")], ["DECLINED", t("Declined")]].map(([key, label]) => (
          <Pressable key={key} accessibilityRole="button" accessibilityState={{ selected: tab === key }} onPress={() => { setTab(key); setOpenId(""); }}
            style={({ pressed }) => ({ paddingVertical: ui(7), paddingHorizontal: ui(14), borderRadius: 999, backgroundColor: tab === key ? palette.action : palette.card, opacity: pressed ? 0.88 : 1 })}>
            <RNText style={{ color: tab === key ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{`${label} · ${count(key)}`}</RNText>
          </Pressable>
        ))}
      </View>
      {booting || !ready || data === null ? (
        <LoadingCards count={3} />
      ) : shown.length ? (
        shown.map((x) => {
          const open = openId === x.id;
          const word = x.status === "APPROVED" ? ["ok", t("Approved")] : x.status === "DECLINED" ? ["late", t("Declined")] : ["wait", t("Waiting")];
          return (
            <View key={x.id} style={{ backgroundColor: palette.card, borderRadius: ui(18), padding: ui(12), gap: ui(10) }}>
              <Pressable accessibilityRole="button" onPress={() => openOne(x)} style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: ui(10), opacity: pressed ? 0.85 : 1 })}>
                <Illo id="ob-mic" width={ui(40)} />
                <View style={{ flex: 1, minWidth: 0 }}>
                  <RNText numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{`${x.memberName || t("Member")} · ${x.title}`}</RNText>
                  <RNText numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>
                    {x.serviceDate ? [pTestimonyDay(x.serviceDate), x.serviceName].filter(Boolean).join(" · ") : t("Not in a service")}
                  </RNText>
                </View>
                <StatusWord kind={word[0]} size={ui(11.5)}>{word[1]}</StatusWord>
              </Pressable>
              {open ? (
                <View style={{ gap: ui(10) }}>
                  <RNText style={{ color: palette.text, fontFamily: fonts.body, fontSize: ui(13), lineHeight: ui(19) }}>{x.story}</RNText>
                  <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Service they share it in")}</RNText>
                  <View style={{ flexDirection: "row", gap: ui(6), flexWrap: "wrap" }}>
                    {[{ id: null, label: t("Not in a service") }].concat(services.filter((s) => !s.taken || s.id === x.serviceId).slice(0, 8).map((s) => ({ id: s.id, label: [pTestimonyDay(s.serviceDate), s.serviceName].filter(Boolean).join(" · ") }))).map((o) => (
                      <Pressable key={String(o.id)} accessibilityRole="radio" accessibilityState={{ checked: serviceId === o.id }} onPress={() => setServiceId(o.id)}
                        style={{ paddingVertical: ui(7), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: serviceId === o.id ? palette.action : palette.background }}>
                        <RNText style={{ color: serviceId === o.id ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(11.5) }}>{o.label}</RNText>
                      </Pressable>
                    ))}
                  </View>
                  <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Time on the running order")}</RNText>
                  <View style={{ flexDirection: "row", gap: ui(6), flexWrap: "wrap" }}>
                    {[3, 5, 7, 10, 15].map((m) => (
                      <Pressable key={m} accessibilityRole="radio" accessibilityState={{ checked: minutes === m }} onPress={() => setMinutes(m)}
                        style={{ paddingVertical: ui(7), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: minutes === m ? palette.action : palette.background }}>
                        <RNText style={{ color: minutes === m ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(11.5) }}>{t("{n} min", { n: m })}</RNText>
                      </Pressable>
                    ))}
                  </View>
                  <Field label={t("Reason, if you decline")} value={reason} onChangeText={setReason} placeholder={t("The member sees this")} multiline minHeight={ui(60)} />
                  {error ? <RNText style={{ color: palette.danger || palette.text, fontFamily: fonts.body, fontSize: ui(12.5) }}>{error}</RNText> : null}
                  <View style={{ flexDirection: "row", gap: ui(8), justifyContent: "flex-end" }}>
                    {x.status !== "DECLINED" ? <SmallButton label={t("Decline")} tone="ghost" onPress={() => act(x, "decline")} disabled={busy} /> : null}
                    <SmallButton label={busy ? t("Saving…") : x.status === "APPROVED" ? t("Save") : t("Accept")} onPress={() => act(x, "approve")} disabled={busy} />
                  </View>
                </View>
              ) : null}
            </View>
          );
        })
      ) : (
        <View style={{ alignItems: "center", gap: ui(8), paddingVertical: ui(24) }}>
          <Illo id="ob-mic" width={ui(90)} />
          <RNText style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>{tab === "PENDING" ? t("Nothing waiting") : t("None yet")}</RNText>
          <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), textAlign: "center" }}>{t("Members send testimonies from Church Life in the app.")}</RNText>
        </View>
      )}
    </Screen>
  );
}

function PastorDiaryScreen({ navigation }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const { booting, ready } = usePastorScreenAccess(navigation);
  const { profile } = useContext(AuthContext);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [engagements, setEngagements] = useState([]);
  const [meIsPastor, setMeIsPastor] = useState(true);
  const [sheet, setSheet] = useState(null); // null | { engagement?: object }
  const todayIso = isoPlusDays(0);
  const [picked, setPicked] = useState(todayIso);
  const week = useMemo(() => diaryWeekOf(picked), [picked]);
  const firstWeek = diaryWeekOf(todayIso)[0];

  const load = useCallback(async ({ silent = false } = {}) => {
    if (!ready) return;
    try {
      if (!silent) setLoading(true);
      setError("");
      // Always this pastor's own diary: an Admin who is also the pastor may see every diary, but "My diary" is theirs.
      // From the Monday of this week, so the week on screen is whole.
      const res = await readPastorScreenData(() => getPastorDiary({ from: diaryWeekOf(isoPlusDays(0))[0], to: isoPlusDays(60), pastor: profile?.id }), { engagements: [] });
      setEngagements(Array.isArray(res?.engagements) ? res.engagements : []);
      setMeIsPastor(res?.meIsPastor !== false);
      if (res?.growthOnly) setError(GROWTH_ONLY_MESSAGE);
    } catch (err) {
      setError(err?.message || t("Could not load your diary"));
    } finally {
      if (!silent) setLoading(false);
    }
  }, [ready, profile?.id]);
  useEffect(() => { if (ready) load(); }, [load, ready]);
  const onRefresh = useCallback(async () => { setRefreshing(true); await load({ silent: true }); setRefreshing(false); }, [load]);

  const mine = engagements;
  const days = useMemo(() => {
    const byDay = new Map();
    for (const row of mine) {
      const key = String(row?.date || "").slice(0, 10) || "tbc";
      if (!byDay.has(key)) byDay.set(key, []);
      byDay.get(key).push(row);
    }
    return Array.from(byDay.entries()).sort(([a], [b]) => a.localeCompare(b));
  }, [mine]);
  const publicCount = mine.filter((e) => e.visibility === "PUBLIC" && e.status === "ACTIVE").length;
  const byDay = useMemo(() => new Map(days), [days]);
  const dayRows = byDay.get(picked) || [];
  const dayLines = useMemo(() => diaryDayLines(dayRows), [dayRows]);
  // the list under the week: what is still to come after the week on screen
  const laterDays = days.filter(([day]) => day > week[6] && day >= todayIso);
  const diaryRow = (row) => {
    const cancelled = row.status === "CANCELLED";
    const by = row.createdBy && profile?.id && row.createdBy !== profile.id && row.createdByName ? t("added by {name}", { name: String(row.createdByName).split(" ")[0] }) : null;
    return (
      <PRow
        key={String(row.id)}
        icon={diaryIllo(row)}
        title={row.title}
        meta={[row.startTime ? row.startTime + (row.endTime ? `–${row.endTime}` : "") : null, row.isOnline ? t("Online") : row.venue, by].filter(Boolean).join(" \u00b7 ")}
        status={cancelled ? t("Cancelled") : row.visibility === "PUBLIC" ? t("Public") : t("Private")}
        kind={cancelled ? "off" : row.visibility === "PUBLIC" ? "ok" : "soft"}
        onPress={() => setSheet({ engagement: row })}
      />
    );
  };

  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="more" />}
    >
      <PTtl title={t("My diary")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      {!booting && ready && !loading && meIsPastor ? (
        <View style={{ backgroundColor: NL.C.white, borderWidth: 1, borderColor: NL.C.line, borderRadius: NL.s(18), paddingHorizontal: NL.s(10), paddingVertical: NL.s(12), gap: NL.s(8) }}>
          <View style={{ flexDirection: "row", alignItems: "center", paddingHorizontal: NL.s(4) }}>
            <RNText style={{ flex: 1, color: NL.C.ink, fontFamily: NL.F.semibold, fontSize: NL.s(16) }}>{`${dayLabel(week[0]).slice(4)} – ${dayLabel(week[6]).slice(4)}`}</RNText>
            {week[0] > firstWeek ? <Circ icon="chevron-back" label={t("Previous week")} size={32} onPress={() => setPicked(diaryAddDays(picked, -7))} /> : null}
            <View style={{ width: NL.s(6) }} />
            {diaryAddDays(week[0], 7) <= isoPlusDays(60) ? <Circ icon="chevron-forward" label={t("Next week")} size={32} onPress={() => setPicked(diaryAddDays(picked, 7))} /> : null}
          </View>
          <View style={{ flexDirection: "row" }}>
            {week.map((iso) => {
              const on = iso === picked, isToday = iso === todayIso;
              const has = (byDay.get(iso) || []).some((r) => r.status !== "CANCELLED");
              return (
                <Pressable key={iso} onPress={() => setPicked(iso)} accessibilityRole="button" accessibilityLabel={dayLabel(iso)} accessibilityState={{ selected: on }} style={{ flex: 1, alignItems: "center", gap: NL.s(4) }}>
                  <RNText style={{ color: NL.C.faint, fontFamily: NL.F.medium, fontSize: NL.s(11.5) }}>{dayLabel(iso).slice(0, 1)}</RNText>
                  <View style={{ width: NL.s(38), height: NL.s(42), borderRadius: NL.s(12), alignItems: "center", justifyContent: "center", backgroundColor: on ? NL.C.ink : "transparent", borderWidth: isToday && !on ? 1 : 0, borderColor: NL.C.ink }}>
                    <RNText style={{ color: on ? NL.C.white : NL.C.ink, fontFamily: on || isToday ? NL.F.semibold : NL.F.regular, fontSize: NL.s(15) }}>{Number(iso.slice(8, 10))}</RNText>
                    <View style={{ width: NL.s(5), height: NL.s(5), borderRadius: NL.s(3), marginTop: NL.s(2), backgroundColor: has ? (on ? NL.C.white : NL.C.teal) : "transparent" }} />
                  </View>
                </Pressable>
              );
            })}
          </View>
        </View>
      ) : null}
      {!booting && ready && !loading && meIsPastor ? (
        <View style={{ gap: ui(8) }}>
          <PMon>{`${dayLabel(picked)}${dayRows.length ? ` \u00b7 ${dayRows.length}` : ""}`}</PMon>
          {dayLines.length ? dayLines.map((line) => (line.free ? (
            <RNText key={line.id} style={{ color: NL.C.faint, fontFamily: NL.F.regular, fontSize: NL.s(13), paddingVertical: NL.s(4), paddingLeft: NL.s(4) }}>{t("Free {from} to {to}", { from: line.from, to: line.to })}</RNText>
          ) : diaryRow(line))) : (
            <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(13) }}>{t("Nothing on this day")}</RNText>
          )}
        </View>
      ) : null}
      {!booting && ready && !loading ? (
        <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>
          {mine.length ? t("{n} coming up · {p} public", { n: mine.length, p: publicCount }) : t("Your engagements for the next two months")}
        </RNText>
      ) : null}
      {booting || !ready || loading ? (
        <LoadingCards count={3} />
      ) : days.length ? (
        laterDays.map(([day, rows]) => (
          <View key={day} style={{ gap: ui(8) }}>
            <PMon>{dayLabel(day)}</PMon>
            {rows.map((row) => diaryRow(row))}
          </View>
        ))
      ) : (
        <View style={{ alignItems: "center", gap: ui(8), paddingVertical: ui(24) }}>
          <Illo id="ob-cal" width={ui(90)} />
          <RNText style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>{meIsPastor ? t("Nothing in your diary yet") : t("This account has no pastor's diary")}</RNText>
          <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), textAlign: "center" }}>{meIsPastor ? t("Add an engagement. It stays private unless you make it public for members.") : t("Diaries belong to pastors. In the portal, give this account the Pastor role, or put its phone or email on the church profile as the pastor's. Entries added in the portal to another pastor's diary show there, not here.")}</RNText>
        </View>
      )}
      <ErrorBanner message={error} />
      {ready && meIsPastor ? <PWideButton label={t("Add engagement")} icon="add" onPress={() => setSheet({})} /> : null}
      <EngagementSheet
        visible={!!sheet}
        engagement={sheet?.engagement || null}
        onClose={() => setSheet(null)}
        onSaved={() => { setSheet(null); load({ silent: true }); }}
      />
    </Screen>
  );
}

// First-time decision (founder 2026-09-27): find the person (registered at the door this morning, or a member) and
// record it. Tags them as a new convert and opens their follow-up. New people are registered at the kiosk instead.
function DecisionSheet({ visible, onClose, onSaved }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const [query, setQuery] = useState("");
  const [results, setResults] = useState([]);
  const [chosen, setChosen] = useState(null);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const [done, setDone] = useState("");
  useEffect(() => {
    if (!visible) return;
    setQuery(""); setResults([]); setChosen(null); setError(""); setDone("");
  }, [visible]);
  useEffect(() => {
    const q = query.trim();
    if (q.length < 2) { setResults([]); return undefined; }
    let live = true;
    const timer = setTimeout(() => {
      searchAdminChurchLifeCheckInMembers({ search: q, limit: 8 })
        .then((res) => { if (live) setResults(Array.isArray(res?.members) ? res.members : []); })
        .catch((err) => { if (live) setError(err?.message || t("Could not search")); });
    }, 250);
    return () => { live = false; clearTimeout(timer); };
  }, [query]);
  if (!visible) return null;
  const save = async () => {
    if (!chosen?.id) return;
    setSaving(true); setError("");
    try {
      const res = await recordChurchLifeNewConvertDecision({ memberPk: chosen.id });
      setDone(res?.newConvert?.alreadyRecorded ? t("{name} was already recorded.", { name: chosen.fullName }) : t("Decision recorded for {name}. The new-converts team has a follow-up.", { name: chosen.fullName }));
      setTimeout(onSaved, 1200);
    } catch (err) {
      setError(err?.message || t("Could not record the decision"));
    } finally {
      setSaving(false);
    }
  };
  return (
    <Modal visible transparent animationType="fade" onRequestClose={onClose}>
      <KeyboardAvoidingView behavior={Platform.OS === "ios" ? "padding" : undefined} style={{ flex: 1, backgroundColor: "rgba(0,0,0,0.5)", justifyContent: "center", padding: ui(16) }}>
      <View style={{ maxHeight: "90%", width: "100%", maxWidth: 560, alignSelf: "center", backgroundColor: palette.background, borderRadius: ui(22), overflow: "hidden" }}>
      <ScrollView keyboardShouldPersistTaps="handled" contentContainerStyle={{ paddingTop: ui(14), paddingHorizontal: ui(16), paddingBottom: ui(28), gap: ui(10) }}>
        <PTtl title={t("First-time decision")} />
        <Field label={t("Who made the decision")} value={query} onChangeText={(v) => { setQuery(v); setChosen(null); }} placeholder={t("Name or phone")} autoCapitalize="words" />
        {results.slice(0, 6).map((person) => (
          <PPersonRow
            key={person.id}
            name={person.fullName}
            meta={person.lastCheckInAt ? t("Here {date}", { date: String(person.lastCheckInAt).slice(0, 10) }) : t("On Churpay")}
            status={chosen?.id === person.id ? t("Chosen") : ""}
            kind={chosen?.id === person.id ? "ok" : "off"}
            onPress={() => { Keyboard.dismiss(); setChosen(chosen?.id === person.id ? null : person); }}
          />
        ))}
        {query.trim().length >= 2 && !results.length ? (
          <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Nobody by that name. Someone new is registered at the kiosk: I'm new here, Made a decision today.")}</RNText>
        ) : null}
        {error ? <RNText style={{ color: palette.danger, fontFamily: fonts.body, fontSize: ui(12) }}>{error}</RNText> : null}
        {done ? <RNText style={{ color: palette.primary, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{done}</RNText> : null}
        <PWideButton label={saving ? t("Saving\u2026") : chosen ? t("Record {name}'s decision", { name: String(chosen.fullName || "").split(" ")[0] }) : t("Choose the person")} icon="heart-outline" onPress={save} disabled={!chosen || saving || !!done} />
        <PAlt actions={[{ label: t("Close"), onPress: onClose }]} />
      </ScrollView>
      </View>
      </KeyboardAvoidingView>
    </Modal>
  );
}

function EngagementSheet({ visible, engagement, onClose, onSaved }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const [title, setTitle] = useState("");
  const [date, setDate] = useState(isoPlusDays(0));
  const [startTime, setStartTime] = useState("");
  const [endTime, setEndTime] = useState("");
  const [venue, setVenue] = useState("");
  const [isPublic, setIsPublic] = useState(false);
  const [notes, setNotes] = useState("");
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    if (!visible) return;
    setTitle(engagement?.title || "");
    setDate(engagement?.date || isoPlusDays(0));
    setStartTime(engagement?.startTime || "");
    setEndTime(engagement?.endTime || "");
    setVenue(engagement?.venue || "");
    setIsPublic(engagement ? engagement.visibility === "PUBLIC" : false); // private by default
    setNotes(engagement?.officeNotes || "");
    setError("");
  }, [visible, engagement]);

  if (!visible) return null;

  const save = async (extra = {}) => {
    if (!title.trim()) { setError(t("Say what the engagement is")); return; }
    if (!/^\d{4}-\d{2}-\d{2}$/.test(date.trim())) { setError(t("Date as YYYY-MM-DD")); return; }
    setSaving(true); setError("");
    const body = { title: title.trim(), date: date.trim(), startTime: startTime.trim(), endTime: endTime.trim(), venue: venue.trim(), officeNotes: notes.trim(), visibility: isPublic ? "PUBLIC" : "PRIVATE", ...extra };
    try {
      if (engagement) await updatePastorEngagement(engagement.id, body);
      else await createPastorEngagement(body);
      onSaved();
    } catch (err) {
      setError(err?.message || t("Could not save"));
    } finally {
      setSaving(false);
    }
  };
  const remove = () => {
    appAlert(t("Delete this engagement?"), engagement?.title || "", [
      { text: t("Keep"), style: "cancel" },
      { text: t("Delete"), style: "destructive", onPress: async () => { try { await deletePastorEngagement(engagement.id); onSaved(); } catch (err) { setError(err?.message || t("Could not delete")); } } },
    ]);
  };

  // A real pop-up: it was an absolute view inside the page's scroll, so on a phone the form could sit partly
  // above the screen with "What" unreachable. Its own scroll view keeps every field reachable over the keyboard.
  return (
    <Modal visible transparent animationType="fade" onRequestClose={onClose}>
      <KeyboardAvoidingView behavior={Platform.OS === "ios" ? "padding" : undefined} style={{ flex: 1, backgroundColor: "rgba(0,0,0,0.5)", justifyContent: "center", padding: ui(16) }}>
      <View style={{ maxHeight: "90%", width: "100%", maxWidth: 560, alignSelf: "center", backgroundColor: palette.background, borderRadius: ui(22), overflow: "hidden" }}>
      <ScrollView keyboardShouldPersistTaps="handled" contentContainerStyle={{ paddingTop: ui(14), paddingHorizontal: ui(16), paddingBottom: ui(28), gap: ui(10) }}>
        <PTtl title={engagement ? t("Edit engagement") : t("Add to my diary")} />
        <Field label={t("What")} value={title} onChangeText={setTitle} placeholder={t("Wedding, hospital visit, guest preaching")} />
        <OptToggle title={t("Public")} text={isPublic ? t("Members see it in Church Life") : t("Private: only you and the church office")} value={isPublic} onValueChange={setIsPublic} />
        <View style={{ flexDirection: "row", gap: ui(8) }}>
          <Field style={{ flex: 1.4 }} label={t("Date")} value={date} {...isoDateFieldProps(setDate)} />
          <Field style={{ flex: 1 }} label={t("Starts")} value={startTime} onChangeText={setStartTime} placeholder="14:00" />
          <Field style={{ flex: 1 }} label={t("Ends")} value={endTime} onChangeText={setEndTime} placeholder="16:00" />
        </View>
        <Field label={t("Where")} value={venue} onChangeText={setVenue} placeholder={t("Main hall, Soweto, hospital")} />
        <Field label={t("Notes for the office · never shown to members")} value={notes} onChangeText={setNotes} placeholder={t("Optional")} multiline minHeight={ui(56)} />
        {error ? <RNText style={{ color: palette.danger, fontFamily: fonts.body, fontSize: ui(12) }}>{error}</RNText> : null}
        <PWideButton label={saving ? t("Saving\u2026") : t("Save")} icon="checkmark" onPress={() => save()} disabled={saving} />
        <PAlt
          actions={[
            ...(engagement ? [{ label: engagement.status === "CANCELLED" ? t("Restore") : t("Cancel engagement"), onPress: () => save({ status: engagement.status === "CANCELLED" ? "ACTIVE" : "CANCELLED" }) }, { label: t("Delete"), tone: "danger", onPress: remove }] : []),
            { label: t("Close"), onPress: onClose },
          ]}
        />
      </ScrollView>
      </View>
      </KeyboardAvoidingView>
    </Modal>
  );
}

function ServiceComposerScreen({ navigation }) {
  const { spacing, palette, typography, fonts, radius } = useTheme();
  useI18n();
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
    if (!name) { setError(t("Service name is required.")); return; }
    if (!date) { setError(t("Date is required (YYYY-MM-DD).")); return; }
    if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) { setError(t("Date must be YYYY-MM-DD.")); return; }
    const startsAtValue = combineServiceDateAndTime(date, startsAt);
    if (startsAtValue === null) { setError(t("Start time must be HH:MM, for example 09:00.")); return; }
    const endsAtValue = combineServiceDateAndTime(date, endsAt);
    if (endsAtValue === null) { setError(t("End time must be HH:MM, for example 10:30.")); return; }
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
      setError(err?.message || t("Failed to create service. Please try again."));
    } finally {
      setSubmitting(false);
    }
  }, [serviceName, serviceDate, startsAt, endsAt, location, notes, published, navigation]);

  // Lock language: the title bar with a back circle, tinted fields, the lock's toggle row and the teal wide
  // button — instead of the old text boxes, plain "Back to Services" link and grey button. Same fields and
  // the same submit.
  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      footer={<PWideButton label={submitting ? t("Creating…") : t("Create service")} icon="add" onPress={handleSubmit} disabled={submitting} />}
    >
      <PTtl title={t("New service")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.navigate("PastorServices")} />} />
      <TwoColumns
        left={<>
          <PMon>{t("The service")}</PMon>
          <Field label={t("Service name")} value={serviceName} onChangeText={(v) => { setServiceName(v); setError(""); }} placeholder={t("Sunday Morning Service")} />
          <Field label={t("Date")} value={serviceDate} onChangeText={(v) => { setServiceDate(typeIsoDate(v)); setError(""); }} placeholder="YYYY-MM-DD" keyboardType="number-pad" />
          <View style={{ flexDirection: "row", gap: ui(8) }}>
            <Field style={{ flex: 1 }} label={t("Starts")} value={startsAt} onChangeText={setStartsAt} placeholder="09:00" keyboardType="numbers-and-punctuation" />
            <Field style={{ flex: 1 }} label={t("Ends")} value={endsAt} onChangeText={setEndsAt} placeholder="10:30" keyboardType="numbers-and-punctuation" />
          </View>
          <Field label={t("Where")} value={location} onChangeText={setLocation} placeholder={t("Main hall, online, etc.")} />
        </>}
        right={<>
          <PMon>{t("For the team")}</PMon>
          <Field label={t("Pastor notes · optional")} value={notes} onChangeText={setNotes} placeholder={t("Sermon theme, leaders, service details")} multiline minHeight={96} />
          <OptToggle title={t("Publish for check-in")} text={t("Members, the kiosk and the door desk can check people in.")} value={published} onValueChange={setPublished} />
          {error ? <RNText style={{ color: palette.danger, fontFamily: fonts.body, fontSize: ui(12) }}>{error}</RNText> : null}
        </>}
      />
    </Screen>
  );
}

function BroadcastComposerScreen({ navigation, route }) {
  const { spacing, palette, typography, fonts, radius } = useTheme();
  useI18n();
  const [title, setTitle] = useState("");
  const [body, setBody] = useState("");
  const [audiences, setAudiences] = useState([]);
  const [templates, setTemplates] = useState([]);
  const [selectedAudienceId, setSelectedAudienceId] = useState(String(route?.params?.audienceId || ""));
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
        if (mounted) setError(err?.message || t("Could not load broadcast library."));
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
    const trimmed = title.trim();
    const b = body.trim();
    if (!trimmed) { setError(t("Title is required.")); return; }
    if (!b) { setError(t("Message body is required.")); return; }
    setError("");
    setSubmitting(true);
    try {
      await createAdminChurchLifeBroadcast({
        title: trimmed,
        body: b,
        templateId: selectedTemplateId || undefined,
        audienceId: selectedAudienceId && !pastorSegmentFor(selectedAudienceId) ? selectedAudienceId : undefined,
        segmentKey: pastorSegmentFor(selectedAudienceId)?.segmentKey || undefined,
      });
      navigation.navigate("PastorComms");
    } catch (err) {
      setError(err?.message || t("Failed to send broadcast. Please try again."));
    } finally {
      setSubmitting(false);
    }
  }, [title, body, selectedAudienceId, selectedTemplateId, navigation]);

  // Lock language, like the Comms tab it opens from: the message in tinted fields on the left; who gets it as
  // pill chips and the templates as rows on the right; the teal wide button. Same fields, audiences,
  // templates and send as before.
  const chip = (key, label, active, onPress) => (
    <Pressable key={key} onPress={onPress} style={({ pressed }) => ({ paddingVertical: ui(7), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: active ? palette.action : palette.card, opacity: pressed ? 0.88 : 1 })}>
      <RNText style={{ color: active ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{label}</RNText>
    </Pressable>
  );
  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      footer={<PWideButton label={submitting ? t("Sending…") : t("Send broadcast")} icon="send-outline" onPress={handleSubmit} disabled={submitting} />}
    >
      <PTtl title={t("New broadcast")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.navigate("PastorComms")} />} />
      <TwoColumns
        left={<>
          <PMon>{t("Your message")}</PMon>
          <Field label={t("Title")} value={title} onChangeText={(v) => { setTitle(v); setError(""); }} placeholder={t("Sunday service reminder")} />
          <Field label={t("Message")} value={body} onChangeText={(v) => { setBody(v); setError(""); }} placeholder={t("Write your message to the congregation…")} multiline minHeight={120} />
          {error ? <RNText style={{ color: palette.danger, fontFamily: fonts.body, fontSize: ui(12) }}>{error}</RNText> : null}
        </>}
        right={<>
          <PMon>{t("Who gets it")}</PMon>
          <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(6) }}>
            {chip("all", t("All members"), !selectedAudienceId, () => setSelectedAudienceId(""))}
            {PASTOR_BROADCAST_SEGMENTS.map((segment) => chip(segment.id, t(segment.name), segment.id === selectedAudienceId, () => setSelectedAudienceId(segment.id)))}
            {audiences.map((audience) => {
              const id = String(audience?.id || "");
              return chip(id || String(audience?.name), String(audience?.name || t("Audience")).trim() || t("Audience"), !!id && id === selectedAudienceId, () => setSelectedAudienceId(id));
            })}
          </View>
          <PMon>{t("Start from a template")}</PMon>
          {libraryLoading ? (
            <SkeletonCards count={2} />
          ) : templates.length ? (
            <PGroup>
              {templates.map((template) => {
                const active = selectedTemplateId && String(template?.id || "") === selectedTemplateId;
                return (
                  <PRow
                    key={String(template?.id || template?.name || template?.title)}
                    icon="ob-statement"
                    title={String(template?.name || template?.title || t("Template")).trim() || t("Template")}
                    meta={excerptText(resolveBroadcastTemplateBody(template), 72) || t("Reusable broadcast message")}
                    status={active ? t("In use") : undefined}
                    kind="ok"
                    onPress={() => applyTemplate(template)}
                  />
                );
              })}
            </PGroup>
          ) : (
            <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("No saved templates yet.")}</RNText>
          )}
        </>}
      />
    </Screen>
  );
}

function CareDetailScreen({ navigation, route }) {
  const { spacing, palette, typography, fonts, radius } = useTheme();
  useI18n();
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
      setError(err?.message || t("Could not update care item."));
    } finally {
      setSubmitting(false);
    }
  }, [isApology, isPrayer, item?.rawId, navigation]);

  const handleReply = useCallback(async () => {
    if (!item?.rawId || (!isPrayer && !isApology)) return;
    const message = String(replyMessage || "").trim();
    if (!message) {
      setError(t("Write a reply first."));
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
      setError(err?.message || t("Could not send reply."));
    } finally {
      setReplying(false);
    }
  }, [isApology, isPrayer, item?.rawId, navigation, replyMessage]);

  // Lock language: who and why at the top with a status word, what is needed, your reply, then the teal wide
  // button — the same pieces the Care list uses — instead of the old hero header, card, text box and grey
  // buttons. Actions are unchanged. Follow-ups get no note field on purpose: the API replaces a follow-up's
  // notes wholesale and this screen does not hold the existing ones, so a note here would erase them.
  const statusKind = item?.urgent ? "late" : String(item?.statusLabel || "") === "New" ? "new" : "wait";
  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      contentContainerStyle={{ flexGrow: 1 }}
      footer={
        <View style={{ gap: ui(6) }}>
          {item?.rawId && (isPrayer || isApology) ? (
            <PWideButton label={replying ? t("Sending…") : isPrayer ? t("Reply to prayer") : t("Reply to apology")} icon="send-outline" onPress={handleReply} disabled={replying || submitting} />
          ) : item?.rawId ? (
            <PWideButton label={submitting ? t("Saving…") : t("Close follow-up")} icon="checkmark" onPress={handleComplete} disabled={submitting} />
          ) : null}
          <PAlt
            actions={[
              ...(item?.rawId && isPrayer ? [{ label: submitting ? t("Saving…") : t("Pray and close"), onPress: handleComplete }] : []),
              { label: t("Back to Care"), onPress: () => navigation.goBack() },
            ]}
          />
        </View>
      }
    >
      <PTtl title={isPrayer ? t("Prayer") : isApology ? t("Apology") : t("Care")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      {item ? (
        <TwoColumns
          left={<>
            <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
              <Avatar size={ui(44)} name={item.title} />
              <View style={{ flex: 1, minWidth: 0 }}>
                <RNText numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>{item.title || t("Care item")}</RNText>
                {item.subtitle ? <RNText numberOfLines={2} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{item.subtitle}</RNText> : null}
              </View>
              <StatusWord kind={statusKind} size={ui(12)}>{item.statusLabel || tk("New")}</StatusWord>
            </View>
            {/* a follow-up is a person to reach: call or WhatsApp them from here instead of looking the number up */}
            {item.type === "followup" && item.phone ? (
              <View style={{ flexDirection: "row", gap: ui(8) }}>
                <SmallButton label={t("Call")} icon="call-outline" onPress={() => Linking.openURL(`tel:${String(item.phone).replace(/[^\d+]/g, "")}`).catch(() => {})} />
                <SmallButton
                  label={t("WhatsApp")}
                  icon="logo-whatsapp"
                  onPress={() => {
                    const digits = String(item.phone).replace(/\D/g, "");
                    const intl = digits.startsWith("0") ? `27${digits.slice(1)}` : digits;
                    Linking.openURL(`https://wa.me/${intl}`).catch(() => {});
                  }}
                />
              </View>
            ) : null}
            {item.meta || item.body ? (
              <>
                <PMon>{t("What is needed")}</PMon>
                <View style={{ backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(11), paddingHorizontal: ui(12), gap: ui(6) }}>
                  {item.meta ? <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>{item.meta}</RNText> : null}
                  {item.body ? <RNText style={{ color: palette.text, fontFamily: fonts.body, fontSize: ui(13.5), lineHeight: ui(19) }}>{item.body}</RNText> : null}
                </View>
              </>
            ) : null}
          </>}
          right={isPrayer || isApology ? (
            <>
              <PMon>{t("Your reply")}</PMon>
              <Field
                label={isPrayer ? t("Pastoral reply") : t("Apology reply")}
                value={replyMessage}
                onChangeText={(value) => { setReplyMessage(value); setError(""); }}
                placeholder={isPrayer ? t("Write a short prayer or follow-up note") : t("Write a short acknowledgement")}
                multiline
                minHeight={104}
              />
            </>
          ) : null}
        />
      ) : (
        <View style={{ alignItems: "center", gap: ui(8), paddingVertical: ui(24) }}>
          <Illo id="ob-people" width={ui(90)} />
          <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(13) }}>{t("No details available.")}</RNText>
        </View>
      )}
      <ErrorBanner message={error} />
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
  tk("Salaries"), tk("Utilities"), tk("Rent"), tk("Equipment"), tk("Events"),
  tk("Outreach"), tk("Maintenance"), tk("Travel"), tk("Admin"), tk("Other"),
];

// ---------------------------------------------------------------------------
// MonthlyBarChart — 12-month SVG bar chart
// ---------------------------------------------------------------------------
function MonthlyBarChart({ data = [], color, height = 160 }) {
  const { palette, fonts, typography } = useTheme();
  useI18n();
  const screenWidth = useWindowWidth(); // live on a fold: see scale.js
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
  useI18n();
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
    const parsed = readMoney(amount); // "1500,50" was R150 050 (2026-10-02)
    if (!parsed || parsed <= 0) { setError(t("Enter a valid amount")); return; }
    if (!payee.trim()) { setError(t("Enter a payee name")); return; }
    setSaving(true); setError("");
    try {
      await createAdminExpense({ amount: parsed, category, payee: payee.trim(), description: description.trim(), expenseDate });
      reset(); onSaved();
    } catch (err) {
      setError(err?.message || t("Could not save expense"));
    } finally {
      setSaving(false);
    }
  };

  if (!visible) return null;

  return (
    <View
      style={{
        position: "absolute", top: 0, left: 0, right: 0, bottom: 0,
        backgroundColor: "rgba(0,0,0,0.5)", justifyContent: "center", padding: ui(16), zIndex: 100,
      }}
    >
      <View style={{ backgroundColor: palette.background, borderRadius: ui(22), width: "100%", maxWidth: 560, alignSelf: "center", paddingTop: ui(14), paddingHorizontal: ui(16), paddingBottom: ui(22), gap: ui(10) }}>
        {/* Lock language: tinted fields, pill chips for the category, the teal wide button and a Cancel alt row. */}
        <PTtl title={t("Log an expense")} />
        <View style={{ flexDirection: "row", gap: ui(8) }}>
          <Field style={{ flex: 1 }} label={t("Amount (R)")} value={amount} onChangeText={setAmount} keyboardType="decimal-pad" placeholder="0.00" />
          <Field style={{ flex: 1 }} label={t("Date")} value={expenseDate} {...isoDateFieldProps(setExpenseDate)} />
        </View>
        <Field label={t("Paid to")} value={payee} onChangeText={setPayee} placeholder={t("Who was paid?")} />
        <PMon>{t("Category")}</PMon>
        <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: ui(6) }}>
          {EXPENSE_CATEGORIES.map((cat) => (
            <Pressable
              key={cat}
              onPress={() => setCategory(cat)}
              style={({ pressed }) => ({ paddingVertical: ui(7), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: category === cat ? palette.action : palette.card, opacity: pressed ? 0.88 : 1 })}
            >
              <RNText style={{ color: category === cat ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{t(cat)}</RNText>
            </Pressable>
          ))}
        </ScrollView>
        <Field label={t("What was it for · optional")} value={description} onChangeText={setDescription} placeholder={t("What was this for?")} />
        {error ? <RNText style={{ color: palette.danger, fontFamily: fonts.body, fontSize: ui(12) }}>{error}</RNText> : null}
        <PWideButton label={saving ? t("Saving…") : t("Save expense")} icon="checkmark" onPress={handleSave} disabled={saving} />
        <PAlt actions={[{ label: t("Cancel"), onPress: () => { reset(); onClose(); } }]} />
      </View>
    </View>
  );
}

// ---------------------------------------------------------------------------
function PastorFinanceLegacyScreen({ navigation, onBack }) {
  const { spacing, palette, typography, radius, fonts } = useTheme();
  useI18n();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [overview, setOverview] = useState(null);
  const [expenses, setExpenses] = useState([]);
  const [showAddExpense, setShowAddExpense] = useState(false);
  const [activeTab, setActiveTab] = useState("income"); // "income" | "expenses"
  const [expensesRestricted, setExpensesRestricted] = useState(false);

  const loadScreen = useCallback(
    async ({ silent = false } = {}) => {
      if (!ready) return;
      try {
        if (!silent) setLoading(true);
        setError("");
        const [finRes, expRes] = await Promise.all([
          readPastorScreenData(() => getPastorFinanceOverview(), null),
          // expenses are finance staff only: a pastor without that role still sees giving, and no red error
          readPastorScreenData(() => listAdminExpenses({ limit: 20 }), { expenses: [] }).catch((err) =>
            Number(err?.status || 0) === 403 ? { expenses: [], restricted: true } : Promise.reject(err)
          ),
        ]);
        setOverview(finRes);
        setExpensesRestricted(!!expRes?.restricted);
        setExpenses(Array.isArray(expRes?.expenses) ? expRes.expenses : []);
      } catch (err) {
        setError(err?.message || t("Could not load Finance"));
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

  // Lock language: the Finance tab's own figure tiles and rows, pill chips for Giving / Expenses, and the
  // statement upload as a row — instead of old cards, a bordered toggle, hairline tables and an outlined
  // button. The chart and the data are unchanged.
  const pill = (key, label) => (
    <Pressable key={key} onPress={() => setActiveTab(key)} style={({ pressed }) => ({ paddingVertical: ui(7), paddingHorizontal: ui(14), borderRadius: 999, backgroundColor: activeTab === key ? palette.action : palette.card, opacity: pressed ? 0.88 : 1 })}>
      <RNText style={{ color: activeTab === key ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{label}</RNText>
    </Pressable>
  );
  const listRow = (key, title, meta, amount, amountColor) => (
    <View key={key} style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
      <View style={{ flex: 1, minWidth: 0 }}>
        <RNText numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{title}</RNText>
        {meta ? (typeof meta === "string" ? <RNText numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>{meta}</RNText> : meta) : null}
      </View>
      <RNText style={{ color: amountColor || palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13.5) }}>{amount}</RNText>
    </View>
  );
  return (
    <View style={{ flex: 1 }}>
      <Screen
        tabletWide
        horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
        refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
        bottomBar={<PastorTabBar navigation={navigation} activeTab="finance" />}
      >
        {booting || loading || !ready ? (
          <LoadingCards count={3} />
        ) : (
          <View style={{ gap: ui(12) }}>
            <PTtl title={t("All giving and expenses")} left={onBack ? <Circ icon="chevron-back" label={t("Back")} onPress={onBack} /> : null} />
            <TwoColumns
              left={<>
                <PMon>{t("This month")}</PMon>
                <PTwo items={[{ value: fmtZar(overview?.todayGiving), label: t("Given today") }, { value: fmtZar(overview?.thisMonthGiving), label: t("Given this month") }]} />
                <PTwo items={[{ value: fmtZar(overview?.thisMonthExpenses), label: t("Spent this month") }, { value: fmtZar(netThisMonth), label: netThisMonth >= 0 ? t("Left over") : t("Short") }]} />
                <PMon>{t("12 months · peak {amount}", { amount: fmtZar(chartPeak) })}</PMon>
                <View style={{ backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(12), paddingHorizontal: ui(12) }}>
                  <MonthlyBarChart data={monthlyData} color={palette.primary} height={160} />
                </View>
              </>}
              right={<>
                <View style={{ flexDirection: "row", gap: ui(6), alignItems: "center" }}>
                  {pill("income", t("Giving"))}
                  {pill("expenses", t("Expenses"))}
                  <View style={{ flex: 1 }} />
                  {activeTab === "expenses" && !expensesRestricted ? <SmallButton label={t("Log an expense")} icon="add" onPress={() => setShowAddExpense(true)} /> : null}
                </View>
                {activeTab === "income" ? (
                  <View style={{ gap: ui(8) }}>
                    {[...monthlyData].reverse().map((item) =>
                      listRow(
                        item.month,
                        `${item.label} ${item.month?.slice(0, 4) || ""}`,
                        <Bricks pct={chartPeak > 0 ? Math.round((item.amount / chartPeak) * 100) : 0} height={ui(6)} style={{ marginTop: ui(5), width: "85%" }} />,
                        item.amount > 0 ? fmtZarFull(item.amount) : "\u2014",
                        item.amount > 0 ? palette.text : palette.muted
                      )
                    )}
                  </View>
                ) : expenses.length ? (
                  <View style={{ gap: ui(8) }}>
                    {expenses.map((exp, index) => listRow(exp.id || index, exp.payee || t("Unknown"), `${t(exp.category || "Other")} \u00b7 ${exp.expenseDate || ""}`, fmtZarFull(exp.amount), palette.danger))}
                  </View>
                ) : (
                  <RNText style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5), paddingVertical: ui(8) }}>{expensesRestricted ? t("Expenses are kept by the church's finance team.") : t("No expenses logged this month.")}</RNText>
                )}
                <PMon>{t("Bank statement")}</PMon>
                <PRow icon="ob-statement" title={t("Bank statements")} meta={t("Imported in the portal on a computer")} onPress={() => appAlert(t("Bank statements"), t("Import statements in the Churpay portal: Finance \u203a Expenses \u203a Bank imports. Lines sorted there show in these totals."))} />
              </>}
            />
          </View>
        )}
        <ErrorBanner message={error} />
      </Screen>

      <AddExpenseModal
        visible={showAddExpense}
        onClose={() => setShowAddExpense(false)}
        onSaved={() => { setShowAddExpense(false); loadScreen({ silent: true }); }}
      />
    </View>
  );
}

function PastorFinanceScreen({ navigation }) {
  const { palette, fonts, art } = useTheme();
  useI18n();
  const { profile, booting, ready } = usePastorScreenAccess(navigation);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [overview, setOverview] = useState(null);
  const [pendingCounts, setPendingCounts] = useState([]);
  const [approvingId, setApprovingId] = useState(null);
  const [showAll, setShowAll] = useState(false);

  const loadScreen = useCallback(async ({ silent = false } = {}) => {
    if (!ready) return;
    try {
      if (!silent) setLoading(true);
      setError("");
      const [financeRes, countsRes] = await Promise.all([
        readPastorScreenData(() => getPastorFinanceOverview(), null),
        readPastorOptionalFeature(() => listAdminChurchLifeCashCounts({ status: "PENDING", limit: 5 }), { cashCounts: [] }),
      ]);
      setOverview(financeRes?.growthOnly ? null : financeRes);
      setPendingCounts(Array.isArray(countsRes?.cashCounts) ? countsRes.cashCounts : []);
      if (anyGrowthOnly([financeRes, countsRes])) setError(GROWTH_ONLY_MESSAGE);
    } catch (err) {
      setError(err?.message || t("Could not load Finance"));
    } finally {
      if (!silent) setLoading(false);
    }
  }, [ready]);

  useEffect(() => {
    if (!ready) return;
    loadScreen();
    const unsubscribe = navigation.addListener("focus", () => loadScreen({ silent: true }));
    return unsubscribe;
  }, [loadScreen, navigation, ready]);
  const onRefresh = useCallback(async () => { setRefreshing(true); await loadScreen({ silent: true }); setRefreshing(false); }, [loadScreen]);

  const monthlyData = useMemo(() => {
    if (Array.isArray(overview?.monthlyGiving) && overview.monthlyGiving.length) return overview.monthlyGiving;
    const now = new Date();
    return Array.from({ length: 12 }, (_, index) => { const date = new Date(now.getFullYear(), now.getMonth() - 11 + index, 1); return { month: date.toISOString().slice(0, 7), label: date.toLocaleDateString("en-ZA", { month: "short" }), amount: 0 }; });
  }, [overview]);
  const currentMonth = Number(overview?.thisMonthGiving || 0);
  const currentMonthKey = new Date().toISOString().slice(0, 7);
  const currentIndex = monthlyData.findIndex((row) => row?.month === currentMonthKey);
  const previousMonth = Number(overview?.lastMonthGiving ?? monthlyData[currentIndex - 1]?.amount ?? 0);
  const currentWeek = Number(overview?.thisWeekGiving || 0);
  const monthName = new Date().toLocaleDateString("en-ZA", { month: "long" });
  const previousMonthName = new Date(new Date().getFullYear(), new Date().getMonth() - 1, 1).toLocaleDateString("en-ZA", { month: "long" });
  const givingDelta = percentChange(currentMonth, previousMonth);
  const pendingCount = pendingCounts[0] || null;
  const pendingTotal = Number(pendingCount?.totalAmountCents ?? pendingCount?.totalCents ?? (pendingCount?.totalAmount != null ? Number(pendingCount.totalAmount) * 100 : 0)) / 100;
  const biggest = overview?.biggestGiftThisWeek || null;
  const approvePending = async () => {
    if (!pendingCount?.id || approvingId) return;
    setApprovingId(pendingCount.id);
    try {
      await confirmAdminChurchLifeCashCount(pendingCount.id);
      await loadScreen({ silent: true });
    } catch (err) {
      appAlert(t("Approve count"), err?.message || t("Could not approve this count."));
    } finally {
      setApprovingId(null);
    }
  };
  if (showAll) return <PastorFinanceLegacyScreen navigation={navigation} onBack={() => setShowAll(false)} />;

  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      contentContainerStyle={{ flexGrow: 1 }}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
      bottomBar={<PastorTabBar navigation={navigation} activeTab="finance" />}
    >
      {booting || loading || !ready ? (
        <LoadingCards count={3} />
      ) : error === GROWTH_ONLY_MESSAGE ? (
        // Starter: this whole tab is Growth, so just the title and the note (no empty controls that lead nowhere)
        <View style={{ flex: 1, gap: ui(12) }}>
          <PTtl title={t("Finance")} />
          <GrowthNote />
        </View>
      ) : (
        <View style={{ flex: 1, gap: ui(12) }}>
          <PTtl title={t("Finance")} right={<Circ icon="chevron-forward" size={ui(38)} onPress={() => setShowAll(true)} />} />
          <TwoColumns
          left={<>
          {/* pastor app demo: the month in one card — the label, the amount, the change, then the bars */}
          <NL.Card style={{ paddingTop: NL.s(12) }}>
            <NL.Label>{t("Given in {month}", { month: monthName })}</NL.Label>
            <RNText adjustsFontSizeToFit numberOfLines={1} style={{ color: NL.C.ink, fontFamily: NL.F.light, fontSize: NL.s(40), letterSpacing: -NL.s(40) * 0.04 }}>{formatPastorMoney(currentMonth)}</RNText>
            <RNText style={{ color: NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(13) }}><RNText style={{ color: givingDelta < 0 ? P_FALL : NL.C.tealInk, fontFamily: NL.F.medium }}>{`${givingDelta >= 0 ? "▲" : "▼"}${Math.abs(givingDelta)}%`}</RNText>{` ${t("vs {month}", { month: previousMonthName })}`}</RNText>
            <PMonthBars data={monthlyData} currentIndex={currentIndex} />
          </NL.Card>
          </>}
          right={<>
          <PMon>{t("This week")}</PMon>
          <PGroup>
            <PRow icon="ob-coins" title={t("Sunday's cash count")} meta={pendingCount ? `${formatPastorMoney(pendingTotal)} · ${firstNameFromFullName(pendingCount.recorderName) || t("Recorder")} + ${firstNameFromFullName(pendingCount.witnessName) || t("Witness")}` : t("No count waiting for approval")} trailing={pendingCount ? <SmallButton label={approvingId ? t("Approving…") : t("Approve")} tone="teal" onPress={approvePending} disabled={!!approvingId} /> : <StatusWord kind="soft" size={ui(12)}>{t("Up to date")}</StatusWord>} />
            <PRow icon="ob-church" title={t("Biggest gift this week")} meta={biggest ? `${formatPastorMoney(biggest.amount)} · ${biggest.fundName || t("General")}` : t("{amount} given this week", { amount: formatPastorMoney(currentWeek) })} onPress={() => setShowAll(true)} />
          </PGroup>
          <View style={{ flex: 1 }} />
          <PAlt actions={[{ label: t("All giving and expenses"), onPress: () => setShowAll(true) }]} />
          </>}
          />
        </View>
      )}
      <ErrorBanner message={error === GROWTH_ONLY_MESSAGE ? "" : error} />
    </Screen>
  );
}

export {
  PastorHomeScreen,
  PastorServicesScreen,
  ServiceComposerScreen,
  PastorFinanceScreen,
  PastorCareScreen,
  PastorCommsScreen,
  PastorMoreScreen,
  PastorVolunteersScreen,
  PastorDiaryScreen,
  PastorTestimoniesScreen,
  BroadcastComposerScreen,
  CareDetailScreen,
  PastorTabBar,
  MemberTabIcon,
  // the lock's staff pieces, shared with the admin workspace so both staff apps read as one
  StaffPillBar,
  PMon,
  PTtl,
  PGroup,
  PStatBox,
  PChurchHd,
  PRow,
  PPersonRow,
  PTwo,
  PTrio,
  PAlt,
  PMonthBars,
  LoadingCards,
  ErrorBanner,
  formatPastorMoney,
  formatPastorCurrency,
  formatPastorLongDate,
};
