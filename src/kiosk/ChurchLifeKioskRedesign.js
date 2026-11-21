// Kiosk + Children — locked 2026-09-11 (churpay-api/public/admin/mockups/kiosk-sunset.locked.html).
// Ten frames at 1200×834: idle, door, doorok, kids, kidsdone, pickup, visitor, visitorok, cashcount, cashok.
// Every size below is the prototype's pixel value passed through k(), which scales from the 1200pt frame.
import React, { createContext, useContext, useEffect, useMemo, useRef, useState } from "react";
import { SkeletonCards } from "../components/ui/skeleton";
import { ActivityIndicator, Alert, Image, Keyboard, KeyboardAvoidingView, Modal, Platform, Pressable, ScrollView, StatusBar, StyleSheet, Text, TextInput, View, useWindowDimensions } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import QRCode from "react-native-qrcode-svg";
import Svg, { Defs, LinearGradient, Rect, Stop } from "react-native-svg";
import { IlHeroRatio } from "../illustrations/IlHero";
import { Brand } from "../../brand/brand";
import { Illo, servingIllo } from "../components/ui/sunset";
import { CoverPhoto } from "../components/ui/ChurchHeader";
import { useWindowHeight, useWindowWidth } from "../components/ui/scale";
import {
  askVisitingMember,
  checkInWithChurpayPass,
  createAdminChildAlone,
  createAdminChurchLifeChildCheckIn,
  listAdminChildrenAlone,
  pickupAdminChurchLifeChildCheckIn,
  createChurchLifeCashCount,
  getAdminChurchLifeServiceCheckInLink,
  getChurchLifeDoorEnvelopes,
  getPublicChurchVisit,
  listCashCountEnvelopes,
  getVisitingAsk,
  listChurchLifeCashCounters,
  listChurchLifeEvents,
  recordChurchLifeNewConvertDecision,
  resendVisitingAsk,
  resolveChurpayPass,
  searchAdminChurchLifeCheckInMembers,
} from "../api";
// tr() reads the language in use; the kiosk shows the one the church chose in the portal (Admin › Access).
import { tr as t, tk, useI18n } from "../lib/i18n";
import { appAlert } from "../components/ui/notice";

// The pass scanner uses the camera the app already ships (expo-camera, as the pickup scanner does); loaded the same
// guarded way so a build without it still opens the kiosk.
let cameraModule = null;
try {
  cameraModule = require("expo-camera");
} catch (_err) {
  cameraModule = null;
}
const CameraView = cameraModule?.CameraView || cameraModule?.Camera || null;
const getCameraPermission = cameraModule?.getCameraPermissionsAsync || cameraModule?.Camera?.getCameraPermissionsAsync || null;
const requestCameraPermission = cameraModule?.requestCameraPermissionsAsync || cameraModule?.Camera?.requestCameraPermissionsAsync || null;
const cameraGranted = (p) => p?.granted === true || String(p?.status || "").toLowerCase() === "granted";
// A typed search that is a phone number rather than a name.
const looksLikePhone = (value) => String(value || "").replace(/\D/g, "").length >= 9 && /^[\d\s()+-]+$/.test(String(value || "").trim());

const wordmark = require("../../assets/brand/churpay-wordmark.png");

// new look (door and kids kiosk demo Mk4fRsaUXSemX4Q9mPUd3e, founder 2026-11-11): paper, white cards with a hairline,
// ink for the button that does it, teal for what was chosen. The old peach "art" names now point at quiet greys,
// and artDark (a problem to read) at the red the demo uses for errors.
const C = {
  ink: "#121514",
  muted: "#5B6360",
  faint: "#666E6B",
  line: "#E1E4E1",
  page: "#F4F5F3",
  card: "#FFFFFF",
  soft: "#F0F2F0",
  action: "#121514",
  teal: "#09A895",
  tealDeep: "#067A6C",
  tealSoft: "#E3F4F1",
  tealTint: "#E3F4F1",
  art: "#09A895",
  artDark: "#B3261E",
  artPale: "#F0F2F0",
  artPale2: "#F0F2F0",
  artSky: "#F0F2F0",
};
const MONO = Brand.fonts.medium; // small caps labels in Figtree (founder 2026-11-11: no IBM Plex Mono)
const F = { medium: Brand.fonts.medium, regular: Brand.fonts.regular, semi: Brand.fonts.semiBold };

/* ---------- scale: the lock is 1200 wide ---------- */
const ScaleContext = createContext(1);
const useK = () => {
  const scale = useContext(ScaleContext);
  return (n) => Math.round(n * scale * 2) / 2;
};

/* ---------- helpers ---------- */
const money = (cents) => {
  const value = Number(cents || 0) / 100;
  const [whole, dec] = Math.abs(value).toFixed(2).split(".");
  return `${value < 0 ? "-" : ""}R${whole.replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${dec}`;
};
const firstName = (name) => String(name || "").trim().split(/\s+/)[0] || "";
const surname = (name) => { const parts = String(name || "").trim().split(/\s+/); return parts.length > 1 ? parts[parts.length - 1] : parts[0] || ""; };
const serviceName = (service) => String(service?.serviceName || service?.name || t("Today’s service")).trim();
const serviceTime = (service) => {
  const raw = service?.startsAt || service?.startTime;
  if (!raw) return "";
  const d = new Date(raw);
  if (Number.isNaN(d.getTime())) return /^\d{1,2}:\d{2}/.test(String(raw)) ? String(raw).slice(0, 5) : "";
  return `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}`;
};
const serviceLabel = (service) => [serviceTime(service), serviceName(service)].filter(Boolean).join(" ");
const clockTime = (value) => { const d = new Date(value); return Number.isNaN(d.getTime()) ? String(value || "") : `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}`; };
const nowTime = () => { const d = new Date(); return `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}`; };
const memberName = (member) => String(member?.fullName || member?.name || t("Member")).trim();
const childKey = (child) => String(child?.selectionKey || child?.id || "").trim();
const childName = (child) => String(child?.childName || child?.childMemberName || child?.name || t("Child")).trim();
const parentName = (child) => String(child?.parentMemberName || child?.parentName || t("Parent")).trim();
const parentPhone = (child) => formatPhone(child?.parentPhone || child?.parentMemberPhone || "");
const AGE_GROUP_ROOMS = { INFANT: tk("Nursery"), BABY: tk("Nursery"), TODDLER: tk("Toddlers"), PRESCHOOL: tk("Sunbeams"), CHILD: tk("Kids church"), KID: tk("Kids church"), PRIMARY: tk("Kids church"), PRETEEN: tk("Trailblazers"), YOUTH: tk("Youth"), TEEN: tk("Youth") };
const roomName = (child, service) => {
  const explicit = String(child?.roomName || child?.room || "").trim();
  if (explicit) return explicit;
  const group = String(child?.ageGroup || child?.childAgeGroup || "").trim();
  if (group) return (AGE_GROUP_ROOMS[group.toUpperCase()] && t(AGE_GROUP_ROOMS[group.toUpperCase()])) || group.charAt(0).toUpperCase() + group.slice(1).toLowerCase();
  return String(service?.roomName || t("Kids church")).trim();
};
const childAge = (child) => {
  const dob = child?.dateOfBirth || child?.childDateOfBirth;
  if (!dob) return "";
  const d = new Date(dob);
  if (Number.isNaN(d.getTime())) return "";
  const years = Math.floor((Date.now() - d.getTime()) / (365.25 * 86400000));
  return years >= 0 && years < 30 ? t("{years} yrs", { years }) : "";
};
const isYouth = (child) => {
  const text = [child?.ageGroup, child?.childAgeGroup, child?.ministryTags, child?.tags].flat().filter(Boolean).join(" ").toLowerCase();
  return /\byouth\b|teen|high school/.test(text);
};
const roomIllo = (child) => {
  const room = roomName(child).toLowerCase();
  if (/sunbeam|toddler|baby|nursery|creche/.test(room)) return "ob-child";
  if (/youth|teen/.test(room)) return "ob-shirt";
  return "ob-people";
};
const relativeDay = (value) => {
  const d = new Date(value);
  if (!value || Number.isNaN(d.getTime())) return "";
  const start = (x) => new Date(x.getFullYear(), x.getMonth(), x.getDate()).getTime();
  const days = Math.round((start(new Date()) - start(d)) / 86400000);
  if (days <= 0) return "today";
  if (days === 1) return "yesterday";
  if (days < 7) return t("last {day}", { day: d.toLocaleDateString("en-ZA", { weekday: "long" }) });
  return d.toLocaleDateString("en-ZA", { day: "numeric", month: "short" });
};
const eventWhen = (event) => {
  const d = new Date(event?.startsAt || event?.starts_at || "");
  if (Number.isNaN(d.getTime())) return "";
  const day = d.toLocaleDateString("en-ZA", { weekday: "short", day: "numeric", month: "short" }).replace(",", "");
  return `${day} · ${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}`;
};
const useNextEvent = () => {
  const [event, setEvent] = useState(null);
  useEffect(() => {
    let live = true;
    listChurchLifeEvents({ limit: 3 }).then((res) => {
      if (!live) return;
      const list = Array.isArray(res?.events) ? res.events : [];
      setEvent(list.find((e) => new Date(e?.startsAt || e?.starts_at || 0).getTime() >= Date.now()) || list[0] || null);
    }).catch(() => {});
    return () => { live = false; };
  }, []);
  return event;
};
const kidsOf = (member) => (Array.isArray(member?.householdChildren) ? member.householdChildren : []);
const formatPhone = (value) => {
  const digits = String(value || "").replace(/\D/g, "");
  if (digits.length === 10) return `${digits.slice(0, 3)} ${digits.slice(3, 6)} ${digits.slice(6)}`;
  if (digits.length === 11 && digits.startsWith("27")) return `0${digits.slice(2, 4)} ${digits.slice(4, 7)} ${digits.slice(7)}`;
  return String(value || "").trim();
};
const joinNames = (names) => {
  const list = names.filter(Boolean);
  if (list.length <= 1) return list[0] || "";
  return `${list.slice(0, -1).join(", ")} ${t("and")} ${list[list.length - 1]}`;
};

/* ---------- primitives (prototype classes) ---------- */
function Chip({ children, neutral = false, dot = false }) {
  const k = useK();
  // the demo's top bar says it as plain words ("184 checked in", "Door tablet")
  return <Text numberOfLines={1} style={{ color: neutral ? C.muted : C.ink, fontFamily: neutral ? F.regular : F.medium, fontSize: k(16) }}>{children}</Text>;
}

function TopBar({ profile, serviceText, countText, deviceLabel, onRefresh, onMenu, onStart, topInset = 0 }) {
  const k = useK();
  const logo = profile?.churchLogoUrl || profile?.organizationLogoUrl || "";
  // a quiet bar (founder 2026-11-15: "the top part is not clean, too much is happening"): the church and the service
  // on the left, the count, Start and the tablet menu on the right. It starts below the tablet's clock and battery,
  // which some iPads keep showing even though the kiosk asks for them to be hidden.
  return (
    <View style={{ paddingTop: topInset, backgroundColor: C.card, borderBottomWidth: 1, borderBottomColor: C.line }}>
      <View style={{ height: k(72), flexDirection: "row", alignItems: "center", gap: k(14), paddingHorizontal: k(24) }}>
        <Pressable onPress={onRefresh} accessibilityRole="button" accessibilityLabel={t("Refresh")} style={{ flexDirection: "row", alignItems: "center", gap: k(12), flexShrink: 1, minWidth: 0 }}>
          {logo ? <Image source={{ uri: logo }} style={{ width: k(40), height: k(40), borderRadius: k(20), backgroundColor: C.soft }} /> : null}
          <View style={{ flexShrink: 1, minWidth: 0 }}>
            {/* a long church name gives way ("…"), never the count and the buttons (founder 2026-10-04) */}
            <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.semi, fontSize: k(17) }}>{profile?.churchName || profile?.organizationName || t("Your church")}</Text>
            {serviceText ? <Text numberOfLines={1} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14) }}>{serviceText}</Text> : null}
          </View>
        </Pressable>
        <View style={{ flex: 1, minWidth: k(8) }} />
        {countText ? <Chip>{countText}</Chip> : null}
        {deviceLabel ? <Chip neutral>{deviceLabel}</Chip> : null}
        {onStart ? <KB label={t("Start")} onPress={onStart} /> : null}
        {onMenu ? (
          // the tablet menu: a visible button (the long press on the bar still works for anyone who learned it)
          <Pressable onPress={onMenu} accessibilityRole="button" accessibilityLabel={t("Tablet menu")} hitSlop={10} style={({ pressed }) => ({ width: k(44), height: k(44), borderRadius: k(22), alignItems: "center", justifyContent: "center", backgroundColor: C.card, borderWidth: 1, borderColor: pressed ? C.ink : C.line })}>
            <Ionicons name="ellipsis-horizontal" size={k(20)} color={C.ink} />
          </Pressable>
        ) : null}
      </View>
    </View>
  );
}

// the demo's small pill button (.kb): white with a hairline, or solid ink
function KB({ label, onPress, solid = false, disabled = false }) {
  const k = useK();
  return (
    <Pressable accessibilityRole="button" onPress={onPress} disabled={disabled} style={({ pressed }) => ({ height: k(44), paddingHorizontal: k(20), borderRadius: 999, alignItems: "center", justifyContent: "center", backgroundColor: solid ? C.ink : C.card, borderWidth: 1, borderColor: solid ? C.ink : pressed ? C.ink : C.line, opacity: disabled ? 0.4 : 1, transform: [{ scale: pressed ? 0.96 : 1 }] })}>
      <Text numberOfLines={1} style={{ color: solid ? "#FFFFFF" : C.ink, fontFamily: F.medium, fontSize: k(17) }}>{label}</Text>
    </Pressable>
  );
}

function Big({ label, onPress, tone = "action", icon, disabled, style }) {
  const k = useK();
  // the demo's big pill (.kcta): ink for the button that does it, white with a hairline for a second way
  const ghost = tone === "ghost";
  const fg = ghost ? C.ink : "#FFFFFF";
  return (
    <Pressable
      accessibilityRole="button"
      onPress={onPress}
      disabled={disabled}
      style={({ pressed }) => [{ height: k(68), borderRadius: 999, flexDirection: "row", alignItems: "center", justifyContent: "center", gap: k(10), paddingHorizontal: k(24), backgroundColor: ghost ? C.card : C.ink, borderWidth: ghost ? 1.5 : 0, borderColor: pressed && ghost ? C.ink : C.line, opacity: disabled ? 0.32 : 1, transform: [{ scale: pressed ? 0.98 : 1 }] }, style]}
    >
      {icon ? <Ionicons name={icon} size={k(20)} color={fg} /> : null}
      <Text numberOfLines={1} style={{ color: fg, fontFamily: F.semi, fontSize: k(21) }}>{label}</Text>
    </Pressable>
  );
}

function H2({ children, icon, sub }) {
  const k = useK();
  // every flow opens with the demo's header card (.khd): the drawing in a soft square, the question, one line
  return (
    <View style={{ flexDirection: "row", alignItems: "center", gap: k(16), backgroundColor: C.card, borderWidth: 1, borderColor: C.line, borderRadius: k(24), paddingVertical: k(16), paddingHorizontal: k(20) }}>
      {icon ? <View style={{ width: k(60), height: k(60), borderRadius: k(18), backgroundColor: C.soft, alignItems: "center", justifyContent: "center" }}><Illo id={icon} width={k(44)} /></View> : null}
      <View style={{ flex: 1, minWidth: 0 }}>
        <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(32), lineHeight: k(36), letterSpacing: -k(32) * 0.03 }}>{children}</Text>
        {sub ? <Text numberOfLines={1} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(17), marginTop: k(2) }}>{sub}</Text> : null}
      </View>
    </View>
  );
}
function Lab({ children }) {
  const k = useK();
  return <Text style={{ color: C.muted, fontFamily: MONO, fontSize: k(14), letterSpacing: k(14) * 0.07, textTransform: "uppercase", marginTop: k(4) }}>{children}</Text>;
}

function ChipsRow({ options, value, onChange, seg = false }) {
  const k = useK();
  // choices (.kchip): the chosen one is teal-pale with a teal edge
  return (
    <View style={{ flexDirection: "row", gap: k(8), flexWrap: seg ? "nowrap" : "wrap" }}>
      {options.map((o) => {
        const on = Array.isArray(value) ? value.includes(o.key) : String(value) === String(o.key);
        return (
          <Pressable key={o.key} accessibilityRole="button" accessibilityState={{ selected: on }} onPress={() => onChange && onChange(o.key)} style={({ pressed }) => ({ flex: seg ? 1 : undefined, height: k(52), justifyContent: "center", alignItems: "center", paddingHorizontal: k(22), borderRadius: 999, backgroundColor: on ? C.tealSoft : C.card, borderWidth: 1.5, borderColor: on ? C.teal : pressed ? C.ink : C.line })}>
            <Text numberOfLines={1} style={{ color: on ? C.tealDeep : C.ink, fontFamily: on ? F.semi : F.medium, fontSize: k(18) }}>{o.label}</Text>
          </Pressable>
        );
      })}
    </View>
  );
}

function Switch44({ on, onPress }) {
  const k = useK();
  return (
    <Pressable accessibilityRole="switch" accessibilityState={{ checked: !!on }} onPress={onPress} style={{ width: k(56), height: k(32), borderRadius: 999, backgroundColor: on ? C.teal : "#D7DBD8", justifyContent: "center" }}>
      <View style={{ position: "absolute", left: on ? k(28) : k(4), width: k(24), height: k(24), borderRadius: k(12), backgroundColor: "#FFFFFF" }} />
    </Pressable>
  );
}

function Tile({ icon, title, sub, selected, ring, soft, lg, dashed, off, onPress, check, children }) {
  const k = useK();
  // the demo's big tiles (.ktile): white, a hairline with a heavier foot, the drawing on top, the word at the bottom;
  // the first tile has an ink edge, a chosen one is teal
  const edge = selected ? C.teal : ring ? C.ink : C.line;
  return (
    <Pressable
      accessibilityRole="button"
      onPress={onPress}
      disabled={off}
      style={({ pressed }) => ({
        flex: 1,
        minHeight: lg ? k(196) : undefined,
        backgroundColor: dashed ? "transparent" : selected ? C.tealSoft : soft ? C.soft : C.card,
        borderRadius: k(30),
        padding: k(24),
        gap: k(4),
        borderWidth: 1.5,
        borderBottomWidth: dashed ? 1.5 : 4,
        borderStyle: dashed ? "dashed" : "solid",
        borderColor: pressed ? C.ink : edge,
        opacity: off ? 0.55 : 1,
        transform: [{ scale: pressed ? 0.98 : 1 }],
        justifyContent: dashed ? "center" : "flex-end",
        alignItems: dashed ? "center" : "flex-start",
      })}
    >
      {check || selected ? <Ionicons name="checkmark-circle" size={k(26)} color={C.tealDeep} style={{ position: "absolute", right: k(18), top: k(18) }} /> : null}
      {dashed ? <Ionicons name="add" size={k(26)} color={C.ink} style={{ position: "absolute", right: k(18), top: k(18) }} /> : null}
      {icon ? <View style={{ marginBottom: "auto", paddingBottom: k(10) }}><Illo id={icon} width={k(lg ? 96 : 72)} /></View> : null}
      <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.semi, fontSize: k(lg ? 28 : 22), letterSpacing: -0.4 }}>{title}</Text>
      {sub ? <Text numberOfLines={2} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(17) }}>{sub}</Text> : null}
      {children}
    </Pressable>
  );
}

function Row({ icon, title, meta, pill, selected, onPress, trailing }) {
  const k = useK();
  // a row (.krow): the drawing in a soft square, the name, a small line; the demo's "Choose" button, or a tick once chosen
  return (
    <Pressable accessibilityRole="button" accessibilityState={{ selected: !!selected }} onPress={onPress} style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: selected ? C.tealSoft : pressed ? C.soft : C.card, borderRadius: k(20), paddingVertical: k(13), paddingHorizontal: k(16), borderWidth: 1, borderColor: selected ? C.teal : C.line })}>
      <View style={{ width: k(60), height: k(60), borderRadius: k(18), backgroundColor: selected ? C.card : C.soft, alignItems: "center", justifyContent: "center" }}><Illo id={icon} width={k(42)} /></View>
      <View style={{ flex: 1, minWidth: 0 }}>
        <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.medium, fontSize: k(20) }}>{title}</Text>
        {meta || pill ? <Text numberOfLines={1} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(16) }}>{[pill, meta].filter(Boolean).join(" · ")}</Text> : null}
      </View>
      {trailing !== undefined ? trailing : selected ? <Ionicons name="checkmark-circle" size={k(28)} color={C.tealDeep} /> : onPress ? <View style={{ height: k(44), paddingHorizontal: k(20), borderRadius: 999, backgroundColor: C.ink, justifyContent: "center" }}><Text style={{ color: "#FFFFFF", fontFamily: F.medium, fontSize: k(17) }}>{t("Choose")}</Text></View> : null}
    </Pressable>
  );
}

function Split({ landscape, main, side, mainFooter, scrollingMain = false }) {
  const k = useK();
  // the demo's two parts (.ksplit): the work on the left, a white panel on the right (upright: one under the other)
  const panel = { backgroundColor: C.card, borderWidth: 1, borderColor: C.line, borderRadius: k(28), padding: k(22), gap: k(14) };
  return (
    <View style={{ flex: 1, flexDirection: landscape ? "row" : "column", minHeight: 0, paddingVertical: k(24), paddingHorizontal: k(28), gap: k(22) }}>
      <View style={{ flex: landscape ? 1 : scrollingMain ? 1.6 : undefined, minHeight: 0, gap: k(16) }}>{main}{mainFooter}</View>
      {!landscape && scrollingMain ? (
        // upright with a long form above: the panel scrolls too, so its button is never pushed off the screen
        <ScrollView style={{ flex: 1, minHeight: 0, backgroundColor: C.card, borderWidth: 1, borderColor: C.line, borderRadius: k(28) }} contentContainerStyle={{ flexGrow: 1, padding: k(22), gap: k(14) }} keyboardShouldPersistTaps="handled">{side}</ScrollView>
      ) : (
        <View style={[panel, { width: landscape ? k(430) : undefined, flex: landscape ? undefined : 1, minHeight: 0 }]}>{side}</View>
      )}
    </View>
  );
}

function Field({ label, value, onChangeText, placeholder, keyboardType, autoCapitalize = "words" }) {
  const k = useK();
  const [focus, setFocus] = useState(false);
  // the demo's fields (.kf): the label above, a tall white field with a hairline, ink and a teal glow when typing
  return (
    <View style={{ gap: k(7), minWidth: 0 }}>
      <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{label}</Text>
      <TextInput value={value} onChangeText={onChangeText} placeholder={placeholder} placeholderTextColor={C.faint} keyboardType={keyboardType} autoCapitalize={autoCapitalize} autoCorrect={false} onFocus={() => setFocus(true)} onBlur={() => setFocus(false)} style={{ height: k(62), borderWidth: 1.5, borderColor: focus ? C.ink : C.line, borderRadius: k(16), backgroundColor: C.card, paddingHorizontal: k(18), color: C.ink, fontFamily: F.regular, fontSize: k(20) }} />
    </View>
  );
}

function OkScreen({ light = false, art, artIcon, ring = true, title, line, amount, status, minis = [], footer, autoLine }) {
  const k = useK();
  // the demo's done screens (.kok): on paper, the drawing, the words large, what happens next in white rows
  return (
    <View style={{ flex: 1, backgroundColor: C.page, alignItems: "center", justifyContent: "center", padding: k(40), gap: k(10) }}>
      <Illo id={art} width={k(150)} />
      <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(52), letterSpacing: -k(52) * 0.03, textAlign: "center", marginTop: k(6) }}>{title}</Text>
      {amount ? <Text style={{ color: C.ink, fontFamily: F.light || F.regular, fontSize: k(64), letterSpacing: -1.5 }}>{amount}</Text> : null}
      {status ? (
        <View style={{ flexDirection: "row", alignItems: "center", gap: k(8) }}>
          <Ionicons name="time-outline" size={k(18)} color={C.ink} />
          <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(18) }}>{status}</Text>
        </View>
      ) : null}
      {line ? <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(20), textAlign: "center" }}>{line}</Text> : null}
      {minis.length ? (
        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: k(12), marginTop: k(14), marginBottom: k(4), justifyContent: "center", maxWidth: k(860) }}>
          {minis.map((m, i) => (
            <View key={`${m.title}-${i}`} style={{ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: C.card, borderWidth: 1, borderColor: C.line, borderRadius: k(20), paddingVertical: k(14), paddingHorizontal: k(16), width: k(420) }}>
              {m.icon ? <View style={{ width: k(52), height: k(52), borderRadius: k(16), backgroundColor: C.soft, alignItems: "center", justifyContent: "center" }}><Illo id={m.icon} width={k(36)} /></View> : null}
              <View style={{ flex: 1, minWidth: 0 }}>
                <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.medium, fontSize: k(19) }}>{m.title}</Text>
                {m.sub || m.label ? <Text numberOfLines={2} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(15) }}>{m.sub || m.label}</Text> : null}
              </View>
            </View>
          ))}
        </View>
      ) : null}
      {autoLine ? <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(15), marginTop: k(4) }}>{autoLine}</Text> : null}
      {footer ? <View style={{ width: "100%", maxWidth: k(320), marginTop: k(10) }}>{footer}</View> : null}
    </View>
  );
}

function Steps({ active = 1 }) {
  const k = useK();
  // the demo's steps (.ksteps): small pills, the open one teal, the done ones ticked
  return (
    <View style={{ flexDirection: "row", alignItems: "center", gap: k(8) }}>
      {[t("Parent"), t("Children"), t("Done")].map((label, index) => {
        const n = index + 1;
        const done = n < active;
        const on = n === active;
        return (
          <View key={label} style={{ height: k(38), paddingHorizontal: k(16), borderRadius: 999, borderWidth: 1.5, borderColor: on ? C.teal : C.line, backgroundColor: on ? C.tealSoft : C.card, justifyContent: "center" }}>
            <Text style={{ color: on ? C.tealDeep : done ? C.ink : C.muted, fontFamily: on ? F.semi : F.regular, fontSize: k(16) }}>{done ? `✓ ${label}` : label}</Text>
          </View>
        );
      })}
    </View>
  );
}

function PinPad({ value, onChange, disabled = false }) {
  const k = useK();
  const digits = String(value || "").replace(/\D/g, "").slice(0, 4);
  const press = (d) => { if (disabled || digits.length >= 4) return; onChange(`${digits}${d}`); };
  return (
    <View style={{ alignItems: "center", gap: k(12) }}>
      <View style={{ flexDirection: "row", gap: k(18) }}>
        {[0, 1, 2, 3].map((i) => <View key={i} style={{ width: k(18), height: k(18), borderRadius: k(9), borderWidth: 2, borderColor: i < digits.length ? C.teal : C.faint, backgroundColor: i < digits.length ? C.teal : C.card }} />)}
      </View>
      <View style={{ width: k(340), flexDirection: "row", flexWrap: "wrap", justifyContent: "center", gap: k(10) }}>
        {["1", "2", "3", "4", "5", "6", "7", "8", "9", "del", "0", "clear"].map((key) => (
          <Pressable key={key} accessibilityRole="button" disabled={disabled} onPress={() => (key === "del" ? onChange(digits.slice(0, -1)) : key === "clear" ? onChange("") : press(key))} style={({ pressed }) => ({ width: "30%", height: k(58), alignItems: "center", justifyContent: "center", borderRadius: k(14), backgroundColor: pressed ? C.tealSoft : C.page, borderWidth: 1, borderColor: C.line })}>
            {key === "del" ? <Ionicons name="backspace-outline" size={k(24)} color={C.ink} /> : <Text style={{ color: key === "clear" ? C.muted : C.ink, fontFamily: F.medium, fontSize: key === "clear" ? k(14) : k(26) }}>{key === "clear" ? t("Clear") : key}</Text>}
          </Pressable>
        ))}
      </View>
    </View>
  );
}

function Sheet({ visible, onClose, children, width = 520 }) {
  const k = useK();
  const insets = useSafeAreaInsets();
  // Founder 2026-11-21, on Came alone: "when typing name it does not go up so the name doesn't hide by the keyboard".
  // The pop-up sat in the middle of the screen and the keyboard came up over the box being typed in. While the keyboard
  // is up the pop-up now sits at the top of the space left above it, so its title and the box being typed in stay in
  // sight; when the keyboard goes it returns to the middle.
  const [typing, setTyping] = useState(false);
  useEffect(() => {
    if (!visible) { setTyping(false); return undefined; }
    const ios = Platform.OS === "ios";
    const show = Keyboard.addListener(ios ? "keyboardWillShow" : "keyboardDidShow", () => setTyping(true));
    const hide = Keyboard.addListener(ios ? "keyboardWillHide" : "keyboardDidHide", () => setTyping(false));
    return () => { show.remove(); hide.remove(); };
  }, [visible]);
  // pop-ups sit in the middle, white, and never close on a tap outside (founder rule)
  return (
    <Modal transparent animationType="fade" visible={visible} onRequestClose={onClose}>
      <KeyboardAvoidingView behavior="padding" style={{ flex: 1, backgroundColor: "rgba(18,21,20,0.38)" }}>
        <View style={{ flex: 1, alignItems: "center", justifyContent: typing ? "flex-start" : "center", padding: k(24), paddingTop: typing ? Math.max(k(24), insets.top + k(12)) : k(24) }}>
          <View style={{ width: "100%", maxWidth: k(Math.max(width, 600)), backgroundColor: C.card, borderRadius: k(30), padding: k(28), gap: k(14) }}>{children}</View>
        </View>
      </KeyboardAvoidingView>
    </Modal>
  );
}

/* ---------- 1. Idle ---------- */
function IdleScreen({ landscape, deviceMode, service, services, onPick, profile, look }) {
  const k = useK();
  const tiles = [
    deviceMode !== "KIDS" ? { key: "members", icon: "ob-people", title: t("Check in"), sub: t("Members and families"), first: true } : { key: "children", icon: "ob-child", title: t("Kids church"), sub: t("Drop off and pick up"), first: true },
    deviceMode !== "KIDS" ? { key: "children", icon: "ob-child", title: t("Kids church"), sub: t("Drop off and pick up") } : { key: "pickup", icon: "ob-qr", title: t("Pickup"), sub: t("Release to a guardian") },
    { key: "register", icon: "ob-cert", title: t("I'm new here"), sub: t("Visitor, or a decision today") },
    deviceMode === "DOOR" ? { key: "cashCount", icon: "ob-coins", title: t("Count offering"), sub: t("Staff, after the service"), soft: true } : { key: "members", icon: "ob-people", title: t("Check in"), sub: t("Members and families") },
  ];
  const today = new Date().toDateString();
  const dayServices = (services || []).filter((s) => new Date(s?.startsAt || s?.startTime || 0).toDateString() === today);
  const pills = (dayServices.length ? dayServices : service ? [service] : []).slice(0, 3);
  const churchName = profile?.churchName || profile?.organizationName || t("Your church");
  const logo = String(profile?.churchLogoUrl || profile?.organizationLogoUrl || "").trim();
  const cover = String(look?.coverUrl || "").trim();
  const coverH = k(landscape ? 300 : 280);
  // kiosk demo (founder 2026-11-11): the start screen is the church's own card — its cover, logo and name, "Welcome
  // home." and today's services — beside four big tiles. The street drawing and the peach wash are gone.
  const churchCard = (
    <View style={{ width: landscape ? "52%" : undefined, flexShrink: 0, backgroundColor: C.card, borderWidth: 1, borderColor: C.line, borderRadius: k(30), overflow: "hidden" }}>
      {cover ? <CoverPhoto uri={cover} focus={look?.coverFocus} height={coverH} /> : <View style={{ height: coverH, backgroundColor: C.tealSoft, alignItems: "center", justifyContent: "center" }}><Illo id="ob-church" width={k(170)} /></View>}
      <View style={{ position: "absolute", left: k(28), top: coverH - k(48), width: k(88), height: k(88), borderRadius: k(24), backgroundColor: C.card, borderWidth: 1.5, borderColor: C.line, alignItems: "center", justifyContent: "center", overflow: "hidden" }}>
        {logo ? <Image source={{ uri: logo }} style={{ width: k(76), height: k(76) }} resizeMode="contain" accessibilityLabel={churchName} /> : <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(30) }}>{churchName.split(/\s+/).filter(Boolean).slice(0, 2).map((w) => w[0]).join("").toUpperCase()}</Text>}
      </View>
      <View style={{ paddingTop: k(56), paddingHorizontal: k(30), paddingBottom: k(28), gap: k(6) }}>
        <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.semi, fontSize: k(20) }}>{churchName}</Text>
        <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(64), lineHeight: k(68), letterSpacing: -k(64) * 0.04 }}>{t("Welcome home.")}</Text>
        <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(18) }}>{t("Tap what you're here for.")}</Text>
        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: k(8), marginTop: k(14) }}>
          {pills.map((item) => {
            const on = String(item?.id || "") === String(service?.id || "");
            return (
              <View key={String(item?.id || serviceName(item))} style={{ height: k(52), justifyContent: "center", paddingHorizontal: k(22), borderRadius: 999, borderWidth: 1.5, borderColor: on ? C.teal : C.line, backgroundColor: on ? C.tealSoft : C.card }}>
                <Text style={{ color: on ? C.tealDeep : C.ink, fontFamily: on ? F.semi : F.medium, fontSize: k(18) }}>{serviceLabel(item) || serviceName(item)}</Text>
              </View>
            );
          })}
        </View>
      </View>
    </View>
  );
  const tileGrid = (
    <View style={{ flex: 1, gap: k(16), minHeight: 0 }}>
      {[tiles.slice(0, 2), tiles.slice(2, 4)].map((pair, i) => (
        <View key={i} style={{ flex: 1, flexDirection: "row", gap: k(16) }}>
          {pair.map((tile) => <Tile key={tile.key} icon={tile.icon} title={tile.title} sub={tile.sub} lg ring={!!tile.first} soft={!!tile.soft} onPress={() => onPick(tile.key)} />)}
        </View>
      ))}
    </View>
  );
  return (
    <View style={{ flex: 1, flexDirection: landscape ? "row" : "column", gap: k(24), paddingTop: k(28), paddingHorizontal: k(28), minHeight: 0 }}>
      {churchCard}
      {tileGrid}
    </View>
  );
}

/* ---------- 2. Door ---------- */
// the person, the other adults of their household and the children (2026-09-26: adults count too)
const householdSize = (person) => 1 + (Array.isArray(person?.householdAdults) ? person.householdAdults.length : 0) + kidsOf(person).length;

function DoorScreen(props) {
  const k = useK();
  const { landscape, memberSearchQuery, runDoorMemberSearch, memberSearchLoading, memberSearchResults, selectedDoorMember, selectDoorMember, doorGivingMode, setDoorGivingMode, doorCashAmount, setDoorCashAmount, activeDoorCashFunds, selectedDoorCashFund, setDoorCashFundId, submitting, onCheckIn, selectedService, onRegister, doorSelectedKidIds, setDoorSelectedKidIds } = props;
  const { onScanPass, onAskVisiting, visitingBusy, visitingError, doorSelectedAdultIds, setDoorSelectedAdultIds } = props;
  const selectedKids = Array.isArray(doorSelectedKidIds) ? doorSelectedKidIds : [];
  const toggleKid = (id) => setDoorSelectedKidIds && setDoorSelectedKidIds(selectedKids.includes(id) ? selectedKids.filter((x) => x !== id) : [...selectedKids, id]);
  // the household's other adults check in together with them (2026-09-26)
  const householdAdults = Array.isArray(selectedDoorMember?.householdAdults) ? selectedDoorMember.householdAdults.filter((a) => a?.id) : [];
  const selectedAdults = Array.isArray(doorSelectedAdultIds) ? doorSelectedAdultIds : [];
  const toggleAdult = (id) => setDoorSelectedAdultIds && setDoorSelectedAdultIds(selectedAdults.includes(id) ? selectedAdults.filter((x) => x !== id) : [...selectedAdults, id]);
  const peopleCount = 1 + selectedAdults.length + selectedKids.length;
  const [qrOpen, setQrOpen] = useState(false);
  const [qrValue, setQrValue] = useState("");
  const [qrError, setQrError] = useState("");
  const envelope = doorGivingMode === "cash";
  const name = selectedDoorMember ? memberName(selectedDoorMember) : "";
  const openQr = async () => {
    try {
      setQrError("");
      if (!selectedService?.id) throw new Error(t("No open service is selected. Refresh the tablet and try again."));
      const response = await getAdminChurchLifeServiceCheckInLink(selectedService.id);
      const value = String(response?.checkIn?.qrValue || response?.qr?.value || response?.checkIn?.link || "").trim();
      if (!value) throw new Error(t("The service check-in QR could not be generated."));
      setQrValue(value);
      setQrOpen(true);
    } catch (error) {
      setQrError(error?.message || t("Could not load the check-in QR."));
    }
  };
  const funds = activeDoorCashFunds || [];
  const fundIndex = Math.max(0, funds.findIndex((f) => String(f.id) === String(selectedDoorCashFund?.id)));
  const cycleFund = () => { if (!funds.length) return; setDoorCashFundId(String(funds[(fundIndex + 1) % funds.length].id)); };
  const canCheckIn = !submitting && !!selectedService?.id && !!selectedDoorMember && (!envelope || (!!selectedDoorCashFund && Number(String(doorCashAmount || "").replace(",", ".")) > 0));
  return (
    <>
      <Split
        landscape={landscape}
        main={
          <>
            <H2 icon="ob-people">{t("Who's checking in?")}</H2>
            <View style={{ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: C.card, borderRadius: k(22), borderWidth: 1.5, borderColor: C.line, height: k(76), paddingHorizontal: k(20) }}>
              <Ionicons name="search-outline" size={k(24)} color={C.muted} />
              <TextInput value={memberSearchQuery} onChangeText={runDoorMemberSearch} placeholder={t("Name")} placeholderTextColor={C.faint} autoCapitalize="words" autoCorrect={false} style={{ flex: 1, color: C.ink, fontFamily: F.medium, fontSize: k(24), padding: 0 }} />
              {memberSearchLoading ? <ActivityIndicator color={C.teal} /> : <Text style={{ color: C.faint, fontFamily: F.regular, fontSize: k(13) }}>{t("Phone or surname works too")}</Text>}
            </View>
            <ScrollView contentContainerStyle={{ gap: k(10) }} keyboardShouldPersistTaps="handled">
              {(memberSearchResults?.length ? memberSearchResults : selectedDoorMember ? [selectedDoorMember] : []).slice(0, 6).map((person, _i, shownList) => {
                const visitor = /visitor|guest/i.test(String(person?.role || person?.memberType || person?.status || ""));
                // two people with the same name (common in a big church): tell them apart by the last 3 phone digits only
                const sameName = shownList.filter((other) => memberName(other).toLowerCase() === memberName(person).toLowerCase()).length > 1;
                const phoneEnd = sameName ? String(person?.phone || "").replace(/\D/g, "").slice(-3) : "";
                const selected = String(selectedDoorMember?.id || "") === String(person?.id || "");
                return (
                  <Row
                    key={String(person?.id || person?.memberId)}
                    icon={visitor ? "ob-globe" : "ob-people"}
                    title={memberName(person)}
                    meta={[visitor ? t("Visitor") : t("Member"), phoneEnd ? t("phone ends {phoneEnd}", { phoneEnd }) : null, person?.lastCheckInAt ? relativeDay(person.lastCheckInAt) : null, householdSize(person) > 1 ? t("{person} in household", { person: householdSize(person) }) : null].filter(Boolean).join(" · ")}
                    pill={householdSize(person) > 1 ? t("Family of {person}", { person: householdSize(person) }) : undefined}
                    selected={selected}
                    onPress={() => selectDoorMember(person)}
                  />
                );
              })}
              {(memberSearchResults || []).length > 6 ? (
                <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14), paddingHorizontal: k(4) }}>{t("More people match. Keep typing: add the surname or the phone number.")}</Text>
              ) : null}
              {String(memberSearchQuery || "").length >= 2 && !memberSearchLoading && !selectedDoorMember && !(memberSearchResults || []).length ? (
                looksLikePhone(memberSearchQuery) && onAskVisiting ? (
                  // Not one of ours. If the number is on Churpay they are asked on their own phone; the kiosk is told
                  // nothing either way, so no one can be looked up from here.
                  <Row
                    icon="ob-qr"
                    title={visitingBusy ? t("Asking…") : t("Ask them on their phone")}
                    meta={t("If this number is on Churpay, they'll get a message to say yes")}
                    onPress={visitingBusy ? undefined : () => onAskVisiting(String(memberSearchQuery).trim())}
                  />
                ) : (
                  <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(16), paddingVertical: k(8) }}>{t("No one by that name yet.")}</Text>
                )
              ) : null}
            </ScrollView>
            {qrError || visitingError ? <Text style={{ color: C.artDark, fontFamily: F.regular, fontSize: k(14) }}>{qrError || visitingError}</Text> : null}
            {/* buttons, not underlined links (founder 2026-11-15: "the circled part can we clean up, maybe make buttons") */}
            <View style={{ marginTop: "auto", flexDirection: "row", flexWrap: "wrap", gap: k(10), paddingTop: k(8) }}>
              {onScanPass ? <KB label={t("Scan their pass")} onPress={onScanPass} /> : null}
              <KB label={t("Register a new person")} onPress={onRegister} />
              {/* a long queue: members scan the service QR with their own phones instead */}
              <KB label={t("Show the check-in QR")} onPress={() => void openQr()} />
            </View>
          </>
        }
        side={
          <>
            <View style={{ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: C.artPale2, borderRadius: k(22), paddingVertical: k(14), paddingHorizontal: k(16) }}>
              <Illo id="il-usher" width={k(120)} />
              <View style={{ flex: 1, minWidth: 0 }}>
                <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{t("Checking in")}</Text>
                <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.semi, fontSize: k(24), letterSpacing: -0.3 }}>{name || t("Choose someone")}</Text>
                <Text numberOfLines={1} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{serviceLabel(selectedService) || serviceName(selectedService)}</Text>
              </View>
            </View>
            <Lab>{t("Who's with you today?")}</Lab>
            <ChipsRow
              options={[
                { key: "self", label: name ? firstName(name) : t("You") },
                ...householdAdults.map((adult) => ({ key: `adult:${adult.id}`, label: firstName(adult.fullName) || t("Family") })),
                ...kidsOf(selectedDoorMember).map((child) => ({ key: childKey(child), label: t("{child} · kids", { child: firstName(childName(child)) }) })),
              ]}
              value={["self", ...selectedAdults.map((id) => `adult:${id}`), ...selectedKids]}
              onChange={(key) => {
                if (key === "self") return;
                if (key.startsWith("adult:")) toggleAdult(key.slice(6));
                else toggleKid(key);
              }}
            />
            <Pressable accessibilityRole="switch" accessibilityState={{ checked: envelope }} onPress={() => setDoorGivingMode(envelope ? "none" : "cash")} style={{ flexDirection: "row", alignItems: "center", gap: k(16), backgroundColor: envelope ? C.tealSoft : C.card, borderRadius: k(20), paddingVertical: k(16), paddingHorizontal: k(18), borderWidth: 1.5, borderColor: envelope ? C.teal : C.line }}>
              <Illo id="ob-gift" width={k(44)} />
              <View style={{ flex: 1, minWidth: 0 }}>
                <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(15) }}>{t("Brought an envelope?")}</Text>
                <Text numberOfLines={2} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{t("Note it for the count. Nothing is booked here.")}</Text>
              </View>
              <View pointerEvents="none"><Switch44 on={envelope} /></View>
            </Pressable>
            {envelope ? (
              <View style={{ flexDirection: "row", alignItems: "center", gap: k(6), backgroundColor: C.page, borderRadius: k(18), paddingVertical: k(10), paddingHorizontal: k(14) }}>
                <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(16) }}>R</Text>
                <TextInput value={String(doorCashAmount || "")} onChangeText={setDoorCashAmount} placeholder="0" placeholderTextColor={C.faint} keyboardType="decimal-pad" style={{ flex: 1, color: C.ink, fontFamily: F.semi, fontSize: k(26), padding: 0 }} />
                <Pressable onPress={cycleFund} style={{ paddingVertical: k(8), paddingHorizontal: k(12), borderRadius: 999, backgroundColor: C.card, borderWidth: 1, borderColor: C.line }}>
                  <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(14) }}>{selectedDoorCashFund?.name || selectedDoorCashFund?.code || t("Fund")}</Text>
                </Pressable>
              </View>
            ) : null}
            <View style={{ flex: 1 }} />
            <Big tone="teal" label={submitting ? t("Checking in…") : t(peopleCount === 1 ? tk("Check in 1 person") : tk("Check in {n} people"), { n: peopleCount })} onPress={onCheckIn} disabled={!canCheckIn} />
          </>
        }
      />
      <Sheet visible={qrOpen} onClose={() => setQrOpen(false)}>
        <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(24), textAlign: "center" }}>{props.profile?.churchName || t("Church check-in")}</Text>
        <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14), textAlign: "center" }}>{serviceLabel(selectedService)} · scan with your phone to check in</Text>
        <View style={{ alignSelf: "center", padding: k(18), borderRadius: k(16), backgroundColor: "#FFFFFF" }}><QRCode value={qrValue || "https://churpay.com"} size={k(240)} /></View>
        <Big tone="ghost" label={t("Done")} onPress={() => setQrOpen(false)} />
      </Sheet>
    </>
  );
}

/* ---------- 3. Door confirmed ---------- */
function DoorOk({ confirmation, service, onDone }) {
  const name = firstName(confirmation?.name) || "friend";
  const bits = [t("Checked in to {service}", { service: confirmation?.serviceName || serviceLabel(service) || t("today's service") }), nowTime(), confirmation?.envelopeNoted || confirmation?.cashAmount ? t("envelope noted") : null].filter(Boolean).join(" · ");
  const kids = (confirmation?.householdChildren || []).map((c) => firstName(childName(c))).filter(Boolean);
  const checkedKids = (confirmation?.kidsCheckedIn || []).map((n) => firstName(n)).filter(Boolean);
  const event = useNextEvent();
  const minis = [];
  // Serving at this service: their instrument or job (drum kit, keys, choir…) with the team, first on the screen.
  (confirmation?.servingToday || []).slice(0, 2).forEach((x) => {
    const role = /^(member|volunteer)$/i.test(String(x?.roleName || "").trim()) ? "" : String(x?.roleName || "").trim();
    minis.push({ icon: servingIllo({ roleName: role, teamName: x?.teamName, teamIllo: x?.teamIllo }), title: role || x?.teamName || t("Serving"), sub: role ? t("{team} · serving today", { team: x?.teamName || t("Serving") }) : t("Serving today") });
  });
  const checkedAdults = (confirmation?.adultsCheckedIn || []).map((n) => firstName(n)).filter(Boolean);
  if (checkedAdults.length) minis.push({ icon: "ob-people", title: joinNames(checkedAdults), sub: t("Checked in with you") });
  else if (confirmation?.adultsWarning) minis.push({ icon: "ob-people", title: t("Family"), sub: String(confirmation.adultsWarning) });
  if (checkedKids.length) minis.push({ icon: "ob-child", title: joinNames(checkedKids), sub: confirmation?.kidsCode ? t("In Kids church · pickup code {kidsCode}", { kidsCode: confirmation.kidsCode }) : t("In Kids church") });
  else if (confirmation?.kidsWarning) minis.push({ icon: "ob-child", title: t("Kids church"), sub: String(confirmation.kidsWarning) });
  else if (kids.length) minis.push({ icon: "ob-child", title: joinNames(kids), sub: t(service?.roomName ? tk("Kids church opens at {time}, {room}") : tk("Kids church opens at {time}"), { time: serviceTime(service) || t("the service"), room: service?.roomName }) });
  if (event) minis.push({ icon: "ob-cal", title: event.title || t("Next event"), sub: [eventWhen(event), Number.isFinite(Number(event?.availableSpots)) && event?.availableSpots !== null ? t("{availableSpots} places left", { availableSpots: event.availableSpots }) : null].filter(Boolean).join(" · ") });
  return (
    <Pressable onPress={onDone} style={{ flex: 1 }}>
      <OkScreen art="il-give" title={t("Welcome, {name}.", { name })} line={bits} minis={minis} autoLine={t("Next person in {n}…", { n: confirmation?.countdown ?? 4 })} />
    </Pressable>
  );
}

/* ---------- 4. Kids ---------- */
function KidsScreen(props) {
  const k = useK();
  const { landscape, selectedService, childrenParentRef, setChildrenParentRef, childrenRosterLoading, onFindChildrenHousehold, childrenHousehold, selectedKioskChildIds, toggleKioskChild, childrenMethod, setChildrenMethod, childrenSubmitting, onChildrenCheckIn, resetKioskChildren, onOpenWalkIn, walkInChildName, setWalkInChildName, walkInGuardianName, setWalkInGuardianName, walkInGuardianPhone, setWalkInGuardianPhone, onWalkInChildrenCheckIn, onPickup } = props;
  const { childrenHouseholdAdult, childrenHouseholdMatches, onPickHouseholdMatch } = props;
  const [walkInOpen, setWalkInOpen] = useState(false);
  const [aloneOpen, setAloneOpen] = useState(false);
  const household = childrenHousehold || [];
  const parent = household[0] || null;
  // the adult the desk found: a parent, or another adult in the household who is dropping off (2026-09-26)
  const adultPk = String(childrenHouseholdAdult?.memberPk || "");
  const adultIsParent = !adultPk || household.some((c) => String(c?.parentMemberPk || "") === adultPk);
  const matches = !parent && Array.isArray(childrenHouseholdMatches) ? childrenHouseholdMatches : [];
  const selected = household.filter((child) => (selectedKioskChildIds || []).includes(childKey(child)) && !isYouth(child));
  const pairs = [];
  const cards = [...household.map((c) => ({ kind: "child", child: c })), { kind: "add" }];
  for (let i = 0; i < cards.length; i += 2) pairs.push(cards.slice(i, i + 2));
  return (
    <>
      <Split
        landscape={landscape}
        main={
          <>
            <Steps active={parent ? 2 : 1} />
            <H2 icon="ob-child">{parent ? t("Who's staying with us today?") : matches.length ? t("Which family?") : t("Find the parent")}</H2>
            {parent ? (
              <View style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.card, borderRadius: k(18), borderWidth: 1, borderColor: C.line, paddingVertical: k(10), paddingHorizontal: k(14), borderWidth: 2, borderColor: C.teal }}>
                <Illo id="ob-people" width={k(52)} />
                <View style={{ flex: 1, minWidth: 0 }}>
                  <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.medium, fontSize: k(17) }}>{childrenHouseholdAdult?.fullName || parentName(parent)}</Text>
                  <Text numberOfLines={1} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>
                    {adultIsParent ? [t("Parent"), parentPhone(parent)].filter(Boolean).join(" · ") : t("Family · dropping off, not the parent")}
                  </Text>
                </View>
                <Pressable accessibilityRole="button" onPress={resetKioskChildren} style={({ pressed }) => ({ height: k(44), paddingHorizontal: k(18), borderRadius: 999, borderWidth: 1, borderColor: C.line, backgroundColor: C.card, alignItems: "center", justifyContent: "center", opacity: pressed ? 0.75 : 1 })}><Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(15) }}>{t("Change parent")}</Text></Pressable>
              </View>
            ) : (
              <View style={{ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: C.card, borderRadius: k(22), borderWidth: 1.5, borderColor: C.line, height: k(76), paddingHorizontal: k(20) }}>
                <Ionicons name="search-outline" size={k(24)} color={C.muted} />
                <TextInput value={childrenParentRef} onChangeText={setChildrenParentRef} placeholder={t("Parent's name or phone")} placeholderTextColor={C.faint} autoCorrect={false} onSubmitEditing={() => onFindChildrenHousehold("HOUSEHOLD")} returnKeyType="search" style={{ flex: 1, color: C.ink, fontFamily: F.medium, fontSize: k(24), padding: 0 }} />
                <Pressable onPress={() => onFindChildrenHousehold("HOUSEHOLD")} disabled={childrenRosterLoading || !String(childrenParentRef || "").trim()} style={{ paddingVertical: k(10), paddingHorizontal: k(16), borderRadius: 999, backgroundColor: C.action, opacity: childrenRosterLoading ? 0.6 : 1 }}>
                  <Text style={{ color: "#FFFFFF", fontFamily: F.medium, fontSize: k(15) }}>{childrenRosterLoading ? t("Searching…") : t("Find")}</Text>
                </Pressable>
              </View>
            )}
            <ScrollView contentContainerStyle={{ gap: k(12) }} keyboardShouldPersistTaps="handled">
              {matches.map((m) => (
                <Pressable
                  key={m.memberPk}
                  accessibilityRole="button"
                  disabled={childrenRosterLoading}
                  onPress={() => onPickHouseholdMatch && onPickHouseholdMatch(m.memberPk)}
                  style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.card, borderRadius: k(18), borderWidth: 1, borderColor: C.line, paddingVertical: k(14), paddingHorizontal: k(16), opacity: pressed ? 0.85 : 1 })}
                >
                  <Illo id="ob-people" width={k(44)} />
                  <View style={{ flex: 1, minWidth: 0 }}>
                    <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.medium, fontSize: k(18) }}>{m.fullName}</Text>
                    <Text numberOfLines={1} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14) }}>
                      {[m.phoneEnd ? t("Phone ends {phoneEnd}", { phoneEnd: m.phoneEnd }) : null, (m.childNames || []).map((n) => firstName(n) || n).join(", ")].filter(Boolean).join(" · ")}
                    </Text>
                  </View>
                  <Ionicons name="chevron-forward" size={k(22)} color={C.muted} />
                </Pressable>
              ))}
              {!parent ? (
                // visitors (2026-09-26): a child whose family isn't on Churpay used to have no way in; the tile only showed after a parent was found
                <View style={{ flexDirection: "row", gap: k(12) }}>
                  <Tile dashed title={t("Visiting family?")} sub={t("Check in a child who isn't on Churpay")} onPress={() => { onOpenWalkIn && onOpenWalkIn(); setWalkInOpen(true); }} />
                  <Tile dashed title={t("Came alone?")} sub={t("A child with no adult today")} onPress={() => setAloneOpen(true)} />
                </View>
              ) : null}
              {(parent ? pairs : []).map((pair, i) => (
                <View key={i} style={{ flexDirection: "row", gap: k(12) }}>
                  {pair.map((item) => {
                    if (item.kind === "add") return <Tile key="add" dashed title={t("Add a child")} sub={t("Walk-in, not on this list")} onPress={() => { onOpenWalkIn && onOpenWalkIn(); setWalkInOpen(true); }} />;
                    const child = item.child;
                    const key = childKey(child);
                    const youth = isYouth(child);
                    const active = (selectedKioskChildIds || []).includes(key);
                    const allergy = String(child?.allergyNotes || child?.allergies || child?.medicalNotes || "").trim();
                    return (
                      <Tile key={key} icon={roomIllo(child)} title={firstName(childName(child)) || childName(child)} sub={youth ? [childAge(child), t("Youth · checks in at the door")].filter(Boolean).join(" · ") : [childAge(child), roomName(child, selectedService)].filter(Boolean).join(" · ")} selected={active} off={youth} onPress={() => toggleKioskChild(key)}>
                        {allergy ? <View style={{ alignSelf: "flex-start", marginTop: k(6), paddingVertical: k(4), paddingHorizontal: k(9), borderRadius: 999, backgroundColor: C.artPale2 }}><Text style={{ color: C.artDark, fontFamily: F.regular, fontSize: k(12) }}>{allergy}</Text></View> : null}
                      </Tile>
                    );
                  })}
                  {pair.length === 1 ? <View style={{ flex: 1 }} /> : null}
                </View>
              ))}
            </ScrollView>
          </>
        }
        side={
          <>
            <Lab>{t("Rooms")}</Lab>
            <View style={{ gap: k(8) }}>
              {selected.map((child) => (
                <View key={childKey(child)} style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", backgroundColor: C.page, borderRadius: k(14), paddingVertical: k(12), paddingHorizontal: k(14) }}>
                  <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{firstName(childName(child))}</Text>
                  <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14) }}>{roomName(child, selectedService)}</Text>
                </View>
              ))}
              {!selected.length ? <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14) }}>{t("Tap each child staying today.")}</Text> : null}
            </View>
            <Pressable onPress={onPickup}><Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(15) }}>{t("Collecting instead?")} <Text style={{ color: C.tealDeep, fontFamily: F.semi, textDecorationLine: "underline" }}>{t("Pickup and release")}</Text></Text></Pressable>
            <View style={{ flex: 1 }} />
            <Big tone="teal" label={childrenSubmitting ? t("Checking in…") : t(selected.length === 1 ? tk("Check in 1 child") : selected.length ? tk("Check in {n} children") : tk("Check in children"), { n: selected.length })} onPress={onChildrenCheckIn} disabled={childrenSubmitting || !selected.length} />
          </>
        }
      />
      <Sheet visible={walkInOpen} onClose={() => setWalkInOpen(false)}>
        <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(26) }}>{t("Add a child")}</Text>
        <Field label={t("Child's full name")} value={walkInChildName} onChangeText={setWalkInChildName} placeholder={t("Name")} />
        <Field label={t("Guardian name")} value={walkInGuardianName} onChangeText={setWalkInGuardianName} placeholder={t("Name")} />
        <Field label={t("Guardian phone")} value={walkInGuardianPhone} onChangeText={setWalkInGuardianPhone} placeholder="082 000 0000" keyboardType="phone-pad" autoCapitalize="none" />
        <Big tone="teal" label={childrenSubmitting ? t("Checking in…") : t("Check in this child")} disabled={childrenSubmitting || !String(walkInChildName || "").trim() || !String(walkInGuardianName || "").trim() || String(walkInGuardianPhone || "").replace(/\D/g, "").length < 9} onPress={() => { void onWalkInChildrenCheckIn(); setWalkInOpen(false); }} />
        <Big tone="ghost" label={t("Cancel")} onPress={() => setWalkInOpen(false)} />
      </Sheet>
      <CameAloneSheet visible={aloneOpen} onClose={() => setAloneOpen(false)} service={selectedService} services={props.kioskServices} onChanged={props.onKidsChanged} kidBands={props.kidBands} onAttachKidBand={props.onAttachKidBand} />
    </>
  );
}

/* ---------- 4b. A child who came alone ---------- */
// Founder 2026-11-20: "some of townships kids come alone in church unlike in city". The desk types the child's name:
// a child who has been before is one tap to check in, a new child is saved with only a name (age, where they live and
// an adult at home can be added). After the service the same list lets each child go home: the teacher taps
// "Going home", nobody collects. Children arrive together, so the sheet stays open for the next one.
export function CameAloneSheet({ visible, onClose, service, services, onChanged, kidBands, onAttachKidBand }) {
  const k = useK();
  // Founder 2026-11-21: "on children check in we cant check in children that came alone only can be registered". The
  // sheet checked in to the service chosen elsewhere on the desk; with none chosen the child was saved and the check-in
  // stopped with nothing to show why. It now holds the service itself: the desk's own, or the only one there is, or it
  // asks which. With no service to check in to it says so and still saves the child.
  const method = "TEACHER"; // children are checked in by teachers (founder 2026-11-21)
  const open = (Array.isArray(services) ? services : []).filter((s) => s && s.id);
  const [pickedServiceId, setPickedServiceId] = useState("");
  const chosen = service?.id ? service : open.find((s) => String(s.id) === pickedServiceId) || (open.length === 1 ? open[0] : null);
  const serviceId = String(chosen?.id || "");
  const mustChoose = !serviceId && open.length > 1;
  const noService = !serviceId && !open.length;
  const [name, setName] = useState("");
  const [rows, setRows] = useState([]);
  const [loading, setLoading] = useState(false);
  const [adding, setAdding] = useState(false);
  const [age, setAge] = useState("");
  const [homeArea, setHomeArea] = useState("");
  const [adultName, setAdultName] = useState("");
  const [adultPhone, setAdultPhone] = useState("");
  const [twin, setTwin] = useState(false);
  const [busy, setBusy] = useState("");
  const [error, setError] = useState("");
  const [done, setDone] = useState("");
  // wristbands (founder 2026-11-20: "we should allow these to get wrist bands"): at a church on bands the desk puts a
  // band on the child straight after check-in, and the band is what the desk scans when the child goes home
  const bandsOn = kidBands?.enabled === true && !!onAttachKidBand;
  const [bandRow, setBandRow] = useState(null);
  const attachBand = async (checkInId, code) => {
    const result = await onAttachKidBand(checkInId, code);
    if (result?.ok) { setBandRow((cur) => (cur && cur.id === checkInId ? { ...cur, bandCode: result.bandCode } : cur)); void load(""); }
    return result;
  };
  const asked = useRef(0);
  const typed = String(name || "").replace(/\s+/g, " ").trim();
  const load = async (q) => {
    const mine = ++asked.current;
    setLoading(true);
    try {
      const res = await listAdminChildrenAlone({ q, serviceId });
      if (mine === asked.current) setRows(Array.isArray(res?.children) ? res.children : []);
    } catch (e) {
      if (mine === asked.current) setError(e?.message || t("Could not load the children."));
    } finally {
      if (mine === asked.current) setLoading(false);
    }
  };
  useEffect(() => {
    if (!visible) return undefined;
    const timer = setTimeout(() => { void load(typed); }, typed ? 300 : 0);
    return () => clearTimeout(timer);
  }, [visible, typed, serviceId]);
  useEffect(() => {
    if (visible) return;
    setName(""); setRows([]); setAdding(false); setAge(""); setHomeArea(""); setAdultName(""); setAdultPhone(""); setTwin(false); setError(""); setDone(""); setBusy(""); setBandRow(null);
  }, [visible]);
  const checkIn = async (child) => {
    if (busy) return false;
    if (!serviceId) { setError(noService ? t("No service is open for check-in.") : t("Choose the service first.")); return false; }
    setBusy(child.id); setError(""); setDone("");
    let checkedIn = null;
    try {
      const res = await createAdminChurchLifeChildCheckIn({ serviceId, householdChildId: child.id, checkInMethod: method, cameAlone: true });
      checkedIn = res?.checkIn || null;
      setDone(t("{name} is checked in.", { name: firstName(child.childName) || t("Child") }));
    } catch (e) {
      if (String(e?.code || "").toUpperCase() !== "CHILD_ALREADY_CHECKED_IN") { setError(e?.message || t("Could not check in child")); setBusy(""); return false; }
      checkedIn = e?.data?.checkIn || null;
      setDone(t("{name} is checked in.", { name: firstName(child.childName) || t("Child") }));
    }
    if (bandsOn && checkedIn?.id && !checkedIn.bandCode) setBandRow({ id: checkedIn.id, childName: child.childName, bandCode: "" });
    setBusy(""); setName(""); setAdding(false); setAge(""); setHomeArea(""); setAdultName(""); setAdultPhone(""); setTwin(false);
    onChanged && onChanged();
    void load("");
    return true;
  };
  const goHome = async (child) => {
    if (busy) return;
    setBusy(child.id); setError(""); setDone("");
    try {
      await pickupAdminChurchLifeChildCheckIn(child.openCheckInId, { checkoutMethod: method === "TEACHER" ? "TEACHER" : "USHER" });
      setDone(t("{name} has gone home.", { name: firstName(child.childName) || t("Child") }));
      onChanged && onChanged();
      void load(typed);
    } catch (e) {
      setError(e?.message || t("Could not complete child pickup"));
    } finally {
      setBusy("");
    }
  };
  const save = async () => {
    if (busy || typed.length < 2) return;
    setBusy("new"); setError(""); setDone("");
    try {
      const res = await createAdminChildAlone({ childName: typed, age, homeArea, adultName, adultPhone, another: twin });
      setBusy("");
      if (res?.child?.id && serviceId) await checkIn(res.child);
      else if (res?.child?.id) {
        // saved, and said so: there is no service to check in to yet
        setDone(t("{name} is saved.", { name: firstName(res.child.childName) || t("Child") }));
        setName(""); setAdding(false); setAge(""); setHomeArea(""); setAdultName(""); setAdultPhone(""); setTwin(false);
        void load("");
      }
    } catch (e) {
      setBusy("");
      if (String(e?.code || "").toUpperCase() === "CHILD_ALREADY_SAVED") { setTwin(true); setError(t("{name} is already saved. Tap them in the list, or add another child with this name.", { name: typed })); return; }
      setError(e?.message || t("Could not save the child."));
    }
  };
  const pill = (label, onPress, { ink = false, disabled = false } = {}) => (
    <Pressable accessibilityRole="button" disabled={disabled} onPress={onPress} style={({ pressed }) => ({ height: k(44), paddingHorizontal: k(18), borderRadius: 999, borderWidth: 1, borderColor: ink ? C.line : C.action, backgroundColor: ink ? C.card : C.action, alignItems: "center", justifyContent: "center", opacity: disabled ? 0.5 : pressed ? 0.8 : 1 })}>
      <Text style={{ color: ink ? C.ink : "#FFFFFF", fontFamily: F.medium, fontSize: k(15) }}>{label}</Text>
    </Pressable>
  );
  return (
    <Sheet visible={visible} onClose={onClose}>
      <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(26) }}>{t("Came alone")}</Text>
      {serviceId ? <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(15) }}>{serviceLabel(chosen) || serviceName(chosen)}</Text> : null}
      {mustChoose ? (
        <View style={{ gap: k(8) }}>
          <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{t("Which service?")}</Text>
          <ChipsRow options={open.slice(0, 6).map((s) => ({ key: String(s.id), label: serviceLabel(s) || serviceName(s) }))} value={pickedServiceId} onChange={(v) => { setPickedServiceId(String(v || "")); setError(""); }} />
        </View>
      ) : null}
      {noService ? <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(15) }}>{t("No service is open for check-in.")}</Text> : null}
      <Field label={t("Child's full name")} value={name} onChangeText={(v) => { setName(v); setTwin(false); setError(""); }} placeholder={t("Name")} />
      {done ? <Text style={{ color: C.tealDeep, fontFamily: F.medium, fontSize: k(15) }}>{done}</Text> : null}
      {error ? <Text style={{ color: C.artDark || C.ink, fontFamily: F.medium, fontSize: k(15) }}>{error}</Text> : null}
      {bandRow ? (
        <BandRow row={bandRow} onAttach={attachBand} />
      ) : !adding ? (
        <ScrollView style={{ maxHeight: k(300) }} contentContainerStyle={{ gap: k(8) }} keyboardShouldPersistTaps="handled" nestedScrollEnabled>
          {loading && !rows.length ? <SkeletonCards count={2} /> : null}
          {rows.map((child) => {
            const here = !!child.openCheckInId;
            const sub = [Number.isFinite(Number(child.age)) && child.age !== null ? t("{years} yrs", { years: child.age }) : null, child.parentName ? t("Parent {labelParent}", { labelParent: child.parentName }) : null, child.homeArea || null, here ? t("Here now") : null, here && child.bandCode ? t("Band: {bands}", { bands: child.bandCode }) : null].filter(Boolean).join(" · ");
            return (
              <View key={child.id} style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.page, borderRadius: k(16), paddingVertical: k(10), paddingHorizontal: k(14) }}>
                <View style={{ flex: 1, minWidth: 0 }}>
                  <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.medium, fontSize: k(17) }}>{child.childName}</Text>
                  {sub ? <Text numberOfLines={1} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{sub}</Text> : null}
                </View>
                {here && bandsOn && !child.bandCode ? pill(t("Band"), () => { setError(""); setDone(""); setBandRow({ id: child.openCheckInId, childName: child.childName, bandCode: "" }); }, { ink: true, disabled: !!busy }) : null}
                {here
                  ? pill(busy === child.id ? t("Saving…") : t("Going home"), () => void goHome(child), { ink: true, disabled: !!busy })
                  : pill(busy === child.id ? t("Checking in…") : t("Check in"), () => void checkIn(child), { disabled: !!busy || !serviceId })}
              </View>
            );
          })}
          {!loading && !rows.length ? <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(15) }}>{typed ? t("No saved child with that name.") : t("No children saved yet.")}</Text> : null}
        </ScrollView>
      ) : (
        <>
          <View style={{ flexDirection: "row", gap: k(12) }}>
            <View style={{ flex: 1 }}><Field label={t("Age")} value={age} onChangeText={(v) => setAge(String(v || "").replace(/\D/g, "").slice(0, 2))} placeholder="" keyboardType="number-pad" autoCapitalize="none" /></View>
            <View style={{ flex: 2 }}><Field label={t("Where they live")} value={homeArea} onChangeText={setHomeArea} placeholder="" /></View>
          </View>
          <View style={{ flexDirection: "row", gap: k(12) }}>
            <View style={{ flex: 1 }}><Field label={t("Adult at home")} value={adultName} onChangeText={setAdultName} placeholder="" /></View>
            <View style={{ flex: 1 }}><Field label={t("Adult's phone")} value={adultPhone} onChangeText={setAdultPhone} placeholder="" keyboardType="phone-pad" autoCapitalize="none" /></View>
          </View>
        </>
      )}
      {bandRow
        ? <Big tone="teal" label={t("Next child")} onPress={() => setBandRow(null)} />
        : adding
        ? <Big tone="teal" label={busy === "new" ? t("Saving…") : twin ? t("Add another child with this name") : serviceId ? t("Save and check in") : t("Save")} disabled={!!busy || typed.length < 2 || mustChoose} onPress={() => void save()} />
        : <Big tone="teal" label={t("Add a new child")} disabled={!!busy || typed.length < 2} onPress={() => { setAdding(true); setError(""); setDone(""); }} />}
      {bandRow ? null : <Big tone="ghost" label={adding ? t("Back to the list") : t("Close")} onPress={() => (adding ? (setAdding(false), setTwin(false), setError("")) : onClose())} />}
    </Sheet>
  );
}

/* ---------- 5. Pickup code + label ---------- */
// Kids wristbands (2026-10-28): the desk puts a band on each child and scans it (or types its number). A visiting child
// keeps the printed label: it carries the code the guardian shows at pickup.
const BAND_CHARS = /[^23456789ABCDEFGHJKMNPQRSTUVWXYZ]/g;
function BandRow({ row, onAttach }) {
  const k = useK();
  const [scanning, setScanning] = useState(false);
  const [typed, setTyped] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const save = async (code) => {
    if (busy) return;
    setBusy(true); setError("");
    const result = await onAttach(row.id, code);
    setBusy(false);
    if (!result?.ok) setError(result?.error || t("Could not save the band."));
    else setTyped("");
  };
  const update = (value) => {
    const next = String(value || "").toUpperCase().replace(BAND_CHARS, "").slice(0, 6);
    setTyped(next);
    if (next.length === 6) void save(next);
  };
  return (
    <View style={{ backgroundColor: C.card, borderRadius: k(16), borderWidth: 1, borderColor: C.line, paddingVertical: k(16), paddingHorizontal: k(18), gap: k(10), borderWidth: 1, borderColor: row.bandCode ? C.tealSoft : C.line }}>
      <View style={{ flexDirection: "row", alignItems: "center", gap: k(10) }}>
        <Text numberOfLines={1} style={{ flex: 1, color: C.ink, fontFamily: F.semi, fontSize: k(22) }}>{row.childName || t("Child")}</Text>
        {row.bandCode ? <Ionicons name="checkmark-circle" size={k(24)} color={C.tealDeep} /> : busy ? <ActivityIndicator color={C.tealDeep} /> : null}
      </View>
      {row.bandCode ? (
        <Text style={{ color: C.tealDeep, fontFamily: F.semi, fontSize: k(30), letterSpacing: k(3) }}>{row.bandCode}</Text>
      ) : (
        <>
          <Big tone="teal" icon="qr-code-outline" label={t("Scan the band")} onPress={() => setScanning(true)} disabled={busy} />
          <View style={{ backgroundColor: C.page, borderRadius: k(14), paddingVertical: k(10), paddingHorizontal: k(14) }}>
            <TextInput value={typed} onChangeText={update} placeholder={t("Or type the band number")} placeholderTextColor={C.faint} autoCapitalize="characters" autoCorrect={false} maxLength={7} style={{ color: C.ink, fontFamily: F.medium, fontSize: k(20), letterSpacing: typed ? k(3) : 0, padding: 0 }} />
          </View>
        </>
      )}
      {error ? <Text style={{ color: C.artDark, fontFamily: F.regular, fontSize: k(14) }}>{error}</Text> : null}
      <PassScanner
        visible={scanning}
        startFacing="back"
        title={t("Scan the band on {name}", { name: firstName(row.childName) || t("the child") })}
        line={t("Hold the band's QR code up to the camera.")}
        onClose={() => setScanning(false)}
        onScanned={(data) => { setScanning(false); void save(data); }}
      />
    </View>
  );
}

function KidsDone({ landscape, pickup, printerConfig, service, onNext, onReprint, kidBands, onAttachKidBand }) {
  const k = useK();
  const bandRows = kidBands?.enabled === true && onAttachKidBand ? (Array.isArray(pickup?.checkIns) ? pickup.checkIns : []).filter((row) => row?.id && row.visitor !== true) : [];
  const bandsOn = bandRows.length > 0;
  const bandsLeft = bandRows.filter((row) => !row.bandCode).length;
  const token = String(pickup?.token || "").trim();
  const qr = String(pickup?.qrPayload || pickup?.pickupTokenQrPayload || "").trim();
  const names = Array.isArray(pickup?.children) && pickup.children.length ? pickup.children.map((c) => (typeof c === "string" ? c : childName(c))) : String(pickup?.childName || "").split(/\s*(?:,|&| and )\s*/).filter(Boolean);
  const family = surname(names[0] || pickup?.parentName || "");
  const label = pickup?.labelData || {};
  const labelParent = label.parentName || pickup?.parentName || "";
  const labelPhone = formatPhone(label.parentPhone || pickup?.parentPhone || "");
  const labelAllergy = String(label.allergyNotes || "").trim();
  const labelRoom = String(label.roomName || pickup?.roomName || service?.roomName || t("Kids church")).trim();
  return (
    <Split
      landscape={landscape}
      main={
        <>
          <Steps active={3} />
          <View style={{ flexDirection: "row", alignItems: "center", gap: k(20), backgroundColor: C.action, borderRadius: k(26), paddingVertical: k(26), paddingHorizontal: k(30) }}>
            <View style={{ flex: 1, minWidth: 0, gap: k(4) }}>
              <Text style={{ color: "#FFFFFF", opacity: 0.75, fontFamily: F.regular, fontSize: k(15) }}>{family ? t("Pickup code · {family} family", { family }) : t("Pickup code")}</Text>
              <Text adjustsFontSizeToFit numberOfLines={1} style={{ color: "#FFFFFF", fontFamily: F.semi, fontSize: k(96), lineHeight: k(100), letterSpacing: k(8) }}>{token || "—"}</Text>
              <Text style={{ color: "#FFFFFF", opacity: 0.75, fontFamily: F.regular, fontSize: k(15), maxWidth: k(420) }}>{pickup?.visitor ? t("Give this code to the guardian. They show it at pickup, with their name and phone.") : t("Show it at pickup, or the usher scans it. It's also in the parent's Churpay app.")}</Text>
            </View>
            {qr ? <View style={{ padding: k(8), borderRadius: k(14), backgroundColor: "#FFFFFF" }}><QRCode value={qr} size={k(104)} /></View> : null}
          </View>
          {bandsOn ? (
          <View style={{ flexDirection: "row", alignItems: "center", gap: k(10) }}>
            <Ionicons name={bandsLeft ? "watch-outline" : "checkmark-circle"} size={k(22)} color={C.tealDeep} />
            <Text style={{ color: C.tealDeep, fontFamily: F.medium, fontSize: k(16), flex: 1 }}>{bandsLeft ? t(bandsLeft === 1 ? tk("Put a band on the child and scan it. Give the parent the stub.") : tk("Put a band on each child and scan it ({n} to go). Give the parent the stubs."), { n: bandsLeft }) : t("Every child has a band. Give the parent the stubs.")}</Text>
          </View>
          ) : (
          <View style={{ flexDirection: "row", alignItems: "center", gap: k(10) }}>
            <Ionicons name="print-outline" size={k(22)} color={C.tealDeep} />
            <Text style={{ color: C.tealDeep, fontFamily: F.medium, fontSize: k(16) }}>{printerConfig ? t((names.length || 1) === 1 ? tk("1 label printing on {printer}") : tk("{n} labels printing on {printer}"), { n: names.length || 1, printer: printerConfig.name || printerConfig.model || t("the label printer") }) : t("No printer set — show the parent this code")}</Text>
          </View>
          )}
          <View style={{ flex: 1 }} />
          <View style={{ flexDirection: "row", gap: k(10) }}>
            <Big tone="teal" label={t("Next family")} onPress={onNext} style={{ flex: 1 }} />
            {bandsOn ? <Big tone="ghost" label={t("Print labels instead")} onPress={onReprint} style={{ flex: 1 }} /> : <Big tone="ghost" label={t("Reprint labels")} onPress={onReprint} style={{ flex: 1 }} />}
          </View>
        </>
      }
      side={
        bandsOn ? (
        <>
          <Lab>{t("A band on each child")}</Lab>
          <ScrollView contentContainerStyle={{ gap: k(12) }}>
            {bandRows.map((row) => <BandRow key={row.id} row={row} onAttach={onAttachKidBand} />)}
          </ScrollView>
        </>
        ) : (
        <>
          <Lab>{t("What prints")}</Lab>
          {(names.length ? names : [t("Child")]).slice(0, 3).map((name, i) => (
            <View key={`${name}-${i}`} style={{ backgroundColor: C.card, borderRadius: k(16), borderWidth: 1, borderColor: C.line, paddingVertical: k(18), paddingHorizontal: k(20), transform: [{ rotate: i % 2 ? "1deg" : "-1deg" }], shadowColor: "#101828", shadowOpacity: 0.08, shadowRadius: 24, shadowOffset: { width: 0, height: 8 }, elevation: 3 }}>
              <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(24) }}>{name}</Text>
              <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{[labelParent ? t("Parent {labelParent}", { labelParent: firstName(labelParent) }) : null, labelPhone || null, labelAllergy || null].filter(Boolean).join(" · ") || serviceLabel(service)}</Text>
              <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(40), letterSpacing: k(4), marginTop: k(8) }}>{token || "—"}</Text>
              <View style={{ alignSelf: "flex-start", paddingVertical: k(4), paddingHorizontal: k(9), borderRadius: 999, backgroundColor: C.artPale2 }}><Text style={{ color: C.artDark, fontFamily: F.regular, fontSize: k(12) }}>{labelRoom}</Text></View>
            </View>
          ))}
        </>
        )
      }
    />
  );
}

/* ---------- 6. Pickup / release ---------- */
function PickupScreen({ landscape, pickupManualCode, setPickupManualCode, pickupResult, childrenSubmitting, onVerify, onScan, onRelease, onChooseCollector, onConfirmGuardian, bandsOn = false }) {
  const k = useK();
  const inputRef = useRef(null);
  const LEN = 4;
  const MAX = 5; // older five-character codes stay valid
  const TYPED_MAX = bandsOn ? 6 : MAX; // at a church on wristbands the desk can also type a band's six characters
  const typed = String(pickupManualCode || "").replace(/\s/g, "").toUpperCase().slice(0, TYPED_MAX);
  const lastVerified = useRef("");
  const code = typed || (pickupResult ? String(pickupResult?.pickupToken || pickupResult?.token || lastVerified.current || "").toUpperCase().slice(0, TYPED_MAX) : "");
  const boxes = Math.max(LEN, code.length);
  const matches = Array.isArray(pickupResult?.siblings) && pickupResult.siblings.length ? pickupResult.siblings : pickupResult ? [pickupResult] : [];
  // who may collect (2026-09-26): the desk taps the person in front of them; only allowed people can be chosen
  const collectors = Array.isArray(pickupResult?.collectors) ? pickupResult.collectors : [];
  const chosen = collectors.find((c) => c.memberPk === pickupResult?.collectorMemberPk) || null;
  const guardian = chosen ? chosen.name : collectors.length ? "" : pickupResult?.parentName || pickupResult?.pickedUpParentName || "";
  // visiting children (not on Churpay): released to the guardian written at drop-off once the desk confirms them
  const visitor = matches.length > 0 && matches.every((m) => m?.visitor === true);
  const visitorPhoneEnd = String(pickupResult?.parentPhone || "").replace(/\D/g, "").slice(-3);
  const needsConfirm = visitor && !pickupResult?.guardianConfirmed;
  // children who came alone (2026-11-20): nobody collects, the teacher lets them go
  const cameAlone = matches.length > 0 && !collectors.length && matches.every((m) => m?.cameAlone === true);
  useEffect(() => {
    const timer = setTimeout(() => inputRef.current?.focus(), 250);
    return () => clearTimeout(timer);
  }, []);
  useEffect(() => {
    const ready = bandsOn ? (typed.length === LEN && /^\d+$/.test(typed)) || typed.length === TYPED_MAX : typed.length === LEN || typed.length === MAX;
    if (ready && lastVerified.current !== typed && !childrenSubmitting) {
      lastVerified.current = typed;
      onVerify && onVerify(typed);
    }
  }, [typed, childrenSubmitting, onVerify, bandsOn]);
  const update = (value) => setPickupManualCode(String(value || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, TYPED_MAX));
  return (
    <Split
      landscape={landscape}
      main={
        <>
          <H2 icon="ob-qr">{t("Enter the pickup code")}</H2>
          <Pressable onPress={() => inputRef.current?.focus()} style={{ flexDirection: "row", gap: k(12) }}>
            {Array.from({ length: boxes }, (_, i) => (
              <View key={i} style={[{ width: k(92), height: k(112), borderRadius: k(20), backgroundColor: C.card, alignItems: "center", justifyContent: "center", borderWidth: code[i] ? 2 : 1.5, borderColor: code[i] ? C.action : C.line }, boxes > 5 ? { width: k(74) } : null]}>
                <Text style={[{ color: C.ink, fontFamily: F.semi, fontSize: k(52) }, boxes > 5 ? { fontSize: k(44) } : null]}>{code[i] || ""}</Text>
              </View>
            ))}
            <TextInput ref={inputRef} value={typed} onChangeText={update} autoCapitalize="characters" autoCorrect={false} maxLength={TYPED_MAX} caretHidden style={{ position: "absolute", opacity: 0, width: 1, height: 1 }} />
          </Pressable>
          <Big tone="ghost" icon="qr-code-outline" label={bandsOn ? t("Or scan the band or the parent's app") : t("Or scan the label or the parent's app")} onPress={onScan} style={{ marginTop: k(6) }} />
          {childrenSubmitting ? <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(15) }}>{t("Checking the code…")}</Text> : null}
          <View style={{ flex: 1 }} />
          <View style={{ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: C.artPale2, borderRadius: k(18), paddingVertical: k(14), paddingHorizontal: k(16) }}>
            <Illo id="ob-cert" width={k(48)} />
            <View style={{ flex: 1 }}>
              <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{t("Wrong guardian?")}</Text>
              <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14) }}>{t("Call the kids lead. Never release on a name alone.")}</Text>
            </View>
          </View>
        </>
      }
      side={
        <>
          {/* the card scrolls so a long collector list never pushes Release outside the panel (iOS drops those taps) */}
          <ScrollView style={{ flex: 1 }} contentContainerStyle={{ gap: k(12) }} keyboardShouldPersistTaps="handled">
          {pickupResult ? (
            <View style={{ backgroundColor: C.page, borderRadius: k(22), padding: k(14), gap: k(8), borderWidth: 2, borderColor: C.teal }}>
              {matches.map((m, i) => (
                <View key={m?.checkinId || `${m?.childName}-${i}`} style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.card, borderRadius: k(14), borderWidth: 1, borderColor: C.line, paddingVertical: k(10), paddingHorizontal: k(12) }}>
                  <Illo id={roomIllo(m)} width={k(52)} />
                  <View style={{ flex: 1, minWidth: 0 }}>
                    <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.medium, fontSize: k(17) }}>{m?.childName || t("Child")}</Text>
                    <Text numberOfLines={1} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{[roomName(m), i ? t("same code") : m?.checkedInAt ? t("in since {checkedInAt}", { checkedInAt: clockTime(m.checkedInAt) }) : null].filter(Boolean).join(" · ")}</Text>
                  </View>
                  <Ionicons name="checkmark-circle" size={k(22)} color={C.tealDeep} />
                </View>
              ))}
              {collectors.length ? (
                <View style={{ gap: k(8), paddingTop: k(6) }}>
                  <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13), paddingHorizontal: k(4) }}>Who is collecting? Tap them.</Text>
                  {collectors.map((c) => {
                    const on = c.memberPk === pickupResult?.collectorMemberPk;
                    return (
                      <Pressable
                        key={c.memberPk}
                        accessibilityRole="button"
                        accessibilityState={{ selected: on, disabled: !c.allowed }}
                        disabled={!c.allowed || childrenSubmitting}
                        onPress={() => onChooseCollector && onChooseCollector(c.memberPk)}
                        style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.card, borderRadius: k(14), borderWidth: 1, borderColor: C.line, paddingVertical: k(10), paddingHorizontal: k(12), borderWidth: 2, borderColor: on ? C.tealDeep : "transparent", opacity: c.allowed ? 1 : 0.55 }}
                      >
                        <View style={{ width: k(40), height: k(40), borderRadius: k(20), backgroundColor: "#8A5A3B" }} />
                        <View style={{ flex: 1, minWidth: 0 }}>
                          <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{c.name}</Text>
                          <Text numberOfLines={1} style={{ color: c.allowed ? C.muted : C.artDark || C.muted, fontFamily: F.regular, fontSize: k(13) }}>{[c.relation, c.note].filter(Boolean).join(" · ")}</Text>
                        </View>
                        <Ionicons name={!c.allowed ? "close-circle-outline" : on ? "checkmark-circle" : "ellipse-outline"} size={k(24)} color={!c.allowed ? C.muted : on ? C.tealDeep : C.muted} />
                      </Pressable>
                    );
                  })}
                  {!collectors.some((c) => c.allowed) ? (
                    <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(14), paddingHorizontal: k(4) }}>{t("Nobody here may collect yet. Call the kids lead.")}</Text>
                  ) : null}
                </View>
              ) : visitor ? (
                <View style={{ gap: k(8), paddingTop: k(6) }}>
                  <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13), paddingHorizontal: k(4) }}>{t("Visiting family. Ask their name and phone, then tap to confirm.")}</Text>
                  <Pressable
                    accessibilityRole="checkbox"
                    accessibilityState={{ checked: !!pickupResult?.guardianConfirmed }}
                    disabled={childrenSubmitting}
                    onPress={() => onConfirmGuardian && onConfirmGuardian()}
                    style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.card, borderRadius: k(14), borderWidth: 1, borderColor: C.line, paddingVertical: k(10), paddingHorizontal: k(12), borderWidth: 2, borderColor: pickupResult?.guardianConfirmed ? C.tealDeep : "transparent" }}
                  >
                    <View style={{ width: k(40), height: k(40), borderRadius: k(20), backgroundColor: "#8A5A3B" }} />
                    <View style={{ flex: 1, minWidth: 0 }}>
                      <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{guardian || t("Guardian not recorded")}</Text>
                      <Text numberOfLines={1} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{[t("Guardian at drop-off"), visitorPhoneEnd ? t("phone ends {visitorPhoneEnd}", { visitorPhoneEnd }) : null].filter(Boolean).join(" · ")}</Text>
                    </View>
                    <Ionicons name={pickupResult?.guardianConfirmed ? "checkmark-circle" : "ellipse-outline"} size={k(24)} color={pickupResult?.guardianConfirmed ? C.tealDeep : C.muted} />
                  </Pressable>
                  {!guardian ? <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(14), paddingHorizontal: k(4) }}>{t("No guardian was written down. Call the kids lead.")}</Text> : null}
                </View>
              ) : cameAlone ? (
                <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16), paddingTop: k(8), paddingHorizontal: k(6) }}>{t("Came alone")}</Text>
              ) : (
              <View style={{ flexDirection: "row", alignItems: "center", gap: k(12), paddingTop: k(8), paddingHorizontal: k(6), paddingBottom: k(2) }}>
                  <View style={{ width: k(44), height: k(44), borderRadius: k(22), backgroundColor: "#8A5A3B" }} />
                  <View>
                    <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(12) }}>{t("Registered guardian")}</Text>
                    <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(17) }}>{guardian || t("Guardian on profile")}</Text>
                    {pickupResult?.parentPhone ? <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{formatPhone(pickupResult.parentPhone)}</Text> : null}
                  </View>
                </View>
  
              )}
            </View>
          ) : (
            <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(15) }}>{t("The children and their registered guardian show here once the code matches.")}</Text>
          )}
          </ScrollView>
          <Big tone="teal" label={pickupResult ? (collectors.length && !chosen ? t("Tap who is collecting") : needsConfirm ? t("Confirm the guardian") : cameAlone ? t("Let {children} go home", { children: joinNames(matches.map((m) => firstName(m?.childName))) }) : t("Release {children} to {guardian}", { children: joinNames(matches.map((m) => firstName(m?.childName))), guardian: firstName(guardian) || t("guardian") })) : t("Release")} onPress={onRelease} disabled={!pickupResult || (collectors.length > 0 && !chosen) || needsConfirm || (visitor && !guardian) || childrenSubmitting} />
        </>
      }
    />
  );
}

/* ---------- 7. Visitor / new convert ---------- */
function VisitorScreen(props) {
  const k = useK();
  const { landscape, selectedService, registerFullName, setRegisterFullName, registerPhone, setRegisterPhone, registerEmail, setRegisterEmail, registerDateOfBirth, setRegisterDateOfBirth, registerAddressLine1, setRegisterAddressLine1, registerCameWith, setRegisterCameWith, registerNewConvert, setRegisterNewConvert, registerSubmitting, onRegister, onSaved } = props;
  const { registerAppInvite, setRegisterAppInvite, registerKeepInTouch, setRegisterKeepInTouch } = props;
  const church = props.profile?.churchName || t("the church");
  const hasPhone = String(registerPhone || "").replace(/\D/g, "").length >= 9;
  const [more, setMore] = useState(false);
  const [message, setMessage] = useState("");
  // Morning or after the altar call (founder 2026-09-27): someone registered at the door at 08:30 can respond at 11:30.
  // "Decision today" finds them (or anyone already on Churpay) and records it; the form is only for people not yet here.
  const [mode, setMode] = useState("new");
  const [query, setQuery] = useState("");
  const [results, setResults] = useState([]);
  const [searching, setSearching] = useState(false);
  const [chosen, setChosen] = useState(null);
  const [recording, setRecording] = useState(false);
  const [formForDecision, setFormForDecision] = useState(false);
  const searchSeq = useRef(0);
  const search = async (text) => {
    setQuery(text);
    setChosen(null);
    const q = String(text || "").trim();
    const seq = ++searchSeq.current;
    if (q.length < 2) { setResults([]); return; }
    setSearching(true);
    try {
      const res = await searchAdminChurchLifeCheckInMembers({ search: q, limit: 8 });
      if (seq === searchSeq.current) setResults(Array.isArray(res?.members) ? res.members : []);
    } catch (error) {
      if (seq === searchSeq.current) { setResults([]); setMessage(error?.message || t("Could not search.")); }
    } finally {
      if (seq === searchSeq.current) setSearching(false);
    }
  };
  const switchMode = (next) => {
    setMode(next);
    setMessage("");
    setChosen(null);
    setFormForDecision(false);
    setRegisterNewConvert && setRegisterNewConvert(next === "decision");
  };
  const recordDecision = async () => {
    if (!chosen?.id || recording) return;
    setRecording(true);
    setMessage("");
    try {
      await recordChurchLifeNewConvertDecision({ memberPk: chosen.id, serviceId: selectedService?.id });
      props.onDecisionRecorded && props.onDecisionRecorded({ name: memberName(chosen), newConvert: true, decisionOnly: true });
      setChosen(null); setQuery(""); setResults([]); setMode("new");
      setRegisterNewConvert && setRegisterNewConvert(false);
    } catch (error) {
      setMessage(error?.message || t("Could not record the decision. Try again."));
    } finally {
      setRecording(false);
    }
  };
  const showForm = mode === "new" || formForDecision;
  const submit = async () => {
    if (!String(registerFullName || "").trim()) { setMessage(t("Add a name to continue.")); return; }
    setMessage("");
    try {
      const result = await onRegister?.();
      if (result?.ok === false) { setMessage(String(result.error || t("Registration failed."))); return; }
      onSaved && onSaved(result);
    } catch (error) {
      setMessage(error?.message || t("Registration failed. Please try again."));
    }
  };
  const shown = String(props.error || message || "").trim();
  return (
    <Split
      landscape={landscape}
      scrollingMain
      main={
        <ScrollView style={{ flex: 1 }} contentContainerStyle={{ gap: k(14), flexGrow: 1 }} keyboardShouldPersistTaps="handled">
          <ChipsRow seg options={[{ key: "new", label: t("New here") }, { key: "decision", label: t("Made a decision today") }]} value={mode} onChange={switchMode} />
          <H2 icon="ob-cert">{mode === "decision" ? (formForDecision ? t("Their details") : t("Who made a decision?")) : t("Welcome. Tell us who you are.")}</H2>
          {mode === "decision" && !formForDecision ? (
            <View style={{ gap: k(10) }}>
              <View style={{ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: C.card, borderRadius: k(20), borderWidth: 1, borderColor: C.line, paddingVertical: k(18), paddingHorizontal: k(20) }}>
                <Ionicons name="search-outline" size={k(22)} color={C.muted} />
                <TextInput value={query} onChangeText={(text) => void search(text)} placeholder={t("Name or phone")} placeholderTextColor={C.faint} autoCapitalize="words" autoCorrect={false} style={{ flex: 1, color: C.ink, fontFamily: F.medium, fontSize: k(22), padding: 0 }} />
                {searching ? <ActivityIndicator color={C.teal} /> : null}
              </View>
              {results.slice(0, 6).map((person) => {
                const on = String(chosen?.id || "") === String(person?.id || "");
                const sameName = results.filter((o) => memberName(o).toLowerCase() === memberName(person).toLowerCase()).length > 1;
                const phoneEnd = sameName ? String(person?.phone || "").replace(/\D/g, "").slice(-3) : "";
                return (
                  <Row
                    key={String(person?.id)}
                    icon="ob-people"
                    title={memberName(person)}
                    meta={[person?.lastCheckInAt ? t("here {lastCheckInAt}", { lastCheckInAt: relativeDay(person.lastCheckInAt) }) : null, phoneEnd ? t("phone ends {phoneEnd}", { phoneEnd }) : null].filter(Boolean).join(" · ") || t("On Churpay")}
                    selected={on}
                    onPress={() => { Keyboard.dismiss(); setChosen(on ? null : person); }}
                  />
                );
              })}
              {String(query).trim().length >= 2 && !searching && !results.length ? (
                <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(15) }}>{t("Nobody by that name yet.")}</Text>
              ) : null}
              <Pressable onPress={() => { setFormForDecision(true); setChosen(null); setRegisterNewConvert && setRegisterNewConvert(true); if (!registerFullName && query && !/\d/.test(query)) setRegisterFullName(query); }}>
                <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(16) }}>{t("Not on the list?")} <Text style={{ color: C.tealDeep, fontFamily: F.semi, textDecorationLine: "underline" }}>{t("Fill in their details")}</Text></Text>
              </Pressable>
            </View>
          ) : null}
          {showForm ? (
          <View style={{ gap: k(10) }}>
            <Field label={t("Full name")} value={registerFullName} onChangeText={setRegisterFullName} placeholder={t("Name and surname")} />
            <Field label={t("Phone")} value={registerPhone} onChangeText={setRegisterPhone} placeholder="082 000 0000" keyboardType="phone-pad" autoCapitalize="none" />
            <Field label={t("Came with · optional")} value={registerCameWith} onChangeText={setRegisterCameWith} placeholder={t("A member's name")} />
            {more ? (
              <>
                <Field label={t("Email · optional")} value={registerEmail} onChangeText={setRegisterEmail} placeholder="name@church.org" keyboardType="email-address" autoCapitalize="none" />
                <Field label={t("Birthday · optional")} value={registerDateOfBirth} onChangeText={setRegisterDateOfBirth} placeholder="DD-MM-YYYY" keyboardType="numbers-and-punctuation" autoCapitalize="none" />
                <Field label={t("Address · optional")} value={registerAddressLine1} onChangeText={setRegisterAddressLine1} placeholder={t("Street and suburb")} />
              </>
            ) : null}
          </View>
          ) : null}
          {showForm && hasPhone && setRegisterKeepInTouch ? (
            // Stay in touch (founder 2026-10-19): asked on its own, in plain words, off until the visitor says yes. The words
            // shown here are the words kept with their yes (POPIA s69: a WhatsApp inviting someone back needs their yes).
            <Pressable accessibilityRole="switch" accessibilityState={{ checked: !!registerKeepInTouch }} onPress={() => { const on = !registerKeepInTouch; setRegisterKeepInTouch(on); if (!on && setRegisterAppInvite) setRegisterAppInvite(false); }} style={{ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: C.card, borderRadius: k(18), borderWidth: 1, borderColor: C.line, padding: k(14), borderWidth: registerKeepInTouch ? 2 : 1, borderColor: registerKeepInTouch ? C.tealDeep : C.line }}>
              <Illo id="ob-chat" width={k(56)} />
              <View style={{ flex: 1 }}>
                <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(19) }}>{t("May {church} stay in touch on WhatsApp?", { church })}</Text>
                <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14) }}>{t("A thank-you, service times and events. Reply STOP any time.")}</Text>
                <Text style={{ color: C.tealDeep, fontFamily: F.regular, fontSize: k(13), marginTop: k(2) }}>{t("Ask the visitor first")}</Text>
              </View>
              <Ionicons name={registerKeepInTouch ? "checkmark-circle" : "ellipse-outline"} size={k(26)} color={registerKeepInTouch ? C.tealDeep : C.faint} />
            </Pressable>
          ) : null}
          {showForm && hasPhone && registerKeepInTouch && setRegisterAppInvite ? (
            <Pressable accessibilityRole="switch" accessibilityState={{ checked: !!registerAppInvite }} onPress={() => setRegisterAppInvite(!registerAppInvite)} style={{ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: C.card, borderRadius: k(18), borderWidth: 1, borderColor: C.line, padding: k(14), marginLeft: k(24), borderWidth: 1, borderColor: C.line }}>
              <Illo id="ob-qr" width={k(48)} />
              <View style={{ flex: 1 }}>
                <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(17) }}>{t("And send me the Churpay app link")}</Text>
                <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14) }}>{t("To give and check in from your phone")}</Text>
              </View>
              <Ionicons name={registerAppInvite ? "checkmark-circle" : "ellipse-outline"} size={k(26)} color={registerAppInvite ? C.tealDeep : C.faint} />
            </Pressable>
          ) : null}
          {shown ? <Text style={{ color: C.artDark, fontFamily: F.regular, fontSize: k(15) }}>{shown}</Text> : null}
          <View style={{ flex: 1 }} />
          {showForm ? (
          <Pressable onPress={() => setMore((v) => !v)}>
            <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(16) }}><Text style={{ color: C.tealDeep, fontFamily: F.semi, textDecorationLine: "underline" }}>{more ? t("Fewer details") : t("More details")}</Text> {t("· email, birthday, address")}</Text>
          </Pressable>
          ) : null}
        </ScrollView>
      }
      side={
        <>
          <Lab>{t("What happens next")}</Lab>
          <View style={{ gap: k(10) }}>
            {[
              mode === "decision"
                ? { icon: "il-give", title: t("Welcome to the family"), sub: t("Recorded as a first-time decision today") }
                : { icon: "ob-people", title: t("You're checked in"), sub: serviceLabel(selectedService) || serviceName(selectedService) },
              { icon: "ob-cal", title: t("A call this week"), sub: mode === "decision" ? t("The new-converts team follows up") : t("From the pastor's team") },
              registerKeepInTouch && hasPhone && registerAppInvite ? { icon: "ob-qr", title: t("The Churpay app"), sub: t("We'll send a link now, with a thank-you") } : null,
              registerKeepInTouch && hasPhone && !registerAppInvite ? { icon: "ob-chat", title: t("A thank-you tomorrow"), sub: t("On WhatsApp, from {church}", { church }) } : null,
              registerKeepInTouch && hasPhone ? { icon: "ob-cal", title: t("An invite before next Sunday"), sub: t("On WhatsApp, on Friday") } : null,
            ].filter(Boolean).map((row) => (
              <View key={row.title} style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.page, borderRadius: k(16), paddingVertical: k(12), paddingHorizontal: k(14) }}>
                <Illo id={row.icon} width={k(48)} />
                <View style={{ flex: 1 }}>
                  <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{row.title}</Text>
                  <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{row.sub}</Text>
                </View>
              </View>
            ))}
          </View>
          <View style={{ flex: 1 }} />
          {mode === "decision" && !formForDecision ? (
            <Big tone="teal" label={recording ? t("Saving…") : chosen ? t("Record {chosen}'s decision", { chosen: firstName(memberName(chosen)) }) : t("Choose who made the decision")} onPress={() => void recordDecision()} disabled={!chosen || recording} />
          ) : (
            <Big tone="teal" label={registerSubmitting ? t("Saving…") : mode === "decision" ? t("Save their decision") : t("Save and check in")} onPress={() => void submit()} disabled={registerSubmitting} />
          )}
        </>
      }
    />
  );
}

function VisitorOk({ saved, onDone }) {
  const name = firstName(saved?.name) || "friend";
  const line = saved?.warning
    ? String(saved.warning)
    : saved?.decisionOnly
    ? t("First-time decision recorded · the new-converts team will call this week")
    : [t("Checked in"), saved?.newConvert ? t("first-time decision recorded") : null, saved?.appInviteSent && saved?.phone ? t("app link sent to {phone}", { phone: formatPhone(saved.phone) }) : null].filter(Boolean).join(" · ");
  return (
    <Pressable onPress={onDone} style={{ flex: 1 }}>
      <OkScreen
        art="il-camper"
        title={t("Welcome, {name}.", { name })}
        line={line}
        minis={
          saved?.decisionOnly
            ? [{ icon: "ob-cal", title: t("A call this week"), sub: t("From the new-converts team") }]
            : [
                saved?.cameWith ? { icon: "ob-people", title: t("Sit with the {cameWith} row", { cameWith: surname(saved.cameWith) }), sub: t("An usher will walk you in") } : { icon: "ob-people", title: t("Sit anywhere you like"), sub: t("An usher will walk you in") },
                { icon: "ob-gift", title: t("No pressure to give"), sub: t("Today you're our guest") },
              ]
        }
        autoLine={t("Next person in {n}…", { n: saved?.countdown ?? 4 })}
      />
    </Pressable>
  );
}

/* ---------- 9. Visiting from another Churpay church (2026-09-24, mockup kiosk-visiting-member.html) ---------- */
// Two ways in, and neither lets the tablet look anyone up: the member shows the pass from their app (showing it is the
// consent), or the usher types their number and Churpay asks them on their own phone. The church sees a name and a
// home church. Phone, birthday, address and giving stay with the home church unless the member lets this one call.

function PassScanner({ visible, onClose, onScanned, title, line, startFacing = "front" }) {
  const k = useK();
  const [granted, setGranted] = useState(null);
  const [facing, setFacing] = useState(startFacing); // a tablet on a stand faces the person holding up their phone
  const locked = useRef(false);
  useEffect(() => {
    if (!visible) return undefined;
    locked.current = false;
    let alive = true;
    (async () => {
      try {
        let permission = getCameraPermission ? await getCameraPermission() : null;
        if (!cameraGranted(permission) && requestCameraPermission) permission = await requestCameraPermission();
        if (alive) setGranted(cameraGranted(permission));
      } catch (_err) {
        if (alive) setGranted(false);
      }
    })();
    return () => {
      alive = false;
    };
  }, [visible]);
  const onCode = (event) => {
    if (locked.current) return;
    const data = String(event?.data || event?.nativeEvent?.data || "").trim();
    if (!data) return;
    locked.current = true;
    onScanned(data);
  };
  const note = granted === false ? t("Camera access is off. Turn it on in the tablet's settings.") : CameraView ? t("Opening the camera…") : t("Update this tablet's Churpay app to scan passes.");
  // Full screen on purpose: an Android camera surface is not clipped by the view around it, so in a boxed sheet it
  // spills over the page. Filling the screen, the overflow is off the glass; the words and buttons sit on top.
  return (
    <Modal transparent={false} animationType="fade" visible={visible} onRequestClose={onClose}>
      <View style={{ flex: 1, backgroundColor: "#000000" }}>
        {visible && CameraView && granted ? (
          <CameraView
            style={{ flex: 1 }}
            facing={facing}
            type={facing}
            barcodeScannerSettings={{ barcodeTypes: ["qr"] }}
            barCodeScannerSettings={{ barCodeTypes: ["qr"] }}
            onBarcodeScanned={onCode}
            onBarCodeScanned={onCode}
          />
        ) : (
          <View style={{ flex: 1, alignItems: "center", justifyContent: "center", padding: k(40) }}>
            <Text style={{ color: "#FFFFFF", opacity: 0.8, fontFamily: F.regular, fontSize: k(18), textAlign: "center" }}>{note}</Text>
          </View>
        )}
        <View pointerEvents="none" style={{ position: "absolute", top: k(40), left: 0, right: 0, alignItems: "center" }}>
          <View style={{ backgroundColor: "rgba(27,36,48,0.82)", borderRadius: k(22), paddingVertical: k(16), paddingHorizontal: k(28), alignItems: "center", gap: k(4) }}>
            <Text style={{ color: "#FFFFFF", fontFamily: F.semi, fontSize: k(28) }}>{title || t("Scan their Churpay pass")}</Text>
            <Text style={{ color: "#FFFFFF", opacity: 0.8, fontFamily: F.regular, fontSize: k(16) }}>{line || t("They open Profile › My Churpay pass and hold it up to the camera.")}</Text>
          </View>
        </View>
        <View style={{ position: "absolute", left: k(40), right: k(40), bottom: k(40), flexDirection: "row", gap: k(12), justifyContent: "center" }}>
          <Big tone="ghost" icon="camera-reverse-outline" label={t("Flip camera")} onPress={() => setFacing((f) => (f === "front" ? "back" : "front"))} style={{ flex: 1, maxWidth: k(320) }} />
          <Big tone="ghost" label={t("Close")} onPress={onClose} style={{ flex: 1, maxWidth: k(320) }} />
        </View>
      </View>
    </Modal>
  );
}

/** Frame 9: the pass is scanned. Nothing is saved until the usher checks them in. */
function VisitingPassScreen({ landscape, pass, service, churchName, busy, error, onCheckIn, onCancel }) {
  const k = useK();
  const [allowContact, setAllowContact] = useState(false);
  const first = firstName(pass?.name) || t("They");
  const church = churchName || t("This church");
  const home = pass?.homeChurchName || t("their church");
  const scannedAt = pass?.scannedAt ? `${String(pass.scannedAt.getHours()).padStart(2, "0")}:${String(pass.scannedAt.getMinutes()).padStart(2, "0")}` : nowTime();
  const trail = [
    [t("Name"), pass?.name || ""],
    [t("Home church"), home],
    [t("Today"), t("{service} · visitor", { service: serviceLabel(service) || serviceName(service) })],
  ];
  return (
    <Split
      landscape={landscape}
      main={
        <>
          <H2 icon="ob-globe">{t("{first} is visiting today.", { first })}</H2>
          <View style={{ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: C.artPale2, borderRadius: k(22), paddingVertical: k(14), paddingHorizontal: k(16) }}>
            <Illo id="il-usher" width={k(120)} />
            <View style={{ flex: 1, minWidth: 0 }}>
              <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{t("Churpay pass · scanned {scannedAt}", { scannedAt })}</Text>
              <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.semi, fontSize: k(24), letterSpacing: -0.3 }}>{pass?.name || ""}</Text>
              <Text numberOfLines={1} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{t("Member at {home}", { home })}</Text>
            </View>
          </View>
          <Lab>{t("What {church} sees", { church })}</Lab>
          <View style={{ backgroundColor: C.card, borderRadius: k(18), borderWidth: 1, borderColor: C.line, paddingVertical: k(6), paddingHorizontal: k(14) }}>
            {trail.map(([label, value], i) => (
              <View key={label} style={{ flexDirection: "row", justifyContent: "space-between", gap: k(12), paddingVertical: k(10), borderTopWidth: i ? 1 : 0, borderTopColor: C.line }}>
                <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14) }}>{label}</Text>
                <Text numberOfLines={1} style={{ flexShrink: 1, color: C.ink, fontFamily: F.medium, fontSize: k(14) }}>{value}</Text>
              </View>
            ))}
          </View>
          <View style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.artPale2, borderRadius: k(18), paddingVertical: k(12), paddingHorizontal: k(14) }}>
            <Illo id="ob-church" width={k(48)} />
            <View style={{ flex: 1 }}>
              <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{t("Phone, birthday, address and giving stay with {home}", { home })}</Text>
              <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{t("The pass shares a name and a home church. Nothing else.")}</Text>
            </View>
          </View>
          {error ? <Text style={{ color: C.artDark, fontFamily: F.regular, fontSize: k(14) }}>{error}</Text> : null}
          <Text style={{ marginTop: "auto", color: C.muted, fontFamily: F.regular, fontSize: k(13), lineHeight: k(19) }}>{t("Nothing was typed and no copy of their record is made. The visit is saved against {first}'s own Churpay record.", { first })}</Text>
        </>
      }
      side={
        <>
          <Lab>{t("Contact")}</Lab>
          <Pressable accessibilityRole="switch" accessibilityState={{ checked: allowContact }} onPress={() => setAllowContact((v) => !v)} style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.page, borderRadius: k(18), paddingVertical: k(12), paddingHorizontal: k(14), borderWidth: allowContact ? 2 : 0, borderColor: C.teal }}>
            <Illo id="ob-cal" width={k(44)} />
            <View style={{ flex: 1, minWidth: 0 }}>
              <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(15) }}>{t("{church} may contact me", { church })}</Text>
              <Text numberOfLines={2} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{t("Only if {first} asks for it. Off until then.", { first })}</Text>
            </View>
            {allowContact ? <Ionicons name="checkmark-circle" size={k(22)} color={C.tealDeep} /> : null}
          </Pressable>
          <View style={{ flex: 1 }} />
          <Big tone="teal" label={busy ? t("Checking in…") : t("Check in {first} as a visitor", { first })} onPress={() => onCheckIn(allowContact)} disabled={busy || !service?.id} />
          <Big tone="ghost" label={t("Cancel")} onPress={onCancel} disabled={busy} />
        </>
      }
    />
  );
}

/** Frame 9A: the number was typed. The tablet waits for a yes and is told nothing else. */
function VisitingAskScreen({ landscape, ask, churchName, busy, error, onConfirmed, onAskAgain, onRegisterInstead, onCancel }) {
  const k = useK();
  const [status, setStatus] = useState("PENDING");
  const confirmedRef = useRef(onConfirmed);
  useEffect(() => {
    confirmedRef.current = onConfirmed;
  }, [onConfirmed]);
  useEffect(() => {
    if (!ask?.requestId) return undefined;
    let alive = true;
    const tick = async () => {
      try {
        const view = await getVisitingAsk(ask.requestId);
        if (!alive) return;
        if (view?.status === "CONFIRMED") confirmedRef.current(view);
        else setStatus(view?.status || "PENDING");
      } catch (_err) {
        // A missed poll is not an answer; try again on the next tick.
      }
    };
    const timer = setInterval(tick, 3000);
    return () => {
      alive = false;
      clearInterval(timer);
    };
  }, [ask?.requestId, ask?.askedAt]);
  const askedAt = ask?.askedAt ? `${String(ask.askedAt.getHours()).padStart(2, "0")}:${String(ask.askedAt.getMinutes()).padStart(2, "0")}` : nowTime();
  const church = churchName || t("this church");
  const waiting = status === "PENDING";
  const steps = [
    { icon: "ob-qr", title: t("Asked at {askedAt}", { askedAt }), sub: `"${t("Check in at {church}?", { church })}"` },
    waiting
      ? { icon: "ob-people", title: t("Waiting for yes"), sub: t("In the app, or on WhatsApp if it's closed") }
      : { icon: "ob-people", title: t("No yes yet"), sub: t("Ask again, or register them as a new visitor") },
  ];
  return (
    <Split
      landscape={landscape}
      main={
        <>
          <H2 icon="ob-people">{t("Who's checking in?")}</H2>
          <View style={{ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: C.card, borderRadius: k(22), borderWidth: 1.5, borderColor: C.line, height: k(76), paddingHorizontal: k(20) }}>
            <Ionicons name="search-outline" size={k(24)} color={C.muted} />
            <Text style={{ flex: 1, color: C.ink, fontFamily: F.medium, fontSize: k(24) }}>{formatPhone(ask?.phone || "")}</Text>
          </View>
          <Row
            icon="ob-qr"
            title={t("We've asked on their phone")}
            meta={t("Their name shows only if they say yes")}
            pill={t("Private")}
            selected
            trailing={<Ionicons name="lock-closed-outline" size={k(22)} color={C.tealDeep} />}
          />
          {error ? <Text style={{ color: C.artDark, fontFamily: F.regular, fontSize: k(14) }}>{error}</Text> : null}
          <Pressable onPress={onCancel} style={{ marginTop: "auto" }}>
            <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(16) }}>{t("Wrong number?")} <Text style={{ color: C.tealDeep, fontFamily: F.semi, textDecorationLine: "underline" }}>{t("Search again")}</Text></Text>
          </Pressable>
        </>
      }
      side={
        <>
          <Lab>{t("On their phone")}</Lab>
          <View style={{ gap: k(10) }}>
            {steps.map((row) => (
              <View key={row.title} style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.page, borderRadius: k(16), paddingVertical: k(12), paddingHorizontal: k(14) }}>
                <Illo id={row.icon} width={k(48)} />
                <View style={{ flex: 1 }}>
                  <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{row.title}</Text>
                  <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{row.sub}</Text>
                </View>
              </View>
            ))}
          </View>
          <View style={{ flex: 1 }} />
          <View style={{ flexDirection: "row", alignItems: "center", gap: k(14), backgroundColor: C.artPale2, borderRadius: k(18), paddingVertical: k(14), paddingHorizontal: k(16) }}>
            <Illo id="ob-cert" width={k(48)} />
            <View style={{ flex: 1 }}>
              <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{t("Phone not with them?")}</Text>
              <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14) }}>{t("Register them as a new visitor instead. Nothing is shared.")}</Text>
            </View>
          </View>
          <View style={{ flexDirection: "row", gap: k(10) }}>
            <Big tone="ghost" label={busy ? t("Asking…") : t("Ask again")} onPress={onAskAgain} disabled={busy} style={{ flex: 1 }} />
            <Big tone="ghost" label={t("Register instead")} onPress={onRegisterInstead} style={{ flex: 1 }} />
          </View>
        </>
      }
    />
  );
}

/** Frame 9B: the door confirmation, saying where they are visiting from. */
function VisitingOk({ done, service, churchName, onDone }) {
  const name = firstName(done?.name) || "friend";
  const line = [done?.homeChurchName ? t("Visiting from {homeChurchName}", { homeChurchName: done.homeChurchName }) : null, t("checked in to {service}", { service: serviceLabel(service) || serviceName(service) }), nowTime()].filter(Boolean).join(" · ");
  return (
    <Pressable onPress={onDone} style={{ flex: 1 }}>
      <OkScreen
        art="il-camper"
        title={t("Welcome, {name}.", { name })}
        line={line}
        minis={[
          { icon: "ob-church", title: t("Your details stayed home"), sub: t("{church} sees your name and church only", { church: churchName || t("This church") }) },
          { icon: "ob-gift", title: t("No pressure to give"), sub: t("Today you're our guest") },
        ]}
        autoLine={t("Next person in {n}…", { n: 4 })}
      />
    </Pressable>
  );
}

/* ---------- 8. Cash count ---------- */
function CashCountScreen({ landscape, service, funds, deviceLabel, envelopes, onDone }) {
  const k = useK();
  const [counters, setCounters] = useState([]);
  const [recorder, setRecorder] = useState(null);
  const [witness, setWitness] = useState(null);
  const [amounts, setAmounts] = useState({});
  const [pinStage, setPinStage] = useState("");
  const [recorderPin, setRecorderPin] = useState("");
  const [witnessPin, setWitnessPin] = useState("");
  const [busy, setBusy] = useState(false);
  const [loadingCounters, setLoadingCounters] = useState(true);
  const [message, setMessage] = useState("");
  const [receipt, setReceipt] = useState(null);
  const [viewOpen, setViewOpen] = useState(false);
  const [serverEnvelopes, setServerEnvelopes] = useState(null);
  // Members' own envelopes for this service (founder 2026-10-05): recorded in the app or noted at the door. The
  // counters tick each one they find in the bag; it is approved under the giver's name with the count, and only the
  // loose cash is typed per fund, so an envelope is never counted twice.
  const [envelopeList, setEnvelopeList] = useState(null);
  const [found, setFound] = useState({});
  useEffect(() => {
    let live = true;
    if (!service?.id) return undefined;
    listCashCountEnvelopes({ serviceId: service.id })
      .then((res) => { if (live && res?.ok) setEnvelopeList(Array.isArray(res.envelopes) ? res.envelopes : []); })
      .catch(() => {
        if (live) setEnvelopeList(null);
        // an older server: fall back to the door tally
        getChurchLifeDoorEnvelopes({ serviceId: service.id })
          .then((res) => { if (live && res?.ok) setServerEnvelopes({ count: Number(res.count || 0), cents: Number(res.totalCents || 0) }); })
          .catch(() => {});
      });
    return () => { live = false; };
  }, [service?.id]);
  const envelopeTally = serverEnvelopes || envelopes;
  const foundEnvelopes = (envelopeList || []).filter((env) => found[env.id]);
  const envelopeCents = foundEnvelopes.reduce((sum, env) => sum + Number(env.amountCents || 0), 0);
  const loadCounters = async () => {
    try {
      setLoadingCounters(true);
      const res = await listChurchLifeCashCounters({ limit: 200 });
      const rows = Array.isArray(res?.counters) ? res.counters : [];
      setCounters(rows);
      if (rows.length < 2) setMessage(t("Two approved offering counters are needed. An admin adds them under Settings › Offering counters."));
      else setMessage("");
    } catch (err) {
      setCounters([]);
      setMessage(err?.message || t("Could not load counters."));
    } finally {
      setLoadingCounters(false);
    }
  };
  useEffect(() => { void loadCounters(); }, []);
  const entries = useMemo(() => (funds || []).map((fund) => ({ fundId: String(fund.id), amountCents: Math.round(Number(String(amounts[fund.id] || "0").replace(",", ".")) * 100) })).filter((e) => e.amountCents > 0), [amounts, funds]);
  const looseCents = entries.reduce((sum, e) => sum + e.amountCents, 0);
  const total = looseCents + envelopeCents;
  const pick = (counter) => {
    if (recorder?.id === counter.id) return setRecorder(null);
    if (witness?.id === counter.id) return setWitness(null);
    if (!recorder) return setRecorder(counter);
    if (!witness) return setWitness(counter);
  };
  const begin = () => {
    if (counters.length < 2) return setMessage(t("Ask an admin to approve two offering counters first."));
    if (!recorder || !witness || recorder.id === witness.id) return setMessage(t("Choose a recorder and a witness."));
    if (!entries.length && !foundEnvelopes.length) return setMessage(t("Tick the envelopes found, or enter the loose cash for at least one fund."));
    setMessage("");
    setRecorderPin("");
    setWitnessPin("");
    setPinStage("recorder");
  };
  const submit = async () => {
    try {
      setBusy(true);
      setMessage("");
      const response = await createChurchLifeCashCount({ serviceId: service?.id, entries, envelopeIds: foundEnvelopes.map((env) => env.id), recorderMemberId: recorder?.id, recorderPin, witnessMemberId: witness?.id, witnessPin, deviceLabel });
      setPinStage("");
      setReceipt(response?.cashCount || { totalAmountCents: total, serviceName: serviceName(service), recorder, witness });
    } catch (err) {
      setPinStage("");
      setMessage(err?.message || t("Could not submit the count."));
    } finally {
      setBusy(false);
    }
  };
  if (receipt) {
    return (
      <OkScreen
        light
        ring={false}
        art="ob-coins"
        artIcon={150}
        title={t("Count saved.")}
        amount={money(receipt.totalAmountCents ?? total)}
        status={t("On its way to the Money tab for approval")}
        minis={[
          { label: t("Recorded by"), title: receipt.recorder?.fullName || recorder?.fullName || "—" },
          { label: t("Witnessed by"), title: receipt.witness?.fullName || witness?.fullName || "—" },
          { label: t("Reference"), title: String(receipt.id || "pending").slice(0, 8).toUpperCase() },
        ]}
        footer={
          <>
            <View style={{ flexDirection: "row", gap: k(10), marginTop: k(26) }}>
              <Big label={t("Done · back to the door")} onPress={onDone} style={{ width: k(300) }} />
              <Big tone="ghost" label={t("View the count")} onPress={() => setViewOpen(true)} style={{ width: k(300) }} />
            </View>
            <Sheet visible={viewOpen} onClose={() => setViewOpen(false)} width={520}>
              <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(26) }}>{t("{service} · count", { service: serviceLabel(service) || serviceName(service) })}</Text>
              {(funds || []).filter((fund) => entries.some((e) => e.fundId === String(fund.id))).map((fund) => (
                <View key={fund.id} style={{ flexDirection: "row", justifyContent: "space-between", paddingVertical: k(10), borderBottomWidth: 1, borderBottomColor: C.line }}>
                  <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(17) }}>{fund.name || fund.code}</Text>
                  <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(17) }}>{money(entries.find((e) => e.fundId === String(fund.id))?.amountCents || 0)}</Text>
                </View>
              ))}
              {foundEnvelopes.length ? (
                <View style={{ flexDirection: "row", justifyContent: "space-between", paddingVertical: k(10), borderBottomWidth: 1, borderBottomColor: C.line }}>
                  <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(17) }}>{t(foundEnvelopes.length === 1 ? tk("1 envelope, under the giver's name") : tk("{n} envelopes, under the givers' names"), { n: foundEnvelopes.length })}</Text>
                  <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(17) }}>{money(envelopeCents)}</Text>
                </View>
              ) : null}
              <View style={{ flexDirection: "row", justifyContent: "space-between", paddingTop: k(6) }}>
                <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(15) }}>{t("Total · pending approval")}</Text>
                <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(22) }}>{money(receipt.totalAmountCents ?? total)}</Text>
              </View>
              <Big tone="ghost" label={t("Close")} onPress={() => setViewOpen(false)} />
            </Sheet>
          </>
        }
      />
    );
  }
  return (
    <>
      <Split
        landscape={landscape}
        scrollingMain
        main={
          <ScrollView style={{ flex: 1 }} contentContainerStyle={{ gap: k(10), flexGrow: 1 }} keyboardShouldPersistTaps="handled">
            <H2 icon="ob-coins">{t("Count today's offering")}</H2>
            <Lab>{t("Counted by")}</Lab>
            <View style={{ flexDirection: "row", flexWrap: "wrap", gap: k(10) }}>
              {counters.map((counter) => {
                const role = recorder?.id === counter.id ? t("Recorder") : witness?.id === counter.id ? t("Witness") : t("Approved counter");
                const on = role !== t("Approved counter");
                return (
                  <Pressable key={counter.id} onPress={() => pick(counter)} style={{ flexBasis: "48%", flexGrow: 1, flexDirection: "row", alignItems: "center", gap: k(10), backgroundColor: C.card, borderRadius: k(18), borderWidth: 1, borderColor: C.line, paddingVertical: k(10), paddingHorizontal: k(14), borderWidth: on ? 2 : 0, borderColor: C.teal }}>
                    <Illo id="ob-people" width={k(48)} />
                    <View style={{ flex: 1, minWidth: 0 }}>
                      <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(12) }}>{role}</Text>
                      <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.medium, fontSize: k(18) }}>{counter.fullName}</Text>
                    </View>
                    {on ? <Ionicons name="checkmark-circle" size={k(22)} color={C.tealDeep} /> : null}
                  </Pressable>
                );
              })}
              {!counters.length && loadingCounters ? <SkeletonCards count={2} /> : null}
              {!counters.length && !loadingCounters ? <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(15) }}>{loadingCounters ? t("Loading approved counters…") : t("No approved offering counters yet.")}</Text> : null}
            </View>
            {envelopeList && envelopeList.length ? (
              <>
                <Lab>{t("Envelopes members recorded · tick each one you find")}</Lab>
                {envelopeList.map((env) => {
                  const on = !!found[env.id];
                  return (
                    <Pressable key={env.id} accessibilityRole="checkbox" accessibilityState={{ checked: on }} onPress={() => setFound((prev) => ({ ...prev, [env.id]: !prev[env.id] }))} style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.card, borderRadius: k(18), borderWidth: 1, borderColor: C.line, paddingVertical: k(10), paddingHorizontal: k(14), borderWidth: on ? 2 : 0, borderColor: C.teal }}>
                      <Illo id="ob-gift" width={k(44)} />
                      <View style={{ flex: 1, minWidth: 0 }}>
                        <Text numberOfLines={1} style={{ color: C.ink, fontFamily: F.medium, fontSize: k(18) }}>{env.giverName}</Text>
                        <Text numberOfLines={1} style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{[env.fundName, env.source === "door" ? t("noted at the door") : env.source === "web" ? t("given on the web") : t("recorded in the app")].filter(Boolean).join(" · ")}</Text>
                      </View>
                      <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(20) }}>{money(env.amountCents)}</Text>
                      <Ionicons name={on ? "checkmark-circle" : "ellipse-outline"} size={k(26)} color={on ? C.tealDeep : C.faint} />
                    </Pressable>
                  );
                })}
              </>
            ) : null}
            <Lab>{envelopeList && envelopeList.length ? t("Loose cash per fund · everything not in a ticked envelope") : t("Amount per fund")}</Lab>
            {(funds || []).map((fund) => {
              const filled = Number(String(amounts[fund.id] || "0").replace(",", ".")) > 0;
              return (
                <View key={fund.id} style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.card, borderRadius: k(18), borderWidth: 1, borderColor: C.line, paddingVertical: k(10), paddingHorizontal: k(14) }}>
                  <Illo id={/tithe|offering/i.test(fund.name || "") ? "ob-coins" : /build/i.test(fund.name || "") ? "ob-church" : /mission/i.test(fund.name || "") ? "ob-globe" : "ob-gift"} width={k(48)} />
                  <Text numberOfLines={1} style={{ flex: 1, color: C.ink, fontFamily: F.medium, fontSize: k(18) }}>{fund.name || fund.code}</Text>
                  <View style={{ minWidth: k(190), flexDirection: "row", alignItems: "center", justifyContent: "flex-end", gap: k(4), paddingVertical: k(10), paddingHorizontal: k(16), borderRadius: k(14), backgroundColor: C.page, borderWidth: filled ? 1.5 : 1, borderColor: filled ? C.action : C.line }}>
                    <Text style={{ color: filled ? C.ink : C.faint, fontFamily: F.semi, fontSize: k(24) }}>R</Text>
                    <TextInput value={String(amounts[fund.id] || "")} onChangeText={(value) => setAmounts((prev) => ({ ...prev, [fund.id]: value }))} placeholder="0,00" placeholderTextColor={C.faint} keyboardType="decimal-pad" style={{ minWidth: k(90), textAlign: "right", color: C.ink, fontFamily: F.semi, fontSize: k(24), padding: 0 }} />
                  </View>
                </View>
              );
            })}
          </ScrollView>
        }
        mainFooter={
          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "flex-end", paddingHorizontal: k(6), marginTop: k(10) }}>
            <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(15) }}>{t("Total counted")}</Text>
            <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(56), letterSpacing: -1.5 }}>{money(total)}</Text>
          </View>
        }
        side={
          <>
            <Lab>{envelopeList ? t("Envelopes") : t("Envelopes noted at the door")}</Lab>
            <View style={{ flexDirection: "row", alignItems: "center", gap: k(12), backgroundColor: C.artPale2, borderRadius: k(18), paddingVertical: k(12), paddingHorizontal: k(14) }}>
              <Illo id="ob-gift" width={k(44)} />
              <View style={{ flex: 1 }}>
                {envelopeList ? (
                  <>
                    <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{envelopeList.length ? t("{a} of {b} found · {amount}", { a: foundEnvelopes.length, b: envelopeList.length, amount: money(envelopeCents) }) : t("No envelopes recorded for this service")}</Text>
                    <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{envelopeList.length ? t("Loose cash {amount} · an envelope not ticked stays with the church to check", { amount: money(looseCents) }) : t("Count everything as loose cash per fund.")}</Text>
                  </>
                ) : (
                  <>
                    <Text style={{ color: C.ink, fontFamily: F.medium, fontSize: k(16) }}>{t(Number(envelopeTally?.count || 0) === 1 ? tk("1 envelope · {amount} expected") : tk("{n} envelopes · {amount} expected"), { n: Number(envelopeTally?.count || 0), amount: money(envelopeTally?.cents || 0).replace(",00", "") })}</Text>
                    <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{t("Reconcile against the count in the portal.")}</Text>
                  </>
                )}
              </View>
            </View>
            <Lab>{t("Audit trail")}</Lab>
            <View style={{ backgroundColor: C.page, borderRadius: k(18), paddingVertical: k(6), paddingHorizontal: k(14) }}>
              {[[t("Recorded by"), recorder?.fullName || "—"], [t("Witnessed by"), witness?.fullName || "—"], [t("Device"), deviceLabel], [t("Service"), serviceLabel(service) || serviceName(service)]].map(([label, value], i, arr) => (
                <View key={label} style={{ flexDirection: "row", justifyContent: "space-between", gap: k(12), paddingVertical: k(10), borderBottomWidth: i === arr.length - 1 ? 0 : 1, borderBottomColor: C.line }}>
                  <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(14) }}>{label}</Text>
                  <Text numberOfLines={1} style={{ flexShrink: 1, color: C.ink, fontFamily: F.medium, fontSize: k(14) }}>{value}</Text>
                </View>
              ))}
            </View>
            <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13), lineHeight: k(19) }}>{t("Both counters confirm with their own PIN. The count goes to the admin confirm queue. Nothing is booked from this tablet.")}</Text>
            {message ? <Text style={{ color: C.artDark, fontFamily: F.regular, fontSize: k(14) }}>{message}</Text> : null}
            <View style={{ flex: 1 }} />
            <Big tone="teal" icon="lock-closed" label={busy ? t("Submitting…") : t("Submit count · both PINs")} onPress={begin} disabled={busy} />
          </>
        }
      />
      <Sheet visible={!!pinStage} onClose={() => setPinStage("")} width={480}>
        <Text style={{ color: C.muted, fontFamily: F.regular, fontSize: k(13) }}>{pinStage === "recorder" ? t("Recorder") : t("Witness")} PIN</Text>
        <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: k(26) }}>{pinStage === "recorder" ? recorder?.fullName : witness?.fullName}</Text>
        <PinPad value={pinStage === "recorder" ? recorderPin : witnessPin} onChange={pinStage === "recorder" ? setRecorderPin : setWitnessPin} disabled={busy} />
        <Big tone="teal" label={pinStage === "recorder" ? t("Continue to witness") : busy ? t("Submitting…") : t("Submit count")} onPress={() => (pinStage === "recorder" ? setPinStage("witness") : void submit())} disabled={busy || (pinStage === "recorder" ? recorderPin.length < 4 : witnessPin.length < 4)} />
        <Big tone="ghost" label={t("Cancel")} onPress={() => setPinStage("")} />
      </Sheet>
    </>
  );
}

/* ---------- root ---------- */
export function ChurchLifeKioskRedesign(props) {
  useI18n(); // redraw every kiosk screen when the language changes
  const width = useWindowWidth(); // live on a turn or a fold: see components/ui/scale.js
  // The frames were drawn 1200 points wide for a tablet on its side. Upright, the same tablet is about 820 points wide:
  // it gets its own reference width and its own arrangement, instead of the landscape design shrunk to fit.
  const scale = Math.min(1.2, Math.max(0.72, width / (props.kioskLandscape ? 1200 : 820)));
  const [idle, setIdle] = useState(!String(props.directMode || "").trim());
  const [visitorSaved, setVisitorSaved] = useState(null);
  // A Churpay member visiting from another church: their pass, or "is this you?" answered on their phone.
  const [visiting, setVisiting] = useState(null); // { kind: "pass", token, name, homeChurchName } | { kind: "ask", requestId, phone }
  const [visitingDone, setVisitingDone] = useState(null);
  const [passScannerOpen, setPassScannerOpen] = useState(false);
  const [visitingBusy, setVisitingBusy] = useState(false);
  const [visitingError, setVisitingError] = useState("");
  const { kioskLandscape: landscape, kioskDeviceMode: deviceMode, activeMode, setActiveMode, selectedService, profile, effectiveAttendanceTotal, effectiveChildrenTotal, kioskDoorConfirmation, clearDoorConfirmation, childrenDeskFlow, setChildrenDeskFlow, pickupCodeModal, setPickupCodeModal } = props;
  const liveCount = deviceMode === "KIDS" ? effectiveChildrenTotal : effectiveAttendanceTotal;
  const countText = deviceMode === "KIDS" ? t("{liveCount} kids in", { liveCount: Number(liveCount || 0) }) : t("{liveCount} checked in", { liveCount: Number(liveCount || 0) });
  const deviceLabel = deviceMode === "KIDS" ? t("Kids tablet") : deviceMode === "VISITOR" ? t("Welcome tablet") : t("Door tablet");
  const goToMode = (mode, childrenFlow) => {
    setIdle(false);
    setPickupCodeModal(null);
    if (childrenFlow) setChildrenDeskFlow(childrenFlow);
    setActiveMode(mode);
  };
  const onPick = (key) => {
    if (key === "pickup") return goToMode("children", "PICKUP");
    if (key === "children") return goToMode("children", "PROFILED");
    return goToMode(key);
  };
  const nextFamily = () => { setPickupCodeModal(null); props.resetKioskChildren?.(); setChildrenDeskFlow("PROFILED"); setActiveMode("children"); };
  const backToIdle = () => { setVisitorSaved(null); setVisiting(null); setVisitingDone(null); setVisitingError(""); setPickupCodeModal(null); clearDoorConfirmation && clearDoorConfirmation(); setIdle(true); };
  const onPassScanned = async (token) => {
    setPassScannerOpen(false);
    setVisitingError("");
    try {
      const found = await resolveChurpayPass(token);
      // One of this church's own members showed their pass: find them the normal way.
      if (found?.kind === "MEMBER") return props.onDoorMemberScanned ? props.onDoorMemberScanned(found.memberRef) : props.runDoorMemberSearch?.(found.name || "");
      setVisiting({ kind: "pass", token, name: found?.name || "", homeChurchName: found?.homeChurchName || "", scannedAt: new Date() });
    } catch (error) {
      setVisitingError(error?.message || t("That pass could not be read. Ask them to open it again."));
    }
  };
  const onPassCheckIn = async (allowContact) => {
    if (!visiting?.token || !selectedService?.id) return;
    setVisitingBusy(true);
    setVisitingError("");
    try {
      const result = await checkInWithChurpayPass({ serviceId: selectedService.id, passToken: visiting.token, allowContact });
      setVisitingDone({ name: result?.name || visiting.name, homeChurchName: result?.homeChurchName || visiting.homeChurchName });
      setVisiting(null);
    } catch (error) {
      setVisitingError(error?.message || t("Check-in failed. Try again."));
    } finally {
      setVisitingBusy(false);
    }
  };
  const onAskVisiting = async (phone) => {
    if (!selectedService?.id) { setVisitingError(t("No open service is selected. Refresh the tablet and try again.")); return; }
    setVisitingBusy(true);
    setVisitingError("");
    try {
      const result = await askVisitingMember({ serviceId: selectedService.id, phone });
      setVisiting({ kind: "ask", requestId: result?.requestId, phone, askedAt: new Date() });
    } catch (error) {
      setVisitingError(error?.message || t("Could not ask them. Try again."));
    } finally {
      setVisitingBusy(false);
    }
  };
  const onAskAgain = async () => {
    if (!visiting?.requestId) return;
    setVisitingBusy(true);
    setVisitingError("");
    try {
      await resendVisitingAsk(visiting.requestId);
      setVisiting((v) => (v ? { ...v, askedAt: new Date() } : v));
    } catch (error) {
      setVisitingError(error?.message || t("Could not ask again. Try in a moment."));
    } finally {
      setVisitingBusy(false);
    }
  };
  const onAskConfirmed = (view) => { setVisiting(null); setVisitingDone({ name: view?.name || "", homeChurchName: view?.homeChurchName || "" }); };
  const onRegisterInstead = () => { const phone = visiting?.phone; setVisiting(null); setVisitingError(""); if (phone) props.setRegisterPhone?.(phone); goToMode("register"); };
  useEffect(() => {
    if (!visitingDone) return undefined;
    const timer = setTimeout(() => setVisitingDone(null), 6000);
    return () => clearTimeout(timer);
  }, [visitingDone]);
  useEffect(() => {
    if (!visitorSaved) return undefined;
    const timer = setTimeout(() => setVisitorSaved(null), 6000);
    return () => clearTimeout(timer);
  }, [visitorSaved]);

  const [churchLook, setChurchLook] = useState(null);
  const lookChurchId = profile?.churchId || profile?.church?.id || "";
  useEffect(() => {
    let alive = true;
    if (!lookChurchId) return undefined;
    getPublicChurchVisit(lookChurchId).then((res) => { if (alive) setChurchLook(res?.look || null); }).catch(() => {});
    return () => { alive = false; };
  }, [lookChurchId]);
  let body = null;
  if (idle) body = <IdleScreen landscape={landscape} deviceMode={deviceMode} service={selectedService} services={props.kioskServices} onPick={onPick} profile={profile} look={churchLook} />;
  else if (kioskDoorConfirmation && kioskDoorConfirmation.kind === "visitor") body = <VisitorOk saved={kioskDoorConfirmation} onDone={clearDoorConfirmation} />;
  else if (kioskDoorConfirmation) body = <DoorOk confirmation={kioskDoorConfirmation} service={selectedService} onDone={clearDoorConfirmation} />;
  else if (visitorSaved) body = <VisitorOk saved={visitorSaved} onDone={() => setVisitorSaved(null)} />;
  else if (visitingDone) body = <VisitingOk done={visitingDone} service={selectedService} churchName={profile?.churchName} onDone={() => setVisitingDone(null)} />;
  else if (visiting?.kind === "pass") body = <VisitingPassScreen landscape={landscape} pass={visiting} service={selectedService} churchName={profile?.churchName} busy={visitingBusy} error={visitingError} onCheckIn={onPassCheckIn} onCancel={() => { setVisiting(null); setVisitingError(""); }} />;
  else if (visiting?.kind === "ask") body = <VisitingAskScreen key={`${visiting.requestId}-${visiting.askedAt?.getTime?.() || 0}`} landscape={landscape} ask={visiting} churchName={profile?.churchName} busy={visitingBusy} error={visitingError} onConfirmed={onAskConfirmed} onAskAgain={onAskAgain} onRegisterInstead={onRegisterInstead} onCancel={() => { setVisiting(null); setVisitingError(""); }} />;
  else if (pickupCodeModal && activeMode === "children" && childrenDeskFlow !== "PICKUP") body = <KidsDone landscape={landscape} pickup={pickupCodeModal} printerConfig={props.printerConfig} service={selectedService} onNext={nextFamily} onReprint={props.onReprintPickupLabel} kidBands={props.kidBands} onAttachKidBand={props.onAttachKidBand} />;
  else if (activeMode === "members") body = <DoorScreen {...props} landscape={landscape} onRegister={() => goToMode("register")} onScanPass={() => { setVisitingError(""); setPassScannerOpen(true); }} onAskVisiting={onAskVisiting} visitingBusy={visitingBusy} visitingError={visitingError} />;
  else if (activeMode === "register") body = <VisitorScreen {...props} landscape={landscape} onSaved={() => {}} onDecisionRecorded={(done) => setVisitorSaved({ ...done, countdown: 6 })} />;
  else if (activeMode === "children" && childrenDeskFlow === "PICKUP") body = <PickupScreen {...props} landscape={landscape} onChooseCollector={props.onChoosePickupCollector} onConfirmGuardian={props.onConfirmPickupGuardian} onRelease={props.onReleaseVerifiedPickup} bandsOn={props.kidBands?.enabled === true} />;
  else if (activeMode === "children") body = <KidsScreen {...props} landscape={landscape} onPickup={() => setChildrenDeskFlow("PICKUP")} />;
  else if (activeMode === "cashCount") body = <CashCountScreen landscape={landscape} service={selectedService} funds={props.activeDoorCashFunds} deviceLabel={deviceLabel} envelopes={props.doorEnvelopeTally} onDone={backToIdle} />;

  const todayText = new Date().toLocaleDateString("en-ZA", { weekday: "long", day: "numeric", month: "short" }).replace(",", "");
  const endedAt = selectedService?.endedAt || selectedService?.endsAt;
  const endedText = activeMode === "cashCount" && endedAt && !Number.isNaN(new Date(endedAt).getTime()) ? " · " + t("ended {time}", { time: `${String(new Date(endedAt).getHours()).padStart(2, "0")}:${String(new Date(endedAt).getMinutes()).padStart(2, "0")}` }) : "";
  const serviceText = idle
    ? todayText
    : activeMode === "children" && childrenDeskFlow === "PICKUP"
    ? t("Kids church · pickup")
    : activeMode === "children"
    ? t("Kids church · {selectedService}", { selectedService: serviceTime(selectedService) || serviceName(selectedService) })
    : `${serviceLabel(selectedService) || serviceName(selectedService)}${endedText}`;
  const [menuOpen, setMenuOpen] = useState(false);
  const insets = useSafeAreaInsets();
  return (
    <ScaleContext.Provider value={scale}>
      <StatusBar hidden />
      <View style={{ flex: 1, backgroundColor: C.page }}>
        {idle ? null : (
          <Pressable onLongPress={() => setMenuOpen(true)} delayLongPress={600}>
            <TopBar profile={profile} serviceText={serviceText} countText={activeMode === "cashCount" ? "" : countText} deviceLabel="" onRefresh={backToIdle} onStart={backToIdle} onMenu={() => setMenuOpen(true)} topInset={insets.top || 0} />
          </Pressable>
        )}
        {props.error && !idle && !kioskDoorConfirmation && !visitorSaved && !visiting && !visitingDone ? (
          <View style={{ paddingVertical: 10, paddingHorizontal: 40, backgroundColor: C.artPale2 }}>
            <Text style={{ color: C.artDark, fontFamily: F.medium, fontSize: 15 }}>{String(props.error)}</Text>
          </View>
        ) : null}
        {/* kids desk: say when children have gone home, so the volunteer knows the release went through */}
        {!props.error && props.feedback && activeMode === "children" && childrenDeskFlow === "PICKUP" ? (
          <View accessibilityLiveRegion="polite" style={{ flexDirection: "row", alignItems: "center", gap: 10, paddingVertical: 10, paddingHorizontal: 40, backgroundColor: C.card, borderBottomWidth: 1, borderColor: C.line }}>
            <Ionicons name="checkmark-circle" size={20} color={C.tealDeep} />
            <Text style={{ flex: 1, color: C.tealDeep, fontFamily: F.medium, fontSize: 15 }}>{String(props.feedback)}</Text>
          </View>
        ) : null}
        <View style={{ flex: 1, minHeight: 0 }}>{body}</View>
        {idle ? (
          // the start screen's footer (.kfoot): Churpay, which tablet and how many are in, and the tablet menu
          <Pressable onLongPress={() => setMenuOpen(true)} delayLongPress={600} style={{ height: 64, flexDirection: "row", alignItems: "center", gap: 16, paddingHorizontal: 30 }}>
            <Pressable onPress={props.onRefresh} accessibilityRole="button" accessibilityLabel={t("Refresh")}>
              <Image source={wordmark} resizeMode="contain" style={{ height: 22, width: 88 }} accessibilityLabel={t("Churpay")} />
            </Pressable>
            <View style={{ flex: 1, minWidth: 8 }} />
            <Text numberOfLines={1} style={{ flexShrink: 1, color: C.muted, fontFamily: F.regular, fontSize: 15 }}>{[deviceLabel, countText].filter(Boolean).join(" · ")}</Text>
            <Pressable onPress={() => setMenuOpen(true)} accessibilityRole="button" accessibilityLabel={t("Tablet menu")} hitSlop={10} style={({ pressed }) => ({ width: 40, height: 40, borderRadius: 20, alignItems: "center", justifyContent: "center", backgroundColor: C.card, borderWidth: 1, borderColor: pressed ? C.ink : C.line })}>
              <Ionicons name="ellipsis-horizontal" size={18} color={C.ink} />
            </Pressable>
          </Pressable>
        ) : null}
        <PassScanner visible={passScannerOpen} onClose={() => setPassScannerOpen(false)} onScanned={(token) => void onPassScanned(token)} />
        <Sheet visible={menuOpen} onClose={() => setMenuOpen(false)} width={440}>
          <Text style={{ color: C.ink, fontFamily: F.semi, fontSize: 24 }}>{t("Tablet")}</Text>
          <Big tone="ghost" label={t("Home screen")} onPress={() => { setMenuOpen(false); backToIdle(); }} />
          <Big tone="ghost" label={t("Refresh")} onPress={() => { setMenuOpen(false); props.onRefresh && props.onRefresh(); }} />
          <Big tone="ghost" label={t("Printer")} onPress={() => { setMenuOpen(false); props.setPrinterSettingsOpen?.(true); }} />
          <Big
            label={t("Sign out")}
            onPress={() => {
              setMenuOpen(false);
              // anyone at the door can open this menu: ask first, since signing back in needs the tablet's password
              appAlert(t("Sign this tablet out?"), t("You'll need the tablet's username and password to sign back in."), [
                { text: t("Cancel"), style: "cancel" },
                { text: t("Sign out"), style: "destructive", onPress: () => props.signOutTablet && props.signOutTablet() },
              ]);
            }}
          />
        </Sheet>
      </View>
    </ScaleContext.Provider>
  );
}
