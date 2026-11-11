// Sunset component set — the member app's shared pieces (locked 2026-09-11).
// Tile, Row, StatusWord, Bricks, Chips, SundayCard, EmptyState, SectionLabel.
import React from "react";
import { BackHandler, Image, Platform, Pressable, Text, TextInput, View, StyleSheet, Switch } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import Svg, { Circle, Path, Rect, Text as SvgText } from "react-native-svg";
import { useTheme } from "./theme";
import { ui } from "./scale";
import { useI18n } from "../../lib/i18n";
import * as Illos from "../../illustrations";

const ILLO_BY_ID = {
  "ob-coins": "ObCoins", "ob-gift": "ObGift", "ob-cert": "ObCert", "ob-statement": "ObStatement", "ob-bank": "ObBank", "ob-globe": "ObGlobe",
  "ob-qr": "ObQr", "il-counter": "IlCounter", "il-give": "IlGive", "ob-church": "ObChurch", "ob-house": "ObHouse", "ob-cal": "ObCal",
  "ob-clock": "ObClock", "ob-checklist": "ObChecklist", "ob-people": "ObPeople", "ob-child": "ObChild", "ob-pray": "ObPray", "ob-candle": "ObCandle",
  "ob-bell": "ObBell", "ob-greeter": "ObGreeter", "ob-profile": "ObProfile", "ob-avatar": "ObAvatar", "ob-ask": "ObAsk", "ob-more": "ObMore",
  "ob-hymnal": "ObHymnal", "il-greeter": "IlGreeter", "il-notes": "IlNotes", "il-support": "IlSupport", "il-growth": "IlGrowth", "il-clerk": "IlClerk",
  "il-keys": "IlKeys", "il-camper": "IlCamper", "il-builder": "IlBuilder", "ob-tent": "ObTent", "ob-roof": "ObRoof", "ob-window": "ObWindow",
  "ob-bowl": "ObBowl", "ob-plate": "ObPlate", "ob-clothes": "ObClothes", "ob-shirt": "ObShirt", "ob-medical": "ObMedical", "ob-laptop": "ObLaptop",
  "ob-projector": "ObProjector", "ob-camera": "ObCamera", "ob-lights": "ObLights", "ob-speaker": "ObSpeaker", "ob-mic": "ObMic", "ob-cable": "ObCable",
  "ob-mixer": "ObMixer", "ob-switch": "ObSwitch", "ob-generator": "ObGenerator", "ob-fridge": "ObFridge", "ob-tools": "ObTools", "ob-bus": "ObBus",
  "ob-car": "ObCar", "ob-piano": "ObPiano", "ob-keyboard": "ObKeyboard", "ob-organ": "ObOrgan", "ob-guitar": "ObGuitar", "ob-bass": "ObBass",
  "ob-eguitar": "ObEguitar", "ob-violin": "ObViolin", "ob-trumpet": "ObTrumpet", "ob-trombone": "ObTrombone", "ob-sax": "ObSax", "ob-drum": "ObDrum",
  "ob-drumkit": "ObDrumkit", "ob-djembe": "ObDjembe", "ob-tambourine": "ObTambourine", "ob-marimba": "ObMarimba", "ob-stand": "ObStand", "ob-chair": "ObChair",
  "il-hero": "IlHero", "ob-call": "ObCall", "ob-chat": "ObChat", "ob-mail": "ObMail", "il-usher": "IlUsher", "ob-envelope": "ObEnvelope",
  "ob-blocks": "ObBlocks", "ob-phone": "ObPhone", "ob-calendar": "ObCalendar", "ob-machine": "ObMachine", "ob-chairs": "ObChairs", "ob-badge": "ObBadge",
  "ob-heart": "ObHeart", "ob-truss": "ObTruss", "ob-cash": "ObCash", "il-sunday": "IlSunday",
};

/* Serving pictures — the same rules as the portal (churpay-api/public/admin/beta-illo.js ROLE and TEAM), so a person
   sees the instrument they play in the app and in the portal alike. Role first (Drums, Keys, Bass, Choir…), then the
   picture the church chose for the team, then the team's name, then the serving shirt. */
const ROLE_ILLOS = [[/bass/, "ob-bass"], [/electric|lead guitar|rhythm guitar|e-?guitar/, "ob-eguitar"], [/guitar|acoustic|ukulele/, "ob-guitar"], [/organ/, "ob-organ"], [/piano|pianist/, "ob-piano"],
  [/keys|keyboard|synth/, "ob-keyboard"], [/snare/, "ob-drum"], [/drum|kit\b/, "ob-drumkit"], [/djembe|conga|bongo|cajon|percussion/, "ob-djembe"], [/tambourine|shaker/, "ob-tambourine"],
  [/marimba|xylophone|vibraphone/, "ob-marimba"], [/violin|viola|cello|fiddle|strings/, "ob-violin"], [/trumpet|cornet|bugle|brass/, "ob-trumpet"], [/trombone|tuba|euphonium|horn/, "ob-trombone"],
  [/sax/, "ob-sax"], [/choir|chorister|hymn|soprano|alto|tenor/, "ob-hymnal"], [/vocal|sing|voice|worship lead|praise lead|\bbvs?\b/, "ob-mic"],
  [/director|conductor|band ?lead|\bmd\b|music/, "ob-stand"], [/sound|audio|mix|\bfoh\b/, "ob-mixer"], [/monitor|speaker|\bpa\b/, "ob-speaker"], [/light/, "ob-lights"],
  [/camera|video|stream|photo/, "ob-camera"], [/slide|projection|propresenter|screen|lyrics/, "ob-projector"]];
const TEAM_ILLOS = [[/choir|chorister/, "ob-hymnal"], [/brass/, "ob-trumpet"], [/marimba/, "ob-marimba"], [/orchestra|strings/, "ob-violin"], [/worship|praise|music|band|vocal/, "ob-piano"],
  [/media|camera|stream|photo|video/, "ob-camera"], [/sound|audio|tech|production/, "ob-mixer"], [/kid|child|sunday school|creche|youth/, "ob-child"], [/park|\bcars?\b|traffic|marshal/, "ob-car"],
  [/usher|welcome|greet|door|security/, "ob-chair"], [/hospitality|tea|coffee|kitchen|catering|food/, "ob-fridge"], [/prayer|intercess/, "ob-pray"], [/slide|projector|screen/, "ob-projector"],
  [/transport|bus|driver/, "ob-bus"], [/outreach|mission|evangel/, "ob-globe"], [/clean|maintenance|facilit/, "ob-tools"], [/finance|count|offering|money/, "ob-coins"]];
const firstMatch = (list, text) => { const s = String(text || "").toLowerCase(); if (!s) return ""; const hit = list.find(([re]) => re.test(s)); return hit ? hit[1] : ""; };
export function servingIllo({ roleName, teamName, teamIllo, fallback = "ob-shirt" } = {}) {
  return firstMatch(ROLE_ILLOS, roleName) || (teamIllo && ILLO_BY_ID[teamIllo] ? teamIllo : "") || firstMatch(TEAM_ILLOS, teamName) || fallback;
}

/** Draws one illustration by symbol id, in the church's palette. Memoised: an illustration is dozens of
    SVG paths, and a rotation or a parent re-render should not redraw every one of them. */
export const Illo = React.memo(({ id, width = ui(56), style }) => {
  const Comp = Illos[ILLO_BY_ID[id] || "ObMore"];
  if (!Comp) return null;
  return <Comp width={width} style={style} />;
});

/** Fund / shortcut tile. `tone`: "default" | "action" (charcoal) | "give" (teal ring). */
export const Tile = ({ label, hint, icon = "ob-more", tone = "default", selected = false, onPress, style, iconWidth = ui(56), disabled }) => {
  const { palette, radius, fonts, typography } = useTheme();
  const isAction = tone === "action";
  const ring = selected || tone === "give";
  // A long single word ("Benevolence") on a narrow phone split mid-word: set it a little smaller, and let it shrink
  // further only if it still does not fit, so the word stays whole.
  const longestWord = String(label || "").split(/\s+/).reduce((n, w) => Math.max(n, w.length), 0);
  const labelSize = longestWord > 9 ? Math.round(typography.tiny * 0.88 * 10) / 10 : typography.tiny;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={label}
      disabled={disabled}
      onPress={onPress}
      style={({ pressed }) => [
        styles.tile,
        {
          backgroundColor: isAction ? palette.action : selected ? palette.tealSoft : palette.card,
          borderRadius: ui(18),
          borderWidth: ring ? 2 : 0,
          borderColor: ring ? palette.primary : "transparent",
          opacity: disabled ? 0.55 : pressed ? 0.85 : 1,
        },
        style,
      ]}
    >
      <Illo id={icon} width={iconWidth} />
      <Text numberOfLines={2} adjustsFontSizeToFit minimumFontScale={0.82} style={{ color: isAction ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: labelSize, lineHeight: ui(14), textAlign: "center", marginTop: ui(4) }}>
        {label}
      </Text>
      {hint ? (
        <Text numberOfLines={1} style={{ color: isAction ? "rgba(255,255,255,0.7)" : palette.faint, fontFamily: fonts.body, fontSize: ui(10.5), marginTop: ui(1) }}>
          {hint}
        </Text>
      ) : null}
    </Pressable>
  );
};

/** List row: illustration, title, meta, trailing status word or chevron. */
export const Row = ({ icon = "ob-more", image, title, meta, trailing, onPress, style, selected }) => {
  const { palette, radius, fonts, typography } = useTheme();
  const inner = (
    <View style={[styles.row, { backgroundColor: palette.card, borderRadius: radius.md, borderWidth: selected ? 2 : 0, borderColor: palette.primary }, style]}>
      {image ? <Image source={{ uri: image }} style={{ width: ui(40), height: ui(40), borderRadius: ui(20), backgroundColor: palette.background }} resizeMode="cover" /> : <Illo id={icon} width={ui(40)} />}
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.small }}>{title}</Text>
        {meta ? <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: typography.tiny }}>{meta}</Text> : null}
      </View>
      {trailing !== undefined ? trailing : onPress ? <Ionicons name="chevron-forward" size={ui(18)} color={palette.faint} /> : null}
    </View>
  );
  return onPress ? <Pressable onPress={onPress} accessibilityRole="button" style={({ pressed }) => ({ opacity: pressed ? 0.85 : 1 })}>{inner}</Pressable> : inner;
};

/** A mark and a word instead of an uppercase pill. kind: ok | wait | late | new | off | soft (word only) */
export const StatusWord = ({ kind = "ok", children, size }) => {
  const { palette, fonts, typography, art } = useTheme();
  const map = {
    ok: { icon: "checkmark-circle", color: palette.primary },
    wait: { icon: "time-outline", color: art.artDark },
    late: { icon: "alert-circle", color: art.artDark },
    new: { icon: "sparkles", color: palette.primary },
    off: { icon: "ellipse-outline", color: palette.faint },
    soft: { icon: null, color: palette.muted },
  };
  const m = map[kind] || map.ok;
  const { t } = useI18n();
  return (
    <View style={{ flexDirection: "row", alignItems: "center", gap: ui(4) }}>
      {m.icon ? <Ionicons name={m.icon} size={ui(14)} color={m.color} /> : null}
      <Text style={{ color: m.color, fontFamily: fonts.bodyMedium, fontSize: size || typography.tiny }}>{typeof children === "string" ? t(children) : children}</Text>
    </View>
  );
};

export const statusWordFor = (status) => {
  const s = String(status || "").toUpperCase();
  if (["PAID", "CONFIRMED", "COMPLETED", "SUCCESS", "SUCCESSFUL", "CLEARED", "SETTLED"].includes(s)) return { kind: "ok", word: "Received" };
  // Cash: Prepared before the service, Recorded when handed in, Counted once the church's count includes it.
  if (s === "PREPARED") return { kind: "wait", word: "Prepared" };
  if (s === "RECORDED") return { kind: "wait", word: "Recorded" };
  if (s === "VERIFIED") return { kind: "ok", word: "Counted" };
  if (["PENDING", "PROCESSING", "AWAITING", "AWAITING_BANK", "PENDING_APPROVAL"].includes(s)) return { kind: "wait", word: "On its way" };
  if (["QUEUED", "OFFLINE"].includes(s)) return { kind: "wait", word: "Sends when online" };
  if (["FAILED", "REJECTED", "CANCELLED", "ABANDONED", "DECLINED"].includes(s)) return { kind: "late", word: "Didn't go through" };
  if (["REFUNDED"].includes(s)) return { kind: "off", word: "Refunded" };
  return { kind: "off", word: s ? s.charAt(0) + s.slice(1).toLowerCase().replace(/_/g, " ") : "" };
};

/** Progress as ten bricks in the church's art colour. */
export const Bricks = ({ pct = 0, count = 10, height = 8, style }) => {
  const { art } = useTheme();
  const full = Math.round(Math.max(0, Math.min(100, pct)) / 100 * count);
  return (
    <View style={[{ flexDirection: "row", gap: ui(3), height }, style]}>
      {Array.from({ length: count }).map((_, i) => (
        <View
          key={i}
          style={{
            flex: 1,
            borderRadius: ui(3),
            transform: [{ skewX: "-8deg" }],
            backgroundColor: i < full ? (i === full - 1 ? art.artDark : art.art) : art.pale,
          }}
        />
      ))}
    </View>
  );
};

/** Chips: one selected, or many. */
export const Chips = ({ options, value, onChange, multi = false, style }) => {
  const { palette, radius, fonts, typography } = useTheme();
  const isOn = (k) => (multi ? (value || []).includes(k) : value === k);
  return (
    <View style={[{ flexDirection: "row", flexWrap: "wrap", gap: ui(6) }, style]}>
      {options.map((o) => {
        const on = isOn(o.key);
        return (
          <Pressable
            key={o.key}
            accessibilityRole="button"
            accessibilityState={{ selected: on }}
            onPress={() => onChange(multi ? (on ? (value || []).filter((k) => k !== o.key) : [...(value || []), o.key]) : o.key)}
            style={{ paddingHorizontal: ui(12), paddingVertical: ui(8), borderRadius: radius.pill, backgroundColor: on ? palette.action : palette.card, borderWidth: on ? 0 : 1, borderColor: palette.border }}
          >
            <Text style={{ color: on ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.tiny }}>{o.label}</Text>
          </Pressable>
        );
      })}
    </View>
  );
};

/** This Sunday: church, address, service pills, Directions. */
export const SundayCard = ({ title, church, address, times = [], nextIndex = 0, onDirections, style }) => {
  const { palette, radius, fonts, typography } = useTheme();
  const { t } = useI18n();
  return (
    <View style={[styles.row, { backgroundColor: palette.card, borderRadius: radius.md }, style]}>
      <Illo id="ob-church" width={ui(44)} />
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.small }}>{title || t("This Sunday")}</Text>
        {church ? <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: typography.tiny }}>{[church, address].filter(Boolean).join(", ")}</Text> : null}
        {times.length ? (
          <View style={{ flexDirection: "row", gap: ui(5), marginTop: ui(6), flexWrap: "wrap" }}>
            {times.map((time, i) => (
              <View key={`${time}-${i}`} style={{ paddingHorizontal: ui(8), paddingVertical: ui(4), borderRadius: 999, backgroundColor: i === nextIndex ? palette.action : palette.background }}>
                <Text style={{ color: i === nextIndex ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(11) }}>{time}</Text>
              </View>
            ))}
          </View>
        ) : null}
      </View>
      {onDirections ? (
        <Pressable onPress={onDirections} accessibilityRole="button" style={{ height: ui(30), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: palette.action, alignItems: "center", justifyContent: "center" }}>
          <Text style={{ color: palette.onAction, fontFamily: fonts.bodyMedium, fontSize: typography.tiny }}>{t("Directions")}</Text>
        </Pressable>
      ) : null}
    </View>
  );
};

/** Empty state: illustration, one line, one action. Failed loads use `failed`. */
export const EmptyState = ({ icon = "ob-cert", title, text, actionLabel, onAction, failed = false, band = false, style }) => {
  const { palette, radius, fonts, typography, art } = useTheme();
  return (
    <View style={[{ alignItems: "center", paddingVertical: ui(18), paddingHorizontal: ui(16), gap: ui(6), borderRadius: ui(22), backgroundColor: failed ? art.pale2 : palette.card, width: "100%" }, style]}>
      {failed ? (
        <Ionicons name="cloud-offline-outline" size={ui(34)} color={art.artDark} />
      ) : band ? (
        <View style={{ width: "100%", height: ui(110), borderRadius: ui(14), backgroundColor: art.pale2, alignItems: "center", justifyContent: "center", overflow: "hidden" }}>
          <Illo id={icon} width={ui(287)} />
        </View>
      ) : (
        <Illo id={icon} width={ui(120)} />
      )}
      <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(14), textAlign: "center", marginTop: ui(6) }}>{title}</Text>
      {text ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: typography.tiny, textAlign: "center", maxWidth: ui(260) }}>{text}</Text> : null}
      {actionLabel && onAction ? (
        <Pressable onPress={onAction} accessibilityRole="button" style={{ marginTop: ui(8), height: ui(40), paddingHorizontal: ui(18), borderRadius: 999, backgroundColor: failed ? palette.card : palette.primary, alignItems: "center", justifyContent: "center" }}>
          <Text style={{ color: failed ? palette.text : palette.onPrimary, fontFamily: fonts.bodyMedium, fontSize: typography.small }}>{actionLabel}</Text>
        </Pressable>
      ) : null}
    </View>
  );
};

export const SectionLabel = ({ children, style }) => {
  const { palette, fonts } = useTheme();
  return <Text style={[{ color: palette.faint, fontFamily: fonts.bodyMedium, fontSize: ui(12), letterSpacing: 0.6, textTransform: "uppercase", marginTop: ui(4) }, style]}>{children}</Text>;
};

const styles = StyleSheet.create({
  tile: { paddingTop: ui(12), paddingBottom: ui(10), paddingHorizontal: ui(6), alignItems: "center", justifyContent: "center" },
  row: { flexDirection: "row", alignItems: "center", gap: ui(12), paddingVertical: ui(10), paddingHorizontal: ui(14) },
});

/** Fund icon resolution (spec §fund tiles): admin iconId → code → name keywords → more. */
export const fundIconId = (fund) => {
  if (!fund) return "ob-more";
  if (fund.iconId && ILLO_BY_ID[fund.iconId]) return fund.iconId;
  const code = String(fund.code || "").toUpperCase();
  if (code === "TITHE") return "ob-coins";
  if (code === "OFFERING") return "ob-gift";
  if (code === "BUILDING") return "ob-church";
  if (code === "MISSIONS") return "ob-globe";
  const name = String(fund.name || "").toLowerCase();
  if (/camp|youth/.test(name)) return "ob-tent";
  if (/feed|food|meal/.test(name)) return "ob-bowl";
  if (/mission|outreach/.test(name)) return "ob-globe";
  if (/build|roof|sanctuary/.test(name)) return "ob-church";
  if (/kid|child/.test(name)) return "ob-child";
  if (/shirt|merch/.test(name)) return "ob-shirt";
  if (/thanks|gift|offering/.test(name)) return "ob-gift";
  if (/18a|certificate/.test(name)) return "ob-cert";
  if (/event|conference/.test(name)) return "ob-cal";
  if (/tithe/.test(name)) return "ob-coins";
  return "ob-more";
};

/* ---------- Flow primitives (Confirm / Pending / Success / lists), locked 2026-09-11 ---------- */

/** Drawn head (prototype .av): warm circle with hair; `dim` for people not coming. */
/* A person (founder 2026-10-19: 'remove them and use our avatars'): a small drawn person in the illustration style —
   head, hair and shoulders in a round frame, the set's colours and skin tones. `name` picks the same look for the same
   person every time, so a list of people is not one face repeated; `dim` is someone not here today. */
const AV_SKIN = ["#8A5A3B", "#6B4630", "#A9754F"];
const AV_GROUND = ["#EAE4D9", "#F2CC8F", "#EAE4D9"];
const AV_SHIRT = ["#E07A5F", "#3D405B", "#C25E45"];
const avPick = (name) => { let h = 0; for (const c of String(name || "")) h = (h * 31 + c.charCodeAt(0)) >>> 0; return h; };
export const Avatar = ({ size = ui(38), dim = false, name = "", style }) => {
  const h = avPick(name);
  const skin = dim ? "#B9BEC4" : AV_SKIN[h % 3];
  const ground = dim ? "#EEF0F2" : AV_GROUND[Math.floor(h / 3) % 3];
  const shirt = dim ? "#C9CDD2" : AV_SHIRT[Math.floor(h / 9) % 3];
  const hair = dim ? "#7C838B" : "#3D405B";
  const longHair = Math.floor(h / 27) % 2 === 1;
  return (
    <View style={[{ width: size, height: size, borderRadius: size / 2, borderWidth: 2, borderColor: "#FFFFFF", overflow: "hidden", backgroundColor: ground }, style]}>
      <Svg width="100%" height="100%" viewBox="0 0 38 38">
        <Circle cx="19" cy="19" r="19" fill={ground} />
        <Path d="M5 40c0-9 6-14 14-14s14 5 14 14z" fill={shirt} />
        {longHair ? <Path d="M10.6 24c-1.6-9 1-16.4 8.4-16.4s10 7.4 8.4 16.4z" fill={hair} /> : null}
        <Circle cx="19" cy="15.5" r="7" fill={skin} />
        <Path d="M11.8 14.5c0-8 14.4-8.8 14.4-.8-2.4-2.4-9-3.2-14.4.8z" fill={hair} />
      </Svg>
    </View>
  );
};

/** Round 38px button (prototype .circ). `dot` shows an unread mark. */
export const Circ = ({ icon, onPress, label, dot, style, size = 38, color, background }) => {
  const { palette, art } = useTheme();
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={label}
      onPress={onPress}
      hitSlop={ui(6)}
      style={({ pressed }) => [
        { width: size, height: size, borderRadius: size / 2, backgroundColor: background || palette.card, alignItems: "center", justifyContent: "center", opacity: pressed ? 0.7 : 1,
          shadowColor: "#101828", shadowOffset: { width: ui(0), height: ui(2) }, shadowOpacity: 0.1, shadowRadius: 10, elevation: 2 },
        style,
      ]}
    >
      <Ionicons name={icon} size={ui(17)} color={color || palette.text} />
      {dot ? <View style={{ position: "absolute", top: ui(6), right: ui(7), width: ui(7), height: ui(7), borderRadius: ui(4), backgroundColor: art.art, borderWidth: 1.5, borderColor: palette.card }} /> : null}
    </Pressable>
  );
};

/** Title bar (prototype .ttl): 38px slots left and right, title centred. */
/** Android system back / gesture runs `onBack` while `active`. Listeners registered last are asked first, so
    the screen or tool on top always wins over the tab bar's own handler and React Navigation's. */
export const useSystemBack = (active, onBack) => {
  const cb = React.useRef(onBack);
  cb.current = onBack;
  React.useEffect(() => {
    if (!active || Platform.OS !== "android" || typeof cb.current !== "function") return undefined;
    const sub = BackHandler.addEventListener("hardwareBackPress", () => {
      if (typeof cb.current !== "function") return false;
      cb.current();
      return true;
    });
    return () => sub.remove();
  }, [active]);
};

const backActionOf = (node, icons) =>
  React.isValidElement(node) && icons.includes(String(node.props?.icon || "")) && typeof node.props?.onPress === "function"
    ? node.props.onPress
    : null;

/** The lock's title row. The back circle stays the visible control; the platform's own back (Android button
    or gesture) drives the same action, so `onBack` is derived from the chevron on the left (or a close on the
    right) unless given explicitly. */
export const Ttl = ({ title, left = null, right = null, onBack, style }) => {
  const { palette, fonts } = useTheme();
  const systemBack = typeof onBack === "function" ? onBack : backActionOf(left, ["chevron-back"]) || backActionOf(right, ["close"]);
  useSystemBack(!!systemBack, systemBack);
  return (
    <View style={[{ flexDirection: "row", alignItems: "center", justifyContent: "space-between" }, style]}>
      <View style={{ width: ui(38) }}>{left}</View>
      <Text numberOfLines={1} style={{ flex: 1, textAlign: "center", color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(16) }}>{title}</Text>
      <View style={{ width: ui(38), alignItems: "flex-end" }}>{right}</View>
    </View>
  );
};

/** Illustration stage (prototype .big-obj.sm). `wait` draws the ring, `fail` greys the object. */
export const BigObj = ({ id = "il-give", wait = false, fail = false, height = 140, width = 150, style }) => {
  const { palette, art } = useTheme();
  return (
    <View style={[{ height, alignItems: "center", justifyContent: "center", borderRadius: ui(22), backgroundColor: fail ? "#FBE9E5" : "transparent" }, style]}>
      {wait ? <View style={{ position: "absolute", width: height + 10, height: height + 10, borderRadius: (height + 10) / 2, borderWidth: 5, borderColor: art.pale, borderTopColor: palette.primary }} /> : null}
      <View style={{ opacity: fail ? 0.55 : 1 }}>
        <Illo id={id} width={width} />
      </View>
    </View>
  );
};

/** Centred amount block (prototype .youre): small label, big number, one line under. */
export const Youre = ({ label, amount, sub, style }) => {
  const { palette, fonts } = useTheme();
  return (
    <View style={[{ alignItems: "center" }, style]}>
      {label ? <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>{label}</Text> : null}
      <Text adjustsFontSizeToFit numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(34), letterSpacing: -1, lineHeight: ui(38) }}>{amount}</Text>
      {sub ? <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{sub}</Text> : null}
    </View>
  );
};

/** Summary card (prototype .sum-rows). rows: [{ label, value, total }] */
export const SumRows = ({ rows = [], style }) => {
  const { palette, fonts } = useTheme();
  const shown = rows.filter(Boolean);
  return (
    <View style={[{ backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(6), paddingHorizontal: ui(14) }, style]}>
      {shown.map((r, i) => (
        <View key={`${r.label}-${i}`} style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: ui(12), paddingVertical: ui(8), borderTopWidth: i === 0 ? 0 : 1, borderTopColor: palette.border }}>
          <Text style={{ color: r.total ? palette.text : palette.muted, fontFamily: fonts.body, fontSize: ui(r.total ? 13 : 12) }}>{r.label}</Text>
          {typeof r.value === "string" || typeof r.value === "number" ? (
            <Text numberOfLines={1} style={{ flexShrink: 1, textAlign: "right", color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(r.total ? 15 : 12) }}>{r.value}</Text>
          ) : (
            r.value
          )}
        </View>
      ))}
    </View>
  );
};

/** A small card picture for a payment card (founder 2026-10-23, Other options redesign): Visa, Mastercard, any other
    card, or "new" (a dashed card with a plus). Drawn in the set's palette. */
export const CardArt = ({ kind = "card", width = ui(46) }) => {
  const h = (width * 31) / 46;
  if (kind === "new") {
    return (
      <Svg width={width} height={h} viewBox="0 0 46 31">
        <Rect x="1" y="1" width="44" height="29" rx="5" fill="#FBF0E6" stroke="#E07A5F" strokeWidth="1.4" strokeDasharray="3 2.5" />
        <Path d="M23 10v11M17.5 15.5h11" stroke="#C25E45" strokeWidth="2" strokeLinecap="round" />
      </Svg>
    );
  }
  return (
    <Svg width={width} height={h} viewBox="0 0 46 31">
      <Rect x="0.5" y="0.5" width="45" height="30" rx="5" fill="#3D405B" />
      <Rect x="6" y="9" width="9" height="7" rx="1.5" fill="#F2CC8F" />
      <Rect x="6" y="21" width="16" height="2.4" rx="1.2" fill="#5B5F7A" />
      {kind === "visa" ? <SvgText x="40" y="25" textAnchor="end" fontSize="8" fontWeight="700" fontStyle="italic" fill="#FBF0E6">VISA</SvgText> : null}
      {kind === "mastercard" ? (<><Circle cx="31" cy="21.5" r="5" fill="#E07A5F" /><Circle cx="37" cy="21.5" r="5" fill="#F2CC8F" fillOpacity="0.9" /></>) : null}
    </Svg>
  );
};
export const cardArtKind = (brand) => { const b = String(brand || "").toLowerCase(); return b.includes("visa") ? "visa" : b.includes("master") ? "mastercard" : "card"; };

/** A payment card to choose (Other options): the card picture, its name and a quiet line, ticked with a teal edge. */
export const PayCardRow = ({ art = "card", title, meta, selected = false, onPress, trailing, style }) => {
  const { palette, fonts } = useTheme();
  const right = trailing !== undefined ? trailing : <Ionicons name={selected ? "checkmark-circle" : "ellipse-outline"} size={ui(20)} color={selected ? palette.primary : palette.faint} />;
  return (
    <Pressable accessibilityRole="button" accessibilityState={{ selected }} onPress={onPress} disabled={!onPress}
      style={({ pressed }) => [{ flexDirection: "row", alignItems: "center", gap: ui(12), backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(12), paddingHorizontal: ui(14), borderWidth: 1.5, borderColor: selected ? palette.primary : "transparent", opacity: pressed ? 0.85 : 1 }, style]}>
      <CardArt kind={art} />
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{title}</Text>
        {meta ? <Text numberOfLines={1} style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(11.5) }}>{meta}</Text> : null}
      </View>
      {right}
    </Pressable>
  );
};

/** One row of choices in a pill (the giving tab's Once / Weekly / Monthly switch). */
export const SegRow = ({ options = [], value, onChange, style }) => {
  const { palette, fonts } = useTheme();
  return (
    <View accessibilityRole="tablist" style={[{ flexDirection: "row", backgroundColor: palette.card, borderRadius: 999, padding: ui(4) }, style]}>
      {options.map((o) => {
        const on = o.key === value;
        return (
          <Pressable key={o.key} accessibilityRole="tab" accessibilityState={{ selected: on }} onPress={() => onChange && onChange(o.key)}
            style={{ flex: 1, alignItems: "center", paddingVertical: ui(8), borderRadius: 999, backgroundColor: on ? palette.primary : "transparent" }}>
            <Text numberOfLines={1} style={{ color: on ? palette.onPrimary : palette.muted, fontFamily: on ? fonts.bodyMedium : fonts.body, fontSize: ui(12) }}>{o.label}</Text>
          </Pressable>
        );
      })}
    </View>
  );
};

/** Option row (prototype .opt / .opt.two): one or two label+value pairs, chevron when pressable. */
export const Opt = ({ items = [], onPress, trailing, style }) => {
  const { palette, fonts } = useTheme();
  const inner = (
    <View style={[{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: ui(24), backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(9), paddingHorizontal: ui(14) }, style]}>
      <View style={{ flex: 1, flexDirection: "row", gap: ui(24) }}>
        {items.map((it, i) => (
          <View key={`${it.label}-${i}`} style={{ minWidth: ui(0), flexShrink: 1 }}>
            <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>{it.label}</Text>
            <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12.5) }}>{it.value}</Text>
          </View>
        ))}
      </View>
      {trailing !== undefined ? trailing : onPress ? <Ionicons name="chevron-forward" size={ui(16)} color={palette.faint} /> : null}
    </View>
  );
  return onPress ? <Pressable accessibilityRole="button" onPress={onPress} style={({ pressed }) => ({ opacity: pressed ? 0.85 : 1 })}>{inner}</Pressable> : inner;
};

/** Toggle row (prototype .opt.tog). */
export const OptToggle = ({ title, text, value, onValueChange, disabled, style }) => {
  const { palette, fonts } = useTheme();
  return (
    <View style={[{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(9), paddingHorizontal: ui(14) }, style]}>
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{title}</Text>
        {text ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{text}</Text> : null}
      </View>
      <Switch value={!!value} onValueChange={onValueChange} disabled={disabled} trackColor={{ false: palette.border, true: palette.primary }} thumbColor="#FFFFFF" ios_backgroundColor={palette.border} />
    </View>
  );
};

/** Centred alternatives line (prototype .alt): actions joined by a dot. */
export const AltRow = ({ actions = [], style }) => {
  const { palette, fonts } = useTheme();
  const shown = actions.filter(Boolean);
  return (
    <View style={[{ flexDirection: "row", justifyContent: "center", alignItems: "center", gap: ui(8), paddingVertical: ui(4), flexWrap: "wrap" }, style]}>
      {/* each one a small pill, not a word between dots (founder 2026-10-21: text buttons become buttons) */}
      {shown.map((a, i) => (
        <Pressable key={`${a.label}-${i}`} accessibilityRole="button" onPress={a.onPress} hitSlop={ui(4)}
          style={({ pressed }) => ({ height: ui(30), paddingHorizontal: ui(12), borderRadius: 999, borderWidth: 1, borderColor: palette.border, alignItems: "center", justifyContent: "center", opacity: pressed ? 0.75 : 1 })}>
          <Text numberOfLines={1} style={{ color: a.danger ? palette.danger || "#C25E45" : a.muted ? palette.muted : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{a.label}</Text>
        </Pressable>
      ))}
    </View>
  );
};

/** Wide button (prototype .btn.wide): 54px teal-deep pill. tone "action" gives charcoal. */
export const WideButton = ({ label, onPress, disabled, icon, tone = "primary", loading = false, style }) => {
  const { palette, fonts } = useTheme();
  const bg = tone === "action" ? palette.action : tone === "ghost" ? palette.card : palette.primary;
  const fg = tone === "action" ? palette.onAction : tone === "ghost" ? palette.text : palette.onPrimary;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityState={{ disabled: !!disabled }}
      onPress={onPress}
      disabled={disabled || loading}
      style={({ pressed }) => [{ height: ui(54), borderRadius: 999, backgroundColor: bg, flexDirection: "row", alignItems: "center", justifyContent: "center", gap: ui(6), borderWidth: tone === "ghost" ? 1 : 0, borderColor: palette.border, opacity: disabled ? 0.45 : pressed ? 0.84 : 1 }, style]}
    >
      {icon ? <Ionicons name={icon} size={ui(16)} color={fg} /> : null}
      <Text style={{ color: fg, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>{loading ? "One moment…" : label}</Text>
    </Pressable>
  );
};

/** Small pill button (prototype .btn.sm): tone "primary" (teal-deep) | "action" (charcoal) | "ghost". */
export const SmallButton = ({ label, onPress, tone = "primary", icon, disabled, style }) => {
  const { palette, fonts } = useTheme();
  const bg = tone === "action" ? palette.action : tone === "ghost" ? "transparent" : palette.primary;
  const fg = tone === "action" ? palette.onAction : tone === "ghost" ? palette.text : palette.onPrimary;
  return (
    <Pressable
      accessibilityRole="button"
      onPress={onPress}
      disabled={disabled}
      style={({ pressed }) => [{ height: ui(30), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: bg, flexDirection: "row", alignItems: "center", justifyContent: "center", gap: ui(6), borderWidth: tone === "ghost" ? 1 : 0, borderColor: palette.border, opacity: disabled ? 0.45 : pressed ? 0.8 : 1 }, style]}
    >
      {icon ? <Ionicons name={icon} size={ui(13)} color={fg} /> : null}
      <Text numberOfLines={1} style={{ color: fg, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{label}</Text>
    </Pressable>
  );
};

/** Field card (prototype .field): faint label over the value; editable when onChangeText is given. */
export const Field = ({ label, value, onChangeText, placeholder, keyboardType, secureTextEntry, autoCapitalize, right, style, inputRef, onSubmitEditing, returnKeyType, textContentType, autoComplete, multiline = false, minHeight }) => {
  const { palette, fonts } = useTheme();
  return (
    <View style={[{ backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(14), gap: ui(3), flexDirection: "row", alignItems: "center" }, style]}>
      <View style={{ flex: 1, minWidth: ui(0), gap: ui(3) }}>
        <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>{label}</Text>
        {onChangeText ? (
          <TextInput
            ref={inputRef}
            value={value}
            onChangeText={onChangeText}
            placeholder={placeholder}
            placeholderTextColor={palette.faint}
            keyboardType={keyboardType}
            secureTextEntry={secureTextEntry}
            autoCapitalize={autoCapitalize}
            textContentType={textContentType}
            autoComplete={autoComplete}
            onSubmitEditing={onSubmitEditing}
            returnKeyType={returnKeyType}
            multiline={multiline}
            textAlignVertical={multiline ? "top" : undefined}
            style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13.5), padding: ui(0), margin: ui(0), lineHeight: multiline ? ui(19) : undefined, minHeight: multiline ? ui(minHeight || 96) : undefined }}
          />
        ) : (
          <Text numberOfLines={1} style={{ color: value ? palette.text : palette.faint, fontFamily: fonts.bodyMedium, fontSize: ui(13.5) }}>{value || placeholder}</Text>
        )}
      </View>
      {right || null}
    </View>
  );
};

/** Soft banner (prototype .push): pale art surface, icon, one line, a small action. */
export const Banner = ({ icon = "notifications-off-outline", title, text, actionLabel, onAction, style }) => {
  const { palette, fonts, art } = useTheme();
  return (
    <View style={[{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: art.pale2, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }, style]}>
      <Ionicons name={icon} size={ui(18)} color={art.artDark} />
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{title}</Text>
        {text ? <Text numberOfLines={2} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{text}</Text> : null}
      </View>
      {actionLabel && onAction ? <SmallButton label={actionLabel} onPress={onAction} /> : null}
    </View>
  );
};

/** Two-line list card row (prototype .tx > div / .plist > div): 40px illustration, bold line, faint line, trailing. */
export const TxRow = ({ icon = "ob-more", title, meta, trailing, onPress, children, style }) => {
  const { palette, fonts } = useTheme();
  const inner = (
    <View style={[{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(9), paddingHorizontal: ui(12) }, style]}>
      <Illo id={icon} width={ui(40)} />
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12.5) }}>{title}</Text>
        {meta ? <Text numberOfLines={1} style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>{meta}</Text> : null}
        {children}
      </View>
      {trailing !== undefined ? trailing : onPress ? <Ionicons name="chevron-forward" size={ui(16)} color={palette.faint} /> : null}
    </View>
  );
  return onPress ? <Pressable accessibilityRole="button" onPress={onPress} style={({ pressed }) => ({ opacity: pressed ? 0.85 : 1 })}>{inner}</Pressable> : inner;
};

/** Chip row (prototype .chiprow): single select, teal-deep when on. */
export const ChipRow = ({ options = [], value, onChange, style }) => {
  const { palette, fonts } = useTheme();
  return (
    <View style={[{ flexDirection: "row", gap: ui(6), flexWrap: "wrap" }, style]}>
      {options.map((o) => {
        const key = typeof o === "string" ? o : o.key;
        const label = typeof o === "string" ? o : o.label;
        const on = key === value;
        return (
          <Pressable key={key} accessibilityRole="button" accessibilityState={{ selected: on }} onPress={() => onChange && onChange(key)} style={({ pressed }) => ({ paddingVertical: ui(7), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: on ? palette.primary : palette.card, borderWidth: 1, borderColor: on ? palette.primary : palette.border, opacity: pressed ? 0.85 : 1 })}>
            <Text style={{ color: on ? palette.onPrimary : palette.text, fontFamily: on ? fonts.bodyMedium : fonts.body, fontSize: ui(12) }}>{label}</Text>
          </Pressable>
        );
      })}
    </View>
  );
};

/** Dark member card (prototype .mcard): charcoal, sunset disc, avatar row and two stats. */
export const MemberCard = ({ name, church, avatar, stats = [], footer, style }) => {
  const { palette, fonts, art } = useTheme();
  return (
    <View style={[{ backgroundColor: palette.action, borderRadius: ui(22), padding: ui(16), gap: ui(12), overflow: "hidden" }, style]}>
      <View style={{ position: "absolute", right: ui(-40), top: ui(-60), width: ui(180), height: ui(180), borderRadius: ui(90), backgroundColor: art.art, opacity: 0.25 }} />
      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(12) }}>
        {avatar}
        <View style={{ flex: 1, minWidth: ui(0) }}>
          <Text numberOfLines={1} style={{ color: palette.onAction, fontFamily: fonts.bodyMedium, fontSize: ui(15) }}>{name}</Text>
          {church ? <Text numberOfLines={1} style={{ color: palette.onAction, opacity: 0.65, fontFamily: fonts.body, fontSize: ui(12) }}>{church}</Text> : null}
        </View>
      </View>
      {stats.length ? (
        <View style={{ flexDirection: "row", gap: ui(10) }}>
          {stats.map((s, i) => (
            <View key={`${s.label}-${i}`} style={{ flex: 1 }}>
              <Text style={{ color: palette.onAction, opacity: 0.55, fontFamily: fonts.body, fontSize: ui(12), letterSpacing: 0.5, textTransform: "uppercase" }}>{s.label}</Text>
              <Text numberOfLines={1} style={{ color: palette.onAction, fontFamily: fonts.bodyMedium, fontSize: ui(12.5) }}>{s.value}</Text>
            </View>
          ))}
        </View>
      ) : null}
      {footer}
    </View>
  );
};
