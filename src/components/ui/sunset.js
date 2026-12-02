// Sunset component set — the member app's shared pieces. NEW LOOK 2026-11-11 (founder: "everything going forward should
// be like artifacts with churpay teal color"): every piece now matches the member app artifact's CSS (app3): white
// cards with hairlines, ink main buttons, teal chosen states, status as words, small caps labels.
// Tile, Row, StatusWord, Bricks, Chips, SundayCard, EmptyState, SectionLabel.
import React from "react";
import { BackHandler, Image, Platform, Pressable, Text, TextInput, View, StyleSheet, Switch } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import Svg, { Circle, Path, Rect, Text as SvgText } from "react-native-svg";
import { useTheme } from "./theme";
import { ui } from "./scale";
import { useI18n } from "../../lib/i18n";
import * as Illos from "../../illustrations";
import { C as NLC, F as NLF, s as nls } from "../newlook/tokens";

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
export const Illo = React.memo(({ id, width = ui(56), style, paper, ink }) => {
  const Comp = Illos[ILLO_BY_ID[id] || "ObMore"];
  if (!Comp) return null;
  return <Comp width={width} style={style} paper={paper} ink={ink} />;
});

/** Fund / shortcut tile (artifact .k-tile / .k-funds div). `tone`: "default" | "action" (ink) | "give" (teal edge). */
export const Tile = ({ label, hint, icon = "ob-more", tone = "default", selected = false, onPress, style, iconWidth = nls(42), disabled }) => {
  const isAction = tone === "action";
  const on = selected || tone === "give";
  const bg = isAction ? NLC.ink : on ? NLC.tealPale : NLC.white;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={label}
      accessibilityState={{ selected: on, disabled: !!disabled }}
      disabled={disabled}
      onPress={onPress}
      style={({ pressed }) => [
        styles.tile,
        { backgroundColor: bg, borderRadius: nls(14), borderWidth: on ? 2 : 1, borderColor: isAction ? NLC.ink : on ? NLC.teal : NLC.line, opacity: disabled ? 0.55 : pressed ? 0.85 : 1 },
        style,
      ]}
    >
      <Illo id={icon} width={iconWidth} paper={bg} ink={isAction ? NLC.white : undefined} />
      <Text numberOfLines={2} adjustsFontSizeToFit minimumFontScale={0.82} style={{ color: isAction ? NLC.white : NLC.ink, fontFamily: NLF.medium, fontSize: nls(12.5), lineHeight: nls(15), textAlign: "center", marginTop: nls(4) }}>
        {label}
      </Text>
      {hint ? (
        <Text numberOfLines={1} style={{ color: isAction ? NLC.onInkMuted : NLC.muted, fontFamily: NLF.regular, fontSize: nls(11), marginTop: nls(1) }}>
          {hint}
        </Text>
      ) : null}
    </Pressable>
  );
};

/** List row (artifact .k-row): a drawing in a soft square, title, quiet line, a word or a chevron at the end. */
// `flat` = a row inside a card (NL.Card): no box of its own, a hairline above unless it is the first
export const Row = ({ icon = "ob-more", image, title, meta, trailing, onPress, style, selected, flat = false, first = false }) => {
  const box = flat
    ? { paddingHorizontal: 0, borderTopWidth: first ? 0 : 1, borderTopColor: NLC.line }
    : { backgroundColor: selected ? NLC.tealPale : NLC.white, borderRadius: nls(16), borderWidth: selected ? 2 : 1, borderColor: selected ? NLC.teal : NLC.line };
  const inner = (
    <View style={[styles.row, box, style]}>
      {image ? (
        <Image source={{ uri: image }} style={{ width: nls(40), height: nls(40), borderRadius: nls(20), backgroundColor: NLC.soft }} resizeMode="cover" />
      ) : (
        <View style={{ width: nls(40), height: nls(40), borderRadius: nls(12), backgroundColor: NLC.soft, alignItems: "center", justifyContent: "center" }}>
          <Illo id={icon} width={nls(30)} paper={NLC.soft} />
        </View>
      )}
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text numberOfLines={1} style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(16) }}>{title}</Text>
        {meta ? <Text numberOfLines={1} style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13.5) }}>{meta}</Text> : null}
      </View>
      {trailing !== undefined ? trailing : onPress ? <Text style={{ fontSize: nls(18), color: NLC.faint }}>›</Text> : null}
    </View>
  );
  return onPress ? <Pressable onPress={onPress} accessibilityRole="button" style={({ pressed }) => ({ opacity: pressed ? 0.85 : 1 })}>{inner}</Pressable> : inner;
};

/** Status as a word (artifact .k-row em): grey when fine, ink and bold when someone must act. No marks, no colours.
    kind: ok | new | off | soft (fine) · wait | late (needs someone) */
export const StatusWord = ({ kind = "ok", children, size }) => {
  const need = kind === "wait" || kind === "late";
  const { t } = useI18n();
  return (
    <Text style={{ color: need ? NLC.ink : NLC.muted, fontFamily: need ? NLF.bold : NLF.medium, fontSize: size || nls(13.5) }}>
      {typeof children === "string" ? t(children) : children}
    </Text>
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

/** Progress as ten bricks: teal done, soft grey to go (no slant). */
export const Bricks = ({ pct = 0, count = 10, height = 8, style }) => {
  const full = Math.round(Math.max(0, Math.min(100, pct)) / 100 * count);
  return (
    <View style={[{ flexDirection: "row", gap: ui(4), height }, style]}>
      {Array.from({ length: count }).map((_, i) => (
        <View key={i} style={{ flex: 1, borderRadius: ui(3), backgroundColor: i < full ? NLC.teal : NLC.soft, borderWidth: i < full ? 0 : 1, borderColor: NLC.line }} />
      ))}
    </View>
  );
};

/** Chips (artifact .k-quick): the chosen one teal-pale with a teal edge. One selected, or many. */
export const Chips = ({ options, value, onChange, multi = false, style }) => {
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
            style={{ height: nls(34), justifyContent: "center", paddingHorizontal: nls(13), borderRadius: 999, backgroundColor: on ? NLC.tealPale : NLC.white, borderWidth: 1, borderColor: on ? NLC.teal : NLC.line }}
          >
            <Text style={{ color: on ? NLC.tealInk : NLC.ink, fontFamily: on ? NLF.semibold : NLF.regular, fontSize: nls(13) }}>{o.label}</Text>
          </Pressable>
        );
      })}
    </View>
  );
};

/** This Sunday (artifact row in a card): church, place, service times (the next one teal), Directions. */
export const SundayCard = ({ title, church, address, times = [], nextIndex = 0, onDirections, style }) => {
  const { t } = useI18n();
  return (
    <View style={[styles.row, { backgroundColor: NLC.white, borderRadius: nls(16), borderWidth: 1, borderColor: NLC.line }, style]}>
      <View style={{ width: nls(40), height: nls(40), borderRadius: nls(12), backgroundColor: NLC.soft, alignItems: "center", justifyContent: "center" }}>
        <Illo id="ob-church" width={nls(30)} paper={NLC.soft} />
      </View>
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(16) }}>{title || t("This Sunday")}</Text>
        {church ? <Text numberOfLines={2} style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13.5) }}>{[church, address].filter(Boolean).join(", ")}</Text> : null}
        {times.length ? (
          <View style={{ flexDirection: "row", gap: ui(5), marginTop: ui(6), flexWrap: "wrap" }}>
            {times.map((time, i) => (
              <View key={`${time}-${i}`} style={{ height: nls(30), justifyContent: "center", paddingHorizontal: nls(10), borderRadius: 999, borderWidth: 1, borderColor: i === nextIndex ? NLC.teal : NLC.line, backgroundColor: i === nextIndex ? NLC.tealPale : NLC.white }}>
                <Text style={{ color: i === nextIndex ? NLC.tealInk : NLC.ink, fontFamily: i === nextIndex ? NLF.semibold : NLF.regular, fontSize: nls(13) }}>{time}</Text>
              </View>
            ))}
          </View>
        ) : null}
      </View>
      {onDirections ? (
        <Pressable onPress={onDirections} accessibilityRole="button" style={{ height: nls(30), paddingHorizontal: nls(13), borderRadius: 999, borderWidth: 1, borderColor: NLC.line, backgroundColor: NLC.white, alignItems: "center", justifyContent: "center" }}>
          <Text style={{ color: NLC.ink, fontFamily: NLF.medium, fontSize: nls(13) }}>{t("Directions")}</Text>
        </Pressable>
      ) : null}
    </View>
  );
};

/** Empty state (artifact): one drawing, one sentence, one next step as an ink button. Failed loads use `failed`. */
export const EmptyState = ({ icon = "ob-cert", title, text, actionLabel, onAction, failed = false, band = false, style }) => {
  return (
    <View style={[{ alignItems: "center", paddingVertical: nls(22), paddingHorizontal: nls(16), gap: nls(6), borderRadius: nls(18), borderWidth: 1, borderColor: NLC.line, backgroundColor: NLC.white, width: "100%" }, style]}>
      <Illo id={failed ? "ob-cable" : icon} width={band ? nls(140) : nls(96)} />
      <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(17), textAlign: "center", marginTop: nls(4) }}>{title}</Text>
      {text ? <Text style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13.5), textAlign: "center", maxWidth: nls(280) }}>{text}</Text> : null}
      {actionLabel && onAction ? (
        <Pressable onPress={onAction} accessibilityRole="button" style={{ marginTop: nls(8), height: nls(40), paddingHorizontal: nls(18), borderRadius: 999, backgroundColor: NLC.ink, alignItems: "center", justifyContent: "center" }}>
          <Text style={{ color: NLC.white, fontFamily: NLF.semibold, fontSize: nls(14) }}>{actionLabel}</Text>
        </Pressable>
      ) : null}
    </View>
  );
};

export const SectionLabel = ({ children, style }) => {
  // artifact .k-lab: small caps (Figtree since 2026-11-11)
  return <Text style={[{ color: NLC.muted, fontFamily: NLF.mono, fontSize: nls(11), letterSpacing: nls(11) * 0.07, textTransform: "uppercase", marginTop: ui(4) }, style]}>{children}</Text>;
};

const styles = StyleSheet.create({
  tile: { paddingTop: nls(10), paddingBottom: nls(8), paddingHorizontal: nls(4), alignItems: "center", justifyContent: "center" },
  row: { flexDirection: "row", alignItems: "center", gap: nls(12), paddingVertical: nls(10), paddingHorizontal: nls(14) },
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
/** A person as their initials in a soft circle (artifact .k-av): the new look draws objects, never people. */
export const Avatar = ({ size = ui(38), dim = false, name = "", style }) => {
  const initials = (String(name || "").replace(/[^A-Za-z0-9 ]+/g, " ").trim().split(/\s+/).filter(Boolean).slice(0, 2).map((w) => w[0]).join("") || "•").toUpperCase();
  return (
    <View style={[{ width: size, height: size, borderRadius: size / 2, backgroundColor: dim ? NLC.soft : NLC.tealPale, alignItems: "center", justifyContent: "center" }, style]}>
      <Text style={{ color: dim ? NLC.faint : NLC.tealInk, fontFamily: NLF.monoMedium || NLF.mono, fontSize: Math.max(10, size * 0.34) }}>{initials}</Text>
    </View>
  );
};

/** Round 38px button (artifact .k-circ): white with a hairline. `dot` shows an unread mark. */
export const Circ = ({ icon, onPress, label, dot, style, size = 38, color, background }) => {
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={label}
      onPress={onPress}
      hitSlop={ui(6)}
      style={({ pressed }) => [
        { width: nls(size), height: nls(size), borderRadius: nls(size) / 2, backgroundColor: background || NLC.white, borderWidth: 1, borderColor: NLC.line, alignItems: "center", justifyContent: "center", opacity: pressed ? 0.7 : 1 },
        style,
      ]}
    >
      <Ionicons name={icon} size={nls(17)} color={color || NLC.ink} />
      {dot ? <View style={{ position: "absolute", top: ui(6), right: ui(7), width: ui(7), height: ui(7), borderRadius: ui(4), backgroundColor: NLC.teal, borderWidth: 1.5, borderColor: NLC.white }} /> : null}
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
// each page's drawing in its header card (artifact .k-ah), found from its English title
const TTL_ILLO = {
  "Church Life": "ob-church", Projects: "ob-roof", Notifications: "ob-bell", Alerts: "ob-bell", Notification: "ob-bell", Profile: "ob-profile",
  Transactions: "ob-statement", Confirm: "ob-statement", Give: "ob-coins", "Gift complete": "ob-heart", "Recurring plans": "ob-cal", "Monthly giving": "ob-cal",
  "My pledges": "ob-checklist", Pledges: "ob-checklist", Volunteer: "ob-badge", "What's on": "ob-tent", Events: "ob-tent", "Someone needs help": "ob-medical", Testimonies: "ob-mic",
  "Share a testimony": "ob-mic", "My serving": "ob-badge", Serving: "ob-badge", "My team": "ob-people", Household: "ob-house", "My family": "ob-house",
  "My Churpay pass": "ob-qr", "Checked in": "ob-phone", "Check in": "ob-phone", "Other options": "ob-machine", "Give to another church": "ob-globe",
  Funds: "ob-coins", "Find your church": "ob-church", "Share a giving link": "ob-qr", "QR codes": "ob-qr", "Safety and collectors": "ob-child",
  Purchase: "ob-checklist", "Ask to buy": "ob-checklist", "Reject cash": "ob-cash", "Verify email": "ob-mail", "Enter verification code": "ob-mail",
  "Delete account": "ob-profile", "Church profile": "ob-church", "Send apologies": "ob-cal", "Can't attend": "ob-cal", Prayer: "ob-pray",
  Children: "ob-child", Scan: "ob-qr", Language: "ob-ask", "Payment pending": "ob-coins", "Payment failed": "ob-coins", Calendar: "ob-cal",
};
export const Ttl = ({ title, left = null, right = null, onBack, illo, style }) => {
  const { t } = useI18n();
  const autoIllo = illo || TTL_ILLO[title] || Object.keys(TTL_ILLO).find((k) => t(k) === title && TTL_ILLO[k]) && TTL_ILLO[Object.keys(TTL_ILLO).find((k) => t(k) === title)];
  const systemBack = typeof onBack === "function" ? onBack : backActionOf(left, ["chevron-back"]) || backActionOf(right, ["close"]);
  useSystemBack(!!systemBack, systemBack);
  // new look: the page's header card (artifact .k-ah) — back on the left, the page's drawing, its name in bold
  return (
    <View style={[{ flexDirection: "row", alignItems: "center", gap: nls(12), backgroundColor: NLC.white, borderWidth: 1, borderColor: NLC.line, borderRadius: nls(18), paddingVertical: nls(10), paddingHorizontal: nls(12) }, style]}>
      {left}
      {autoIllo ? <Illo id={autoIllo} width={nls(40)} paper={NLC.white} /> : null}
      <Text numberOfLines={1} style={{ flex: 1, color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(21), letterSpacing: -nls(21) * 0.02 }}>{title}</Text>
      {right}
    </View>
  );
};

/** Illustration stage (artifact .k-c drawing). `wait` draws a teal ring, `fail` greys the object. */
export const BigObj = ({ id = "il-give", wait = false, fail = false, height = 140, width = 150, style }) => {
  return (
    <View style={[{ height, alignItems: "center", justifyContent: "center" }, style]}>
      {wait ? <View style={{ position: "absolute", width: height + 10, height: height + 10, borderRadius: (height + 10) / 2, borderWidth: 4, borderColor: NLC.tealPale, borderTopColor: NLC.teal }} /> : null}
      <View style={{ opacity: fail ? 0.5 : 1 }}>
        <Illo id={id} width={width} paper={NLC.paper} />
      </View>
    </View>
  );
};

/** Centred amount (artifact .k-c small + .k-amt): a small line, the big light number, one line under. */
export const Youre = ({ label, amount, sub, style }) => {
  return (
    <View style={[{ alignItems: "center" }, style]}>
      {label ? <Text style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13) }}>{label}</Text> : null}
      <Text adjustsFontSizeToFit numberOfLines={1} style={{ color: NLC.ink, fontFamily: NLF.light, fontSize: nls(56), letterSpacing: -nls(56) * 0.04, lineHeight: nls(60) }}>{amount}</Text>
      {sub ? <Text numberOfLines={1} style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13) }}>{sub}</Text> : null}
    </View>
  );
};

/** Summary card (artifact confirm card): each row is a bold label with its value under it, hairlines between. */
export const SumRows = ({ rows = [], style }) => {
  const shown = rows.filter(Boolean);
  return (
    <View style={[{ backgroundColor: NLC.white, borderWidth: 1, borderColor: NLC.line, borderRadius: nls(18), paddingVertical: nls(4), paddingHorizontal: nls(14) }, style]}>
      {shown.map((r, i) => (
        <View key={`${r.label}-${i}`} style={{ paddingVertical: nls(10), borderTopWidth: i === 0 ? 0 : 1, borderTopColor: NLC.line }}>
          <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(r.total ? 16 : 15) }}>{r.label}</Text>
          {typeof r.value === "string" || typeof r.value === "number" ? (
            <Text numberOfLines={2} style={{ color: r.total ? NLC.ink : NLC.muted, fontFamily: r.total ? NLF.medium : NLF.regular, fontSize: nls(r.total ? 15 : 13.5) }}>{r.value}</Text>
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
        <Rect x="1" y="1" width="44" height="29" rx="5" fill={NLC.white} stroke={NLC.ink} strokeWidth="1.4" strokeDasharray="3 2.5" />
        <Path d="M23 10v11M17.5 15.5h11" stroke="#09A895" strokeWidth="2" strokeLinecap="round" />
      </Svg>
    );
  }
  return (
    <Svg width={width} height={h} viewBox="0 0 46 31">
      <Rect x="0.5" y="0.5" width="45" height="30" rx="5" fill={NLC.slab} />
      <Rect x="6" y="9" width="9" height="7" rx="1.5" fill="#9ED9CF" />
      <Rect x="6" y="21" width="16" height="2.4" rx="1.2" fill="#5B6360" />
      {kind === "visa" ? <SvgText x="40" y="25" textAnchor="end" fontSize="8" fontWeight="700" fontStyle="italic" fill="#FFFFFF">VISA</SvgText> : null}
      {kind === "mastercard" ? (<><Circle cx="31" cy="21.5" r="5" fill="#9ED9CF" /><Circle cx="37" cy="21.5" r="5" fill="#FFFFFF" fillOpacity="0.9" /></>) : null}
    </Svg>
  );
};
export const cardArtKind = (brand) => { const b = String(brand || "").toLowerCase(); return b.includes("visa") ? "visa" : b.includes("master") ? "mastercard" : "card"; };

/** A payment card to choose (Other options): card picture, name, quiet line; the chosen one has a teal edge. */
export const PayCardRow = ({ art = "card", title, meta, selected = false, onPress, trailing, style }) => {
  const right = trailing !== undefined ? trailing : <Ionicons name={selected ? "checkmark-circle" : "ellipse-outline"} size={nls(20)} color={selected ? NLC.teal : NLC.faint} />;
  return (
    <Pressable accessibilityRole="button" accessibilityState={{ selected }} onPress={onPress} disabled={!onPress}
      style={({ pressed }) => [{ flexDirection: "row", alignItems: "center", gap: nls(12), backgroundColor: selected ? NLC.tealPale : NLC.white, borderRadius: nls(16), paddingVertical: nls(12), paddingHorizontal: nls(14), borderWidth: selected ? 2 : 1, borderColor: selected ? NLC.teal : NLC.line, opacity: pressed ? 0.85 : 1 }, style]}>
      <CardArt kind={art} />
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text numberOfLines={1} style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(15) }}>{title}</Text>
        {meta ? <Text numberOfLines={1} style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13) }}>{meta}</Text> : null}
      </View>
      {right}
    </Pressable>
  );
};

/** One row of choices in a pill (artifact .k-seg): the chosen part teal. */
export const SegRow = ({ options = [], value, onChange, style }) => {
  return (
    <View accessibilityRole="tablist" style={[{ flexDirection: "row", backgroundColor: NLC.white, borderWidth: 1, borderColor: NLC.line, borderRadius: 999, padding: nls(3) }, style]}>
      {options.map((o) => {
        const on = o.key === value;
        return (
          <Pressable key={o.key} accessibilityRole="tab" accessibilityState={{ selected: on }} onPress={() => onChange && onChange(o.key)}
            style={{ flex: 1, alignItems: "center", justifyContent: "center", height: nls(34), borderRadius: 999, backgroundColor: on ? NLC.tealPale : "transparent" }}>
            <Text numberOfLines={1} style={{ color: on ? NLC.tealInk : NLC.muted, fontFamily: on ? NLF.semibold : NLF.regular, fontSize: nls(13) }}>{o.label}</Text>
          </Pressable>
        );
      })}
    </View>
  );
};

/** Option row: one or two label + value pairs in a white card, a chevron when it opens something. */
export const Opt = ({ items = [], onPress, trailing, style }) => {
  const inner = (
    <View style={[{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: nls(20), backgroundColor: NLC.white, borderWidth: 1, borderColor: NLC.line, borderRadius: nls(16), paddingVertical: nls(10), paddingHorizontal: nls(14) }, style]}>
      <View style={{ flex: 1, flexDirection: "row", gap: nls(20) }}>
        {items.map((it, i) => (
          <View key={`${it.label}-${i}`} style={{ minWidth: ui(0), flexShrink: 1 }}>
            <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(15) }}>{it.label}</Text>
            <Text numberOfLines={1} style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13.5) }}>{it.value}</Text>
          </View>
        ))}
      </View>
      {trailing !== undefined ? trailing : onPress ? <Text style={{ fontSize: nls(18), color: NLC.faint }}>›</Text> : null}
    </View>
  );
  return onPress ? <Pressable accessibilityRole="button" onPress={onPress} style={({ pressed }) => ({ opacity: pressed ? 0.85 : 1 })}>{inner}</Pressable> : inner;
};

/** Toggle row: a title, a quiet line and a switch (teal when on). */
export const OptToggle = ({ title, text, value, onValueChange, disabled, style }) => {
  return (
    <View style={[{ flexDirection: "row", alignItems: "center", gap: nls(10), backgroundColor: NLC.white, borderWidth: 1, borderColor: NLC.line, borderRadius: nls(16), paddingVertical: nls(10), paddingHorizontal: nls(14) }, style]}>
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(15) }}>{title}</Text>
        {text ? <Text style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13.5) }}>{text}</Text> : null}
      </View>
      <Switch value={!!value} onValueChange={onValueChange} disabled={disabled} trackColor={{ false: NLC.line, true: NLC.teal }} thumbColor="#FFFFFF" ios_backgroundColor={NLC.line} />
    </View>
  );
};

/** Second ways, each a small white pill (artifact .k-twin .k-b). */
export const AltRow = ({ actions = [], style }) => {
  const shown = actions.filter(Boolean);
  return (
    <View style={[{ flexDirection: "row", justifyContent: "center", alignItems: "center", gap: nls(8), paddingVertical: nls(4), flexWrap: "wrap" }, style]}>
      {shown.map((a, i) => (
        <Pressable key={`${a.label}-${i}`} accessibilityRole="button" onPress={a.onPress} hitSlop={ui(4)}
          style={({ pressed }) => ({ height: nls(32), paddingHorizontal: nls(13), borderRadius: 999, borderWidth: 1, borderColor: NLC.line, backgroundColor: NLC.white, alignItems: "center", justifyContent: "center", opacity: pressed ? 0.75 : 1 })}>
          <Text numberOfLines={1} style={{ color: a.danger ? NLC.danger : a.muted ? NLC.muted : NLC.ink, fontFamily: NLF.medium, fontSize: nls(13) }}>{a.label}</Text>
        </Pressable>
      ))}
    </View>
  );
};

/** The big pill (artifact .k-cta, 52pt): ink for the one main action; "ghost" white with a hairline. */
export const WideButton = ({ label, onPress, disabled, icon, tone = "primary", loading = false, style }) => {
  const ghost = tone === "ghost";
  const bg = ghost ? NLC.white : NLC.ink;
  const fg = ghost ? NLC.ink : NLC.white;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityState={{ disabled: !!disabled }}
      onPress={onPress}
      disabled={disabled || loading}
      style={({ pressed }) => [{ height: nls(52), borderRadius: 999, backgroundColor: bg, flexDirection: "row", alignItems: "center", justifyContent: "center", gap: nls(6), borderWidth: ghost ? 1 : 0, borderColor: NLC.line, opacity: disabled ? 0.45 : pressed ? 0.84 : 1 }, style]}
    >
      {icon ? <Ionicons name={icon} size={nls(16)} color={fg} /> : null}
      <Text style={{ color: fg, fontFamily: NLF.semibold, fontSize: nls(15.5) }}>{loading ? "One moment…" : label}</Text>
    </Pressable>
  );
};

/** Small pill (artifact .k-b, 30pt): white with a hairline; "primary"/"action" is ink, for the thing to do now. */
export const SmallButton = ({ label, onPress, tone = "primary", icon, disabled, style }) => {
  const solid = tone === "action" || tone === "primary";
  const bg = solid ? NLC.ink : NLC.white;
  const fg = solid ? NLC.white : NLC.ink;
  return (
    <Pressable
      accessibilityRole="button"
      onPress={onPress}
      disabled={disabled}
      style={({ pressed }) => [{ height: nls(30), paddingHorizontal: nls(13), borderRadius: 999, backgroundColor: bg, flexDirection: "row", alignItems: "center", justifyContent: "center", gap: nls(6), borderWidth: 1, borderColor: solid ? NLC.ink : NLC.line, opacity: disabled ? 0.45 : pressed ? 0.8 : 1 }, style]}
    >
      {icon ? <Ionicons name={icon} size={nls(13)} color={fg} /> : null}
      <Text numberOfLines={1} style={{ color: fg, fontFamily: NLF.medium, fontSize: nls(13) }}>{label}</Text>
    </Pressable>
  );
};

/** Field (artifact form field): the label above, the value in a white box with a hairline; editable when onChangeText is given. */
export const Field = ({ label, value, onChangeText, placeholder, keyboardType, secureTextEntry, autoCapitalize, right, style, inputRef, onSubmitEditing, returnKeyType, textContentType, autoComplete, multiline = false, minHeight }) => {
  return (
    <View style={[{ gap: nls(6) }, style]}>
      {label ? <Text style={{ color: NLC.ink, fontFamily: NLF.medium, fontSize: nls(13.5) }}>{label}</Text> : null}
      <View style={{ flexDirection: "row", alignItems: multiline ? "flex-start" : "center", backgroundColor: NLC.white, borderWidth: 1, borderColor: NLC.line, borderRadius: nls(12), minHeight: nls(48), paddingHorizontal: nls(14), paddingVertical: multiline ? nls(12) : 0 }}>
        <View style={{ flex: 1, minWidth: ui(0), alignSelf: multiline ? undefined : "stretch", justifyContent: "center" }}>
          {onChangeText ? (
            <TextInput
              ref={inputRef}
              value={value}
              onChangeText={onChangeText}
              placeholder={placeholder}
              placeholderTextColor={NLC.faint}
              keyboardType={keyboardType}
              secureTextEntry={secureTextEntry}
              autoCapitalize={autoCapitalize}
              textContentType={textContentType}
              autoComplete={autoComplete}
              onSubmitEditing={onSubmitEditing}
              returnKeyType={returnKeyType}
              multiline={multiline}
              textAlignVertical={multiline ? "top" : undefined}
              style={{ flex: multiline ? undefined : 1, color: NLC.ink, fontFamily: NLF.regular, fontSize: nls(15), padding: ui(0), margin: ui(0), lineHeight: multiline ? nls(21) : undefined, minHeight: multiline ? ui(minHeight || 96) : undefined }}
            />
          ) : (
            <Text numberOfLines={1} style={{ color: value ? NLC.ink : NLC.faint, fontFamily: NLF.regular, fontSize: nls(15) }}>{value || placeholder}</Text>
          )}
        </View>
        {right || null}
      </View>
    </View>
  );
};

/** Soft note (artifact): soft grey, an ink mark, one line, a small action. */
export const Banner = ({ icon = "notifications-off-outline", title, text, actionLabel, onAction, style }) => {
  return (
    <View style={[{ flexDirection: "row", alignItems: "center", gap: nls(10), backgroundColor: NLC.soft, borderRadius: nls(14), paddingVertical: nls(11), paddingHorizontal: nls(13) }, style]}>
      <Ionicons name={icon} size={nls(18)} color={NLC.ink} />
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text numberOfLines={1} style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(14) }}>{title}</Text>
        {text ? <Text numberOfLines={2} style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13) }}>{text}</Text> : null}
      </View>
      {actionLabel && onAction ? <SmallButton label={actionLabel} tone="ghost" onPress={onAction} /> : null}
    </View>
  );
};

/** Two-line row in its own white card (artifact .k-row in .k-card). */
export const TxRow = ({ icon = "ob-more", title, meta, trailing, onPress, children, style }) => {
  const inner = (
    <View style={[{ flexDirection: "row", alignItems: "center", gap: nls(12), backgroundColor: NLC.white, borderWidth: 1, borderColor: NLC.line, borderRadius: nls(16), paddingVertical: nls(10), paddingHorizontal: nls(14) }, style]}>
      <View style={{ width: nls(40), height: nls(40), borderRadius: nls(12), backgroundColor: NLC.soft, alignItems: "center", justifyContent: "center" }}>
        <Illo id={icon} width={nls(30)} paper={NLC.soft} />
      </View>
      <View style={{ flex: 1, minWidth: ui(0) }}>
        <Text numberOfLines={1} style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(16) }}>{title}</Text>
        {meta ? <Text numberOfLines={1} style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13.5) }}>{meta}</Text> : null}
        {children}
      </View>
      {trailing !== undefined ? trailing : onPress ? <Text style={{ fontSize: nls(18), color: NLC.faint }}>›</Text> : null}
    </View>
  );
  return onPress ? <Pressable accessibilityRole="button" onPress={onPress} style={({ pressed }) => ({ opacity: pressed ? 0.85 : 1 })}>{inner}</Pressable> : inner;
};

/** Chip row (artifact .k-quick): single select, teal when chosen. */
export const ChipRow = ({ options = [], value, onChange, style }) => {
  return (
    <View style={[{ flexDirection: "row", gap: ui(6), flexWrap: "wrap" }, style]}>
      {options.map((o) => {
        const key = typeof o === "string" ? o : o.key;
        const label = typeof o === "string" ? o : o.label;
        const on = key === value;
        return (
          <Pressable key={key} accessibilityRole="button" accessibilityState={{ selected: on }} onPress={() => onChange && onChange(key)} style={({ pressed }) => ({ height: nls(34), justifyContent: "center", paddingHorizontal: nls(13), borderRadius: 999, backgroundColor: on ? NLC.tealPale : NLC.white, borderWidth: 1, borderColor: on ? NLC.teal : NLC.line, opacity: pressed ? 0.85 : 1 })}>
            <Text style={{ color: on ? NLC.tealInk : NLC.ink, fontFamily: on ? NLF.semibold : NLF.regular, fontSize: nls(13) }}>{label}</Text>
          </Pressable>
        );
      })}
    </View>
  );
};

/** Member card: an ink card with the person, their church and two facts (no warm disc). */
export const MemberCard = ({ name, church, avatar, stats = [], footer, style }) => {
  return (
    <View style={[{ backgroundColor: NLC.slab, borderRadius: nls(20), padding: nls(16), gap: nls(12), overflow: "hidden" }, style]}>
      <View style={{ flexDirection: "row", alignItems: "center", gap: nls(12) }}>
        {avatar}
        <View style={{ flex: 1, minWidth: ui(0) }}>
          <Text numberOfLines={1} style={{ color: NLC.pure, fontFamily: NLF.semibold, fontSize: nls(17) }}>{name}</Text>
          {church ? <Text numberOfLines={1} style={{ color: NLC.darkMuted, fontFamily: NLF.regular, fontSize: nls(13) }}>{church}</Text> : null}
        </View>
      </View>
      {stats.length ? (
        <View style={{ flexDirection: "row", gap: nls(10) }}>
          {stats.map((st, i) => (
            <View key={`${st.label}-${i}`} style={{ flex: 1 }}>
              <Text style={{ color: NLC.darkMuted, fontFamily: NLF.mono, fontSize: nls(11), letterSpacing: nls(11) * 0.07, textTransform: "uppercase" }}>{st.label}</Text>
              <Text numberOfLines={1} style={{ color: NLC.pure, fontFamily: NLF.medium, fontSize: nls(15) }}>{st.value}</Text>
            </View>
          ))}
        </View>
      ) : null}
      {footer}
    </View>
  );
};
