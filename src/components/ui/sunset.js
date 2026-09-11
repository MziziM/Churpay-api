// Sunset component set — the member app's shared pieces (locked 2026-09-11).
// Tile, Row, StatusWord, Bricks, Chips, SundayCard, EmptyState, SectionLabel.
import React from "react";
import { Pressable, Text, View, StyleSheet } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { useTheme } from "./theme";
import * as Illos from "../../illustrations";

const ILLO_BY_ID = {
  "il-hero": "IlHero", "il-sunday": "IlSunday", "il-usher": "IlUsher", "il-camper": "IlCamper", "il-builder": "IlBuilder", "il-give": "IlGive",
  "ob-coins": "ObCoins", "ob-gift": "ObGift", "ob-church": "ObChurch", "ob-globe": "ObGlobe", "ob-cal": "ObCal", "ob-people": "ObPeople",
  "ob-qr": "ObQr", "ob-more": "ObMore", "ob-tent": "ObTent", "ob-roof": "ObRoof", "ob-shirt": "ObShirt", "ob-bowl": "ObBowl", "ob-cert": "ObCert",
};

/** Draws one illustration by symbol id, in the church's palette. */
export const Illo = ({ id, width = 56, style }) => {
  const Comp = Illos[ILLO_BY_ID[id] || "ObMore"];
  if (!Comp) return null;
  return <Comp width={width} style={style} />;
};

/** Fund / shortcut tile. `tone`: "default" | "action" (charcoal) | "give" (teal ring). */
export const Tile = ({ label, hint, icon = "ob-more", tone = "default", selected = false, onPress, style, iconWidth = 56, disabled }) => {
  const { palette, radius, fonts, typography } = useTheme();
  const isAction = tone === "action";
  const ring = selected || tone === "give";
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
          borderRadius: radius.lg,
          borderWidth: ring ? 2 : 0,
          borderColor: ring ? palette.primary : "transparent",
          opacity: disabled ? 0.55 : pressed ? 0.85 : 1,
        },
        style,
      ]}
    >
      <Illo id={icon} width={iconWidth} />
      <Text numberOfLines={1} style={{ color: isAction ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.tiny, marginTop: 6 }}>
        {label}
      </Text>
      {hint ? (
        <Text numberOfLines={1} style={{ color: isAction ? "rgba(255,255,255,0.7)" : palette.faint, fontFamily: fonts.body, fontSize: 10.5, marginTop: 1 }}>
          {hint}
        </Text>
      ) : null}
    </Pressable>
  );
};

/** List row: illustration, title, meta, trailing status word or chevron. */
export const Row = ({ icon = "ob-more", title, meta, trailing, onPress, style, selected }) => {
  const { palette, radius, fonts, typography } = useTheme();
  const inner = (
    <View style={[styles.row, { backgroundColor: palette.card, borderRadius: radius.md, borderWidth: selected ? 2 : 0, borderColor: palette.primary }, style]}>
      <Illo id={icon} width={40} />
      <View style={{ flex: 1, minWidth: 0 }}>
        <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.small }}>{title}</Text>
        {meta ? <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: typography.tiny }}>{meta}</Text> : null}
      </View>
      {trailing !== undefined ? trailing : onPress ? <Ionicons name="chevron-forward" size={18} color={palette.faint} /> : null}
    </View>
  );
  return onPress ? <Pressable onPress={onPress} accessibilityRole="button" style={({ pressed }) => ({ opacity: pressed ? 0.85 : 1 })}>{inner}</Pressable> : inner;
};

/** A mark and a word instead of an uppercase pill. kind: ok | wait | late | new | off */
export const StatusWord = ({ kind = "ok", children, size }) => {
  const { palette, fonts, typography, art } = useTheme();
  const map = {
    ok: { icon: "checkmark-circle", color: palette.primary },
    wait: { icon: "time-outline", color: art.artDark },
    late: { icon: "alert-circle", color: art.artDark },
    new: { icon: "sparkles", color: palette.primary },
    off: { icon: "ellipse-outline", color: palette.faint },
  };
  const m = map[kind] || map.ok;
  return (
    <View style={{ flexDirection: "row", alignItems: "center", gap: 4 }}>
      <Ionicons name={m.icon} size={14} color={m.color} />
      <Text style={{ color: m.color, fontFamily: fonts.bodyMedium, fontSize: size || typography.tiny }}>{children}</Text>
    </View>
  );
};

export const statusWordFor = (status) => {
  const s = String(status || "").toUpperCase();
  if (["PAID", "CONFIRMED", "COMPLETED", "SUCCESS", "SUCCESSFUL", "CLEARED", "SETTLED"].includes(s)) return { kind: "ok", word: "Received" };
  if (["RECORDED", "VERIFIED"].includes(s)) return { kind: "ok", word: "Counted" };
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
    <View style={[{ flexDirection: "row", gap: 3, height }, style]}>
      {Array.from({ length: count }).map((_, i) => (
        <View
          key={i}
          style={{
            flex: 1,
            borderRadius: 3,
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
    <View style={[{ flexDirection: "row", flexWrap: "wrap", gap: 6 }, style]}>
      {options.map((o) => {
        const on = isOn(o.key);
        return (
          <Pressable
            key={o.key}
            accessibilityRole="button"
            accessibilityState={{ selected: on }}
            onPress={() => onChange(multi ? (on ? (value || []).filter((k) => k !== o.key) : [...(value || []), o.key]) : o.key)}
            style={{ paddingHorizontal: 12, paddingVertical: 8, borderRadius: radius.pill, backgroundColor: on ? palette.action : palette.card, borderWidth: on ? 0 : 1, borderColor: palette.border }}
          >
            <Text style={{ color: on ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.tiny }}>{o.label}</Text>
          </Pressable>
        );
      })}
    </View>
  );
};

/** This Sunday: church, address, service pills, Directions. */
export const SundayCard = ({ church, address, times = [], nextIndex = 0, onDirections, style }) => {
  const { palette, radius, fonts, typography } = useTheme();
  return (
    <View style={[styles.row, { backgroundColor: palette.card, borderRadius: radius.md }, style]}>
      <Illo id="ob-church" width={44} />
      <View style={{ flex: 1, minWidth: 0 }}>
        <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.small }}>This Sunday</Text>
        {church ? <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: typography.tiny }}>{[church, address].filter(Boolean).join(", ")}</Text> : null}
        {times.length ? (
          <View style={{ flexDirection: "row", gap: 5, marginTop: 6, flexWrap: "wrap" }}>
            {times.map((t, i) => (
              <View key={`${t}-${i}`} style={{ paddingHorizontal: 8, paddingVertical: 4, borderRadius: 999, backgroundColor: i === nextIndex ? palette.action : palette.background }}>
                <Text style={{ color: i === nextIndex ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: 11 }}>{t}</Text>
              </View>
            ))}
          </View>
        ) : null}
      </View>
      {onDirections ? (
        <Pressable onPress={onDirections} accessibilityRole="button" style={{ height: 30, paddingHorizontal: 12, borderRadius: 999, backgroundColor: palette.action, alignItems: "center", justifyContent: "center" }}>
          <Text style={{ color: palette.onAction, fontFamily: fonts.bodyMedium, fontSize: typography.tiny }}>Directions</Text>
        </Pressable>
      ) : null}
    </View>
  );
};

/** Empty state: illustration, one line, one action. Failed loads use `failed`. */
export const EmptyState = ({ icon = "ob-cert", title, text, actionLabel, onAction, failed = false, style }) => {
  const { palette, radius, fonts, typography, art } = useTheme();
  return (
    <View style={[{ alignItems: "center", padding: 16, gap: 6, borderRadius: radius.lg, backgroundColor: failed ? art.pale2 : "transparent" }, style]}>
      {failed ? <Ionicons name="cloud-offline-outline" size={34} color={art.artDark} /> : <Illo id={icon} width={96} />}
      <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.body, textAlign: "center" }}>{title}</Text>
      {text ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: typography.tiny, textAlign: "center", maxWidth: 260 }}>{text}</Text> : null}
      {actionLabel && onAction ? (
        <Pressable onPress={onAction} accessibilityRole="button" style={{ marginTop: 8, height: 40, paddingHorizontal: 18, borderRadius: 999, backgroundColor: failed ? palette.card : palette.primary, alignItems: "center", justifyContent: "center" }}>
          <Text style={{ color: failed ? palette.text : palette.onPrimary, fontFamily: fonts.bodyMedium, fontSize: typography.small }}>{actionLabel}</Text>
        </Pressable>
      ) : null}
    </View>
  );
};

export const SectionLabel = ({ children, style }) => {
  const { palette, fonts } = useTheme();
  return <Text style={[{ color: palette.faint, fontFamily: fonts.bodyMedium, fontSize: 12, letterSpacing: 0.6, textTransform: "uppercase", marginTop: 4 }, style]}>{children}</Text>;
};

const styles = StyleSheet.create({
  tile: { padding: 12, paddingBottom: 10, alignItems: "center", justifyContent: "center", minHeight: 108 },
  row: { flexDirection: "row", alignItems: "center", gap: 12, paddingVertical: 10, paddingHorizontal: 14 },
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
  if (/kid|child/.test(name)) return "ob-people";
  if (/shirt|merch/.test(name)) return "ob-shirt";
  if (/thanks|gift|offering/.test(name)) return "ob-gift";
  if (/18a|certificate/.test(name)) return "ob-cert";
  if (/event|conference/.test(name)) return "ob-cal";
  if (/tithe/.test(name)) return "ob-coins";
  return "ob-more";
};
