// The card machine uses the member app's own kit (founder 2026-11-05: "ui/ux should be consistent with app and
// illustrations"). Everything here comes from ../src/components/ui and ../src/illustrations; only the keypad and the
// person row are local, built from the same theme.
import React from "react";
import { Pressable, Text, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { useTheme } from "../../src/components/ui/theme";
import { ui } from "../../src/components/ui/scale";
import { Avatar, Illo as KitIllo } from "../../src/components/ui/sunset";
import { C as NLC, F as NLF, s as nls } from "../../src/components/newlook/tokens";

export {
  AltRow,
  Avatar,
  BigObj,
  CardArt,
  Circ,
  EmptyState,
  Field,
  Illo,
  Row,
  SectionLabel,
  SmallButton,
  StatusWord,
  SumRows,
  Tile,
  Ttl,
  WideButton,
  Youre,
  Bricks,
  cardArtKind,
  fundIconId,
} from "../../src/components/ui/sunset";
export { ChurchHeader } from "../../src/components/ui/ChurchHeader";
export { IllustrationProvider } from "../../src/illustrations/palette";
export { useTheme, ui };

/**
 * The demo's note (card machine demo .c-ban): white with a hairline, a drawing in a small soft square, the title bold.
 * The title may wrap to two lines (a terminal's narrow screen cut "Money lands in <church>'s bank in 1–2 days").
 * `illo` is a Sunday-objects drawing; without one the Ionicons mark is used.
 */
export function Banner({ icon = "information-circle-outline", illo, title, text }) {
  return (
    <View style={{ flexDirection: "row", alignItems: "center", gap: nls(10), backgroundColor: NLC.white, borderWidth: 1, borderColor: NLC.line, borderRadius: nls(16), paddingVertical: nls(10), paddingHorizontal: nls(12) }}>
      <View style={{ width: nls(36), height: nls(36), borderRadius: nls(11), backgroundColor: NLC.soft, alignItems: "center", justifyContent: "center" }}>
        {illo ? <KitIllo id={illo} width={nls(26)} paper={NLC.soft} /> : <Ionicons name={icon} size={nls(18)} color={NLC.ink} />}
      </View>
      <View style={{ flex: 1, minWidth: 0 }}>
        <Text numberOfLines={2} style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(14.5) }}>{title}</Text>
        {text ? <Text numberOfLines={3} style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13) }}>{text}</Text> : null}
      </View>
    </View>
  );
}

/** The demo's card (.c-card): white, a hairline, radius 18; rows inside are flat with hairlines between. */
export function Card({ children, style }) {
  return <View style={[{ backgroundColor: NLC.white, borderWidth: 1, borderColor: NLC.line, borderRadius: nls(18), paddingHorizontal: nls(12), paddingVertical: nls(2) }, style]}>{children}</View>;
}

/**
 * The gift screen's search bar (founder 2026-11-12: "add search bar for usher to search names"): looks like the
 * Who-is-giving search field and opens it, so the usher starts typing a name straight away.
 */
export function SearchBar({ label, onPress }) {
  return (
    <Pressable
      accessibilityRole="search"
      accessibilityLabel={label}
      onPress={onPress}
      style={({ pressed }) => ({ alignSelf: "stretch", height: nls(56), flexDirection: "row", alignItems: "center", gap: nls(10), paddingHorizontal: nls(16), backgroundColor: NLC.white, borderWidth: 1, borderColor: pressed ? NLC.ink : NLC.line, borderRadius: nls(16) })}
    >
      <Ionicons name="search" size={nls(20)} color={NLC.ink} />
      <Text numberOfLines={1} style={{ flex: 1, color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(16) }}>{label}</Text>
    </Pressable>
  );
}

/** A fund's share (card machine demo .c-fund): a soft track with a teal bar. */
export function FundBar({ pct = 0 }) {
  const w = Math.max(0, Math.min(100, Number(pct) || 0));
  return (
    <View style={{ height: nls(8), borderRadius: 999, backgroundColor: NLC.soft, overflow: "hidden", marginTop: nls(6) }}>
      <View style={{ width: `${w}%`, height: "100%", borderRadius: 999, backgroundColor: NLC.teal }} />
    </View>
  );
}

/** A person: the app's drawn avatar, name, a faint line, and an optional small action. */
export function PersonRow({ name, meta, trailing, onPress, selected, big = false, flat = false, first = false }) {
  const { palette, fonts, typography, radius } = useTheme();
  const box = flat
    ? { paddingHorizontal: 0, borderTopWidth: first ? 0 : 1, borderTopColor: NLC.line }
    : {
        backgroundColor: selected ? palette.tealSoft : palette.card,
        borderRadius: ui(16),
        // new look (card machine demo QcqRevpay9BkddJLda5Epd, 2026-11-11): white with a hairline, teal once chosen
        borderWidth: 1,
        borderColor: selected ? palette.brand : palette.border,
      };
  const inner = (
    <View
      style={{
        flexDirection: "row",
        alignItems: "center",
        gap: ui(12),
        paddingVertical: big ? ui(14) : ui(10),
        paddingHorizontal: ui(14),
        ...box,
      }}
    >
      <Avatar name={name} size={big ? ui(46) : ui(40)} />
      <View style={{ flex: 1, minWidth: 0 }}>
        <Text numberOfLines={big ? 2 : 1} style={{ color: palette.text, fontFamily: big ? NLF.semibold : fonts.bodyMedium, fontSize: big ? nls(18) : typography.small }}>
          {name}
        </Text>
        {meta ? (
          <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: typography.tiny }}>
            {meta}
          </Text>
        ) : null}
      </View>
      {trailing || null}
    </View>
  );
  if (!onPress) return inner;
  return (
    <Pressable accessibilityRole="button" accessibilityLabel={name} onPress={onPress} style={({ pressed }) => ({ opacity: pressed ? 0.85 : 1 })}>
      {inner}
    </Pressable>
  );
}

/** Number keys as white keys with a hairline (radius 14). `comma` adds the cents key. */
export function Keypad({ onKey, comma = true, fill = false }) {
  const { palette, fonts } = useTheme();
  const rows = [
    ["1", "2", "3"],
    ["4", "5", "6"],
    ["7", "8", "9"],
    [comma ? "," : "", "0", "back"],
  ];
  return (
    // fill: the keys share the height the screen has left, so the keypad fills a POS machine or phone exactly
    // without running under the button (founder 2026-11-11: "bigger, to take up the space")
    <View style={fill ? { flex: 1, minHeight: 0, maxHeight: ui(4 * 74 + 3 * 8), gap: ui(8), justifyContent: "flex-end" } : { gap: ui(8) }}>
      {rows.map((row, i) => (
        <View key={i} style={fill ? { flex: 1, flexDirection: "row", gap: ui(8) } : { flexDirection: "row", gap: ui(8) }}>
          {row.map((k, j) =>
            k ? (
              <Pressable
                key={j}
                accessibilityRole="button"
                accessibilityLabel={k === "back" ? "Delete" : k}
                onPress={() => onKey(k)}
                style={({ pressed }) => ({
                  flex: 1,
                  ...(fill ? { minHeight: ui(30) } : { height: ui(58) }),
                  borderRadius: ui(14),
                  backgroundColor: pressed ? palette.tealSoft : palette.card,
                  // the demo's keys (.k-keys span): white with a hairline
                  borderWidth: 1,
                  borderColor: palette.border,
                  alignItems: "center",
                  justifyContent: "center",
                })}
              >
                <Text style={{ fontFamily: fonts.bodyMedium, fontSize: ui(24), color: palette.text }}>{k === "back" ? "⌫" : k}</Text>
              </Pressable>
            ) : (
              <View key={j} style={{ flex: 1 }} />
            )
          )}
        </View>
      ))}
    </View>
  );
}

/** Faint helper / error line in the app's type. */
export function Line({ children, tone = "muted", center = true }) {
  const { palette, fonts } = useTheme();
  if (!children) return null;
  const color = tone === "danger" ? palette.danger : tone === "faint" ? palette.faint : palette.muted;
  return <Text style={{ color, fontFamily: fonts.body, fontSize: ui(12), textAlign: center ? "center" : "left" }}>{children}</Text>;
}
