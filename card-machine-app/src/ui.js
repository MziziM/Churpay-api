// The card machine uses the member app's own kit (founder 2026-11-05: "ui/ux should be consistent with app and
// illustrations"). Everything here comes from ../src/components/ui and ../src/illustrations; only the keypad and the
// person row are local, built from the same theme.
import React from "react";
import { Pressable, Text, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { useTheme } from "../../src/components/ui/theme";
import { ui } from "../../src/components/ui/scale";
import { Avatar } from "../../src/components/ui/sunset";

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
 * The kit's Banner, same look, except the title may wrap to two lines. The kit cuts titles at one line, and on a
 * terminal's narrow screen "Money lands in <church>'s bank in 1–2 days" lost its end. The kit stays untouched (locked).
 */
export function Banner({ icon = "information-circle-outline", title, text }) {
  const { palette, fonts, art } = useTheme();
  return (
    <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: art.pale2, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
      <Ionicons name={icon} size={ui(18)} color={art.artDark} />
      <View style={{ flex: 1, minWidth: 0 }}>
        <Text numberOfLines={2} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{title}</Text>
        {text ? <Text numberOfLines={3} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{text}</Text> : null}
      </View>
    </View>
  );
}

/** A person: the app's drawn avatar, name, a faint line, and an optional small action. */
export function PersonRow({ name, meta, trailing, onPress, selected }) {
  const { palette, fonts, typography, radius } = useTheme();
  const inner = (
    <View
      style={{
        flexDirection: "row",
        alignItems: "center",
        gap: ui(12),
        paddingVertical: ui(10),
        paddingHorizontal: ui(14),
        backgroundColor: selected ? palette.tealSoft : palette.card,
        borderRadius: ui(16),
        // new look (card machine demo QcqRevpay9BkddJLda5Epd, 2026-11-11): white with a hairline, teal once chosen
        borderWidth: 1,
        borderColor: selected ? palette.brand : palette.border,
      }}
    >
      <Avatar name={name} size={ui(40)} />
      <View style={{ flex: 1, minWidth: 0 }}>
        <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.small }}>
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
    <View style={fill ? { flex: 1, minHeight: ui(4 * 38 + 3 * 8), maxHeight: ui(4 * 74 + 3 * 8), gap: ui(8), justifyContent: "flex-end" } : { gap: ui(8) }}>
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
                  ...(fill ? { minHeight: ui(38) } : { height: ui(58) }),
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
