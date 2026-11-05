// The card machine uses the member app's own kit (founder 2026-11-05: "ui/ux should be consistent with app and
// illustrations"). Everything here comes from ../src/components/ui and ../src/illustrations; only the keypad and the
// person row are local, built from the same theme.
import React from "react";
import { Pressable, Text, View } from "react-native";
import { useTheme } from "../../src/components/ui/theme";
import { ui } from "../../src/components/ui/scale";
import { Avatar } from "../../src/components/ui/sunset";

export {
  AltRow,
  Avatar,
  Banner,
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
        backgroundColor: palette.card,
        borderRadius: radius.md,
        borderWidth: selected ? 2 : 0,
        borderColor: palette.primary,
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

/** Number keys as app cards (radius 16, no border). `comma` adds the cents key. */
export function Keypad({ onKey, comma = true }) {
  const { palette, fonts } = useTheme();
  const rows = [
    ["1", "2", "3"],
    ["4", "5", "6"],
    ["7", "8", "9"],
    [comma ? "," : "", "0", "back"],
  ];
  return (
    <View style={{ gap: ui(8) }}>
      {rows.map((row, i) => (
        <View key={i} style={{ flexDirection: "row", gap: ui(8) }}>
          {row.map((k, j) =>
            k ? (
              <Pressable
                key={j}
                accessibilityRole="button"
                accessibilityLabel={k === "back" ? "Delete" : k}
                onPress={() => onKey(k)}
                style={({ pressed }) => ({
                  flex: 1,
                  height: ui(50),
                  borderRadius: ui(16),
                  backgroundColor: pressed ? palette.tealSoft : palette.card,
                  alignItems: "center",
                  justifyContent: "center",
                })}
              >
                <Text style={{ fontFamily: fonts.bodyMedium, fontSize: ui(20), color: palette.text }}>{k === "back" ? "⌫" : k}</Text>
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
