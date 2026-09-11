import React from "react";
import { Pressable, Text, StyleSheet, View } from "react-native";
import { useTheme } from "./theme";
import { LiquidGlassSurface } from "./LiquidGlassSurface";

export const PrimaryButton = ({ label, onPress, variant = "solid", disabled, loading, style }) => {
  const { palette, spacing, radius, fonts, scheme } = useTheme();
  const isSolid = variant === "solid";
  const isSecondary = variant === "secondary";

  const backgroundColor = isSolid
    ? palette.primary
    : isSecondary
      ? scheme === "dark" ? "rgba(255,255,255,0.08)" : "rgba(255,255,255,0.66)"
      : scheme === "dark" ? "rgba(255,255,255,0.04)" : "rgba(255,255,255,0.42)";
  const borderColor = isSolid ? "rgba(255,255,255,0.28)" : scheme === "dark" ? "rgba(255,255,255,0.14)" : "rgba(255,255,255,0.82)";
  const textColor = isSolid ? palette.onPrimary : palette.text;

  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={label}
      accessibilityState={{ disabled: !!(disabled || loading), busy: !!loading }}
      disabled={disabled || loading}
      onPress={onPress}
      style={({ pressed }) => [
        styles.base,
        {
          borderColor,
          borderWidth: StyleSheet.hairlineWidth,
          height: 52,
          borderRadius: radius.pill,
          paddingHorizontal: spacing.xl,
          opacity: disabled || loading ? 0.6 : pressed ? 0.85 : 1,
          transform: [{ scale: pressed && !disabled && !loading ? 0.985 : 1 }],
        },
        style,
      ]}
    >
      <LiquidGlassSurface
        pointerEvents="none"
        fallbackColor={backgroundColor}
        tintColor={isSolid ? palette.primary : scheme === "dark" ? "rgba(30,31,35,0.66)" : "rgba(255,255,255,0.54)"}
        interactive
        style={[StyleSheet.absoluteFillObject, { borderRadius: radius.pill }]}
      />
      <View style={styles.labelWrap}>
        <Text
          style={{
            color: textColor,
            fontFamily: fonts.display,
            fontSize: 15,
            letterSpacing: -0.15,
          }}
        >
          {loading ? "Please wait..." : label}
        </Text>
      </View>
    </Pressable>
  );
};

const styles = StyleSheet.create({
  base: {
    alignItems: "center",
    justifyContent: "center",
    borderWidth: 1,
  },
  labelWrap: {
    alignItems: "center",
    justifyContent: "center",
  },
});
