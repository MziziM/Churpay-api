import React from "react";
import { StyleSheet } from "react-native";
import { useTheme } from "./theme";
import { LiquidGlassSurface } from "./LiquidGlassSurface";

export const Card = ({ children, style, padding }) => {
  const { spacing, radius, scheme } = useTheme();
  const pad = padding ?? spacing.lg;

  return (
    <LiquidGlassSurface
      fallbackColor={scheme === "dark" ? "rgba(28,29,33,0.78)" : "rgba(255,255,255,0.72)"}
      tintColor={scheme === "dark" ? "rgba(24,25,29,0.62)" : "rgba(255,255,255,0.48)"}
      style={[
        styles.base,
        {
          borderRadius: radius.lg,
          borderWidth: StyleSheet.hairlineWidth,
          borderColor: scheme === "dark" ? "rgba(255,255,255,0.14)" : "rgba(255,255,255,0.82)",
          padding: pad,
          shadowColor: "#000000",
          shadowOffset: { width: 0, height: 8 },
          shadowOpacity: scheme === "dark" ? 0.2 : 0.07,
          shadowRadius: 20,
        },
        style,
      ]}
    >
      {children}
    </LiquidGlassSurface>
  );
};

const styles = StyleSheet.create({
  base: {},
});
