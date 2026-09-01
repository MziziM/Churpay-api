import React from "react";
import { Platform, StyleSheet, View } from "react-native";
import { GlassView, isGlassEffectAPIAvailable } from "expo-glass-effect";

const canUseNativeLiquidGlass = () => {
  if (Platform.OS !== "ios") return false;
  try {
    return isGlassEffectAPIAvailable();
  } catch (_error) {
    return false;
  }
};

export const LiquidGlassSurface = ({
  children,
  style,
  fallbackColor = "rgba(255,255,255,0.86)",
  tintColor,
  glassEffectStyle = "regular",
  interactive = false,
  ...viewProps
}) => {
  if (!canUseNativeLiquidGlass()) {
    return (
      <View {...viewProps} style={[style, { backgroundColor: fallbackColor }]}>
        {children}
      </View>
    );
  }

  return (
    <GlassView
      {...viewProps}
      glassEffectStyle={glassEffectStyle}
      isInteractive={interactive}
      tintColor={tintColor}
      style={[style, styles.nativeGlass]}
    >
      {children}
    </GlassView>
  );
};

const styles = StyleSheet.create({
  nativeGlass: {
    backgroundColor: "transparent",
    overflow: "hidden",
  },
});
