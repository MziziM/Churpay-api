import React from "react";
import { Image, View, StyleSheet, useWindowDimensions } from "react-native";

import { useTheme } from "./theme";

const HEADER_LOGO_RATIO = 300 / 62;
const lightHeaderLogoSource = require("../../../assets/churpay-brandheader-4x.png");
const darkHeaderLogoSource = require("../../../assets/churpay-brandheader-light-4x.png");

const isDarkSurface = (color) => {
  const value = String(color || "").trim();
  const hex = value.match(/^#?([0-9a-f]{6})$/i)?.[1];
  if (!hex) return false;
  const r = parseInt(hex.slice(0, 2), 16);
  const g = parseInt(hex.slice(2, 4), 16);
  const b = parseInt(hex.slice(4, 6), 16);
  return (r * 299 + g * 587 + b * 114) / 1000 < 140;
};

export const BrandHeader = ({ compact, hero = false, auth = false, showLogo = false, surfaceColor }) => {
  const { width: viewportWidth } = useWindowDimensions();
  const { spacing, scheme, palette } = useTheme();

  if (!showLogo) return null;
  const isCompact = typeof compact === "boolean" ? compact : viewportWidth < 420;
  const authLogoWidth = Math.min(300, viewportWidth - 24);
  const logoWidth = hero
      ? Math.min(356, Math.max(252, viewportWidth * 0.58))
      : isCompact
        ? 248
        : 292;
  const useDarkLogo =
    surfaceColor != null
      ? isDarkSurface(surfaceColor)
      : scheme === "dark" || isDarkSurface(palette.background);
  const logoSource = useDarkLogo ? darkHeaderLogoSource : lightHeaderLogoSource;

  if (auth) {
    return (
      <View style={[styles.wrap, styles.authWrap]}>
        <View style={[styles.lockup, styles.authLockup, { gap: Math.max(12, spacing.md) }]}>
          <Image
            source={logoSource}
            style={{ width: authLogoWidth, height: Math.round(authLogoWidth / HEADER_LOGO_RATIO) }}
            resizeMode="contain"
            accessible
            accessibilityRole="image"
            accessibilityLabel="ChurPay"
          />
        </View>
      </View>
    );
  }

  return (
    <View style={[styles.wrap, hero && styles.heroWrap]}>
      <View style={[styles.lockup, { gap: hero ? spacing.sm : spacing.md }]}>
        <Image
          source={logoSource}
          style={{ width: logoWidth, height: Math.round(logoWidth / HEADER_LOGO_RATIO) }}
          resizeMode="contain"
          accessible
          accessibilityRole="image"
          accessibilityLabel="ChurPay"
        />
      </View>
    </View>
  );
};

const styles = StyleSheet.create({
  wrap: {
    alignItems: "center",
    justifyContent: "center",
    paddingVertical: 10,
  },
  heroWrap: {
    paddingVertical: 6,
  },
  authWrap: {
    alignItems: "center",
    justifyContent: "center",
    paddingTop: 4,
    paddingBottom: 14,
  },
  lockup: {
    alignItems: "center",
    justifyContent: "center",
  },
  authLockup: {
    alignItems: "center",
    justifyContent: "center",
  },
});
