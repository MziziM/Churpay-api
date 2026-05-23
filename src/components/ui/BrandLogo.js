import React from "react";
import { Image } from "react-native";
import { SvgXml } from "react-native-svg";

import { Logo } from "../../../brand";
import { useTheme } from "./theme";

const lightLogoSource = require("../../../assets/churpay-logo.png");
const darkLogoSource = require("../../../assets/churpay-logo-light.png");

export function BrandMark({ size = 112, width, height, style, accessibilityLabel = "Churpay mark" }) {
  const w = Math.max(1, Math.round(Number(width) || Number(size) || 112));
  const h = Math.max(1, Math.round(typeof height === "number" ? height : w));
  const xml = typeof Logo?.markSvgXml === "string" && Logo.markSvgXml.trim() ? Logo.markSvgXml : "";

  if (Logo.markSource) {
    return (
      <Image
        source={Logo.markSource}
        style={[{ width: w, height: h }, style]}
        resizeMode="contain"
        accessible
        accessibilityRole="image"
        accessibilityLabel={accessibilityLabel}
      />
    );
  }

  if (xml) {
    return <SvgXml xml={xml} width={w} height={h} style={style} accessibilityLabel={accessibilityLabel} />;
  }

  return (
    <Image
      source={Logo.markSource}
      style={[{ width: w, height: h }, style]}
      resizeMode="contain"
      accessible
      accessibilityRole="image"
      accessibilityLabel={accessibilityLabel}
    />
  );
}

export function BrandLogo({
  width = 220,
  height,
  style,
  accessibilityLabel = "Churpay",
  preferSvg = false,
  resizeMode = "contain",
}) {
  const { scheme } = useTheme();
  const w = Math.max(1, Math.round(Number(width) || 220));
  const ratio = Number(Logo?.aspectRatio || 2) || 2;
  const h = Math.max(1, Math.round(typeof height === "number" ? height : w / ratio));
  const xml = typeof Logo?.svgXml === "string" && Logo.svgXml.trim() ? Logo.svgXml : "";
  const themedLogoSource = scheme === "dark" ? darkLogoSource : lightLogoSource;

  if (preferSvg && xml) {
    return <SvgXml xml={xml} width={w} height={h} style={style} accessibilityLabel={accessibilityLabel} />;
  }

  if (themedLogoSource || Logo.logoSource || Logo.pngSource) {
    return (
      <Image
        source={themedLogoSource || Logo.logoSource || Logo.pngSource}
        style={[{ width: w, height: h }, style]}
        resizeMode={resizeMode}
        accessible
        accessibilityRole="image"
        accessibilityLabel={accessibilityLabel}
      />
    );
  }

  if (xml) {
    return <SvgXml xml={xml} width={w} height={h} style={style} accessibilityLabel={accessibilityLabel} />;
  }

  return (
    <Image
      source={Logo.logoSource || Logo.pngSource}
      style={[{ width: w, height: h }, style]}
      resizeMode={resizeMode}
      accessible
      accessibilityRole="image"
      accessibilityLabel={accessibilityLabel}
    />
  );
}
