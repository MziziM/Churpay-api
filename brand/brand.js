// brand/brand.js - Unified Vessel design tokens for ChurPay web + app
export const Brand = {
  colors: {
    light: {
      background: "#FFFFFF",
      card: "#FFFFFF",
      elevated: "#FFFFFF",
      text: "#000000",
      muted: "rgba(0,0,0,0.56)",
      border: "rgba(0,0,0,0.08)",
      primary: "#09A895",
      accent: "#000000",
      focus: "rgba(9,168,149,0.12)",
      onPrimary: "#FFFFFF",
      success: "#09A895",
      danger: "#E5463A",
    },
    dark: {
      background: "#000000",
      card: "#000000",
      elevated: "#000000",
      text: "#FFFFFF",
      muted: "rgba(255,255,255,0.58)",
      border: "rgba(255,255,255,0.14)",
      primary: "#09A895",
      accent: "#FFFFFF",
      focus: "rgba(9,168,149,0.16)",
      onPrimary: "#FFFFFF",
      success: "#09A895",
      danger: "#E5463A",
    },
  },
  spacing: { xs: 4, sm: 8, md: 12, lg: 20, xl: 28, xxl: 36 },
  radius: { sm: 12, md: 16, lg: 20, pill: 999 },
  typography: { h1: 28, h2: 22, body: 16, small: 14 },
  fonts: {
    // Brand — Codec Pro family. Keys map to OS/2 weight class.
    // (Codec Pro's "Bold" is 500, "Heavy" is 700, "Fat" is 900 — see App.js.)
    display: "CodecPro_700Bold",       // headings
    displayWeight: "700",
    body: "CodecPro_400Regular",       // paragraphs
    bodyMedium: "CodecPro_500Medium",  // buttons / labels
    bodyStrong: "CodecPro_600SemiBold",// emphasis
    bodyHero: "CodecPro_900Black",     // hero amounts / wordmark moments
    bodyItalic: "CodecPro_400Italic",
    bodyWeight: "400",
  },
};
