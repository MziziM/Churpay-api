// The new look's tokens (founder 2026-11-11: build exactly as the app demos showed — scratchpad app3/, pastor/,
// adminapp/; their CSS is the source). Sizes are the demo's, drawn on a 393-point phone; s() turns them into
// this phone's points through the app's own ui() scale (so tablets keep their one wide column).
import { Appearance } from "react-native";
import { ui } from "../ui/scale";

// Dark mode (founder 2026-11-16: "can we fix dark mode on apps"): the new look had only light colours, so on a phone
// in dark mode the pages stayed light while the tab bar, pop-ups and drawings went dark. Now every name below has a
// light and a dark value and C hands back the one for the phone's setting, so a page, its cards and its words change
// together. A pair that is drawn inverted (ink button, white words) stays readable because both sides swap.
//   pure / night never change: words on a photo, on teal or on a card that is always dark.
//   slab is a card that is dark in both (the profile card); onInkMuted is the quiet word on an ink button.
const LIGHT = {
  paper: "#F4F5F3",
  white: "#FFFFFF",
  ink: "#121514",
  muted: "#5B6360",
  faint: "#8A918E",
  line: "#E1E4E1",
  soft: "#F0F2F0",
  teal: "#09A895",
  tealInk: "#067A6C",
  tealPale: "#E3F4F1",
  plate: "#9ED9CF",
  danger: "#B3261E",
  slab: "#121514",
  onInkMuted: "rgba(255,255,255,0.7)",
};
const DARK = {
  paper: "#121514",
  white: "#1D211F",
  ink: "#F4F5F3",
  muted: "#AEB6B2",
  faint: "#8A918E",
  line: "#2B302E",
  soft: "#262B29",
  teal: "#09A895",
  tealInk: "#5FD3C0",
  tealPale: "#1F3532",
  plate: "#9ED9CF",
  danger: "#F0A98C",
  slab: "#262B29",
  onInkMuted: "rgba(18,21,20,0.65)",
};
const FIXED = {
  pure: "#FFFFFF",
  night: "#121514",
  // dark screens in the demo (.k-s.dark)
  darkPaper: "#121514",
  darkCard: "#1D211F",
  darkLine: "#2B302E",
  darkMuted: "#AEB6B2",
};

// The door and kids tablets stay light whatever the tablet is set to (their screens were drawn light only).
let forcedScheme = null;
export const setForcedScheme = (value) => {
  forcedScheme = value === "light" || value === "dark" ? value : null;
};
export const forcedSchemeNow = () => forcedScheme;
export const currentScheme = () => forcedScheme || (Appearance.getColorScheme() === "dark" ? "dark" : "light");

export const C = { ...FIXED };
Object.keys(LIGHT).forEach((name) => {
  Object.defineProperty(C, name, { enumerable: true, get: () => (currentScheme() === "dark" ? DARK : LIGHT)[name] });
});
// always the light set, for a surface that must not change (a printed-style ticket, a QR code's backing)
export const CL = { ...LIGHT, ...FIXED };

// Figtree is loaded in App.js; the new look uses no other face.
export const F = {
  light: "Figtree_300Light",
  regular: "Figtree_400Regular",
  medium: "Figtree_500Medium",
  semibold: "Figtree_600SemiBold",
  bold: "Figtree_700Bold",
  // small caps labels: Figtree (founder 2026-11-11: "ibm font i dont think we need it at all")
  mono: "Figtree_500Medium",
  monoMedium: "Figtree_600SemiBold",
};

const DEMO_WIDTH = 393;
const UI_BASE = 368; // ui()'s reference phone
export const s = (n) => ui((n * UI_BASE) / DEMO_WIDTH);

export const R = { card: 18, home: 22, row: 16, pill: 999, tile: 14, input: 12 };
