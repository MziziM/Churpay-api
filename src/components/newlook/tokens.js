// The new look's tokens (founder 2026-11-11: build exactly as the app demos showed — scratchpad app3/, pastor/,
// adminapp/; their CSS is the source). Sizes are the demo's, drawn on a 393-point phone; s() turns them into
// this phone's points through the app's own ui() scale (so tablets keep their one wide column).
import { ui } from "../ui/scale";

export const C = {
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
  // dark screens in the demo (.k-s.dark)
  darkPaper: "#121514",
  darkCard: "#1D211F",
  darkLine: "#2B302E",
  darkMuted: "#AEB6B2",
};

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
