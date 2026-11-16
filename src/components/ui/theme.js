import { useColorScheme } from "react-native";
import { Brand } from "../../../brand/brand";
import { ui } from "./scale";
import { forcedSchemeNow } from "../newlook/tokens";

/** "light" or "dark": the phone's setting, unless a tablet mode holds the app light. */
export const useScheme = () => {
  const colorScheme = useColorScheme();
  return forcedSchemeNow() || (colorScheme === "dark" ? "dark" : "light");
};

export const useTheme = () => {
  const colorScheme = useColorScheme();
  // one answer for the whole app: the phone's setting, unless a tablet mode holds the app light (see tokens.js)
  const scheme = forcedSchemeNow() || (colorScheme === "dark" ? "dark" : "light");
  const palette = Brand.colors[scheme] || Brand.colors.light;
  const scaled = (obj) => Object.fromEntries(Object.entries(obj).map(([k, v]) => [k, typeof v === "number" ? ui(v) : v]));
  const spacing = scaled({
    ...Brand.spacing,
    lg: 16,
    xl: 20,
    xxl: 28,
  });
  const typography = scaled({
    ...Brand.typography,
    h1: 26,
    h2: 17,
    body: 15,
    small: 13,
    tiny: 12,
    tab: 11,
  });
  const radius = scaled(Brand.radius || {});
  const art = (Brand.art && Brand.art[scheme]) || (Brand.art && Brand.art.light) || {};
  return {
    palette,
    art,
    spacing,
    radius,
    typography,
    fonts: Brand.fonts,
    scheme,
  };
};
