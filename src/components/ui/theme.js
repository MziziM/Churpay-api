import { useColorScheme } from "react-native";
import { Brand } from "../../../brand/brand";

export const useTheme = () => {
  const colorScheme = useColorScheme();
  const scheme = colorScheme === "dark" ? "dark" : "light";
  const palette = Brand.colors[scheme] || Brand.colors.light;
  const spacing = {
    ...Brand.spacing,
    lg: 16,
    xl: 20,
    xxl: 28,
  };
  const typography = {
    ...Brand.typography,
    h1: 26,
    h2: 17,
    body: 15,
    small: 13,
    tiny: 12,
    tab: 11,
  };
  const art = (Brand.art && Brand.art[scheme]) || (Brand.art && Brand.art.light) || {};
  return {
    palette,
    art,
    spacing,
    radius: Brand.radius,
    typography,
    fonts: Brand.fonts,
    scheme,
  };
};
