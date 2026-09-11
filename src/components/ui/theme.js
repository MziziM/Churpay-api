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
    h1: 22,
    h2: 16,
    body: 16,
    small: 14,
  };
  return {
    palette,
    spacing,
    radius: Brand.radius,
    typography,
    fonts: Brand.fonts,
    scheme,
  };
};
