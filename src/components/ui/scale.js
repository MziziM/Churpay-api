// UI scale (2026-09-11): the member app is a copy of the locked prototype, which was drawn on a
// 368-point screen. Every size in the rebuilt screens goes through ui() so wider phones show the
// same proportions instead of the same points.
import { Dimensions } from "react-native";

export const UI_BASE_WIDTH = 368;
export const uiScale = () => {
  const width = Number(Dimensions.get("window").width) || UI_BASE_WIDTH;
  return Math.min(1.25, Math.max(1, width / UI_BASE_WIDTH));
};
export const ui = (n) => (typeof n === "number" ? Math.round(n * uiScale() * 2) / 2 : n);
