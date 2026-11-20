// Skeleton loading (founder 2026-11-20: "when apps and portals are loading pages please make sure they are using skeleton
// loading"). While a page fetches, it shows the shape of what is coming: a card with a picture square and two lines of
// text that breathe softly. No spinner and no "Loading…" line. The pulse stops when the phone asks for less motion.
import React, { useEffect, useRef, useState } from "react";
import { AccessibilityInfo, Animated, Easing, View } from "react-native";
import { useTheme } from "./theme";
import { ui } from "./scale";
import { tr as t, useI18n } from "../../lib/i18n";

const usePulse = () => {
  const value = useRef(new Animated.Value(1)).current;
  const [still, setStill] = useState(false);
  useEffect(() => {
    let alive = true;
    AccessibilityInfo.isReduceMotionEnabled?.().then((on) => { if (alive) setStill(Boolean(on)); }).catch(() => {});
    const sub = AccessibilityInfo.addEventListener?.("reduceMotionChanged", (on) => setStill(Boolean(on)));
    return () => { alive = false; sub?.remove?.(); };
  }, []);
  useEffect(() => {
    if (still) { value.setValue(1); return undefined; }
    const loop = Animated.loop(
      Animated.sequence([
        Animated.timing(value, { toValue: 0.45, duration: 700, easing: Easing.inOut(Easing.quad), useNativeDriver: true }),
        Animated.timing(value, { toValue: 1, duration: 700, easing: Easing.inOut(Easing.quad), useNativeDriver: true }),
      ])
    );
    loop.start();
    return () => loop.stop();
  }, [still, value]);
  return value;
};

// the bar's colour: the hairline colour of the theme, so it reads on white cards and on dark ones
const barColor = (palette) => palette.border || "rgba(120,130,126,0.22)";

/** One bar, for a single figure or line that is still coming. */
export const SkeletonBar = ({ width = "60%", height = 12, radius = 6, style }) => {
  const { palette } = useTheme();
  const pulse = usePulse();
  return <Animated.View style={[{ width, height: ui(height), borderRadius: ui(radius), backgroundColor: barColor(palette), opacity: pulse }, style]} />;
};

const WIDTHS = [["62%", "38%"], ["48%", "70%"], ["56%", "44%"], ["68%", "52%"]];

/** Cards in the shape of a list: a picture square and two lines each. `count` is how many are expected. */
export const SkeletonCards = ({ count = 3, style }) => {
  const { palette, spacing } = useTheme();
  const pulse = usePulse();
  useI18n();
  const bar = barColor(palette);
  return (
    <View accessible accessibilityRole="progressbar" accessibilityLabel={t("Loading…")} accessibilityState={{ busy: true }} style={[{ gap: spacing.sm }, style]}>
      {Array.from({ length: count }).map((_, index) => {
        const [first, second] = WIDTHS[index % WIDTHS.length];
        return (
          <View
            key={index}
            style={{
              minHeight: ui(76),
              borderRadius: ui(18),
              borderWidth: 1,
              borderColor: palette.border,
              backgroundColor: palette.card,
              paddingHorizontal: ui(14),
              paddingVertical: ui(14),
              flexDirection: "row",
              alignItems: "center",
              gap: ui(12),
            }}
          >
            <Animated.View style={{ width: ui(44), height: ui(44), borderRadius: ui(12), backgroundColor: bar, opacity: pulse }} />
            <View style={{ flex: 1, gap: ui(9) }}>
              <Animated.View style={{ width: first, height: ui(13), borderRadius: ui(6), backgroundColor: bar, opacity: pulse }} />
              <Animated.View style={{ width: second, height: ui(10), borderRadius: ui(5), backgroundColor: bar, opacity: pulse }} />
            </View>
          </View>
        );
      })}
    </View>
  );
};

export default SkeletonCards;
