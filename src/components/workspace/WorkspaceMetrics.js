import React from "react";
import { View, Text, Pressable, useWindowDimensions } from "react-native";
import Svg, { G, Rect, Text as SvgText } from "react-native-svg";
import { useTheme } from "../ui/theme";
import { Illo } from "../ui/sunset";

const TEAL = "#09A895";

export function LastSundayTrio({ attendance = 0, attendanceDelta = 0, visitors = 0, newConverts = 0, newConvertsAvailable = false, onPressNewConverts }) {
  const { fonts, palette } = useTheme();
  const delta = Number(attendanceDelta || 0);
  const tile = { flex: 1, minHeight: 112, borderRadius: 18, padding: 12, justifyContent: "space-between", backgroundColor: palette.card };
  const label = { fontFamily: fonts.body, fontSize: 11.5, color: palette.muted };
  return (
    <View style={{ flexDirection: "row", gap: 8 }}>
      <View style={tile}>
        <Illo id="ob-people" width={38} />
        <Text style={{ color: palette.text, fontFamily: fonts.display, fontSize: 22 }}>{Number(attendance || 0)}</Text>
        <Text style={label}>Attended <Text style={{ color: palette.primary, fontFamily: fonts.bodyMedium }}>{delta >= 0 ? "▲" : "▼"}{Math.abs(delta)}</Text></Text>
      </View>
      <View style={tile}>
        <Illo id="ob-globe" width={38} />
        <Text style={{ color: palette.text, fontFamily: fonts.display, fontSize: 22 }}>{Number(visitors || 0)}</Text>
        <Text style={label}>Visitors</Text>
      </View>
      {newConvertsAvailable ? (
        <Pressable onPress={onPressNewConverts} style={({ pressed }) => ([tile, { backgroundColor: palette.primary, opacity: pressed ? 0.86 : 1 }])}>
          <Illo id="il-give" width={38} />
          <Text style={{ color: "#FFFFFF", fontFamily: fonts.display, fontSize: 22 }}>{Number(newConverts || 0)}</Text>
          <Text style={[label, { color: "rgba(255,255,255,0.8)" }]}>New converts</Text>
        </Pressable>
      ) : null}
    </View>
  );
}

export function WorkspaceMonthlyGivingChart({ data = [], height = 142 }) {
  const { palette, fonts } = useTheme();
  const { width } = useWindowDimensions();
  const chartWidth = Math.min(420, width) - 48;
  const labelHeight = 18;
  const barAreaHeight = height - labelHeight;
  const maxValue = Math.max(...data.map((row) => Number(row?.amount || 0)), 1);
  const gap = 4;
  const barWidth = Math.max((chartWidth - gap * Math.max(data.length - 1, 0)) / Math.max(data.length, 1), 4);
  const currentMonth = new Date().toISOString().slice(0, 7);
  return (
    <Svg width={chartWidth} height={height}>
      <G>{data.map((row, index) => {
        const amount = Number(row?.amount || 0);
        const barHeight = Math.max((amount / maxValue) * (barAreaHeight - 4), amount > 0 ? 3 : 1);
        const x = index * (barWidth + gap);
        return <G key={row?.month || index}><Rect x={x} y={barAreaHeight - barHeight} width={barWidth} height={barHeight} rx={3} fill={row?.month === currentMonth ? TEAL : "rgba(9,168,149,0.22)"} /><SvgText x={x + barWidth / 2} y={height - 2} fontSize={9} textAnchor="middle" fill={palette.muted} fontFamily={fonts.body}>{row?.label || ""}</SvgText></G>;
      })}</G>
    </Svg>
  );
}
