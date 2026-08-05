import React from "react";
import { View, Text, Pressable, useWindowDimensions } from "react-native";
import Svg, { G, Rect, Text as SvgText } from "react-native-svg";
import { useTheme } from "../ui/theme";

const TEAL = "#09A895";

export function LastSundayTrio({ attendance = 0, attendanceDelta = 0, visitors = 0, newConverts = 0, newConvertsAvailable = false, onPressNewConverts }) {
  const { fonts } = useTheme();
  const deltaArrow = Number(attendanceDelta || 0) >= 0 ? "▲" : "▼";
  const tile = { minHeight: 112, borderRadius: 18, padding: 15, justifyContent: "space-between" };
  const label = { fontFamily: fonts.bodyStrong || fonts.bodyMedium || fonts.body, fontSize: 12.5 };
  return (
    <View style={{ flexDirection: "row", gap: 10 }}>
      <View style={[tile, { flex: 1.2, backgroundColor: "rgba(9,168,149,0.11)" }]}>
        <Text style={{ color: TEAL, fontFamily: fonts.display, fontSize: 26 }}>{Number(attendance || 0)} <Text style={{ fontSize: 13 }}>{deltaArrow}{Math.abs(Number(attendanceDelta || 0))}</Text></Text>
        <Text style={[label, { color: TEAL }]}>Attended</Text>
      </View>
      <View style={[tile, { flex: 0.9, backgroundColor: "rgba(212,147,37,0.14)" }]}>
        <Text style={{ color: "#A86E13", fontFamily: fonts.display, fontSize: 26 }}>{Number(visitors || 0)}</Text>
        <Text style={[label, { color: "#8D611D" }]}>Visitors</Text>
      </View>
      {newConvertsAvailable ? (
        <Pressable onPress={onPressNewConverts} style={({ pressed }) => ([tile, { flex: 1, backgroundColor: TEAL, opacity: pressed ? 0.86 : 1 }])}>
          <Text style={{ color: "#FFFFFF", fontFamily: fonts.display, fontSize: 26 }}>{Number(newConverts || 0)}</Text>
          <Text style={[label, { color: "#FFFFFF" }]}>New converts →</Text>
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
