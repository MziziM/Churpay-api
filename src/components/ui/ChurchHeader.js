// One church header for every giving screen (founder 2026-10-27: "why not consistency with app giving and
// web/visitors giving with church branding"): the church's cover photo when it has one, its logo large and centred
// on it, the name and the welcome line, then whatever the screen needs underneath (links, Change). The web give
// page (churpay-api/public/assets/brand/give-sunset.js) draws the same header.
import React from "react";
import { Image, Text, View } from "react-native";
import { useTheme } from "./theme";
import { ui } from "./scale";

export function ChurchHeader({ name, logoUri, coverUrl, welcomeLine, kicker, children }) {
  const { palette, fonts } = useTheme();
  const logo = String(logoUri || "").trim();
  const cover = String(coverUrl || "").trim();
  return (
    <View style={{ backgroundColor: palette.card, borderRadius: ui(22), overflow: "hidden" }}>
      {cover ? <Image source={{ uri: cover }} style={{ width: "100%", height: ui(150) }} resizeMode="cover" accessibilityIgnoresInvertColors /> : null}
      <View style={{ alignItems: "center", paddingHorizontal: ui(16), paddingTop: cover ? ui(0) : ui(16), paddingBottom: ui(14), gap: ui(4) }}>
        {logo ? (
          <View style={{ marginTop: cover ? ui(-52) : ui(0), width: ui(104), height: ui(104), borderRadius: ui(52), backgroundColor: "#FFFFFF", borderWidth: ui(4), borderColor: palette.card, alignItems: "center", justifyContent: "center", overflow: "hidden" }}>
            <Image source={{ uri: logo }} style={{ width: ui(88), height: ui(88) }} resizeMode="contain" accessibilityLabel={name} />
          </View>
        ) : null}
        {kicker ? <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12), marginTop: ui(4) }}>{kicker}</Text> : null}
        <Text numberOfLines={2} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(18), textAlign: "center", marginTop: kicker ? ui(0) : ui(4) }}>{name}</Text>
        {welcomeLine ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(13), textAlign: "center" }}>{welcomeLine}</Text> : null}
        {children ? <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "center", gap: ui(8), marginTop: ui(8) }}>{children}</View> : null}
      </View>
    </View>
  );
}
