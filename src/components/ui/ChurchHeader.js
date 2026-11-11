// One church header for every giving screen (founder 2026-10-27: "why not consistency with app giving and
// web/visitors giving with church branding"): the church's cover photo when it has one, its logo large and centred
// on it, the name and the welcome line, then whatever the screen needs underneath (links, Switch church). The web give
// page (churpay-api/public/assets/brand/give-sunset.js) draws the same header. Since 2026-10-28 Church Life, Check in,
// Kids check-in and the pastor's Home use it too, with the service inside it as `detail` ("one tile", founder).
import React from "react";
import { Image, Text, View } from "react-native";
import { useTheme } from "./theme";
import { ui } from "./scale";

// The cover fills the header and is held where the church dragged it in the portal (coverFocus: percent across and
// down, 50/50 = the middle, the same as CSS background-position on the portal and the web give page).
export function CoverPhoto({ uri, focus, height }) {
  const [box, setBox] = React.useState(0);
  const [size, setSize] = React.useState(null);
  React.useEffect(() => {
    let alive = true;
    setSize(null);
    Image.getSize(uri, (w, h) => { if (alive && w && h) setSize({ w, h }); }, () => {});
    return () => { alive = false; };
  }, [uri]);
  const pct = (v) => { const n = Number(v); return Number.isFinite(n) ? Math.min(100, Math.max(0, n)) / 100 : 0.5; };
  let frame = { width: "100%", height };
  if (size && box) {
    const scale = Math.max(box / size.w, height / size.h);
    const w = size.w * scale;
    const h = size.h * scale;
    frame = { position: "absolute", width: w, height: h, left: -(w - box) * pct(focus?.x), top: -(h - height) * pct(focus?.y) };
  }
  return (
    <View style={{ width: "100%", height, overflow: "hidden" }} onLayout={(e) => setBox(e.nativeEvent.layout.width)}>
      <Image source={{ uri }} style={frame} resizeMode="cover" accessibilityIgnoresInvertColors />
    </View>
  );
}

export function ChurchHeader({ name, logoUri, coverUrl, coverFocus, welcomeLine, kicker, detail, children }) {
  const { palette, fonts } = useTheme();
  const logo = String(logoUri || "").trim();
  const cover = String(coverUrl || "").trim();
  return (
    <View style={{ backgroundColor: palette.card, borderRadius: ui(22), overflow: "hidden" }}>
      {cover ? <CoverPhoto uri={cover} focus={coverFocus} height={ui(150)} /> : null}
      <View style={{ alignItems: "center", paddingHorizontal: ui(16), paddingTop: cover ? ui(0) : ui(16), paddingBottom: ui(14), gap: ui(4) }}>
        {logo ? (
          <View style={{ marginTop: cover ? ui(-52) : ui(0), width: ui(104), height: ui(104), borderRadius: ui(52), backgroundColor: "#FFFFFF", borderWidth: ui(4), borderColor: palette.card, alignItems: "center", justifyContent: "center", overflow: "hidden" }}>
            <Image source={{ uri: logo }} style={{ width: ui(88), height: ui(88) }} resizeMode="contain" accessibilityLabel={name} />
          </View>
        ) : null}
        {kicker ? <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12), marginTop: ui(4) }}>{kicker}</Text> : null}
        <Text numberOfLines={2} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(18), textAlign: "center", marginTop: kicker ? ui(0) : ui(4) }}>{name}</Text>
        {welcomeLine ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(13), textAlign: "center" }}>{welcomeLine}</Text> : null}
        {detail ? <View style={{ alignSelf: "stretch", borderTopWidth: 1, borderTopColor: palette.border || "rgba(27,36,48,0.08)", marginTop: ui(10), paddingTop: ui(12) }}>{detail}</View> : null}
        {React.Children.toArray(children).length ? <View style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "center", gap: ui(8), marginTop: ui(8) }}>{children}</View> : null}
      </View>
    </View>
  );
}

// The church's look (cover, welcome line, links) for any signed-in screen.
export function useChurchLook(profile, load) {
  const [look, setLook] = React.useState(null);
  const key = profile?.churchId || profile?.church?.id || profile?.organizationId || "";
  React.useEffect(() => {
    let alive = true;
    if (!key || !load) return undefined;
    load().then((res) => { if (alive) setLook((res?.church || res?.organization)?.look || null); }).catch(() => {});
    return () => { alive = false; };
  }, [key, load]);
  return look;
}
