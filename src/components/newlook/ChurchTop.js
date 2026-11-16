// The church's own top, one piece for member Home and the sign-in screen (founder 2026-11-11: "on member app we should
// not strip away church branding", "the login screen also", "uniformity is the order of the day"). Built to the cover
// artifact (WhceVQUSTSDvysSkBvB1sE), where the church-and-car drawing was dropped for the church's brand:
//   - a cover: it runs edge to edge under the clock (held where the church set it in the portal), the logo sits on its
//     edge ringed in the page colour, then the church's name and welcome line;
//   - no cover: the logo (or the church drawing) on the page, then the name and welcome line.
// The page using it passes `churchTopScreenProps(cover)` to its Screen so the cover can reach the top of the phone.
import React from "react";
import { Image, StatusBar, Text, View } from "react-native";
import { useIsFocused } from "@react-navigation/native";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { CoverPhoto } from "../ui/ChurchHeader";
import { Drawing } from "./parts";
import { C, F, s } from "./tokens";

function initialsOf(name) {
  const words = String(name || "").replace(/[^A-Za-z0-9 ]+/g, " ").trim().split(/\s+/).filter(Boolean);
  return (words.slice(0, 2).map((w) => w[0]).join("") || "C").toUpperCase();
}

/**
 * Screen props for a page that opens with ChurchTop: with a cover the page starts at the very top, and its side padding
 * moves inside the scroll view (Screen pads outside it, where nothing can reach past) so the cover runs edge to edge.
 */
export function churchTopScreenProps(coverUrl, pad = 0) {
  return String(coverUrl || "").trim()
    ? { safeAreaEdges: ["right", "bottom", "left"], horizontalPadding: 0, contentContainerStyle: { paddingTop: 0, paddingHorizontal: pad }, bottomBarContainerStyle: { paddingHorizontal: pad }, footerContainerStyle: { paddingHorizontal: pad } }
    : {};
}

/**
 * churchName, coverUrl, coverFocus ({ x, y } percent), logoUri, welcomeLine; pad = the page's side padding (the cover
 * reaches past it to both edges).
 */
export function ChurchTop({ churchName, coverUrl, coverFocus, logoUri, welcomeLine, pad = s(16), topLeft = null }) {
  const focused = useIsFocused();
  const insets = useSafeAreaInsets();
  const cover = String(coverUrl || "").trim();
  const logo = String(logoUri || "").trim();
  const coverHeight = Math.max(s(170), insets.top + s(116));
  const logoSize = s(80);
  const logoMark = (
    <View
      style={{ width: logoSize, height: logoSize, borderRadius: logoSize / 2, backgroundColor: logo ? C.pure : C.white, borderWidth: 1, borderColor: C.line, alignItems: "center", justifyContent: "center", overflow: "hidden" }}
    >
      {logo ? (
        <Image source={{ uri: logo }} style={{ width: logoSize - s(14), height: logoSize - s(14) }} resizeMode="contain" accessibilityLabel={churchName} />
      ) : (
        <Text style={{ fontFamily: F.semibold, fontSize: s(22), letterSpacing: -s(22) * 0.02, color: C.ink }}>{initialsOf(churchName)}</Text>
      )}
    </View>
  );
  return (
    <View style={{ gap: s(8) }}>
      {/* white clock and icons over the photo while this page is showing; other pages keep the app's own */}
      {cover && focused ? <StatusBar barStyle="light-content" translucent backgroundColor="transparent" /> : null}
      {cover ? (
        <View style={{ marginHorizontal: -pad, height: coverHeight, marginBottom: logoSize / 2 - s(4) }}>
          <CoverPhoto uri={cover} focus={coverFocus} height={coverHeight} />
          {/* a back button (sign-in form) sits on the cover's corner, under the clock */}
          {topLeft ? <View style={{ position: "absolute", top: insets.top + s(8), left: pad }}>{topLeft}</View> : null}
          <View style={{ position: "absolute", left: 0, right: 0, bottom: -logoSize / 2, alignItems: "center" }}>
            <View style={{ padding: 5, borderRadius: logoSize, backgroundColor: C.paper }}>{logoMark}</View>
          </View>
        </View>
      ) : (
        <View style={{ alignItems: "center", paddingTop: s(6) }}>
          {topLeft ? <View style={{ position: "absolute", top: 0, left: 0 }}>{topLeft}</View> : null}
          {logo ? logoMark : <Drawing id="ob-church" width={s(72)} paper={C.paper} />}
        </View>
      )}
      {churchName ? (
        <View style={{ alignItems: "center", paddingHorizontal: s(16) }}>
          <Text style={{ fontFamily: F.semibold, fontSize: s(18), color: C.ink, textAlign: "center" }}>{churchName}</Text>
          {welcomeLine ? <Text style={{ fontFamily: F.regular, fontSize: s(12.5), color: C.muted, textAlign: "center" }}>{welcomeLine}</Text> : null}
        </View>
      ) : null}
    </View>
  );
}
