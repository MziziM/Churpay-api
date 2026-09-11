// Login home (locked 2026-09-11): hero with the church's logo, six tiles (Login first, five
// member-picked shortcuts), This Sunday, the newest live project. The form lives on LoginForm.
import React, { useCallback, useEffect, useMemo, useState } from "react";
import { Image, Linking, Platform, Pressable, Text, View, useWindowDimensions } from "react-native";
import AsyncStorage from "@react-native-async-storage/async-storage";
import { useFocusEffect } from "@react-navigation/native";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { Tile, Illo, SundayCard, Row, WideButton, AltRow } from "../components/ui/sunset";
import { IllustrationProvider } from "../illustrations";
import { getShortcuts, getLastLogin, getRememberedChurch, SHORTCUT_OPTIONS, DEFAULT_SHORTCUTS } from "../lib/loginPrefs";

const wordmarkLight = require("../../assets/brand/churpay-wordmark.png");
const wordmarkDark = require("../../assets/brand/churpay-wordmark-light.png");

const DAY = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const timesFrom = (schedule) =>
  (schedule || [])
    .filter((s) => s && s.startTime)
    .map((s) => (Number(s.dayOfWeek) === 0 ? String(s.startTime) : `${DAY[Number(s.dayOfWeek)] || ""} ${s.startTime}`));

export default function LoginHomeScreen({ navigation }) {
  const { palette, art, fonts, typography, radius, scheme, spacing } = useTheme();
  const { width } = useWindowDimensions();
  const [shortcuts, setShortcuts] = useState(DEFAULT_SHORTCUTS);
  const [last, setLast] = useState(null);
  const [church, setChurch] = useState(null);
  const [ended, setEnded] = useState(null);

  useEffect(() => {
    AsyncStorage.getItem("churpay.session.ended")
      .then((raw) => { if (raw) setEnded(JSON.parse(raw)); })
      .catch(() => {});
  }, []);
  const clearEnded = useCallback(() => {
    setEnded(null);
    AsyncStorage.removeItem("churpay.session.ended").catch(() => {});
  }, []);

  const load = useCallback(() => {
    // Each read on its own: a slow or failed storage read must not blank the other tiles.
    getShortcuts().then((sc) => sc && sc.length && setShortcuts(sc)).catch(() => {});
    getLastLogin().then((lm) => setLast(lm || null)).catch(() => {});
    getRememberedChurch().then((ch) => ch && setChurch(ch)).catch(() => {});
  }, []);
  useEffect(load, [load]);
  useFocusEffect(useCallback(() => { load(); }, [load]));

  const goForm = (extra) => navigation.navigate("LoginForm", { ...(extra || {}) });
  const routes = useMemo(() => ({
    give: () => navigation.navigate("GuestGive", { joinCode: church?.joinCode || undefined }),
    scan: () => navigation.navigate("Scan"),
    find: () => navigation.navigate("Register", { step: "church" }),
    apologies: () => goForm({ next: "ChurchLife", tool: "cantAttend" }),
    checkin: () => goForm({ next: "ChurchLife", tool: "checkIn" }),
    prayer: () => goForm({ next: "ChurchLife", tool: "prayer" }),
    events: () => goForm({ next: "ChurchLife", tool: "events" }),
  }), [navigation, church?.joinCode]);

  const tiles = shortcuts.map((k) => SHORTCUT_OPTIONS.find((o) => o.key === k)).filter(Boolean);
  const tileWidth = Math.floor((Math.min(width, 420) - 16 * 2 - 10 * 2) / 3);
  const times = timesFrom(church?.serviceSchedule);

  if (ended) {
    const lastIsApple = last?.method === "apple" && Platform.OS === "ios";
    const lastIsGoogle = last?.method === "google";
    const primaryLabel = lastIsApple ? "Sign in with Apple" : lastIsGoogle ? "Sign in with Google" : "Sign in";
    const awayLine = ended?.minutes ? `You were away for ${ended.minutes} minutes, so we closed your session. Your giving history is waiting.` : "We closed your session while you were away. Your giving history is waiting.";
    return (
      <IllustrationProvider palette={church?.illustrationPalette || "soweto-sunset"} dark={scheme === "dark"}>
        <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1 }}>
          <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", paddingVertical: 6, paddingHorizontal: 2 }}>
            <Image source={scheme === "dark" ? wordmarkDark : wordmarkLight} style={{ width: 118, height: 26 }} resizeMode="contain" />
            {church?.logoUrl ? <Image source={{ uri: church.logoUrl }} style={{ width: 48, height: 48, borderRadius: 24, backgroundColor: palette.card }} accessibilityLabel={church.name} /> : null}
          </View>
          <View style={{ height: 140, alignItems: "center", justifyContent: "center" }}>
            <Illo id="il-usher" width={150} />
          </View>
          <Text style={{ color: palette.text, fontFamily: fonts.display, fontSize: typography.h1, lineHeight: 30, letterSpacing: -0.5 }}>Signed out to keep you safe.</Text>
          <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: 13, lineHeight: 18 }}>{awayLine}</Text>
          <View style={{ flex: 1 }} />
          <WideButton
            tone="action"
            icon={lastIsApple ? "logo-apple" : lastIsGoogle ? "logo-google" : undefined}
            label={primaryLabel}
            onPress={() => { clearEnded(); goForm({ lastMethod: last?.method, autoStart: lastIsApple || lastIsGoogle ? last.method : undefined }); }}
          />
          <WideButton tone="ghost" label="Use another way" onPress={() => { clearEnded(); goForm({}); }} />
          <AltRow actions={[{ label: "Give without signing in", onPress: () => { clearEnded(); routes.give(); } }]} />
        </Screen>
      </IllustrationProvider>
    );
  }

  return (
    <IllustrationProvider palette={church?.illustrationPalette || "soweto-sunset"} dark={scheme === "dark"}>
      <Screen horizontalPadding={16} verticalPadding={0} sectionGap={12} backgroundColor={palette.background}>
        {/* hero */}
        <View style={{ marginHorizontal: -16, backgroundColor: art.sky, overflow: "hidden", height: 232 }}>
          <View style={{ position: "absolute", left: 0, right: 0, bottom: 0 }}>
            <Illo id="il-hero" width={Math.min(width, 420)} />
          </View>
          <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", paddingHorizontal: 16, paddingTop: 14 }}>
            <View style={{ height: 40, paddingHorizontal: 12, borderRadius: 999, backgroundColor: "rgba(255,255,255,0.88)", justifyContent: "center" }}>
              <Image source={wordmarkLight} style={{ width: 112, height: 26 }} resizeMode="contain" />
            </View>
            {church?.logoUrl ? (
              <Image source={{ uri: church.logoUrl }} style={{ width: 40, height: 40, borderRadius: 20, backgroundColor: palette.card }} accessibilityLabel={church.name} />
            ) : null}
          </View>
        </View>

        <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: 26, lineHeight: 31, letterSpacing: -0.5 }}>
          {church?.name ? `Welcome back to\n${church.name}.` : "Welcome back to your church."}
        </Text>

        {/* six tiles */}
        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 10 }}>
          <Tile
            label="Login"
            hint={last?.hint || undefined}
            icon="ob-cert"
            tone="action"
            style={{ width: tileWidth }}
            onPress={() => goForm({ lastMethod: last?.method })}
          />
          {tiles.map((t) => (
            <Tile key={t.key} label={t.label} icon={t.icon} tone={t.key === "give" ? "give" : "default"} style={{ width: tileWidth }} onPress={routes[t.key]} />
          ))}
        </View>

        {/* This Sunday */}
        <SundayCard
          church={church?.name || "Your church"}
          address={church?.town}
          times={times.length ? times : ["09:00"]}
          onDirections={church?.name ? () => Linking.openURL(`https://maps.apple.com/?q=${encodeURIComponent(`${church.name} ${church.town || ""}`)}`) : undefined}
        />

        {/* newest live project (from the remembered church, when present) */}
        {church?.project ? (
          <Row
            icon="ob-roof"
            title={church.project.title}
            meta={`R${church.project.toGo} to go · ${church.project.daysLeft} days`}
            trailing={
              <Pressable onPress={routes.give} style={{ height: 30, paddingHorizontal: 12, borderRadius: 999, backgroundColor: palette.primary, justifyContent: "center" }}>
                <Text style={{ color: palette.onPrimary, fontFamily: fonts.bodyMedium, fontSize: typography.tiny }}>Support</Text>
              </Pressable>
            }
          />
        ) : null}

        <View style={{ height: 12 }} />
      </Screen>
    </IllustrationProvider>
  );
}
