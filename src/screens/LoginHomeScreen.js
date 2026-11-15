// Login home (locked 2026-09-11): hero with the church's logo, six tiles (Login first, five
// member-picked shortcuts), This Sunday, the newest live project. The form lives on LoginForm.
import React, { useCallback, useEffect, useMemo, useState } from "react";
import { Image, Linking, Platform, Pressable, StatusBar, Text, View, useWindowDimensions } from "react-native";
import AsyncStorage from "@react-native-async-storage/async-storage";
import { useFocusEffect, useIsFocused } from "@react-navigation/native";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { Screen, TwoColumns } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { useI18n } from "../lib/i18n";
import { contentWidthFor, tabletColumns, tabletInnerWidth, tilesAcross, ui, useIsTablet, useSafeSideInset, useWindowHeight, useWindowWidth } from "../components/ui/scale";
import { Tile, Illo, SundayCard, Row, WideButton, AltRow } from "../components/ui/sunset";
import * as NL from "../components/newlook/parts";
import { C as NLC, F as NLF, s as nls } from "../components/newlook/tokens";
import { ChurchTop, churchTopScreenProps } from "../components/newlook/ChurchTop";
import Svg, { Path, Rect } from "react-native-svg";
import { IllustrationProvider } from "../illustrations";
import { usePalette } from "../illustrations/palette";
import { getShortcuts, getLastLogin, getRememberedChurch, SHORTCUT_OPTIONS, DEFAULT_SHORTCUTS } from "../lib/loginPrefs";
import { getBiometricEnabled, getPublicChurchVisit } from "../api";

// How long the "we closed your session" notice still describes something the person remembers.
const SESSION_ENDED_NOTICE_MS = 10 * 60 * 1000;

const wordmarkLight = require("../../assets/brand/churpay-wordmark.png");
const wordmarkDark = require("../../assets/brand/churpay-wordmark-light.png");

const DAY = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const timesFrom = (schedule) =>
  (schedule || [])
    .filter((s) => s && s.startTime)
    .map((s) => (Number(s.dayOfWeek) === 0 ? String(s.startTime) : `${DAY[Number(s.dayOfWeek)] || ""} ${s.startTime}`));

export default function LoginHomeScreen({ navigation }) {
  const { palette, art, fonts, typography, radius, scheme, spacing } = useTheme();
  const screenFocused = useIsFocused();
  const { t } = useI18n();
  const windowWidth = useWindowWidth(); // live on a fold: see scale.js
  const windowHeight = useWindowHeight();
  const isTabletLayout = useIsTablet();
  // The first screen anyone opens on a tablet: the hero spans the whole width and the body splits in two,
  // instead of a phone column with two thirds of the screen empty under it.
  const sideInset = useSafeSideInset(); // a camera on a tablet's long edge: Screen keeps it clear on both sides
  const width = isTabletLayout ? windowWidth - sideInset * 2 : contentWidthFor(windowWidth); // the centred column on an unfolded phone
  const bodyWidth = isTabletLayout ? tabletInnerWidth(windowWidth) : width; // one wide column on a tablet
  // il-hero is 392 x 190, so at a tablet's full width the art is about 500 points tall. The phone's fixed
  // 232-point band would cut the church's roof off, so on a tablet the band follows the art instead.
  const naturalHeroHeight = isTabletLayout ? Math.round(width * (190 / 392)) + ui(34) : ui(232);
  // A tablet on its side is short (1280 x 800 on a 10" Android, 1180 x 820 on an iPad): at full width the art alone
  // is taller than the screen and the welcome and tiles start below the fold. There the band is capped at 42% of the
  // height and the art drawn at the width that height allows, centred as a card — the roof is never cut.
  // Founder 2026-09-29: sideways the card looked too small with an empty strip under the page. The cap is now all the
  // height the welcome, tiles and cards leave (measured), never less than 42%, so the picture fills the screen.
  const insets = useSafeAreaInsets();
  const [bodyHeight, setBodyHeight] = useState(0);
  const [heroBoxWidth, setHeroBoxWidth] = useState(0);
  const heroRoom = bodyHeight ? windowHeight - insets.top - insets.bottom - bodyHeight - ui(12) - ui(8) : 0;
  const heroCap = isTabletLayout ? Math.max(Math.round(windowHeight * 0.42), Math.round(heroRoom)) : 0;
  const heroBoxed = isTabletLayout && naturalHeroHeight > heroCap;
  const heroHeight = heroBoxed ? heroCap : naturalHeroHeight;
  const heroArtWidth = heroBoxed ? Math.round((heroCap - ui(34)) * (392 / 190)) : width;
  const [shortcuts, setShortcuts] = useState(DEFAULT_SHORTCUTS);
  const [last, setLast] = useState(null);
  const [church, setChurch] = useState(null);
  // The church's real next services and address, fetched each time (founder 2026-09-29: the card showed the times saved
  // at the last sign-in, and a made-up 09:00 when there were none, and Directions did not work).
  const [visit, setVisit] = useState(null);
  useEffect(() => {
    if (!church?.id) return undefined;
    let cancelled = false;
    getPublicChurchVisit(church.id).then((res) => { if (!cancelled) setVisit(res || null); }).catch(() => {});
    return () => { cancelled = true; };
  }, [church?.id]);
  const [ended, setEnded] = useState(null);
  // Face ID / fingerprint is still set up: the session was locked, not deleted, so it opens again (founder 2026-10-12).
  const [biometricOn, setBiometricOn] = useState(false);
  useEffect(() => { getBiometricEnabled().then((on) => setBiometricOn(!!on)).catch(() => {}); }, [ended]);

  // "We closed your session" explains a sign-out that just happened. It is a notice, not a state to come
  // back to, so it is consumed the moment it is read: force-quitting from this screen used to leave the
  // flag behind and every relaunch told you again that you had been away, with no way out but tapping
  // one of the buttons. A flag from hours ago describes nothing the person remembers either, so it is
  // dropped rather than shown.
  useEffect(() => {
    AsyncStorage.getItem("churpay.session.ended")
      .then((raw) => {
        if (!raw) return;
        AsyncStorage.removeItem("churpay.session.ended").catch(() => {});
        const notice = JSON.parse(raw);
        if (notice?.at && Date.now() - notice.at > SESSION_ENDED_NOTICE_MS) return;
        setEnded(notice);
      })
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

  // A shortcut behind sign-in remembers what was tapped, so signing in lands on that tool instead of on Home.
  const goForm = (extra) => {
    const tool = extra?.tool;
    if (tool) AsyncStorage.setItem("churpay.login.pendingTool", JSON.stringify({ tool, at: Date.now() })).catch(() => {});
    navigation.navigate("LoginForm", { ...(extra || {}) });
  };
  const routes = useMemo(() => ({
    give: () => navigation.navigate("GuestGive", { joinCode: church?.joinCode || undefined }),
    scan: () => navigation.navigate("Scan"),
    find: () => navigation.navigate("Register", { step: "church" }),
    checkin: () => goForm({ tool: "checkin" }),
    apologies: () => goForm({ tool: "apologies" }),
    prayer: () => goForm({ tool: "prayer" }),
    children: () => goForm({ tool: "children" }),
    family: () => goForm({ tool: "family" }),
    calendar: () => goForm({ tool: "calendar" }),
    events: () => goForm({ tool: "events" }),
    volunteer: () => goForm({ tool: "volunteer" }),
    help: () => goForm({ tool: "help" }),
    projects: () => goForm({ tool: "projects" }),
  }), [navigation, church?.joinCode]);

  const tiles = shortcuts.map((k) => SHORTCUT_OPTIONS.find((o) => o.key === k)).filter(Boolean);
  // one row when they all fit at a comfortable size; otherwise as many across as keep phone-sized tiles
  const tileCount = shortcuts.length + 1;
  const tilesPerRow = isTabletLayout && tileCount * 140 <= bodyWidth ? tileCount : tilesAcross(3, windowWidth);
  const tileWidth = Math.floor((bodyWidth - (isTabletLayout ? 0 : ui(16) * 2) - ui(10) * (tilesPerRow - 1)) / tilesPerRow);
  const times = timesFrom(church?.serviceSchedule);

  if (ended) {
    const lastIsApple = last?.method === "apple" && Platform.OS === "ios";
    const lastIsGoogle = last?.method === "google";
    const primaryLabel = lastIsApple ? "Sign in with Apple" : lastIsGoogle ? "Sign in with Google" : "Sign in";
    const awayLine = ended?.minutes ? `You were away for ${ended.minutes} minutes, so we closed your session. Your giving history is waiting.` : "We closed your session while you were away. Your giving history is waiting.";
    return (
      <IllustrationProvider palette={church?.illustrationPalette || "churpay-teal"} dark={scheme === "dark"}>
        <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1 }}>
          <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", paddingVertical: ui(6), paddingHorizontal: ui(2) }}>
            <Image source={scheme === "dark" ? wordmarkDark : wordmarkLight} style={{ width: ui(118), height: ui(26) }} resizeMode="contain" />
            <View style={{ width: ui(36), height: ui(36), borderRadius: ui(18), backgroundColor: art.pale2, alignItems: "center", justifyContent: "center", overflow: "hidden" }} accessibilityLabel={church?.name || t("Your church")}>
              {church?.logoUrl ? <Image source={{ uri: church.logoUrl }} style={{ width: ui(36), height: ui(36) }} resizeMode="cover" /> : <Illo id="ob-church" width={ui(26)} />}
            </View>
          </View>
          <View style={{ height: ui(140), alignItems: "center", justifyContent: "center" }}>
            <Illo id="il-usher" width={ui(150)} />
          </View>
          <Text style={{ color: palette.text, fontFamily: fonts.display, fontSize: typography.h1, lineHeight: ui(30), letterSpacing: -0.5 }}>{t("Signed out to keep you safe.")}</Text>
          <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(13), lineHeight: ui(18) }}>{awayLine}</Text>
          {church?.name ? (
            <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: art.pale2, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
              <View style={{ width: ui(36), height: ui(36), borderRadius: ui(18), backgroundColor: palette.background, alignItems: "center", justifyContent: "center", overflow: "hidden" }}>
                {church?.logoUrl ? <Image source={{ uri: church.logoUrl }} style={{ width: ui(36), height: ui(36) }} resizeMode="cover" /> : <Illo id="ob-church" width={ui(26)} />}
              </View>
              <Text style={{ flex: 1, color: palette.text, fontFamily: fonts.body, fontSize: ui(14) }} numberOfLines={2}>{church.name}</Text>
            </View>
          ) : null}
          <View style={{ flex: 1 }} />
          {biometricOn ? (
            <WideButton
              tone="action"
              icon={Platform.OS === "ios" ? "scan-outline" : "finger-print-outline"}
              label={Platform.OS === "ios" ? t("Unlock with Face ID") : t("Unlock with fingerprint")}
              onPress={() => { clearEnded(); goForm({}); }}
            />
          ) : null}
          <WideButton
            tone={biometricOn ? "ghost" : "action"}
            icon={lastIsApple ? "logo-apple" : lastIsGoogle ? "logo-google" : undefined}
            label={primaryLabel}
            onPress={() => { clearEnded(); goForm({ lastMethod: last?.method, autoStart: lastIsApple || lastIsGoogle ? last.method : undefined }); }}
          />
          <WideButton tone="ghost" label={t("Use another way")} onPress={() => { clearEnded(); goForm({}); }} />
          <AltRow actions={[{ label: "Give without signing in", onPress: () => { clearEnded(); routes.give(); } }]} />
        </Screen>
      </IllustrationProvider>
    );
  }

  // The next day with a published service: its times, and a heading that says when (Today, This Sunday, Wednesday…).
  const nextDay = visit?.services?.[0]?.serviceDate || "";
  const nextServiceTimes = nextDay
    ? [...new Set(visit.services.filter((s) => s.serviceDate === nextDay).map((s) => s.startTime).filter(Boolean))]
    : visit ? [] : times; // before the fetch answers, the times saved at sign-in; never a made-up time
  const nextServiceTitle = (() => {
    if (!nextDay) return visit ? t("Next service") : t("This Sunday");
    const day = new Date(`${nextDay}T12:00:00`);
    const today = new Date(); today.setHours(12, 0, 0, 0);
    const diff = Math.round((day - today) / 86400000);
    if (diff === 0) return t("Today");
    if (diff === 1) return t("Tomorrow");
    const names = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
    if (day.getDay() === 0 && diff < 7) return t("This Sunday");
    return t(names[day.getDay()]);
  })();
  const visitAddress = [visit?.church?.street, visit?.church?.city].filter(Boolean).join(", ");
  // Directions to the church's address: Apple Maps on iPhone and iPad, Google Maps on Android (the old link only
  // searched Apple Maps for the name and town).
  const openDirections = () => {
    const place = [church?.name, visit?.church?.street, visit?.church?.city || church?.town, visit?.church?.province].filter(Boolean).join(", ");
    const q = encodeURIComponent(place);
    const google = `https://www.google.com/maps/dir/?api=1&destination=${q}`;
    const url = Platform.OS === "ios" ? `https://maps.apple.com/?daddr=${q}` : google;
    Linking.openURL(url).catch(() => Linking.openURL(google).catch(() => {}));
  };

  return (
    // the new-look welcome is always light (NLC), so its drawings stay light in dark mode too; dark drawings on its
    // white tiles came out washed out (founder 2026-11-15: "it fails in dark mode")
    <IllustrationProvider palette={church?.illustrationPalette || "churpay-teal"} dark={false}>
      <Screen tabletWide tabletEdgeToEdge horizontalPadding={0} verticalPadding={0} sectionGap={0} backgroundColor={NLC.paper} {...(church?.name ? churchTopScreenProps(visit?.look?.coverUrl) : {})}>
        {/* the church's own top, the same piece as member Home (founder 2026-11-11: "the login screen also",
            "uniformity is the order of the day"): its cover edge to edge, its logo, name and welcome line. The
            street drawing (church and car) is gone. No church remembered yet: the Churpay wordmark. */}
        {/* this page is light in dark mode too: without a cover photo behind them, the clock and icons must be dark
            (they were white on the light page, so invisible) */}
        {screenFocused && !String(visit?.look?.coverUrl || "").trim() ? <StatusBar barStyle="dark-content" /> : null}
        {church?.name ? (
          <ChurchTop churchName={church.name} coverUrl={visit?.look?.coverUrl} coverFocus={visit?.look?.coverFocus} logoUri={church.logoUrl} welcomeLine={visit?.look?.welcomeLine} pad={0} />
        ) : (
          <View style={{ alignItems: "center", paddingTop: ui(18), gap: ui(10) }}>
            <Image source={wordmarkLight} style={{ width: ui(140), height: ui(32) }} resizeMode="contain" />
            <Illo id="ob-church" width={ui(72)} />
          </View>
        )}

        {/* on a tablet the cover runs edge to edge (the page has no margin of its own since 2026-11-15), so the body
            carries the tablet margin itself; the tiles are sized for exactly that width */}
        <View onLayout={isTabletLayout ? (e) => { const h = Math.round(e.nativeEvent.layout.height); setBodyHeight((prev) => (Math.abs(prev - h) > 1 ? h : prev)); } : undefined} style={{ paddingHorizontal: isTabletLayout ? tabletColumns(windowWidth).pad : ui(16), paddingTop: ui(12), gap: ui(12) }}>
        <TwoColumns
          left={<>
        <Text style={{ color: NLC.ink, fontFamily: NLF.light, fontSize: nls(34), lineHeight: nls(36), letterSpacing: -nls(34) * 0.03 }}>
          {church?.name ? <>{t("Welcome back to")}{"\n"}<Text style={{ fontFamily: NLF.semibold }}>{`${church.name}.`}</Text></> : t("Welcome back to your church.")}
        </Text>

        {/* six tiles */}
        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(10) }}>
          <Tile
            label={t("Login")}
            hint={last?.hint || undefined}
            icon="ob-cert"
            tone="action"
            style={{ width: tileWidth }}
            onPress={() => goForm({ lastMethod: last?.method })}
          />
          {tiles.map((tile) => (
            <Tile key={tile.key} label={t(tile.label)} icon={tile.icon} tone={tile.key === "give" ? "give" : "default"} style={{ width: tileWidth }} onPress={routes[tile.key]} />
          ))}
        </View>

          </>}
          right={<>
        {/* This Sunday with its times in ink chips, tap for directions; the project with Support (as member Home) */}
        <NL.Card>
          <NL.Row
            first
            illo="ob-church"
            title={nextServiceTitle}
            detail={[church?.name || t("Your church"), visitAddress || church?.town].filter(Boolean).join(" · ")}
            onPress={church?.name ? openDirections : undefined}
            right={
              nextServiceTimes.length ? (
                <View style={{ flexDirection: "row", gap: nls(4) }}>
                  {nextServiceTimes.slice(0, 2).map((time) => (
                    <View key={time} style={{ height: nls(30), paddingHorizontal: nls(12), borderRadius: 999, backgroundColor: NLC.ink, justifyContent: "center" }}>
                      <Text style={{ fontFamily: NLF.medium, fontSize: nls(12.5), color: NLC.white }}>{time}</Text>
                    </View>
                  ))}
                </View>
              ) : null
            }
          />
        </NL.Card>

        {church?.project ? (
          <NL.Card>
            <NL.Row
              first
              illo="ob-roof"
              title={church.project.title}
              detail={`R${church.project.toGo} to go · ${church.project.daysLeft} days`}
              right={<NL.SmallButton solid onPress={routes.give}>{t("Support")}</NL.SmallButton>}
            />
          </NL.Card>
        ) : null}
          </>}
        />
        </View>
        <View style={{ height: ui(12) }} />
      </Screen>
    </IllustrationProvider>
  );
}

// The hero art's pavement and road (il-hero y 162–190: kerb, road, dashes) drawn across the full width at the art's
// scale, dashes in step with the art's own, so the road runs edge to edge behind the centred picture.
function HeroRoad({ width, artWidth }) {
  const c = usePalette();
  const k = artWidth / 392;
  const off = (width - artWidth) / 2; // where the art (and its first dash) starts
  const period = 26 * k;
  return (
    <Svg pointerEvents="none" width={width} height={28 * k} style={{ position: "absolute", left: 0, bottom: 0 }}>
      <Rect x={0} y={0} width={width} height={6 * k} fill={c.grey} />
      <Rect x={0} y={6 * k} width={width} height={22 * k} fill={c.road} />
      {/* left of the art: in step with its first dash; right of it: carrying on from where its dashes end (392 = 15 × 26 + 2) */}
      <Path d={`M0 ${18 * k}H${off}`} stroke={c.white} strokeDasharray={`${14 * k} ${12 * k}`} strokeDashoffset={period - (off % period)} strokeWidth={2 * k} />
      <Path d={`M${off + artWidth} ${18 * k}H${width}`} stroke={c.white} strokeDasharray={`${14 * k} ${12 * k}`} strokeDashoffset={2 * k} strokeWidth={2 * k} />
    </Svg>
  );
}
