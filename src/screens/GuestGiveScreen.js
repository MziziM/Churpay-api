// Guest giving (locked 2026-09-11, spec §4b): give to a church before signing in.
// GuestGive → GuestDetails → hosted Paystack checkout (PaymentCheckout) → GuestSuccess.
// Scan: read a Churpay QR (giving link or join code) without an account.
import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Image, Linking, Pressable, Share, Text, TextInput, View, useWindowDimensions } from "react-native";
import AsyncStorage from "@react-native-async-storage/async-storage";
import { Ionicons } from "@expo/vector-icons";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { useI18n } from "../lib/i18n";
import { contentWidthFor, ui, useWindowWidth } from "../components/ui/scale";
import {
  Tile, Illo, Row, SundayCard, StatusWord, Ttl, Circ, BigObj, Youre, SumRows, OptToggle, AltRow, WideButton, SmallButton, Field, EmptyState, fundIconId,
} from "../components/ui/sunset";
import { getPublicGiveContext, searchChurchesPublic } from "../api";
import { getRememberedChurch, rememberChurch } from "../lib/loginPrefs";
import { openPaymentSheet, usesPaymentSheet } from "../paymentSheet";

const GUEST_KEY = "churpay.guest.details";
const MINIMUM_GIFT = 5;
const QUICK = [50, 100, 200, 500];
const DAY = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const money = (n) => {
  const value = Number(n || 0);
  const [whole, cents] = Math.abs(value).toFixed(2).split(".");
  return `${value < 0 ? "-" : ""}R${whole.replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${cents}`;
};
const cleanAmount = (raw) => {
  const s = String(raw || "").replace(",", ".").replace(/[^0-9.]/g, "");
  const [whole, ...rest] = s.split(".");
  return rest.length ? `${whole}.${rest.join("").slice(0, 2)}` : whole;
};
const feeFor = (amount, pricing) => {
  const amt = Number(amount || 0);
  if (!(amt > 0)) return { fee: 0, total: 0 };
  const fixed = Number(pricing?.fixed || 0);
  const pct = Number(pricing?.pct || 0);
  const fee = Math.round((fixed + amt * pct) * 100) / 100;
  return { fee, total: Math.round((amt + fee) * 100) / 100 };
};
const timesFrom = (schedule) =>
  (schedule || [])
    .filter((s) => s && s.startTime)
    .map((s) => (Number(s.dayOfWeek) === 0 ? String(s.startTime) : `${DAY[Number(s.dayOfWeek)] || ""} ${s.startTime}`));

export const buildGuestCheckoutUrl = ({ joinCode, fundCode, amount, anonymous, name, email, phone }) => {
  const code = String(joinCode || "").trim().toUpperCase();
  if (!code) return "";
  const params = new URLSearchParams();
  if (fundCode) params.set("fund", String(fundCode));
  const amt = Number(amount);
  if (Number.isFinite(amt) && amt > 0) params.set("amount", amt.toFixed(2));
  if (anonymous) params.set("anonymous", "1");
  if (name) params.set("name", String(name));
  if (email) params.set("email", String(email));
  if (phone) params.set("phone", String(phone));
  const qs = params.toString();
  return `https://churpay.com/g/${encodeURIComponent(code)}${qs ? `?${qs}` : ""}`;
};

export async function getGuestDetails() {
  try {
    const raw = await AsyncStorage.getItem(GUEST_KEY);
    const v = raw ? JSON.parse(raw) : null;
    return v && typeof v === "object" ? v : null;
  } catch (_err) {
    return null;
  }
}
export async function setGuestDetails(details) {
  try {
    if (!details) await AsyncStorage.removeItem(GUEST_KEY);
    else await AsyncStorage.setItem(GUEST_KEY, JSON.stringify(details));
  } catch (_err) {}
}

/* ---------------- Church picker (used when no church is remembered, and by "Change") ---------------- */
function ChurchPicker({ onPick, onClose, canClose }) {
  const { palette, fonts } = useTheme();
  const { t } = useI18n();
  const [query, setQuery] = useState("");
  const [results, setResults] = useState([]);
  const [searching, setSearching] = useState(false);
  const [error, setError] = useState("");
  const timer = useRef(null);

  useEffect(() => {
    const q = query.trim();
    if (timer.current) clearTimeout(timer.current);
    if (q.length < 2) { setResults([]); return undefined; }
    timer.current = setTimeout(async () => {
      try {
        setSearching(true);
        setError("");
        const res = await searchChurchesPublic(q, { limit: 12 });
        setResults(res?.churches || []);
      } catch (e) {
        setError(e?.message || "Couldn't search right now");
      } finally {
        setSearching(false);
      }
    }, 300);
    return () => timer.current && clearTimeout(timer.current);
  }, [query]);

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background}>
      <Ttl title={t("Find your church")} left={canClose ? <Circ icon="chevron-back" label={t("Back")} onPress={onClose} /> : null} />
      <View style={{ height: ui(48), borderRadius: 999, backgroundColor: palette.card, flexDirection: "row", alignItems: "center", gap: ui(10), paddingLeft: ui(16), paddingRight: ui(8) }}>
        <Ionicons name="search" size={ui(16)} color={palette.faint} />
        <TextInput
          value={query}
          onChangeText={setQuery}
          placeholder={t("Church name or join code")}
          placeholderTextColor={palette.faint}
          autoFocus
          autoCorrect={false}
          autoCapitalize="none"
          style={{ flex: 1, color: palette.text, fontFamily: fonts.body, fontSize: ui(13), padding: ui(0) }}
        />
      </View>
      {error ? <EmptyState failed title={t("Couldn't search")} text={error} /> : null}
      {results.map((c) => (
        <Row key={c.id || c.joinCode} icon="ob-church" image={c.logoUrl || c.logo_url || undefined} title={c.name} meta={c.joinCode} onPress={() => onPick(c)} />
      ))}
      {!searching && query.trim().length >= 2 && !results.length && !error ? (
        <EmptyState icon="ob-globe" title={t("No church with that name")} text={t("Try the join code printed on the church's card or screen.")} />
      ) : null}
      {query.trim().length < 2 ? (
        <View style={{ alignItems: "center", paddingTop: ui(24) }}>
          <Illo id="il-usher" width={ui(150)} />
        </View>
      ) : null}
    </Screen>
  );
}

/* ---------------- Guest give ---------------- */
export function GuestGiveScreen({ navigation, route }) {
  const { palette, art, fonts } = useTheme();
  const { t } = useI18n();
  const width = useWindowWidth(); // live on a fold: see scale.js
  const [church, setChurch] = useState(null);
  const [joinCode, setJoinCode] = useState(String(route?.params?.joinCode || "").trim().toUpperCase());
  const [picking, setPicking] = useState(!!route?.params?.pick);
  const [context, setContext] = useState(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [selected, setSelected] = useState(null);
  const [amount, setAmount] = useState(route?.params?.amount ? String(route.params.amount) : "");
  const [showAllFunds, setShowAllFunds] = useState(false);
  const [lockNote, setLockNote] = useState(false);

  useEffect(() => {
    getRememberedChurch()
      .then((c) => {
        if (c) setChurch(c);
        if (!joinCode && c?.joinCode) setJoinCode(String(c.joinCode).toUpperCase());
        if (!joinCode && !c?.joinCode) setPicking(true);
        else if (route?.params?.pick) setPicking(true);
      })
      .catch(() => setPicking(true));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const load = useCallback(async () => {
    if (!joinCode) return;
    try {
      setLoading(true);
      setError("");
      const res = await getPublicGiveContext({ joinCode, fundCode: route?.params?.fundCode || undefined });
      const data = res?.data || res || {};
      setContext(data);
      const funds = (data.funds || []).filter((f) => f && f.active !== false);
      const preferred = funds.find((f) => String(f.code || "").toLowerCase() === String(route?.params?.fundCode || "").toLowerCase()) || (data.fund && funds.find((f) => f.id === data.fund.id)) || funds[0] || null;
      setSelected(preferred);
      if (data.church?.name) {
        const next = { ...(church || {}), id: data.church.id, name: data.church.name, joinCode: data.church.joinCode || joinCode, logoUrl: data.church.logoUrl || church?.logoUrl || "" };
        setChurch(next);
        rememberChurch(next).catch(() => {});
      }
    } catch (e) {
      setError(e?.message || "Couldn't load this church's funds");
    } finally {
      setLoading(false);
    }
  }, [joinCode, route?.params?.fundCode]); // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => { load(); }, [load]);

  const funds = useMemo(() => (context?.funds || []).filter((f) => f && f.active !== false), [context]);
  const tileWidth = Math.floor((contentWidthFor(width) - ui(32) - ui(24)) / 4);
  const amt = Number.parseFloat(amount || "");
  const canConfirm = !!selected && Number.isFinite(amt) && amt >= MINIMUM_GIFT;
  const times = timesFrom(church?.serviceSchedule);

  if (picking || !joinCode) {
    return (
      <ChurchPicker
        canClose={!!joinCode}
        onClose={() => setPicking(false)}
        onPick={(c) => {
          setContext(null);
          setSelected(null);
          setChurch({ id: c.id, name: c.name, joinCode: c.joinCode });
          setJoinCode(String(c.joinCode || "").toUpperCase());
          setPicking(false);
        }}
      />
    );
  }

  const guestLogo = String(church?.logoUrl || context?.church?.logoUrl || "").trim();
  const shownFunds = showAllFunds ? funds : funds.slice(0, 8);
  const moreCount = funds.length > 8 && !showAllFunds ? funds.length - 7 : 0;

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1 }}>
      {/* church header: a visitor sees whose church this is, the logo large (founder 2026-10-27) */}
      {guestLogo ? (
        <View style={{ alignItems: "center", gap: ui(6), paddingTop: ui(4) }}>
          <View style={{ width: ui(112), height: ui(112), borderRadius: ui(56), backgroundColor: "#FFFFFF", alignItems: "center", justifyContent: "center", overflow: "hidden", borderWidth: 1, borderColor: palette.card }}>
            <Image source={{ uri: guestLogo }} style={{ width: ui(98), height: ui(98) }} resizeMode="contain" accessibilityLabel={church?.name || context?.church?.name || joinCode} />
          </View>
          <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(19), textAlign: "center" }}>{church?.name || context?.church?.name || joinCode}</Text>
          <View style={{ flexDirection: "row", alignItems: "center", gap: ui(8) }}>
            <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Giving as a guest")}</Text>
            <SmallButton tone="ghost" label={t("Change")} onPress={() => setPicking(true)} />
          </View>
        </View>
      ) : (
        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: ui(12), backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(14) }}>
          <View style={{ flex: 1, minWidth: ui(0) }}>
            <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Giving as a guest")}</Text>
            <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>{church?.name || context?.church?.name || joinCode}</Text>
          </View>
          <SmallButton tone="ghost" label={t("Change")} onPress={() => setPicking(true)} />
        </View>
      )}

      {/* sign-in bar */}
      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(8), paddingHorizontal: ui(12) }}>
        <Illo id="ob-cert" width={ui(40)} />
        <View style={{ flex: 1, minWidth: ui(0) }}>
          <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12.5) }}>{t("Sign in for receipts and your 18A")}</Text>
          <Text numberOfLines={1} style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Guests still get an email receipt")}</Text>
        </View>
        <SmallButton tone="action" label={t("Login")} onPress={() => navigation.navigate("LoginForm", { next: "Give" })} />
      </View>

      {error ? <EmptyState failed title={t("Couldn't load this church")} text={error} actionLabel={t("Try again")} onAction={load} /> : null}

      {/* funds */}
      {funds.length ? (
        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(8) }}>
          {shownFunds.map((fund, index) => {
            const isMore = moreCount > 0 && index === 7;
            if (isMore) {
              return (
                <Pressable key="more" accessibilityRole="button" onPress={() => setShowAllFunds(true)} style={({ pressed }) => ({ width: tileWidth, alignItems: "center", justifyContent: "center", gap: ui(4), backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(8), paddingHorizontal: ui(4), opacity: pressed ? 0.85 : 1 })}>
                  <View style={{ width: ui(44), height: ui(40), borderRadius: ui(12), backgroundColor: art.pale2, alignItems: "center", justifyContent: "center" }}>
                    <Text style={{ color: art.artDark, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>+{moreCount}</Text>
                  </View>
                  <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{t("More")}</Text>
                </Pressable>
              );
            }
            return (
              <Tile
                key={fund.id}
                label={fund.name || fund.code || "Fund"}
                icon={fundIconId(fund)}
                selected={selected?.id === fund.id}
                iconWidth={ui(44)}
                style={{ width: tileWidth, borderRadius: ui(16), paddingVertical: ui(8), paddingHorizontal: ui(4) }}
                onPress={() => setSelected(fund)}
              />
            );
          })}
        </View>
      ) : loading ? (
        <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), textAlign: "center" }}>{t("Loading funds\u2026")}</Text>
      ) : null}

      {/* amount */}
      <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "center", gap: ui(4), paddingTop: ui(6) }}>
        <Text style={{ color: palette.primary, fontFamily: fonts.bodyMedium, fontSize: ui(18) }}>R</Text>
        <TextInput
          value={amount}
          onChangeText={(raw) => setAmount(cleanAmount(raw))}
          keyboardType="decimal-pad"
          placeholder="0"
          placeholderTextColor={palette.faint}
          accessibilityLabel="Amount"
          style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(44), letterSpacing: -1.2, minWidth: ui(72), maxWidth: "72%", textAlign: "center", padding: ui(0) }}
        />
      </View>
      {amount && Number.isFinite(amt) && amt < MINIMUM_GIFT ? (
        <Text style={{ color: palette.danger, fontFamily: fonts.body, fontSize: ui(13), textAlign: "center" }}>Minimum gift amount is R{MINIMUM_GIFT}</Text>
      ) : null}
      <View style={{ flexDirection: "row", justifyContent: "center", gap: ui(6) }}>
        {QUICK.map((value) => {
          const on = Number(amount) === value;
          return (
            <Pressable key={value} accessibilityRole="button" onPress={() => setAmount(String(value))} style={({ pressed }) => ({ paddingVertical: ui(7), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: on ? palette.primary : palette.card, borderWidth: 1, borderColor: on ? palette.primary : palette.border, opacity: pressed ? 0.85 : 1 })}>
              <Text style={{ color: on ? palette.onPrimary : palette.text, fontFamily: fonts.body, fontSize: ui(12) }}>R{value}</Text>
            </Pressable>
          );
        })}
      </View>

      {/* once / weekly / monthly (recurring needs an account) */}
      <View style={{ flexDirection: "row", backgroundColor: palette.card, borderRadius: 999, padding: ui(4) }}>
        <View style={{ flex: 1, alignItems: "center", paddingVertical: ui(8), borderRadius: 999, backgroundColor: palette.primary }}>
          <Text style={{ color: palette.onPrimary, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{t("Once")}</Text>
        </View>
        {["Weekly", "Monthly"].map((label) => (
          <Pressable key={label} accessibilityRole="button" onPress={() => setLockNote(true)} style={{ flex: 1, flexDirection: "row", alignItems: "center", justifyContent: "center", gap: ui(3), paddingVertical: ui(8) }}>
            <Ionicons name="lock-closed" size={ui(11)} color={palette.faint} />
            <Text style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>{label}</Text>
          </Pressable>
        ))}
      </View>
      <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(13), opacity: lockNote ? 1 : 0.85 }}>{t("Recurring gifts need an account so you can pause or stop them.")}</Text>

      <View style={{ flex: 1 }} />
      <SundayCard
        church={church?.name || context?.church?.name}
        address={church?.town}
        times={times.length ? times : ["09:00"]}
        onDirections={church?.name ? () => Linking.openURL(`https://maps.apple.com/?q=${encodeURIComponent(`${church.name} ${church.town || ""}`)}`) : undefined}
      />
      <WideButton
        label={t("Confirm Gift")}
        disabled={!canConfirm}
        onPress={() =>
          navigation.navigate("GuestDetails", {
            joinCode,
            churchName: church?.name || context?.church?.name || "",
            fund: selected,
            amount: amt,
            pricing: context?.pricing || null,
          })
        }
      />
    </Screen>
  );
}

/* ---------------- Guest details ---------------- */
export function GuestDetailsScreen({ navigation, route }) {
  const { palette, fonts } = useTheme();
  const { t } = useI18n();
  const { joinCode, churchName, fund, amount, pricing } = route?.params || {};
  const [name, setName] = useState("");
  const [email, setEmail] = useState("");
  const [phone, setPhone] = useState("");
  const [anonymous, setAnonymous] = useState(false);
  const [remember, setRemember] = useState(true);
  const [error, setError] = useState("");
  const { fee, total } = feeFor(amount, pricing);

  useEffect(() => {
    getGuestDetails().then((d) => {
      if (!d) return;
      setName(d.name || "");
      setEmail(d.email || "");
      setPhone(d.phone || "");
    });
  }, []);

  const onPay = async () => {
    const n = name.trim();
    const e = email.trim();
    if (!n) return setError("Your name goes on the receipt.");
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(e)) return setError("We need a working email for your receipt.");
    setError("");
    if (remember) await setGuestDetails({ name: n, email: e, phone: phone.trim() });
    else await setGuestDetails(null);
    const checkoutUrl = buildGuestCheckoutUrl({ joinCode, fundCode: fund?.code, amount, anonymous, name: n, email: e, phone: phone.trim() });
    if (usesPaymentSheet) {
      // iPhone: the money is collected outside the app (App Store guideline 3.2.2 iv), so the giving page opens in
      // Safari with the fund, amount and details already filled in. The guest gets the thank-you page and receipt there.
      try {
        await openPaymentSheet(checkoutUrl, { tint: palette.primary, background: palette.background });
      } catch (err) {
        setError(err?.message || "Could not open the giving page");
      }
      return;
    }
    navigation.navigate("PaymentCheckout", {
      checkoutUrl,
      provider: "paystack",
      intent: { guest: true, amount, fundName: fund?.name, fundCode: fund?.code, recipientChurchName: churchName, joinCode, pricing: { donationAmount: amount, churpayFee: fee, totalCharged: total }, guestName: n, guestEmail: e, anonymous },
    });
  };

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1 }}>
      <Ttl
        title={t("Your details")}
        left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />}
        right={<Circ icon="close" label={t("Cancel")} onPress={() => navigation.navigate("Login")} />}
      />
      <Youre label={t("You're giving")} amount={money(amount)} sub={[fund?.name, "once", churchName].filter(Boolean).join(" · ")} />
      <Field label={t("Full name")} value={name} onChangeText={setName} placeholder={t("Your name")} autoCapitalize="words" textContentType="name" autoComplete="name" />
      <Field label={t("Email \u00b7 for your receipt")} value={email} onChangeText={setEmail} placeholder="you@church.org" keyboardType="email-address" autoCapitalize="none" textContentType="emailAddress" autoComplete="email" />
      <Field label={t("Phone \u00b7 optional")} value={phone} onChangeText={setPhone} placeholder="082 000 0000" keyboardType="phone-pad" textContentType="telephoneNumber" autoComplete="tel" />
      <OptToggle title={t("Give anonymously")} text={t("The church sees the gift, not your name")} value={anonymous} onValueChange={setAnonymous} />
      <OptToggle title={t("Remember me on this phone")} text={t("Next time you only choose an amount")} value={remember} onValueChange={setRemember} />
      {error ? <Text style={{ color: palette.danger, fontFamily: fonts.body, fontSize: ui(13) }}>{error}</Text> : null}
      <View style={{ flex: 1 }} />
      <WideButton icon="lock-closed" label={`Pay ${money(total || amount)}`} onPress={onPay} />
      <AltRow actions={[{ label: "Your details go on the receipt only.", muted: true, onPress: () => {} }]} />
    </Screen>
  );
}

/* ---------------- Guest success ---------------- */
export function GuestSuccessScreen({ navigation, route }) {
  const { palette, fonts, art } = useTheme();
  const { t } = useI18n();
  const intent = route?.params?.intent || {};
  const firstName = String(intent.guestName || "").trim().split(/\s+/)[0] || "";
  const onShare = async () => {
    const message = ["Churpay receipt", `Amount: ${money(intent.amount)}`, intent.fundName ? `Fund: ${intent.fundName}` : null, intent.recipientChurchName ? `Church: ${intent.recipientChurchName}` : null].filter(Boolean).join("\n");
    await Share.share({ title: "Churpay receipt", message });
  };
  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background} contentContainerStyle={{ flexGrow: 1 }}>
      <Ttl title={t("Gift complete")} right={<Circ icon="share-outline" label={t("Share receipt")} onPress={onShare} />} />
      <BigObj id="il-give" />
      <Youre label={firstName ? `Thank you, ${firstName}` : "Thank you"} amount={money(intent.amount)} sub={[intent.fundName, intent.recipientChurchName].filter(Boolean).join(" · ")} />
      <SumRows
        rows={[
          { label: "Amount", value: money(intent.amount) },
          intent.pricing?.churpayFee ? { label: "Fee", value: money(intent.pricing.churpayFee) } : null,
          intent.guestEmail ? { label: "Receipt", value: `Sent to ${intent.guestEmail}` } : null,
        ]}
      />
      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: art.pale2, borderRadius: ui(18), padding: ui(12) }}>
        <Illo id="ob-cert" width={ui(44)} />
        <View style={{ flex: 1, minWidth: ui(0), gap: ui(6) }}>
          <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12.5) }}>{t("Keep this gift on your record")}</Text>
          <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), lineHeight: ui(16) }}>An account holds your history and your 18A certificate. Your details are already filled in.</Text>
          <SmallButton label={t("Create account")} onPress={() => navigation.navigate("Register", { email: intent.guestEmail || "", fullName: intent.guestName || "" })} style={{ alignSelf: "flex-start" }} />
        </View>
      </View>
      <View style={{ flex: 1 }} />
      <AltRow actions={[{ label: "Share receipt", onPress: onShare }, { label: "Give again", onPress: () => navigation.navigate("GuestGive", { joinCode: intent.joinCode }) }]} />
    </Screen>
  );
}

/* ---------------- Scan ---------------- */
let cameraModule = null;
try { cameraModule = require("expo-camera"); } catch (_err) { cameraModule = null; }
const CameraView = cameraModule?.CameraView || cameraModule?.Camera || null;
const requestCamera = cameraModule?.requestCameraPermissionsAsync || cameraModule?.Camera?.requestCameraPermissionsAsync || null;

export const parseChurpayQr = (raw) => {
  const value = String(raw || "").trim();
  if (!value) return null;
  const link = value.match(/churpay\.com\/g\/([A-Za-z0-9-]+)(?:\?(.*))?/i);
  if (link) {
    const params = new URLSearchParams(link[2] || "");
    return { kind: "give", joinCode: link[1].toUpperCase(), fundCode: params.get("fund") || undefined, amount: params.get("amount") || undefined };
  }
  if (/^[A-Z]{2,12}-\d{3,8}$/i.test(value)) return { kind: "give", joinCode: value.toUpperCase() };
  if (/^https?:\/\/(www\.)?churpay\.com\//i.test(value)) return { kind: "url", url: value };
  return null;
};

export function ScanScreen({ navigation }) {
  const { palette, fonts, art } = useTheme();
  const { t } = useI18n();
  const [granted, setGranted] = useState(null);
  const [torch, setTorch] = useState(false);
  const lockRef = useRef(false);

  useEffect(() => {
    (async () => {
      try {
        const res = requestCamera ? await requestCamera() : null;
        setGranted(res ? res.status === "granted" || res.granted === true : false);
      } catch (_err) {
        setGranted(false);
      }
    })();
  }, []);

  const onScanned = ({ data }) => {
    if (lockRef.current) return;
    const parsed = parseChurpayQr(data);
    if (!parsed) return;
    lockRef.current = true;
    if (parsed.kind === "give") navigation.replace("GuestGive", { joinCode: parsed.joinCode, fundCode: parsed.fundCode, amount: parsed.amount });
    else Linking.openURL(parsed.url).catch(() => {}).finally(() => { lockRef.current = false; });
  };

  const corner = (style) => <View style={[{ position: "absolute", width: ui(40), height: ui(40), borderColor: "#09A895", borderWidth: 4 }, style]} />;

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor="#0E0F11" contentContainerStyle={{ flexGrow: 1 }}>
      <Ttl
        title={<Text style={{ color: "#FFFFFF" }}>{t("Scan")}</Text>}
        left={<Circ icon="close" label={t("Close")} background="#23272C" color="#FFFFFF" onPress={() => navigation.goBack()} />}
        right={CameraView ? <Circ icon={torch ? "flash" : "flash-outline"} label="Torch" background="#23272C" color="#FFFFFF" onPress={() => setTorch((t) => !t)} /> : null}
      />
      <View style={{ flex: 1, alignItems: "center", justifyContent: "center", gap: ui(14) }}>
        <View style={{ width: ui(240), height: ui(240), alignItems: "center", justifyContent: "center" }}>
          {CameraView && granted ? (
            <CameraView
              style={{ position: "absolute", left: ui(8), right: ui(8), top: ui(8), bottom: ui(8), borderRadius: ui(16), overflow: "hidden" }}
              facing="back"
              enableTorch={torch}
              barcodeScannerSettings={{ barcodeTypes: ["qr"] }}
              onBarcodeScanned={onScanned}
            />
          ) : (
            <View style={{ opacity: 0.55 }}><Illo id="ob-qr" width={ui(120)} /></View>
          )}
          {corner({ left: ui(0), top: ui(0), borderRightWidth: 0, borderBottomWidth: 0, borderTopLeftRadius: 8 })}
          {corner({ right: ui(0), top: ui(0), borderLeftWidth: 0, borderBottomWidth: 0, borderTopRightRadius: 8 })}
          {corner({ left: ui(0), bottom: ui(0), borderRightWidth: 0, borderTopWidth: 0, borderBottomLeftRadius: 8 })}
          {corner({ right: ui(0), bottom: ui(0), borderLeftWidth: 0, borderTopWidth: 0, borderBottomRightRadius: 8 })}
        </View>
        <Text style={{ color: "rgba(255,255,255,0.75)", fontFamily: fonts.body, fontSize: ui(13) }}>
          {granted === false ? "Allow the camera in Settings to scan" : "Point at a Churpay QR"}
        </Text>
      </View>
      <View style={{ flexDirection: "row", gap: ui(8) }}>
        <Pressable accessibilityRole="button" onPress={() => navigation.navigate("LoginForm", { next: "ChurchLife", tool: "checkIn" })} style={({ pressed }) => ({ flex: 1, height: ui(32), borderRadius: 999, backgroundColor: "#23272C", flexDirection: "row", alignItems: "center", justifyContent: "center", gap: ui(6), opacity: pressed ? 0.8 : 1 })}>
          <Ionicons name="business-outline" size={ui(14)} color="#FFFFFF" />
          <Text style={{ color: "#FFFFFF", fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{t("Church check-in")}</Text>
        </Pressable>
        <Pressable accessibilityRole="button" onPress={() => navigation.replace("GuestGive")} style={({ pressed }) => ({ flex: 1, height: ui(32), borderRadius: 999, backgroundColor: "#23272C", flexDirection: "row", alignItems: "center", justifyContent: "center", gap: ui(6), opacity: pressed ? 0.8 : 1 })}>
          <Ionicons name="heart-outline" size={ui(14)} color="#FFFFFF" />
          <Text style={{ color: "#FFFFFF", fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{t("Give at kiosk")}</Text>
        </Pressable>
      </View>
      <Pressable accessibilityRole="button" onPress={() => navigation.replace("GuestGive", { pick: true })} style={({ pressed }) => ({ alignSelf: "center", height: ui(32), paddingHorizontal: ui(14), borderRadius: 999, borderWidth: 1, borderColor: "rgba(255,255,255,0.35)", alignItems: "center", justifyContent: "center", marginTop: ui(4), marginBottom: ui(4), opacity: pressed ? 0.75 : 1 })}>
        <Text style={{ color: "#FFFFFF", fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{t("Enter join code instead")}</Text>
      </Pressable>
    </Screen>
  );
}

export default GuestGiveScreen;
