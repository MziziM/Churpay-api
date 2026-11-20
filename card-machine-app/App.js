// Churpay card-machine app: runs on WAPPoint PrintPOS/MiniPOS terminals beside their payment app (WiseCashier).
// Flow from the card-machine design (hardware/card-machine): start, amount and fund, who is giving, tap the card,
// thank you, close the service; plus linking the machine (once) and the usher's PIN.
// Look: the member app's own kit and illustrations (src/ui.js imports them from ../src), in the church's palette.
import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ActivityIndicator, Image, ScrollView, Text, View } from "react-native";
import { SafeAreaProvider, SafeAreaView } from "react-native-safe-area-context";
import { StatusBar } from "expo-status-bar";
import { useKeepAwake } from "expo-keep-awake";
import { useFonts, Figtree_300Light, Figtree_400Regular, Figtree_500Medium, Figtree_600SemiBold, Figtree_700Bold } from "@expo-google-fonts/figtree";
import { ApiError, api, linkMachine, loadPref, loadToken, savePref, saveToken } from "./src/api";
import { formatRand, pressKey, typedToRand } from "./src/money";
import { takeCardPayment } from "./src/terminal";
import {
  AltRow,
  Banner,
  BigObj,
  Card,
  CardArt,
  ChurchHeader,
  Circ,
  EmptyState,
  Field,
  FundBar,
  Illo,
  IllustrationProvider,
  Keypad,
  Line,
  PersonRow,
  Row,
  SearchBar,
  SectionLabel,
  SmallButton,
  StatusWord,
  SumRows,
  Tile,
  Ttl,
  WideButton,
  Youre,
  fundIconId,
  ui,
  useTheme,
} from "./src/ui";
import { setScaleBoost } from "../src/components/ui/scale";
import { C as NLC } from "../src/components/newlook/tokens";
import { Appearance, AppState, Dimensions } from "react-native";
// the card machine is light only (app.json userInterfaceStyle "light"); a phone or POS in dark mode turned the shared
// kit's colours dark and left dark text on a dark screen (founder 2026-11-11). Hold the whole app in light.
try { if (Appearance && typeof Appearance.setColorScheme === "function") Appearance.setColorScheme("light"); } catch (_e) {}
// bigger so the screens fill a POS machine or phone (founder 2026-11-11), by the height the app really has: a fifth
// bigger from 720 points up, nothing extra at 600 or less. On the machine Android's own bars take some of the screen, and
// a fixed fifth pushed the keypad under "Take R…" (founder: "keypad buttons hide behind take r0,00").
const boostFor = (h) => Math.max(1, Math.min(1.2, 1 + ((Number(h) || 0) - 600) / 600));
setScaleBoost(boostFor(Dimensions.get("window").height));
try { Dimensions.addEventListener("change", ({ window }) => setScaleBoost(boostFor(window && window.height))); } catch (_e) {}

const NEXT_GIFT_SECONDS = 8;
// The live Churpay logo (founder's Canva master, assets/brand/churpay-wordmark.png in the main app), placed as-is.
const WORDMARK = require("./assets/churpay-wordmark.png");

function firstName(name) {
  return String(name || "").trim().split(/\s+/)[0] || "";
}

function Screen({ children, scroll = false, gap = 12, footer }) {
  const { palette } = useTheme();
  const pad = { paddingHorizontal: ui(18), paddingTop: ui(12), paddingBottom: ui(16), gap: ui(gap) };
  return (
    <SafeAreaView style={{ flex: 1, backgroundColor: palette.background }} edges={["top", "bottom"]}>
      {scroll ? (
        <ScrollView contentContainerStyle={[pad, { flexGrow: 1 }]} keyboardShouldPersistTaps="handled">
          {children}
        </ScrollView>
      ) : (
        <View style={[pad, { flex: 1 }]}>{children}</View>
      )}
      {footer ? <View style={{ paddingHorizontal: ui(18), paddingBottom: ui(14), gap: ui(8) }}>{footer}</View> : null}
    </SafeAreaView>
  );
}

function Logo() {
  return <Image source={WORDMARK} accessibilityLabel="Churpay" resizeMode="contain" style={{ width: ui(132), height: ui(132) * (104 / 471), alignSelf: "center" }} />;
}

function Title({ children, center = true }) {
  const { palette, fonts } = useTheme();
  return <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(20), textAlign: center ? "center" : "left" }}>{children}</Text>;
}

const back = (onPress) => <Circ icon="chevron-back" label="Back" onPress={onPress} />;

// ---- Link the machine (once) --------------------------------------------------------------------------------
function LinkScreen({ note, onLinked }) {
  const [username, setUsername] = useState("");
  const [pin, setPin] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const submit = async () => {
    setBusy(true);
    setError("");
    try {
      await linkMachine(username, pin);
      await onLinked();
    } catch (err) {
      setError(err?.status === 401 || err?.status === 400 ? "That username or PIN is not right." : err?.message || "Could not link.");
    } finally {
      setBusy(false);
    }
  };
  return (
    <Screen
      scroll
      footer={<WideButton label="Link this device" loading={busy} disabled={!username.trim() || pin.length < 4} onPress={submit} />}
    >
      <Logo />
      <BigObj id="il-keys" height={ui(130)} width={ui(150)} />
      <Title>Link this device to your church</Title>
      {note ? <Banner icon="information-circle-outline" title="Not linked" text={note} /> : null}
      <Field label="Device username" value={username} onChangeText={setUsername} autoCapitalize="none" />
      <Field label="Device PIN" value={pin} onChangeText={(v) => setPin(v.replace(/\D+/g, "").slice(0, 6))} keyboardType="number-pad" secureTextEntry />
      <Line tone="danger">{error}</Line>
    </Screen>
  );
}

// ---- 1 Start ----------------------------------------------------------------------------------------------
// How this device takes cards: a WAPPoint card machine (WiseCashier) or this phone (Tap on Phone through Halo).
const ROUTES = {
  wisecashier: { title: "Card machine", meta: "" },
  halo: { title: "This phone (Tap on Phone)", meta: "" },
};
function routeReady(setup, route) {
  return route === "halo" ? setup?.halo?.ready === true : setup?.payment?.ready === true;
}

function StartScreen({ setup, service, usher, route, onChangeRoute, onChangeService, onUsher, onStart, onUnlink }) {
  const { palette } = useTheme();
  const { ushers, error: ushersError } = useUshers();
  const many = (setup.services || []).length > 1;
  const c = setup.church;
  return (
    <Screen
      scroll
      footer={
        <>
          <WideButton label="Start taking gifts" disabled={!usher} onPress={onStart} />
          <AltRow actions={[{ label: "Unlink this device", muted: true, onPress: onUnlink }]} />
        </>
      }
    >
      <Logo />
      <ChurchHeader name={c.name} logoUri={c.logoUrl} coverUrl={c.coverUrl} coverFocus={c.coverFocus} />
      <SectionLabel>Service</SectionLabel>
      <Row
        icon="ob-cal"
        title={service ? service.serviceName : "Today"}
        meta={service ? [service.location, "today"].filter(Boolean).join(" · ") : "No service today · gifts count for today"}
        trailing={many ? <SmallButton label="Change" tone="ghost" onPress={onChangeService} /> : null}
      />
      <SectionLabel>Usher</SectionLabel>
      {usher ? (
        <PersonRow name={usher.fullName} trailing={<SmallButton label="Change" tone="ghost" onPress={() => onUsher(null)} />} />
      ) : (
        <>
          {ushers === null && !ushersError ? <ActivityIndicator color={palette.primary} /> : null}
          {(ushers || []).map((u) => (
            <PersonRow key={u.id} name={u.fullName} onPress={() => onUsher(u)} />
          ))}
          {ushers && !ushers.length ? <Row icon="il-usher" title="No ushers yet" /> : null}
          {ushersError ? <Line tone="danger">{ushersError}</Line> : null}
        </>
      )}
      <SectionLabel>Takes cards with</SectionLabel>
      <Row
        icon="ob-coins"
        title={ROUTES[route]?.title || ROUTES.wisecashier.title}
        meta={ROUTES[route]?.meta || ROUTES.wisecashier.meta}
        trailing={<SmallButton label="Change" tone="ghost" onPress={onChangeRoute} />}
      />
      {!routeReady(setup, route) ? (
        <Banner icon="school-outline" title="Practice mode" />
      ) : null}
    </Screen>
  );
}

// ---- Usher sign-in ----------------------------------------------------------------------------------------
// The church's ushers (everyone with a PIN), kept up to date: asked again every 15 seconds and when the app comes
// back to the front. A failed refresh keeps the names already shown; only the first load reports an error.
function useUshers() {
  const [ushers, setUshers] = useState(null);
  const [error, setError] = useState("");
  useEffect(() => {
    let alive = true;
    let first = true;
    let failed = false;
    const load = () =>
      api("/card-machine/ushers")
        .then((d) => { if (!alive) return; setUshers(d.ushers || []); if (failed) { failed = false; setError(""); } })
        .catch((err) => { if (alive && (first || failed)) { failed = true; setError(err.message); } })
        .finally(() => { first = false; });
    load();
    const timer = setInterval(load, 15000);
    const sub = AppState.addEventListener("change", (state) => { if (state === "active") load(); });
    return () => { alive = false; clearInterval(timer); sub.remove(); };
  }, []);
  return { ushers, error };
}

// `start` is the usher already tapped on the start screen (founder 2026-11-20: "the flow is long"): the screen then
// opens on the PIN, and Back returns to the start screen instead of to a second list of names.
function UsherScreen({ start = null, onSignedIn, onBack }) {
  const { palette, art } = useTheme();
  const { ushers, error: loadError } = useUshers();
  const [picked, setPicked] = useState(start);
  const [pin, setPin] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const tryPin = async (value) => {
    setBusy(true);
    setError("");
    try {
      const d = await api("/card-machine/usher", { method: "POST", body: { memberId: picked.id, pin: value } });
      onSignedIn(d.usher);
    } catch (err) {
      setError(err.message);
      setPin("");
    } finally {
      setBusy(false);
    }
  };
  const onKey = (k) => {
    if (busy) return;
    const next = k === "back" ? pin.slice(0, -1) : /^\d$/.test(k) && pin.length < 4 ? pin + k : pin;
    setPin(next);
    if (next.length === 4 && next !== pin) tryPin(next);
  };
  if (!picked) {
    return (
      <Screen scroll gap={10}>
        <Ttl title="Usher sign-in" left={back(onBack)} />
        <BigObj id="il-usher" height={ui(110)} width={ui(130)} />
        <SectionLabel>Who is serving?</SectionLabel>
        {ushers === null && !loadError ? <ActivityIndicator color={palette.primary} /> : null}
        {(ushers || []).map((u) => (
          <PersonRow key={u.id} name={u.fullName} onPress={() => setPicked(u)} />
        ))}
        {ushers && !ushers.length ? (
          <EmptyState icon="il-usher" title="No ushers yet" />
        ) : null}
        <Line tone="danger">{loadError}</Line>
      </Screen>
    );
  }
  return (
    <Screen gap={12}>
      <Ttl title="Your PIN" left={back(() => { if (start) return onBack(); setPicked(null); setPin(""); setError(""); })} />
      <PersonRow name={picked.fullName} />
      <View style={{ flexDirection: "row", justifyContent: "center", gap: ui(14), paddingVertical: ui(16) }}>
        {[0, 1, 2, 3].map((i) => (
          <View key={i} style={{ width: ui(14), height: ui(14), borderRadius: ui(7), backgroundColor: i < pin.length ? palette.primary : art.pale }} />
        ))}
      </View>
      <Line tone="danger">{error}</Line>
      <View style={{ flex: 1 }} />
      <Keypad comma={false} onKey={onKey} />
    </Screen>
  );
}

// ---- 2 Amount and fund -----------------------------------------------------------------------------------
// Fixed, never scrolls (founder 2026-11-12: the screen moved up while typing an amount): the keys share the height
// that is left, so they always sit above "Take R…". No title or usher line on top (founder: "hide today"); the giver
// gets the room instead, as a search bar that opens the name search, or the chosen giver in a bigger row.
function AmountScreen({ setup, giver, typed, fundId, onKey, onFund, onWho, onTake, onClose }) {
  const amount = typedToRand(typed);
  const fund = (setup.funds || []).find((f) => f.id === fundId);
  return (
    <Screen
      gap={10}
      footer={<WideButton tone="action" label={amount > 0 ? `Take ${formatRand(amount)}` : "Type an amount"} disabled={!(amount > 0) || !giver || !fundId} onPress={onTake} />}
    >
      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(8), flexShrink: 0 }}>
        <View style={{ flex: 1, minWidth: 0 }}>
          {giver ? (
            giver.withoutName ? (
              <Row icon="ob-gift" title="No name" trailing={<SmallButton label="Change" tone="ghost" onPress={onWho} />} />
            ) : (
              <PersonRow big name={giver.name} meta={giver.detail} trailing={<SmallButton label="Change" tone="ghost" onPress={onWho} />} />
            )
          ) : (
            <SearchBar label="Search by phone or name" onPress={onWho} />
          )}
        </View>
        <Circ icon="stats-chart-outline" label="Close the service" size={48} onPress={onClose} />
      </View>
      <Youre label="Giving" amount={formatRand(amount)} sub={fund ? fund.name : "Choose a fund"} style={{ flexShrink: 0 }} />
      <ScrollView horizontal showsHorizontalScrollIndicator={false} style={{ flexGrow: 0, flexShrink: 0, marginHorizontal: ui(-18) }} contentContainerStyle={{ gap: ui(8), paddingHorizontal: ui(18), alignItems: "center" }}>
        {(setup.funds || []).map((f) => (
          <Tile key={f.id} label={f.name} icon={fundIconId(f)} selected={f.id === fundId} onPress={() => onFund(f.id)} iconWidth={ui(40)} style={{ width: ui(84) }} />
        ))}
      </ScrollView>
      <Keypad fill onKey={onKey} />
    </Screen>
  );
}

// ---- 3 Who is giving ---------------------------------------------------------------------------------------
function WhoScreen({ onPick, onBack }) {
  const { palette } = useTheme();
  const [q, setQ] = useState("");
  const [people, setPeople] = useState([]);
  const [searched, setSearched] = useState(false);
  const [error, setError] = useState("");
  const [visitor, setVisitor] = useState(null); // { name, phone } while adding a visitor
  const seq = useRef(0);
  const searchRef = useRef(null);
  // the usher came here to type a name: the field is ready, keyboard up
  useEffect(() => {
    if (visitor) return undefined;
    const t = setTimeout(() => searchRef.current?.focus?.(), 250);
    return () => clearTimeout(t);
  }, [visitor]);
  useEffect(() => {
    const mine = ++seq.current;
    if (q.trim().length < 2) {
      setPeople([]);
      setSearched(false);
      return undefined;
    }
    const t = setTimeout(() => {
      api(`/card-machine/people?q=${encodeURIComponent(q.trim())}`)
        .then((d) => {
          if (mine !== seq.current) return;
          setPeople(d.people || []);
          setSearched(true);
        })
        .catch((err) => setError(err.message));
    }, 250);
    return () => clearTimeout(t);
  }, [q]);
  if (visitor) {
    return (
      <Screen
        scroll
        footer={
          <WideButton
            label="Use this visitor"
            disabled={visitor.name.trim().length < 2}
            onPress={() => onPick({ visitorName: visitor.name.trim(), visitorPhone: visitor.phone.trim(), visitorEmail: (visitor.email || "").trim(), name: visitor.name.trim(), detail: "Visitor" })}
          />
        }
      >
        <Ttl title="Add a visitor" left={back(() => setVisitor(null))} />
        <BigObj id="il-greeter" height={ui(110)} width={ui(130)} />
        <Field label="Name and surname" value={visitor.name} onChangeText={(v) => setVisitor({ ...visitor, name: v })} />
        <Field label="Phone for the receipt (optional)" value={visitor.phone} onChangeText={(v) => setVisitor({ ...visitor, phone: v })} keyboardType="phone-pad" />
        <Field label="Email for the receipt (optional)" value={visitor.email || ""} onChangeText={(v) => setVisitor({ ...visitor, email: v })} keyboardType="email-address" autoCapitalize="none" />
      </Screen>
    );
  }
  return (
    <Screen scroll gap={10}>
      <Ttl title="Who is giving?" left={back(onBack)} />
      <Field label="Search by phone or name" value={q} onChangeText={setQ} autoCapitalize="words" inputRef={searchRef} returnKeyType="search" />
      {people.length ? (
        <Card>
          {people.map((p, i) => {
            const detail = [p.phoneMasked, "member"].filter(Boolean).join(" · ");
            return <PersonRow key={p.id} flat first={i === 0} name={p.fullName} meta={detail} onPress={() => onPick({ memberId: p.id, name: p.fullName, detail })} trailing={<Text style={{ fontSize: ui(22), color: palette.faint }}>›</Text>} />;
          })}
        </Card>
      ) : null}
      {searched && !people.length ? <Line>No one found.</Line> : null}
      <Line tone="danger">{error}</Line>
      <Card>
        <Row flat first icon="ob-greeter" title="Add a visitor" onPress={() => setVisitor({ name: "", phone: "", email: "" })} />
        <Row flat icon="ob-gift" title="Visitor or prefers not to say" onPress={() => onPick({ withoutName: true, name: "No name" })} />
      </Card>
    </Screen>
  );
}

// ---- 4 Tap the card ----------------------------------------------------------------------------------------
function TapScreen({ label, amount, state, message, onCancel, onRetry }) {
  const failed = state === "failed";
  // "checking": the machine's answer was unclear and we ask Churpay for WAPPoint's word.
  // "unclear": still no word. The card may have been charged, so there is no "Try again" here.
  const unclear = state === "unclear";
  if (state === "checking" || unclear) {
    return (
      <Screen footer={unclear ? <WideButton label="Next gift" onPress={onCancel} /> : null}>
        <View style={{ flex: 1, justifyContent: "center", gap: ui(16) }}>
          <BigObj id="il-give" wait={!unclear} height={ui(170)} width={ui(180)} />
          <Youre label={label} amount={formatRand(amount)} />
          <Title>{unclear ? "Payment not confirmed yet" : "Checking with the bank"}</Title>
          <Line>
            {unclear
              ? "Don't take the card again. Ask the giver to check their banking app. If the money left their account, the gift is recorded by itself when WAPPoint confirms it."
              : ""}
          </Line>
        </View>
      </Screen>
    );
  }
  return (
    <Screen
      footer={
        failed ? (
          <>
            <WideButton label="Try again" onPress={onRetry} />
            <WideButton label="Back" tone="ghost" onPress={onCancel} />
          </>
        ) : (
          <WideButton label="Cancel" tone="ghost" onPress={onCancel} disabled={state === "terminal"} />
        )
      }
    >
      <View style={{ flex: 1, justifyContent: "center", gap: ui(16) }}>
        <BigObj id="il-give" wait={!failed} fail={failed} height={ui(170)} width={ui(180)} />
        <Youre label={label} amount={formatRand(amount)} />
        {failed ? (
          <>
            <Title>Not paid</Title>
            <Line>{message || "The card was not charged."}</Line>
          </>
        ) : (
          <>
            <Title>{state === "working" ? "Getting ready for the card" : "Tap, insert or swipe"}</Title>
          </>
        )}
      </View>
    </Screen>
  );
}

// Asks Churpay for the gift's status every 3 s for up to a minute, after an unclear machine answer.
// Only WAPPoint's signed notice moves a gift to PAID, so this never trusts the machine.
async function waitForBank(giftId) {
  for (let i = 0; i < 20; i += 1) {
    await new Promise((r) => setTimeout(r, 3000));
    try {
      const d = await api(`/card-machine/gifts/${giftId}`);
      if (d?.gift?.status && d.gift.status !== "PENDING") return d.gift.status;
    } catch (_err) {
      // no signal yet; keep waiting
    }
  }
  return "PENDING";
}

// ---- 5 Thank you -------------------------------------------------------------------------------------------
function DoneScreen({ gift, giver, fundName, practice, onNext }) {
  const { palette, fonts } = useTheme();
  const [left, setLeft] = useState(NEXT_GIFT_SECONDS);
  const [status, setStatus] = useState(gift.status);
  useEffect(() => {
    const t = setInterval(() => setLeft((s) => s - 1), 1000);
    return () => clearInterval(t);
  }, []);
  useEffect(() => {
    if (left <= 0) onNext();
  }, [left, onNext]);
  useEffect(() => {
    if (practice) return undefined;
    let stop = false;
    (async () => {
      for (let i = 0; i < 6 && !stop; i += 1) {
        try {
          const d = await api(`/card-machine/gifts/${gift.id}`);
          if (stop) return;
          setStatus(d.gift.status);
          if (d.gift.status === "PAID") return;
        } catch (_err) {
          // the office still sees it once the bank confirms
        }
        await new Promise((r) => setTimeout(r, 1300));
      }
    })();
    return () => {
      stop = true;
    };
  }, [gift.id, practice]);
  const named = giver && !giver.withoutName;
  const receipt = practice ? (
    <StatusWord kind="off">Practice: nothing recorded</StatusWord>
  ) : !named ? (
    <StatusWord kind="soft">No receipt</StatusWord>
  ) : status === "PAID" ? (
    <StatusWord kind="ok">Sent on WhatsApp + app</StatusWord>
  ) : (
    <StatusWord kind="wait">Sent when the bank confirms</StatusWord>
  );
  return (
    <Screen
      footer={
        <>
          <WideButton label="Next gift" onPress={onNext} />
          <Line tone="faint">{`Next gift starts in ${Math.max(0, left)} s`}</Line>
        </>
      }
    >
      <BigObj id="il-give" height={ui(150)} width={ui(170)} />
      <Title>{named ? `Thank you, ${firstName(giver.name)}` : "Thank you"}</Title>
      <Line>{`${formatRand(gift.amount)} to ${fundName}`}</Line>
      <SumRows
        rows={[
          {
            label: "Card",
            value: (
              <View style={{ flexDirection: "row", alignItems: "center", gap: ui(8) }}>
                <CardArt width={ui(30)} />
                <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{gift.cardLast4 ? `•• ${gift.cardLast4}` : "Card"}</Text>
              </View>
            ),
          },
          { label: "Reference", value: gift.reference },
          { label: "Receipt", value: receipt },
          { label: "18A", value: practice ? "Practice" : named && giver.memberId ? "Counts on the year's certificate" : "Not on a certificate" },
        ]}
      />
      {practice ? <Banner icon="school-outline" title="Practice" /> : null}
    </Screen>
  );
}

// ---- 6 Close the service -----------------------------------------------------------------------------------
function CloseScreen({ setup, service, usher, onBack, onClosed }) {
  const { palette, fonts } = useTheme();
  const [sum, setSum] = useState(null);
  const [error, setError] = useState("");
  useEffect(() => {
    api(`/card-machine/summary${service ? `?serviceId=${service.id}` : ""}`)
      .then(setSum)
      .catch((err) => setError(err.message));
  }, [service]);
  const top = sum && sum.funds.length ? Math.max(...sum.funds.map((f) => f.amount)) : 0;
  const fundByName = new Map((setup.funds || []).map((f) => [f.name, f]));
  return (
    <Screen
      scroll
      footer={
        <>
          <WideButton label="Close the service" tone="action" onPress={onClosed} />
          <WideButton label="Back to gifts" tone="ghost" onPress={onBack} />
        </>
      }
    >
      <Ttl title={`Close ${service ? service.serviceName : "today"}`} left={back(onBack)} />
      <Line tone="faint" center={false}>{`${firstName(usher.fullName)} · this device only`}</Line>
      {/* the demo's total (.c-tot): white card, small caps label, the big light number, one quiet line */}
      <Card style={{ paddingVertical: ui(14), paddingHorizontal: ui(16), gap: ui(2) }}>
        <SectionLabel style={{ marginTop: 0, marginBottom: 0 }}>Card gifts</SectionLabel>
        <Text style={{ color: palette.text, fontFamily: "Figtree_300Light", fontSize: ui(34), letterSpacing: -1 }}>{sum ? formatRand(sum.total) : "…"}</Text>
        <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(13) }}>
          {sum ? `${sum.count} gift${sum.count === 1 ? "" : "s"} · ${sum.withoutName} without a name` : "Adding up"}
        </Text>
      </Card>
      {sum && sum.funds.length ? (
        <>
          <SectionLabel>By fund</SectionLabel>
          <Card>
            {sum.funds.map((f, i) => (
              <View key={f.name} style={{ flexDirection: "row", alignItems: "center", gap: ui(11), paddingVertical: ui(10), borderTopWidth: i ? 1 : 0, borderTopColor: palette.border }}>
                <View style={{ width: ui(44), height: ui(44), borderRadius: ui(13), backgroundColor: NLC.soft, alignItems: "center", justifyContent: "center" }}>
                  <Illo id={fundIconId(fundByName.get(f.name) || { name: f.name })} width={ui(32)} paper={NLC.soft} />
                </View>
                <View style={{ flex: 1, minWidth: 0 }}>
                  <View style={{ flexDirection: "row", justifyContent: "space-between", gap: ui(8) }}>
                    <Text numberOfLines={1} style={{ flex: 1, color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(15) }}>{f.name}</Text>
                    <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(15) }}>{formatRand(f.amount)}</Text>
                  </View>
                  <FundBar pct={top ? (f.amount / top) * 100 : 0} />
                </View>
              </View>
            ))}
          </Card>
        </>
      ) : null}
      {sum && !sum.funds.length ? <EmptyState icon="ob-coins" title="No card gifts yet" /> : null}
      {sum && sum.waitingForBank ? (
        <Banner illo="ob-clock" title={`${sum.waitingForBank} gift${sum.waitingForBank === 1 ? "" : "s"} waiting for the bank`} />
      ) : null}
      <Line tone="danger">{error}</Line>
      <Banner illo="ob-bank" title={`Money lands in ${setup.church.name}'s bank in 1–2 days`} />
    </Screen>
  );
}

// ---- App ---------------------------------------------------------------------------------------------------
function CardMachine({ setup, setSetup }) {
  useKeepAwake();
  const { palette } = useTheme();
  const [phase, setPhase] = useState("boot");
  const [note, setNote] = useState("");
  const [serviceIdx, setServiceIdx] = useState(0);
  const [usher, setUsher] = useState(null);
  const [usherStart, setUsherStart] = useState(null);
  const [giver, setGiver] = useState(null);
  const [typed, setTyped] = useState("");
  const [fundId, setFundId] = useState(null);
  const [giftsSoFar, setGiftsSoFar] = useState(0);
  const [tap, setTap] = useState({ state: "working", message: "" });
  const [done, setDone] = useState(null);
  const [route, setRoute] = useState("wisecashier");
  const cancelled = useRef(false);

  const service = setup?.services?.[serviceIdx] || null;
  const fund = useMemo(() => (setup?.funds || []).find((f) => f.id === fundId) || null, [setup, fundId]);

  const loadSetup = useCallback(async () => {
    setNote("");
    try {
      const d = await api("/card-machine/setup");
      setSetup(d);
      setFundId((cur) => cur || d.funds?.[0]?.id || null);
      // this device's choice; first time: a phone with only Tap on Phone ready starts on Halo
      const saved = await loadPref("route");
      setRoute(saved === "halo" || saved === "wisecashier" ? saved : d.halo?.ready && !d.payment?.ready ? "halo" : "wisecashier");
      setPhase("start");
    } catch (err) {
      if (err instanceof ApiError && (err.status === 401 || err.status === 403)) {
        await saveToken(null);
        if (err.code === "CARD_MACHINE_OFF" || err.code === "NOT_A_CARD_MACHINE") setNote(err.message);
        setPhase("link");
      } else {
        setNote(err.message);
        setPhase("offline");
      }
    }
  }, [setSetup]);

  useEffect(() => {
    loadToken().then((t) => (t ? loadSetup() : setPhase("link")));
  }, [loadSetup]);

  const nextGift = useCallback(() => {
    setGiver(null);
    setTyped("");
    setDone(null);
    setPhase("amount");
  }, []);

  const take = async () => {
    cancelled.current = false;
    setTap({ state: "working", message: "" });
    setPhase("tap");
    let created;
    try {
      created = await api("/card-machine/gifts", {
        method: "POST",
        body: {
          amount: typedToRand(typed),
          fundId,
          serviceId: service?.id || null,
          usherId: usher.id,
          route,
          giver: giver.memberId ? { memberId: giver.memberId } : giver.visitorName ? { visitorName: giver.visitorName, visitorPhone: giver.visitorPhone, visitorEmail: giver.visitorEmail } : { withoutName: true },
        },
      });
    } catch (err) {
      setTap({ state: "failed", message: err.message });
      return;
    }
    if (cancelled.current) {
      api(`/card-machine/gifts/${created.gift.id}/terminal-result`, { method: "POST", body: { result: "K026", resultMsg: "Cancelled on Churpay before the card" } }).catch(() => {});
      return;
    }
    setTap({ state: "terminal", message: "" });
    const answer = await takeCardPayment(created.terminal);
    // a practice answer is sent as PRACTICE so the server closes the gift instead of waiting for the bank
    const report = answer.practice ? { result: "PRACTICE", resultMsg: "Practice mode", transData: answer.transData } : answer;
    const body =
      !answer.practice && answer.route === "halo"
        ? { route: "halo", ...(answer.halo || {}) }
        : { result: report.result, resultMsg: report.resultMsg, transData: JSON.stringify(report.transData || {}) };
    api(`/card-machine/gifts/${created.gift.id}/terminal-result`, { method: "POST", body }).catch(() => {});
    if (!answer.approved && answer.unclear && !answer.practice) {
      // The card may have been charged: wait for WAPPoint's signed notice instead of calling it failed.
      setTap({ state: "checking", message: "" });
      const status = await waitForBank(created.gift.id);
      if (status === "PAID") {
        setGiftsSoFar((n) => n + 1);
        setDone({ gift: { ...created.gift, status, cardLast4: answer.cardLast4 }, practice: false });
        setPhase("done");
      } else if (status === "FAILED" || status === "CANCELLED") {
        setTap({ state: "failed", message: "The bank says the card was not charged." });
      } else {
        setTap({ state: "unclear", message: "" });
      }
      return;
    }
    if (!answer.approved) {
      setTap({ state: "failed", message: answer.resultMsg || (answer.cancelled ? "Cancelled. The card was not charged." : "The card was declined.") });
      return;
    }
    setGiftsSoFar((n) => n + 1);
    setDone({ gift: { ...created.gift, cardLast4: answer.cardLast4 }, practice: Boolean(answer.practice) });
    setPhase("done");
  };

  if (phase === "boot") {
    return (
      <View style={{ flex: 1, alignItems: "center", justifyContent: "center", gap: ui(16), backgroundColor: palette.background }}>
        <Logo />
        <ActivityIndicator color={palette.primary} />
      </View>
    );
  }
  if (phase === "offline") {
    return (
      <Screen footer={<WideButton label="Try again" onPress={loadSetup} />}>
        <Logo />
        <EmptyState icon="ob-globe" failed title="Cannot reach Churpay" text={note} />
      </Screen>
    );
  }
  if (phase === "link") return <LinkScreen note={note} onLinked={loadSetup} />;
  if (phase === "start") {
    return (
      <StartScreen
        setup={setup}
        service={service}
        usher={usher}
        route={route}
        onChangeRoute={() => {
          const next = route === "halo" ? "wisecashier" : "halo";
          setRoute(next);
          savePref("route", next);
        }}
        onChangeService={() => setServiceIdx((i) => (i + 1) % Math.max(1, setup.services.length))}
        onUsher={(u) => {
          setUsherStart(u || null);
          setPhase("usher");
        }}
        onStart={() => {
          setGiftsSoFar(0);
          nextGift();
        }}
        onUnlink={async () => {
          await saveToken(null);
          setUsher(null);
          setSetup(null);
          setPhase("link");
        }}
      />
    );
  }
  if (phase === "usher") {
    return (
      <UsherScreen
        start={usherStart}
        onBack={() => setPhase("start")}
        onSignedIn={(u) => {
          // straight to the gift screen: no second "Start taking gifts" tap
          setUsher(u);
          setGiftsSoFar(0);
          nextGift();
        }}
      />
    );
  }
  if (phase === "amount") {
    return (
      <AmountScreen
        setup={setup}
        giver={giver}
        typed={typed}
        fundId={fundId}
        onKey={(k) => setTyped((t) => pressKey(t, k, { maxRand: setup.maxGift || 50000 }))}
        onFund={setFundId}
        onWho={() => setPhase("who")}
        onTake={take}
        onClose={() => setPhase("close")}
      />
    );
  }
  if (phase === "who") {
    return (
      <WhoScreen
        onBack={() => setPhase("amount")}
        onPick={(g) => {
          setGiver(g);
          setPhase("amount");
        }}
      />
    );
  }
  if (phase === "tap") {
    return (
      <TapScreen
        label={`${giver?.withoutName ? "No name" : giver?.name || ""} · ${fund?.name || ""}`}
        amount={typedToRand(typed)}
        state={tap.state}
        message={tap.message}
        onCancel={() => {
          cancelled.current = true;
          setPhase("amount");
        }}
        onRetry={take}
      />
    );
  }
  if (phase === "done" && done) {
    return <DoneScreen gift={done.gift} giver={giver} fundName={fund?.name || ""} practice={done.practice} onNext={nextGift} />;
  }
  if (phase === "close") {
    return (
      <CloseScreen
        setup={setup}
        service={service}
        usher={usher}
        onBack={() => setPhase("amount")}
        onClosed={() => {
          setUsher(null);
          setPhase("start");
        }}
      />
    );
  }
  return null;
}

export default function App() {
  const [loaded] = useFonts({ Figtree_300Light, Figtree_400Regular, Figtree_500Medium, Figtree_600SemiBold, Figtree_700Bold });
  const [setup, setSetup] = useState(null);
  if (!loaded) return null;
  return (
    <SafeAreaProvider>
      <StatusBar style="dark" />
      {/* the church's picture palette, as in its app */}
      <IllustrationProvider palette={setup?.church?.illustrationPalette || undefined} dark={false}>
        <CardMachine setup={setup} setSetup={setSetup} />
      </IllustrationProvider>
    </SafeAreaProvider>
  );
}
