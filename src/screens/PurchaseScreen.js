// Purchase in the app (founder 2026-10-27, step 3). A ministry leader asks to buy something and later says it
// arrived; the pastor gives their yes from here. Quotes, orders, invoices and paying stay with the church office in
// the portal (Money › Purchase). API: /api/admin/purchase (churpay-api/src/routes.purchase.js). Locked app language:
// Ttl, Row, StatusWord, WideButton, SumRows, OptToggle, pop-ups through appAlert.
import React, { useCallback, useContext, useEffect, useState } from "react";
import { ActivityIndicator, BackHandler, Linking, Text, View } from "react-native";
import * as WebBrowser from "expo-web-browser";
import { Screen } from "../components/ui/Screen";
import { TextField } from "../components/ui/TextField";
import { useTheme } from "../components/ui/theme";
import { useI18n } from "../lib/i18n";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, Row, StatusWord, SectionLabel, EmptyState, WideButton, Chips, Illo, SumRows, OptToggle } from "../components/ui/sunset";
import { getPurchase, askToBuy, decidePurchase, receivePurchase } from "../api";
import { AuthContext } from "../context/AuthContext";
import { appAlert } from "../components/ui/notice";

const STEP = { TREASURER: "Treasurer", PASTOR: "Pastor", COUNCIL: "Council or committee" };
const WHEN = [
  { key: "7", label: "In a week" },
  { key: "14", label: "In two weeks" },
  { key: "30", label: "In a month" },
  { key: "", label: "No rush" },
];
// a no-break space between the thousands, so "R12 800" never splits over two lines
const rand = (n) => "R" + Math.round(Number(n) || 0).toLocaleString("en-ZA").replace(/[\u00a0\u202f,]/g, "\u00a0");
// Links on asks and quotes (founder 2026-11-10): the store's page opens inside the app, like the payment page.
const hostOf = (url) => {
  try { return new URL(url).hostname.replace(/^www\./, ""); } catch { return ""; }
};
const openLink = async (url, color) => {
  if (!url) return;
  try {
    await WebBrowser.openBrowserAsync(url, { presentationStyle: WebBrowser.WebBrowserPresentationStyle.PAGE_SHEET, controlsColor: color, toolbarColor: undefined });
  } catch {
    Linking.openURL(url).catch(() => {});
  }
};
const dayOf = (iso) => {
  if (!iso) return "";
  const d = new Date(String(iso).slice(0, 10) + "T12:00:00");
  return Number.isNaN(d.getTime()) ? "" : d.toLocaleDateString("en-ZA", { day: "numeric", month: "short", year: "numeric" });
};
const inDays = (n) => {
  const d = new Date();
  d.setDate(d.getDate() + Number(n));
  return d.toISOString().slice(0, 10);
};
function illoFor(x) {
  const t = `${x?.title || ""} ${x?.category || ""}`.toLowerCase();
  if (/mixer|sound|speaker|mic/.test(t)) return "ob-mixer";
  if (/chair/.test(t)) return "ob-chair";
  if (/food|parcel|grocer/.test(t)) return "ob-bowl";
  if (/laptop|computer|printer/.test(t)) return "ob-laptop";
  if (/project|screen/.test(t)) return "ob-projector";
  if (/bus|car|vehicle|fuel/.test(t)) return "ob-car";
  if (/light/.test(t)) return "ob-lights";
  return "ob-checklist";
}
// where it stands, in the words the portal uses
function stageWord(x, mine) {
  if (mine) return ["wait", "Your turn"];
  const o = x.order;
  if (x.status === "PAID" || o?.paidAt) return ["ok", "Paid"];
  if (x.status === "ORDERED") {
    if (!o?.receivedAll) return ["wait", o?.receivedAt ? "Part here" : "Ordered"];
    return ["ok", "Arrived"];
  }
  if (x.status === "AWAITING_APPROVAL") return ["wait", STEP[x.waitingFor] || "Waiting"];
  if (x.status === "APPROVED") return ["ok", "Approved"];
  if (x.status === "QUOTING") return ["wait", "Getting quotes"];
  if (x.status === "REJECTED") return ["late", "Declined"];
  return ["off", "Cancelled"];
}

export function PurchaseScreen({ navigation, route }) {
  const { palette, fonts, typography, radius, art } = useTheme();
  const { t } = useI18n();
  const auth = useContext(AuthContext);
  const profile = auth?.profile || null;
  const meId = profile?.id || null;
  const role = String(profile?.role || "").toLowerCase();
  const [data, setData] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [mode, setMode] = useState("list"); // list | ask
  const [openId, setOpenId] = useState(route?.params?.openId || null);
  const [busy, setBusy] = useState("");
  const [notice, setNotice] = useState("");
  const [form, setForm] = useState({ title: "", reason: "", estimate: "", when: "14", ministryId: "", link: "" });
  const [notRelated, setNotRelated] = useState(false);
  const [note, setNote] = useState("");

  const load = useCallback(async () => {
    setError("");
    setLoading(true);
    try {
      setData(await getPurchase());
    } catch (e) {
      setError(e?.message || t("Could not load Purchase."));
    } finally {
      setLoading(false);
    }
  }, [t]);
  useEffect(() => { load(); }, [load]);

  const leave = useCallback(() => {
    if (navigation.canGoBack()) navigation.goBack();
    else navigation.navigate("MemberTabs");
  }, [navigation]);
  const close = useCallback(() => { setOpenId(null); setNote(""); setNotRelated(false); }, []);
  useEffect(() => {
    if (!openId && mode === "list") return undefined;
    const sub = BackHandler.addEventListener("hardwareBackPress", () => { if (openId) close(); else setMode("list"); return true; });
    return () => sub.remove();
  }, [openId, mode, close]);

  const label = { color: palette.muted, fontFamily: fonts.body, fontSize: typography.tiny };
  const body = { color: palette.text, fontFamily: fonts.body, fontSize: typography.small, lineHeight: ui(19) };
  const cardStyle = { backgroundColor: palette.card, borderRadius: radius.lg, padding: ui(14), gap: ui(10) };
  const requests = Array.isArray(data?.requests) ? data.requests : [];
  const access = data?.access?.state || "";
  const isOn = access === "INCLUDED" || access === "ADDON" || access === "TRIAL"; // TRIAL: the free month on Growth
  const myTurn = (x) => x.status === "AWAITING_APPROVAL" && (x.waitingRoles || []).includes(role);
  const set = (k, v) => setForm((f) => ({ ...f, [k]: v }));

  const submitAsk = async () => {
    if (busy) return;
    if (!form.title.trim()) { appAlert(t("Ask to buy"), t("Say what you need to buy.")); return; }
    if (!form.estimate.trim()) { appAlert(t("Ask to buy"), t("Give about how much it costs, in rand.")); return; }
    setBusy("ask");
    try {
      const out = await askToBuy({ title: form.title, reason: form.reason, estimate: form.estimate, neededBy: form.when ? inDays(form.when) : null, ministryId: form.ministryId || null, link: form.link.trim() || undefined });
      setForm({ title: "", reason: "", estimate: "", when: "14", ministryId: "", link: "" });
      setMode("list");
      setNotice(t("Asked · {ref}. The church office gets the quotes.", { ref: out?.ref || "" }));
      await load();
    } catch (e) {
      appAlert(t("Ask to buy"), e?.message || t("Something went wrong."));
    } finally {
      setBusy("");
    }
  };
  const decide = async (x, decision) => {
    if (busy) return;
    if (decision === "APPROVE" && !notRelated) { appAlert(t("Purchase"), t("Confirm you are not related to the supplier and gain nothing from this.")); return; }
    if (decision === "REJECT" && !note.trim()) { appAlert(t("Purchase"), t("Say why, so the person who asked knows.")); return; }
    setBusy(decision);
    try {
      const out = await decidePurchase(x.id, { decision, notRelated, note });
      close();
      setNotice(out?.status === "REJECTED" ? t("Declined. The person who asked is told why.") : out?.status === "APPROVED" ? t("Approved. The church office can order it now.") : t("Approved. It goes to the next person."));
      await load();
    } catch (e) {
      appAlert(t("Purchase"), e?.message || t("Something went wrong."));
    } finally {
      setBusy("");
    }
  };
  const received = async (x, all) => {
    if (busy) return;
    if (!all && !note.trim()) { appAlert(t("Purchase"), t("Say what is still missing.")); return; }
    setBusy(all ? "all" : "part");
    try {
      await receivePurchase(x.id, { all, note });
      close();
      setNotice(all ? t("Thank you. The church office can pay the supplier now.") : t("Noted. The church office will follow up what is missing."));
      await load();
    } catch (e) {
      appAlert(t("Purchase"), e?.message || t("Something went wrong."));
    } finally {
      setBusy("");
    }
  };

  const open = openId ? requests.find((x) => String(x.id) === String(openId)) : null;
  if (open) {
    const x = open;
    const mine = myTurn(x);
    const [kind, word] = stageWord(x, mine);
    const chosen = (x.quotes || []).find((q) => q.id === x.chosenQuoteId);
    const canReceive = x.order && !x.order.paidAt && !x.order.receivedAll && (String(x.requestedBy) === String(meId) || role === "pastor");
    return (
      <Screen>
        <Ttl title={t("Purchase")} left={<Circ icon="chevron-back" label={t("Back")} onPress={close} />} />
        <View style={[cardStyle, { flexDirection: "row", alignItems: "center", gap: ui(12) }]}>
          <Illo id={illoFor(x)} width={ui(48)} />
          <View style={{ flex: 1, gap: ui(4) }}>
            <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium || fonts.body, fontSize: ui(16), lineHeight: ui(21) }}>{`${x.title} · ${rand(x.amount)}`}</Text>
            <StatusWord kind={kind}>{t(word)}</StatusWord>
          </View>
        </View>
        <SumRows
          rows={[
            { label: t("Number"), value: x.ref },
            x.requestedByName ? { label: t("Asked by"), value: x.requestedByName } : null,
            x.ministryName ? { label: t("Ministry"), value: x.ministryName } : null,
            x.neededBy ? { label: t("Needed by"), value: dayOf(x.neededBy) } : null,
            chosen ? { label: t("Supplier"), value: `${chosen.supplierName} · ${rand(chosen.amount)}` } : null,
            { label: t("Quotes"), value: `${(x.quotes || []).length} / ${x.quotesNeeded}` },
            x.order ? { label: t("Order"), value: x.order.poNumber } : null,
          ]}
        />
        {x.reason ? (
          <View style={cardStyle}>
            <Text style={label}>{t("Why")}</Text>
            <Text style={body}>{x.reason}</Text>
          </View>
        ) : null}
        {x.linkUrl ? <Row icon="ob-laptop" title={t("See it online")} meta={hostOf(x.linkUrl)} onPress={() => openLink(x.linkUrl, palette.primary)} /> : null}
        {x.splitNote ? (
          <View style={[cardStyle, { backgroundColor: art.pale2 }]}>
            <StatusWord kind="late">{t("Split order?")}</StatusWord>
            <Text style={body}>{x.splitNote}</Text>
          </View>
        ) : null}
        {x.chooseReason ? (
          <View style={cardStyle}>
            <Text style={label}>{t("Not the cheapest quote, because")}</Text>
            <Text style={body}>{x.chooseReason}</Text>
          </View>
        ) : null}
        {(x.quotes || []).length ? (
          <>
            <SectionLabel>{t("Quotes")}</SectionLabel>
            {x.quotes.map((q) => (
              <Row key={q.id} icon={q.linkUrl ? "ob-laptop" : "ob-statement"} title={`${q.supplierName} · ${rand(q.amount)}`} meta={[q.deliveryDays != null ? t("{n} days to deliver", { n: q.deliveryDays }) : null, q.linkUrl ? t("Open {site}", { site: hostOf(q.linkUrl) }) : null].filter(Boolean).join(" · ") || null} onPress={q.linkUrl ? () => openLink(q.linkUrl, palette.primary) : undefined} trailing={<StatusWord kind={q.id === x.chosenQuoteId ? "ok" : "off"}>{q.id === x.chosenQuoteId ? t("Chosen") : t("Not chosen")}</StatusWord>} />
            ))}
          </>
        ) : null}
        {x.status !== "QUOTING" && (x.steps || []).length ? (
          <>
            <SectionLabel>{t("Who says yes")}</SectionLabel>
            {x.steps.map((step) => {
              const a = (x.approvals || []).filter((y) => y.step === step).slice(-1)[0];
              return (
                <Row
                  key={step}
                  icon={step === "COUNCIL" ? "ob-people" : "ob-cert"}
                  title={t(STEP[step])}
                  meta={a ? `${a.memberName || ""} · ${dayOf(a.createdAt)}` : x.waitingFor === step ? t("Waiting now") : t("After the step before")}
                  trailing={<StatusWord kind={a ? (a.decision === "APPROVED" ? "ok" : "late") : x.waitingFor === step ? "wait" : "off"}>{a ? (a.decision === "APPROVED" ? t("Approved") : t("Declined")) : x.waitingFor === step ? t("Waiting") : t("Later")}</StatusWord>}
                />
              );
            })}
          </>
        ) : null}
        {x.rejectedReason ? (
          <View style={cardStyle}>
            <Text style={label}>{t("Declined, because")}</Text>
            <Text style={body}>{x.rejectedReason}</Text>
          </View>
        ) : null}
        {mine ? (
          <>
            <OptToggle title={t("I am not related to this supplier")} text={t("And I gain nothing from this purchase.")} value={notRelated} onValueChange={setNotRelated} />
            <TextField label={t("Note (needed if you decline)")} value={note} onChangeText={setNote} placeholder={t("Buy it after Youth Sunday")} />
            <WideButton label={t("Approve")} onPress={() => decide(x, "APPROVE")} loading={busy === "APPROVE"} disabled={!!busy} />
            <WideButton label={t("Decline")} tone="ghost" onPress={() => decide(x, "REJECT")} loading={busy === "REJECT"} disabled={!!busy} />
          </>
        ) : null}
        {canReceive ? (
          <>
            <TextField label={t("Note (say what is missing if only part came)")} value={note} onChangeText={setNote} placeholder={t("Two cables still to come")} />
            <WideButton label={t("It all arrived")} onPress={() => received(x, true)} loading={busy === "all"} disabled={!!busy} />
            <WideButton label={t("Only part came")} tone="ghost" onPress={() => received(x, false)} loading={busy === "part"} disabled={!!busy} />
          </>
        ) : null}
      </Screen>
    );
  }

  if (mode === "ask") {
    const ministries = Array.isArray(data?.ministries) ? data.ministries : [];
    return (
      <Screen>
        <Ttl title={t("Ask to buy")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => setMode("list")} />} />
        <View style={[cardStyle, { backgroundColor: art.pale2 }]}>
          <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
            <Illo id="ob-checklist" width={ui(40)} />
            <Text style={[body, { flex: 1 }]}>{t("The church office gets the quotes, and the treasurer and pastor say yes by the amount. You hear at each step.")}</Text>
          </View>
        </View>
        <TextField label={t("What do you need?")} value={form.title} onChangeText={(v) => set("title", v)} placeholder={t("Sound mixer, 16 channels")} />
        <TextField label={t("Why")} value={form.reason} onChangeText={(v) => set("reason", v)} placeholder={t("Youth Sunday and Friday youth nights")} />
        <TextField label={t("About how much (R)")} value={form.estimate} onChangeText={(v) => set("estimate", v)} keyboardType="decimal-pad" placeholder="18 500" />
        <TextField label={t("Link to it online (optional)")} value={form.link} onChangeText={(v) => set("link", v)} keyboardType="url" autoCapitalize="none" autoCorrect={false} placeholder="takealot.com/…" />
        <SectionLabel>{t("Needed by")}</SectionLabel>
        <Chips options={WHEN.map((w) => ({ key: w.key, label: t(w.label) }))} value={form.when} onChange={(v) => set("when", v)} />
        {ministries.length ? (
          <>
            <SectionLabel>{t("Ministry")}</SectionLabel>
            <Chips options={[{ key: "", label: t("Not for one ministry") }, ...ministries.slice(0, 12).map((m) => ({ key: m.id, label: m.name }))]} value={form.ministryId} onChange={(v) => set("ministryId", v)} />
          </>
        ) : null}
        <WideButton label={t("Send for quotes")} onPress={submitAsk} loading={busy === "ask"} disabled={!form.title.trim() || !form.estimate.trim()} />
        <WideButton label={t("Cancel")} tone="ghost" onPress={() => setMode("list")} />
      </Screen>
    );
  }

  const waiting = requests.filter(myTurn);
  const mineList = requests.filter((x) => String(x.requestedBy) === String(meId) && !myTurn(x));
  const row = (x) => {
    const [kind, word] = stageWord(x, myTurn(x));
    const meta = [x.ref, x.ministryName, x.neededBy ? t("needed by {date}", { date: dayOf(x.neededBy) }) : null].filter(Boolean).join(" · ");
    return <Row key={x.id} icon={illoFor(x)} title={`${x.title} · ${rand(x.amount)}`} meta={meta} trailing={<StatusWord kind={kind}>{t(word)}</StatusWord>} onPress={() => setOpenId(x.id)} />;
  };
  return (
    <Screen>
      <Ttl title={t("Purchase")} left={<Circ icon="chevron-back" label={t("Back")} onPress={leave} />} />
      {error ? <EmptyState icon="ob-checklist" title={t("Not right now")} text={error} actionLabel={t("Try again")} onAction={load} failed /> : null}
      {notice ? <Text style={{ ...body, color: palette.primary, textAlign: "center" }}>{notice}</Text> : null}
      {loading ? (
        <View style={{ paddingVertical: ui(24), alignItems: "center", gap: ui(8) }}>
          <ActivityIndicator color={palette.primary} />
          <Text style={label}>{t("Loading…")}</Text>
        </View>
      ) : null}
      {!loading && data && !isOn ? (
        <EmptyState icon="ob-checklist" title={t("Purchase is not on yet")} text={access === "UPGRADE" ? t("Purchase comes with Church+, or Growth with the Purchase add-on. Ask your church office.") : t("Your church office can switch Purchase on in the portal, under Money › Purchase.")} band />
      ) : null}
      {!loading && isOn ? <WideButton label={t("Ask to buy")} icon="add-outline" onPress={() => setMode("ask")} /> : null}
      {!loading && isOn && waiting.length ? (
        <>
          <SectionLabel>{t("Waiting for your yes")}</SectionLabel>
          {waiting.map(row)}
        </>
      ) : null}
      {!loading && isOn && mineList.length ? (
        <>
          <SectionLabel>{t("What you asked for")}</SectionLabel>
          {mineList.map(row)}
        </>
      ) : null}
      {!loading && isOn && !waiting.length && !mineList.length && !error ? (
        <EmptyState icon="ob-checklist" title={t("Nothing asked for yet")} text={t("Need something for your ministry? Ask here. The church office gets the quotes and the right people say yes.")} band />
      ) : null}
    </Screen>
  );
}

export default PurchaseScreen;
