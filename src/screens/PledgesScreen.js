import React, { useCallback, useEffect, useState } from "react";
import { RefreshControl, Text, View } from "react-native";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, StatusWord, SectionLabel as Mon, EmptyState, SumRows, Bricks, SmallButton, WideButton, Field, Chips, Illo, fundIconId } from "../components/ui/sunset";
import { getMyPledges, listFunds, makePledge } from "../api";
import { tr as t, useI18n } from "../lib/i18n";

// Profile › My pledges (founder 2026-10-01: pledges for members on every plan). What the member pledged — made here
// (2026-10-02: "allow members to add their own pledges") or recorded by the church — what has come in toward it and what
// is left; Give opens that fund.
const money = (n) => {
  const value = Number(n || 0);
  const [whole, cents] = Math.abs(value).toFixed(2).split(".");
  return `${value < 0 ? "-" : ""}R${whole.replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${cents}`;
};
const dayWord = (iso) => {
  const d = new Date(`${String(iso || "").slice(0, 10)}T12:00:00`);
  return Number.isFinite(d.getTime()) ? d.toLocaleDateString("en-ZA", { day: "numeric", month: "short", year: "numeric" }) : "";
};

export function PledgesScreen({ navigation }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const [data, setData] = useState(null);
  const [error, setError] = useState("");
  const [refreshing, setRefreshing] = useState(false);
  const [funds, setFunds] = useState([]);
  const [making, setMaking] = useState(false);
  const [fundId, setFundId] = useState("");
  const [amount, setAmount] = useState("");
  const [months, setMonths] = useState("12");
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState("");

  const load = useCallback(async () => {
    try {
      setError("");
      setData(await getMyPledges());
    } catch (err) {
      setData((prev) => prev || { pledges: [], summary: {} });
      setError(err?.message || t("Could not load your pledges."));
    }
  }, []);
  useEffect(() => { load(); }, [load]);
  useEffect(() => {
    listFunds().then((d) => setFunds(Array.isArray(d?.funds) ? d.funds : [])).catch(() => {});
  }, []);
  const byDate = (m) => {
    if (!m || m === "none") return null;
    const d = new Date(); d.setMonth(d.getMonth() + Number(m));
    return d.toISOString().slice(0, 10);
  };
  const submit = async () => {
    setError(""); setNotice("");
    // the number pad's decimal key is a comma in South Africa: "1200,50" is R1 200,50, not R120 050
    const value = Number(String(amount).replace(/\s/g, "").replace(",", ".").replace(/[^0-9.]/g, ""));
    if (!fundId) { setError(t("Choose the fund you are pledging to.")); return; }
    if (!(value >= 10)) { setError(t("Enter a pledge from R10.")); return; }
    setBusy(true);
    try {
      await makePledge({ fundId, amount: value, targetDate: byDate(months) });
      setMaking(false); setAmount(""); setFundId("");
      setNotice(t("Thank you. Your pledge is saved and the church can see it."));
      await load();
    } catch (err) {
      setError(err?.message || t("Could not save your pledge."));
    } finally {
      setBusy(false);
    }
  };
  const onRefresh = useCallback(async () => { setRefreshing(true); await load(); setRefreshing(false); }, [load]);

  const pledges = Array.isArray(data?.pledges) ? data.pledges : [];
  const summary = data?.summary || {};
  const card = { backgroundColor: palette.card, borderRadius: ui(18), padding: ui(12), gap: ui(8) };
  const statusOf = (p) => {
    if (p.status === "FULFILLED" || Number(p.remainingAmount) <= 0) return { kind: "ok", word: t("Fulfilled") };
    if (p.targetDate && new Date(`${String(p.targetDate).slice(0, 10)}T23:59:59`) < new Date()) return { kind: "late", word: t("Past due date") };
    return { kind: "wait", word: t("In progress") };
  };

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}>
      <Ttl title={t("My pledges")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />

      {making ? (
        <View style={card}>
          <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>{t("Make a pledge")}</Text>
          <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Which fund")}</Text>
          <Chips options={funds.map((f) => ({ key: f.id, label: f.name }))} value={fundId} onChange={setFundId} />
          <Field label={t("Amount you pledge (R)")} value={amount} onChangeText={setAmount} placeholder="5000" keyboardType="numeric" />
          <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Give it by")}</Text>
          <Chips options={[{ key: "3", label: t("3 months") }, { key: "6", label: t("6 months") }, { key: "12", label: t("12 months") }, { key: "none", label: t("No date") }]} value={months} onChange={setMonths} />
          <View style={{ flexDirection: "row", gap: ui(8) }}>
            <SmallButton label={t("Cancel")} tone="ghost" onPress={() => { setMaking(false); setError(""); }} disabled={busy} />
            <View style={{ flex: 1 }}><WideButton label={busy ? t("Saving…") : t("Make my pledge")} icon="heart-outline" onPress={submit} disabled={busy} /></View>
          </View>
        </View>
      ) : (
        <WideButton label={t("Make a pledge")} icon="add" tone="ghost" onPress={() => { setMaking(true); setNotice(""); }} />
      )}
      {notice ? <Text style={{ color: palette.primary, fontFamily: fonts.bodyMedium, fontSize: ui(12.5) }}>{notice}</Text> : null}

      {data === null ? (
        <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{t("Loading…")}</Text>
      ) : pledges.length ? (
        <>
          <SumRows rows={[
            { label: t("Pledged"), value: money(summary.pledged) },
            { label: t("Given so far"), value: money(summary.received) },
            { label: t("Still to give"), value: money(summary.remaining), total: true },
          ]} />
          <Mon>{t("Your pledges")}</Mon>
          {pledges.map((p) => {
            const pledged = Number(p.pledgedAmount || 0);
            const received = Number(p.receivedAmount || 0);
            const pct = pledged > 0 ? Math.min(100, Math.round((received / pledged) * 100)) : 0;
            const st = statusOf(p);
            const open = st.kind !== "ok" && p.status === "ACTIVE";
            return (
              <View key={p.id} style={card}>
                <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
                  <Illo id={fundIconId({ name: p.fundName, code: p.fundCode })} width={ui(40)} />
                  <View style={{ flex: 1, minWidth: 0 }}>
                    <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13.5) }}>{p.fundName || t("Any fund")}</Text>
                    <Text numberOfLines={2} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>
                      {p.targetDate ? t("{received} of {pledged} · by {date}", { received: money(received), pledged: money(pledged), date: dayWord(p.targetDate) }) : t("{received} of {pledged}", { received: money(received), pledged: money(pledged) })}
                    </Text>
                  </View>
                  <StatusWord kind={st.kind} size={ui(11.5)}>{st.word}</StatusWord>
                </View>
                <Bricks pct={pct} />
                {open ? (
                  <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: ui(10) }}>
                    <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("{amount} left", { amount: money(p.remainingAmount) })}</Text>
                    <SmallButton label={t("Give")} onPress={() => navigation.navigate("MemberTabs", { screen: "Give", params: { fundCode: p.fundCode || undefined } })} />
                  </View>
                ) : null}
              </View>
            );
          })}
        </>
      ) : (
        <EmptyState icon="ob-coins" title={t("No pledges yet")} text={t("Make a pledge above, or ask your church to record one. It shows here with what you have given toward it.")} />
      )}
      {error ? <Text style={{ color: palette.danger || palette.text, fontFamily: fonts.body, fontSize: ui(12.5) }}>{error}</Text> : null}
    </Screen>
  );
}
