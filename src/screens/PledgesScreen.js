import React, { useCallback, useEffect, useState } from "react";
import { RefreshControl, Text, View } from "react-native";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, EmptyState, Field, fundIconId } from "../components/ui/sunset";
import * as NL from "../components/newlook/parts";
import { C as NLC, F as NLF, s as nls } from "../components/newlook/tokens";
import { getMyPledges, listFunds, makePledge } from "../api";
import { tr as t, useI18n } from "../lib/i18n";
import { readMoney } from "../utils/money";

// Profile › My pledges (founder 2026-10-01: pledges for members on every plan). What the member pledged — made here
// (2026-10-02: "allow members to add their own pledges") or recorded by the church — what has come in toward it and what
// is left; Give opens that fund.
const money = (n) => {
  const value = Number(n || 0);
  const [whole, cents] = Math.abs(value).toFixed(2).split(".");
  return `${value < 0 ? "-" : ""}R${whole.replace(/\B(?=(\d{3})+(?!\d))/g, "\u00A0")},${cents}`; // no-break space: an amount never splits over two lines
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
    const value = readMoney(amount);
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
  const statusOf = (p) => {
    if (p.status === "FULFILLED" || Number(p.remainingAmount) <= 0) return { kind: "ok", word: t("Fulfilled") };
    if (p.targetDate && new Date(`${String(p.targetDate).slice(0, 10)}T23:59:59`) < new Date()) return { kind: "late", word: t("Past due date") };
    return { kind: "wait", word: t("In progress") };
  };

  // artifact "pledges": each pledge its own card — fund drawing, name, status word with what came in of what was
  // pledged and the date, Give on the right while it is open, the teal bar underneath
  return (
    <Screen horizontalPadding={nls(16)} verticalPadding={nls(12)} sectionGap={nls(12)} backgroundColor={NLC.paper}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={NLC.teal} />}>
      <Ttl title={t("Pledges")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />

      {making ? (
        <NL.Card style={{ paddingVertical: nls(14), gap: nls(10) }}>
          <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(16) }}>{t("Make a pledge")}</Text>
          <NL.Label>{t("Which fund")}</NL.Label>
          <NL.Chips options={funds.map((f) => ({ value: f.id, label: f.name }))} value={fundId} onChange={setFundId} />
          <Field label={t("Amount you pledge (R)")} value={amount} onChangeText={setAmount} placeholder="5000" keyboardType="numeric" />
          <NL.Label>{t("Give it by")}</NL.Label>
          <NL.Chips options={[{ value: "3", label: t("3 months") }, { value: "6", label: t("6 months") }, { value: "12", label: t("12 months") }, { value: "none", label: t("No date") }]} value={months} onChange={setMonths} />
          <View style={{ flexDirection: "row", alignItems: "center", gap: nls(8) }}>
            <NL.SmallButton onPress={() => { if (busy) return; setMaking(false); setError(""); }}>{t("Cancel")}</NL.SmallButton>
            <View style={{ flex: 1 }}><NL.Button onPress={submit} disabled={busy}>{busy ? t("Saving…") : t("Make my pledge")}</NL.Button></View>
          </View>
        </NL.Card>
      ) : (
        <NL.Button ghost onPress={() => { setMaking(true); setNotice(""); }}>{t("Make a pledge")}</NL.Button>
      )}
      {notice ? <Text style={{ color: NLC.tealInk, fontFamily: NLF.medium, fontSize: nls(13) }}>{notice}</Text> : null}
      {error ? <Text style={{ color: NLC.ink, fontFamily: NLF.medium, fontSize: nls(13) }}>{error}</Text> : null}

      {data === null ? (
        <Text style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13) }}>{t("Loading…")}</Text>
      ) : pledges.length ? (
        pledges.map((p) => {
          const pledged = Number(p.pledgedAmount || 0);
          const received = Number(p.receivedAmount || 0);
          const pct = pledged > 0 ? Math.min(100, Math.round((received / pledged) * 100)) : 0;
          const st = statusOf(p);
          const open = st.kind !== "ok" && p.status === "ACTIVE";
          return (
            <NL.Card key={p.id} style={{ paddingBottom: nls(14) }}>
              <NL.Row
                first
                illo={fundIconId({ name: p.fundName, code: p.fundCode })}
                title={p.fundName || t("Any fund")}
                word={st.word}
                need={st.kind === "late"}
                detail={p.targetDate ? t("{received} of {pledged} · by {date}", { received: money(received), pledged: money(pledged), date: dayWord(p.targetDate) }) : t("{received} of {pledged}", { received: money(received), pledged: money(pledged) })}
                right={open ? <NL.SmallButton onPress={() => navigation.navigate("MemberTabs", { screen: "Give", params: { fundCode: p.fundCode || undefined } })}>{t("Give")}</NL.SmallButton> : null}
              />
              <View style={{ marginLeft: nls(52), height: nls(6), borderRadius: 999, backgroundColor: NLC.soft, overflow: "hidden" }}>
                <View style={{ width: `${Math.max(pct ? 3 : 0, pct)}%`, height: "100%", borderRadius: 999, backgroundColor: NLC.teal }} />
              </View>
            </NL.Card>
          );
        })
      ) : (
        <EmptyState icon="ob-checklist" title={t("No pledges yet")} text={t("Make a pledge above, or ask your church to record one. It shows here with what you have given toward it.")} />
      )}

    </Screen>
  );
}
