import React, { useCallback, useEffect, useState } from "react";
import { RefreshControl, Text, View } from "react-native";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, StatusWord, SectionLabel as Mon, EmptyState, SumRows, Bricks, SmallButton, Illo, fundIconId } from "../components/ui/sunset";
import { getMyPledges } from "../api";
import { tr as t, useI18n } from "../lib/i18n";

// Profile › My pledges (founder 2026-10-01: pledges for members on every plan). What the church recorded as the
// member's commitment, what has come in toward it and what is left; Give opens that fund.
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
        <EmptyState icon="ob-coins" title={t("No pledges yet")} text={t("When your church records a pledge for you, it shows here with what you have given toward it.")} />
      )}
      {error ? <Text style={{ color: palette.danger || palette.text, fontFamily: fonts.body, fontSize: ui(12.5) }}>{error}</Text> : null}
    </Screen>
  );
}
