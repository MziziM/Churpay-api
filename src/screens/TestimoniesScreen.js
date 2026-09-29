import React, { useCallback, useEffect, useMemo, useState } from "react";
import { Pressable, RefreshControl, Text, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, StatusWord, SectionLabel as Mon, EmptyState, Field, SmallButton, WideButton, Illo } from "../components/ui/sunset";
import { getMyTestimonies, submitTestimony, withdrawTestimony } from "../api";
import { tr as t, useI18n } from "../lib/i18n";

// Church Life › Testimonies (founder 2026-09-29): tell the church what God has done and, if you would like to share it
// in a service, choose a date — a service that already has a testimony shows as taken, so you pick another. The church
// approves or declines; the answer comes back here and as a notification.
const dayWord = (iso) => {
  const d = new Date(`${String(iso || "").slice(0, 10)}T12:00:00`);
  return Number.isFinite(d.getTime()) ? d.toLocaleDateString("en-ZA", { weekday: "short", day: "numeric", month: "short" }).replace(/,/g, "") : "";
};
const timeWord = (v) => {
  const d = v ? new Date(v) : null;
  return d && Number.isFinite(d.getTime()) ? `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}` : "";
};

export function TestimoniesScreen({ navigation }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const [data, setData] = useState(null);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [refreshing, setRefreshing] = useState(false);
  const [busy, setBusy] = useState(false);
  const [title, setTitle] = useState("");
  const [story, setStory] = useState("");
  const [share, setShare] = useState(true);
  const [serviceId, setServiceId] = useState("");

  const load = useCallback(async () => {
    try {
      setError("");
      setData(await getMyTestimonies());
    } catch (err) {
      setData((prev) => prev || { testimonies: [], services: [] });
      setError(err?.message || t("Could not load testimonies."));
    }
  }, []);
  useEffect(() => { load(); }, [load]);
  const onRefresh = useCallback(async () => { setRefreshing(true); await load(); setRefreshing(false); }, [load]);

  const services = useMemo(() => (Array.isArray(data?.services) ? data.services : []), [data]);
  const mine = Array.isArray(data?.testimonies) ? data.testimonies : [];

  const send = async () => {
    setError(""); setNotice("");
    if (!title.trim()) { setError(t("Give your testimony a short title.")); return; }
    // any length: "The Lord is so good" is a testimony (founder 2026-09-29, a 20-character minimum blocked it)
    if (!story.trim()) { setError(t("Tell the church what happened (a few sentences).")); return; }
    if (share && !serviceId) { setError(t("Choose the service where you would like to share it.")); return; }
    setBusy(true);
    try {
      await submitTestimony({ title: title.trim(), story: story.trim(), serviceId: share ? serviceId : null });
      setTitle(""); setStory(""); setServiceId("");
      setNotice(t("Sent. The church will let you know."));
      await load();
    } catch (err) {
      setError(err?.message || t("Could not send your testimony."));
      await load();
    } finally {
      setBusy(false);
    }
  };
  const withdraw = async (id) => {
    setBusy(true);
    try { await withdrawTestimony(id); await load(); } catch (err) { setError(err?.message || t("Could not withdraw it.")); } finally { setBusy(false); }
  };

  const statusOf = (x) =>
    x.status === "APPROVED" ? { kind: "ok", word: t("Approved") }
    : x.status === "DECLINED" ? { kind: "late", word: t("Declined") }
    : { kind: "wait", word: t("Waiting for the church") };
  const card = { backgroundColor: palette.card, borderRadius: ui(18), padding: ui(12), gap: ui(10) };
  const chip = (on) => ({ paddingVertical: ui(7), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: on ? palette.action : palette.background });

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}>
      <Ttl title={t("Testimonies")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />

      <View style={card}>
        <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
          <Illo id="ob-mic" width={ui(44)} />
          <Text style={{ flex: 1, color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{t("Tell your church what God has done. Share it in a service, or just let the church know.")}</Text>
        </View>
        <Field label={t("Title")} value={title} onChangeText={setTitle} placeholder={t("Healed after surgery")} />
        <Field label={t("What happened")} value={story} onChangeText={setStory} placeholder={t("Tell it in your own words")} multiline minHeight={ui(110)} />
        <View style={{ flexDirection: "row", gap: ui(6), flexWrap: "wrap" }}>
          {[[true, t("Share it in a service")], [false, t("Just tell the church")]].map(([v, label]) => (
            <Pressable key={String(v)} accessibilityRole="button" accessibilityState={{ selected: share === v }} onPress={() => setShare(v)} style={chip(share === v)}>
              <Text style={{ color: share === v ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{label}</Text>
            </Pressable>
          ))}
        </View>
        {share ? (
          <View style={{ gap: ui(6) }}>
            <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Choose a date. A service that already has a testimony is taken; pick another one.")}</Text>
            {services.length ? services.map((s) => {
              const on = serviceId === s.id;
              return (
                <Pressable key={s.id} accessibilityRole="radio" accessibilityState={{ checked: on, disabled: !!s.taken }} disabled={!!s.taken}
                  onPress={() => setServiceId(on ? "" : s.id)}
                  style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: ui(10), padding: ui(10), borderRadius: ui(14), backgroundColor: palette.background, opacity: s.taken ? 0.5 : pressed ? 0.8 : 1, borderWidth: on ? 2 : 0, borderColor: palette.primary })}>
                  <View style={{ flex: 1, minWidth: 0 }}>
                    <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{[dayWord(s.serviceDate), timeWord(s.startsAt)].filter(Boolean).join(" · ")}</Text>
                    <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>{s.serviceName || t("Service")}</Text>
                  </View>
                  {s.taken ? <StatusWord kind="off" size={ui(11.5)}>{t("Taken")}</StatusWord> : on ? <Ionicons name="checkmark-circle" size={ui(20)} color={palette.primary} /> : <StatusWord kind="ok" size={ui(11.5)}>{t("Free")}</StatusWord>}
                </Pressable>
              );
            }) : <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{t("No services on the calendar yet. Send it now and the church will find a date with you.")}</Text>}
          </View>
        ) : null}
        {error ? <Text style={{ color: palette.danger || palette.text, fontFamily: fonts.body, fontSize: ui(12.5) }}>{error}</Text> : null}
        {notice ? <Text style={{ color: palette.primary, fontFamily: fonts.bodyMedium, fontSize: ui(12.5) }}>{notice}</Text> : null}
        <WideButton label={busy ? t("Sending…") : t("Send to the church")} icon="send-outline" onPress={send} disabled={busy} />
      </View>

      <Mon>{t("Yours")}</Mon>
      {data === null ? (
        <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{t("Loading…")}</Text>
      ) : mine.length ? mine.map((x) => {
        const st = statusOf(x);
        return (
          <View key={x.id} style={[card, { gap: ui(6) }]}>
            <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
              <View style={{ flex: 1, minWidth: 0 }}>
                <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13.5) }}>{x.title}</Text>
                <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>
                  {x.serviceDate ? [dayWord(x.serviceDate), x.serviceName].filter(Boolean).join(" · ") : t("Not in a service")}
                </Text>
              </View>
              <StatusWord kind={st.kind} size={ui(11.5)}>{st.word}</StatusWord>
            </View>
            {x.status === "DECLINED" && x.declineReason ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{`“${x.declineReason}”`}</Text> : null}
            {x.status === "PENDING" ? <View style={{ flexDirection: "row" }}><SmallButton label={t("Withdraw")} tone="ghost" onPress={() => withdraw(x.id)} disabled={busy} /></View> : null}
          </View>
        );
      }) : (
        <EmptyState icon="ob-mic" title={t("No testimonies yet")} text={t("What you send appears here with the church's answer.")} />
      )}
    </Screen>
  );
}
