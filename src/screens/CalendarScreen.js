// What's on at church (2026-09-15): the year the church published, month by month, with the day-before
// answer ("I'm coming" / "Can't make it") on anything that is a real service. Locked member-app language.
import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ActivityIndicator, Alert, Image, Linking, Text, View } from "react-native";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { useI18n } from "../lib/i18n";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, EmptyState } from "../components/ui/sunset";
import { getChurchCalendar, getPublicPastorDiary, rsvpToService } from "../api";
import { appAlert } from "../components/ui/notice";
import * as NL from "../components/newlook/parts";
import { C as NLC, F as NLF, s as nls } from "../components/newlook/tokens";

const KIND_ICON = { SERVICE: "ob-church", EVENT: "ob-tent", MEETING: "ob-house", OUTREACH: "ob-more", CAMP: "ob-tent", CONFERENCE: "ob-people", HOLIDAY: "ob-cal", OTHER: "ob-cal" };
const KIND_WORD = { SERVICE: "Service", EVENT: "Event", MEETING: "Meeting", OUTREACH: "Outreach", CAMP: "Camp", CONFERENCE: "Conference", HOLIDAY: "Holiday", OTHER: "On at church" };
const MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

const monthOf = (date) => Number(String(date || "").slice(5, 7)) - 1;
const dayOf = (date) => String(date || "").slice(8, 10);
const todayIso = () => {
  const d = new Date();
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
};

export function CalendarScreen({ navigation, route }) {
  const { palette, fonts, typography, radius, art } = useTheme();
  const { t } = useI18n();
  const [year, setYear] = useState(new Date().getFullYear());
  const [items, setItems] = useState([]);
  const [loading, setLoading] = useState(true);
  const [loadedYear, setLoadedYear] = useState(null);
  const [error, setError] = useState("");
  const [busyId, setBusyId] = useState("");
  const [notice, setNotice] = useState("");
  const [range, setRange] = useState("ahead"); // ahead | all

  // Tapping through years fires overlapping requests, and a slower earlier one must not paint over the year
  // you are now looking at. Each run tags itself; only the latest is allowed to write.
  const runRef = useRef(0);
  const load = useCallback(async () => {
    const run = ++runRef.current;
    const wanted = year;
    setError("");
    setLoading(true);
    try {
      const out = await getChurchCalendar(wanted);
      if (runRef.current !== run) return;
      setItems(Array.isArray(out?.items) ? out.items : []);
      setLoadedYear(wanted);
    } catch (e) {
      if (runRef.current !== run) return;
      setItems([]);
      setLoadedYear(null);
      setError(e?.message || t("Could not load the church calendar."));
    } finally {
      if (runRef.current === run) setLoading(false);
    }
  }, [year, t]);
  useEffect(() => { load(); }, [load]);

  // The pastors' public engagements for the next three weeks (a wedding, guest preaching, a radio interview).
  // Private ones never reach members; the section is simply absent when there is nothing public.
  const [pastorItems, setPastorItems] = useState([]);
  useEffect(() => {
    let alive = true;
    const from = todayIso();
    const d = new Date(); d.setDate(d.getDate() + 21);
    const to = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
    getPublicPastorDiary({ from, to })
      .then((out) => { if (alive) setPastorItems(Array.isArray(out?.engagements) ? out.engagements : []); })
      .catch(() => { if (alive) setPastorItems([]); });
    return () => { alive = false; };
  }, []);

  // a reminder can deep-link straight here to answer one service
  const focusServiceId = route?.params?.serviceId ? String(route.params.serviceId) : "";

  const answer = async (item, response) => {
    if (busyId) return;
    setBusyId(item.serviceId);
    setNotice("");
    try {
      const out = await rsvpToService(item.serviceId, { response, source: route?.params?.fromReminder ? "REMINDER" : "APP" });
      setItems((prev) => prev.map((i) => (i.serviceId === item.serviceId ? { ...i, myResponse: out.response, myGuests: out.guests } : i)));
      setNotice(out?.message || "");
    } catch (e) {
      appAlert(t("Church calendar"), e?.message || t("Something went wrong."));
    } finally {
      setBusyId("");
    }
  };

  const openLink = (url) => {
    Linking.openURL(String(url)).catch(() => appAlert(t("Church calendar"), t("That link could not be opened.")));
  };

  const today = todayIso();
  const shown = useMemo(() => {
    const list = range === "ahead" ? items.filter((i) => String(i.date) >= today) : items.slice();
    return list;
  }, [items, range, today]);

  const months = useMemo(() => {
    const map = new Map();
    shown.forEach((i) => {
      const m = monthOf(i.date);
      if (!map.has(m)) map.set(m, []);
      map.get(m).push(i);
    });
    return [...map.entries()].sort((a, b) => a[0] - b[0]);
  }, [shown]);
  const nextWithPhoto = useMemo(() => shown.find((i) => i.imageUrl && String(i.date || "") >= today) || null, [shown, today]);

  const label = { color: palette.muted, fontFamily: fonts.body, fontSize: typography.tiny };

  const metaFor = (item) => {
    const bits = [KIND_WORD[item.kind] || t("On at church")];
    if (item.time) bits.push(item.time);
    if (item.isOnline) bits.push(t("Online"));
    else if (item.venue) bits.push(item.venue);
    return bits.join(" · ");
  };

  // Once it has started there is nothing left to answer, so the strip goes entirely: no buttons, and no
  // "you are coming" on something that already happened. Time is used when the church gave one.
  const hasStarted = (item) => {
    if (String(item.date) < today) return true;
    if (String(item.date) > today) return false;
    if (!item.time) return false;
    const now = new Date();
    const [h, m] = String(item.time).split(":").map(Number);
    return Number.isFinite(h) && (now.getHours() > h || (now.getHours() === h && now.getMinutes() >= (m || 0)));
  };

  // the answer as one button on the row (artifact "calendar": Remind me / Going): not answered = I'm coming; answered
  // = what you said, tap to change it
  const answerButton = (item) => {
    if (!item.serviceId || hasStarted(item)) return null;
    const mine = item.myResponse;
    if (!mine) return <NL.SmallButton solid onPress={() => answer(item, "COMING")}>{busyId === item.serviceId ? "…" : t("I'm coming")}</NL.SmallButton>;
    return (
      <NL.SmallButton onPress={() => answer(item, mine === "COMING" ? "NOT_COMING" : "COMING")}>
        {busyId === item.serviceId ? "…" : mine === "COMING" ? (item.myGuests > 0 ? `${t("Going")} +${item.myGuests}` : t("Going")) : t("Not going")}
      </NL.SmallButton>
    );
  };
  const nextUp = nextWithPhoto || shown.find((i) => String(i.date || "") >= today) || null;

  // artifact "calendar": Next up in its own card (the church's photo on top when it gave one), then each month one
  // card with the month's name and a row per activity
  return (
    <Screen backgroundColor={NLC.paper} horizontalPadding={nls(16)} verticalPadding={nls(12)} sectionGap={nls(12)}>
      <Ttl title={t("What's on")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      {error ? <EmptyState icon="ob-cal" title={t("Not right now")} text={error} actionLabel={t("Try again")} onAction={load} failed /> : null}
      {notice ? <Text style={{ color: NLC.tealInk, fontFamily: NLF.medium, fontSize: nls(13), textAlign: "center" }}>{notice}</Text> : null}

      <View style={{ flexDirection: "row", alignItems: "center", gap: nls(8) }}>
        <NL.Chips
          options={[{ value: "ahead", label: t("Still to come") }, { value: "all", label: t("Whole year") }]}
          value={range}
          onChange={setRange}
          style={{ flex: 1 }}
        />
        <Circ icon="chevron-back" label={t("Previous year")} size={32} onPress={() => setYear((y) => y - 1)} />
        <Text style={{ color: NLC.ink, fontFamily: NLF.medium, fontSize: nls(13) }}>{year}</Text>
        <Circ icon="chevron-forward" label={t("Next year")} size={32} onPress={() => setYear((y) => y + 1)} />
      </View>

      {loading ? (
        <View style={{ paddingVertical: ui(26), alignItems: "center", gap: ui(8) }}>
          <ActivityIndicator color={NLC.teal} />
          <Text style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13) }}>{t("Loading the church calendar…")}</Text>
        </View>
      ) : null}

      {!loading && !error && loadedYear === year && !months.length ? (
        <EmptyState
          icon="ob-cal"
          title={t("Nothing on the calendar yet")}
          text={t("When your church plans its services, meetings and events, they appear here with the times and places.")}
          band
        />
      ) : null}

      {!loading && loadedYear === year && nextUp && range === "ahead" ? (
        <NL.Card style={{ paddingHorizontal: 0, paddingVertical: 0, overflow: "hidden" }}>
          {nextUp.imageUrl ? <Image source={{ uri: nextUp.imageUrl }} style={{ width: "100%", height: nls(170) }} resizeMode="cover" accessibilityLabel={nextUp.title} /> : null}
          <View style={{ paddingHorizontal: nls(14), paddingVertical: nls(14), gap: nls(4) }}>
            <NL.Label>{t("Next up")}</NL.Label>
            <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(22), letterSpacing: -nls(22) * 0.02 }}>{nextUp.title}</Text>
            <Text style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13) }}>{`${dayOf(nextUp.date)} ${t(MONTHS[monthOf(nextUp.date)])} · ${metaFor(nextUp)}`}</Text>
            {answerButton(nextUp) ? <View style={{ flexDirection: "row", marginTop: nls(8) }}>{answerButton(nextUp)}</View> : null}
          </View>
        </NL.Card>
      ) : null}

      {pastorItems.length ? (
        <NL.Card>
          <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(16), paddingTop: nls(10) }}>{t("Your pastors")}</Text>
          {pastorItems.map((e, idx) => (
            <NL.Row
              key={String(e.id)}
              first={idx === 0}
              illo={/wedding|marriage/i.test(e.title) ? "ob-gift" : /radio|tv|interview|online/i.test(e.title) || e.isOnline ? "ob-globe" : /funeral|memorial/i.test(e.title) ? "ob-pray" : "ob-church"}
              title={e.title}
              detail={[/pastor/i.test(e.pastorName || "") ? e.pastorName : [e.pastorTitle || "Pastor", e.pastorName].filter(Boolean).join(" "), `${dayOf(e.date)} ${t(MONTHS[monthOf(e.date)]).slice(0, 3)}`, e.startTime, e.isOnline ? t("Online") : e.venue].filter(Boolean).join(" · ")}
            />
          ))}
        </NL.Card>
      ) : null}

      {!loading && loadedYear === year ? months.map(([m, list]) => (
        <NL.Card key={m}>
          <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(16), paddingTop: nls(10) }}>{t(MONTHS[m])}</Text>
          {list.map((item, idx) => {
            const key = `${item.date}-${item.serviceId || item.eventId || item.title}-${idx}`;
            const focused = focusServiceId && item.serviceId === focusServiceId;
            return (
              <View key={key} style={focused ? { backgroundColor: NLC.tealPale, marginHorizontal: -nls(14), paddingHorizontal: nls(14) } : null}>
                <NL.Row
                  first={idx === 0}
                  illo={item.illo || KIND_ICON[item.kind] || "ob-cal"}
                  image={item.imageUrl || undefined}
                  title={`${dayOf(item.date)} · ${item.title}`}
                  word={item.isOnline ? t("Online") : undefined}
                  detail={metaFor(item)}
                  right={answerButton(item)}
                />
                {item.isOnline && item.onlineUrl ? (
                  <NL.SmallButton style={{ alignSelf: "flex-start", marginLeft: nls(52), marginBottom: nls(10) }} onPress={() => openLink(item.onlineUrl)}>{t("Join online")}</NL.SmallButton>
                ) : null}
              </View>
            );
          })}
        </NL.Card>
      )) : null}
    </Screen>
  );
}

export default CalendarScreen;
