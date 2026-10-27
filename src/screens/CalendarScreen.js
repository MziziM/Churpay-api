// What's on at church (2026-09-15): the year the church published, month by month, with the day-before
// answer ("I'm coming" / "Can't make it") on anything that is a real service. Locked member-app language.
import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ActivityIndicator, Alert, Image, Linking, Text, View } from "react-native";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { useI18n } from "../lib/i18n";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, Row, StatusWord, SectionLabel, EmptyState, WideButton, Chips, Illo } from "../components/ui/sunset";
import { getChurchCalendar, getPublicPastorDiary, rsvpToService } from "../api";
import { appAlert } from "../components/ui/notice";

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
  const cardStyle = { backgroundColor: palette.card, borderRadius: radius.lg, padding: ui(14), gap: ui(10) };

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

  const answerStrip = (item) => {
    if (!item.serviceId) return null;
    if (hasStarted(item)) return null;
    const mine = item.myResponse;
    return (
      <View style={{ gap: ui(8) }}>
        {mine ? (
          <View style={{ flexDirection: "row", alignItems: "center", gap: ui(8) }}>
            <StatusWord kind={mine === "COMING" ? "ok" : "off"}>
              {mine === "COMING"
                ? (item.myGuests > 0 ? `${t("You are coming, with")} ${item.myGuests}` : t("You are coming"))
                : t("You said you can't make it")}
            </StatusWord>
            <Text
              onPress={() => answer(item, mine === "COMING" ? "NOT_COMING" : "COMING")}
              style={{ ...label, color: palette.primary, textDecorationLine: "underline" }}
            >
              {t("Change")}
            </Text>
          </View>
        ) : (
          <View style={{ flexDirection: "row", gap: ui(8) }}>
            <WideButton label={t("I'm coming")} onPress={() => answer(item, "COMING")} loading={busyId === item.serviceId} style={{ flex: 1 }} />
            <WideButton label={t("Can't make it")} tone="ghost" onPress={() => answer(item, "NOT_COMING")} disabled={!!busyId} style={{ flex: 1 }} />
          </View>
        )}
      </View>
    );
  };

  return (
    <Screen>
      <Ttl title={t("What's on")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      {error ? <EmptyState icon="ob-cal" title={t("Not right now")} text={error} actionLabel={t("Try again")} onAction={load} failed /> : null}
      {notice ? <Text style={{ color: palette.primary, fontFamily: fonts.body, fontSize: typography.small, textAlign: "center" }}>{notice}</Text> : null}

      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
        <Chips
          options={[{ key: "ahead", label: t("Still to come") }, { key: "all", label: t("Whole year") }]}
          value={range}
          onChange={setRange}
          style={{ flex: 1 }}
        />
        <Circ icon="chevron-back" label={t("Previous year")} size={32} onPress={() => setYear((y) => y - 1)} />
        <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.small }}>{year}</Text>
        <Circ icon="chevron-forward" label={t("Next year")} size={32} onPress={() => setYear((y) => y + 1)} />
      </View>

      {pastorItems.length ? (
        <View style={{ gap: ui(8) }}>
          <SectionLabel>{t("Your pastors")}</SectionLabel>
          {pastorItems.map((e) => (
            <Row
              key={String(e.id)}
              icon={/wedding|marriage/i.test(e.title) ? "ob-gift" : /radio|tv|interview|online/i.test(e.title) || e.isOnline ? "ob-globe" : /funeral|memorial/i.test(e.title) ? "ob-pray" : "ob-church"}
              title={e.title}
              meta={[/pastor/i.test(e.pastorName || "") ? e.pastorName : [e.pastorTitle || "Pastor", e.pastorName].filter(Boolean).join(" "), `${dayOf(e.date)} ${t(MONTHS[monthOf(e.date)]).slice(0, 3)}`, e.startTime, e.isOnline ? t("Online") : e.venue].filter(Boolean).join(" · ")}
            />
          ))}
        </View>
      ) : null}

      {loading ? (
        <View style={{ paddingVertical: ui(26), alignItems: "center", gap: ui(8) }}>
          <ActivityIndicator color={palette.primary} />
          <Text style={label}>{t("Loading the church calendar…")}</Text>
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

      {/* the next activity the church gave a photo or poster shows it large (founder 2026-10-27) */}
      {!loading && loadedYear === year && nextWithPhoto ? (
        <View style={[cardStyle, { padding: 0, overflow: "hidden" }]}>
          <Image source={{ uri: nextWithPhoto.imageUrl }} style={{ width: "100%", height: ui(180) }} resizeMode="cover" accessibilityLabel={nextWithPhoto.title} />
          <View style={{ paddingHorizontal: ui(14), paddingBottom: ui(14), gap: ui(2) }}>
            <Text style={label}>{t("Next up")}</Text>
            <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(17) }}>{nextWithPhoto.title}</Text>
            <Text style={label}>{`${dayOf(nextWithPhoto.date)} ${t(MONTHS[monthOf(nextWithPhoto.date)])} · ${metaFor(nextWithPhoto)}`}</Text>
          </View>
        </View>
      ) : null}

      {!loading && loadedYear === year ? months.map(([m, list]) => (
        <View key={m} style={{ gap: ui(8) }}>
          <SectionLabel>{t(MONTHS[m])}</SectionLabel>
          {list.map((item, idx) => {
            const key = `${item.date}-${item.serviceId || item.eventId || item.title}-${idx}`;
            const focused = focusServiceId && item.serviceId === focusServiceId;
            const strip = answerStrip(item);
            const needsCard = !!strip || item.isOnline || focused;
            const head = (
              <Row
                icon={item.illo || KIND_ICON[item.kind] || "ob-cal"}
                image={item.imageUrl || undefined}
                title={`${dayOf(item.date)} · ${item.title}`}
                meta={metaFor(item)}
                trailing={item.isOnline ? <StatusWord kind="new">{t("Online")}</StatusWord> : undefined}
              />
            );
            if (!needsCard) return <View key={key}>{head}</View>;
            return (
              <View key={key} style={[cardStyle, focused ? { borderWidth: 1, borderColor: palette.primary } : null, item.isOnline ? { backgroundColor: art.pale2 } : null]}>
                {head}
                {item.isOnline && item.onlineUrl ? (
                  <WideButton label={t("Join online")} icon="videocam-outline" tone="ghost" onPress={() => openLink(item.onlineUrl)} />
                ) : null}
                {item.isOnline && !item.onlineUrl ? <Text style={label}>{t("Your church will share the link closer to the time.")}</Text> : null}
                {strip}
              </View>
            );
          })}
        </View>
      )) : null}

      {!loading && loadedYear === year && months.length ? (
        <View style={{ flexDirection: "row", alignItems: "center", gap: ui(8), paddingVertical: ui(6) }}>
          <Illo id="ob-cal" width={ui(28)} />
          <Text style={[label, { flex: 1 }]}>
            {t("Saying you are coming helps your church set out enough chairs, and tells them who to expect.")}
          </Text>
        </View>
      ) : null}
    </Screen>
  );
}

export default CalendarScreen;
