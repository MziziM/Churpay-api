// What's on at church (2026-09-15): the year the church published, with the day-before answer ("I'm coming" /
// "Can't make it") on anything that is a real service. Locked member-app language.
// Founder 2026-11-24 ("i want calender on member to be more visual" → "if you add posters?" → "build it with services
// too"): posters of what is coming first, then a month you can see at a glance with a mark on every day that has
// something on; tap a day for that day's services, events and what the pastors made public; tap one for its poster,
// large, with I'm coming and Share. The year as one list is still there, behind "List".
import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { SkeletonCards } from "../components/ui/skeleton";
import { ActivityIndicator, Alert, Image, Linking, Pressable, ScrollView, Share, Text, View } from "react-native";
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

const WEEKDAYS = ["M", "T", "W", "T", "F", "S", "S"];
const DAY_NAMES = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
const pad2 = (n) => String(n).padStart(2, "0");
/** The weeks of a month, Monday first: each cell is an ISO day or null (outside the month). */
export function monthWeeks(year, month) {
  const first = new Date(year, month, 1);
  const lead = (first.getDay() + 6) % 7;
  const days = new Date(year, month + 1, 0).getDate();
  const cells = [];
  for (let i = 0; i < lead; i += 1) cells.push(null);
  for (let d = 1; d <= days; d += 1) cells.push(`${year}-${pad2(month + 1)}-${pad2(d)}`);
  while (cells.length % 7) cells.push(null);
  const weeks = [];
  for (let i = 0; i < cells.length; i += 7) weeks.push(cells.slice(i, i + 7));
  return weeks;
}
const longDay = (iso, t) => {
  const d = new Date(`${iso}T12:00:00`);
  return `${t(DAY_NAMES[d.getDay()])} ${d.getDate()} ${t(MONTHS[d.getMonth()])}`;
};

// The picture of one thing on the calendar: its own poster, else the poster the church runs on all services
// (founder 2026-11-26). "Coming up" reads imageUrl only, so that poster stands there once, not once per Sunday.
export const pictureOf = (item) => (item && (item.imageUrl || item.allServicesImageUrl)) || null;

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
  const [view, setView] = useState("month"); // month | list
  const [month, setMonth] = useState(new Date().getMonth());
  const [picked, setPicked] = useState(todayIso());
  const [open, setOpen] = useState(null); // the activity whose poster and details are showing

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
  // ---- the month: which days have something on, and what is on the day picked
  const byDay = useMemo(() => {
    const map = new Map();
    items.forEach((i) => { const d = String(i.date || ""); if (!map.has(d)) map.set(d, []); map.get(d).push(i); });
    return map;
  }, [items]);
  const pastorByDay = useMemo(() => {
    const map = new Map();
    pastorItems.forEach((e) => { const d = String(e.date || ""); if (!map.has(d)) map.set(d, []); map.get(d).push(e); });
    return map;
  }, [pastorItems]);
  const weeks = useMemo(() => monthWeeks(year, month), [year, month]);
  // What is coming, first: its poster where the church gave one, our own drawing where it did not (founder 2026-11-26:
  // "use our illustrations when no poster").
  const posters = useMemo(() => items.filter((i) => String(i.date || "") >= today).slice(0, 8), [items, today]);
  const dayItems = byDay.get(picked) || [];
  const dayPastors = pastorByDay.get(picked) || [];
  const stepMonth = (by) => {
    let m = month + by, y = year;
    if (m < 0) { m = 11; y -= 1; } else if (m > 11) { m = 0; y += 1; }
    setMonth(m); if (y !== year) setYear(y);
    const first = `${y}-${pad2(m + 1)}-01`;
    setPicked(today.slice(0, 7) === first.slice(0, 7) ? today : first);
  };
  const pick = (item) => { setOpen(item); };
  const share = (item) => {
    const lines = [item.title, `${longDay(item.date, t)}${item.time ? ` · ${item.time}` : ""}`, item.isOnline ? t("Online") : item.venue].filter(Boolean);
    Share.share({ message: lines.join("\n"), ...(pictureOf(item) ? { url: pictureOf(item) } : {}) }).catch(() => {});
  };
  const pastorLine = (e) => [/pastor/i.test(e.pastorName || "") ? e.pastorName : [e.pastorTitle || "Pastor", e.pastorName].filter(Boolean).join(" "), e.startTime, e.isOnline ? t("Online") : e.venue].filter(Boolean).join(" · ");

  // ---- one activity, opened: its poster large, when and where, the answer and Share
  if (open) {
    const live = items.find((i) => i === open || (open.serviceId && i.serviceId === open.serviceId) || (open.eventId && i.eventId === open.eventId && i.date === open.date)) || open;
    return (
      <Screen backgroundColor={NLC.paper} horizontalPadding={nls(16)} verticalPadding={nls(12)} sectionGap={nls(12)}>
        <Ttl title={t("What's on")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => setOpen(null)} />} />
        {notice ? <Text style={{ color: NLC.tealInk, fontFamily: NLF.medium, fontSize: nls(13), textAlign: "center" }}>{notice}</Text> : null}
        <NL.Card style={{ paddingHorizontal: 0, paddingVertical: 0, overflow: "hidden" }}>
          {pictureOf(live) ? (
            <Image source={{ uri: pictureOf(live) }} style={{ width: "100%", height: nls(330), backgroundColor: NLC.soft }} resizeMode="contain" accessibilityLabel={live.title} />
          ) : (
            <View style={{ alignItems: "center", justifyContent: "center", paddingVertical: nls(28), backgroundColor: NLC.soft }}>
              <NL.Drawing id={live.illo || KIND_ICON[live.kind] || "ob-cal"} width={nls(120)} paper={NLC.soft} />
            </View>
          )}
          <View style={{ paddingHorizontal: nls(14), paddingVertical: nls(14), gap: nls(4) }}>
            <NL.Label>{t(KIND_WORD[live.kind] || "On at church")}</NL.Label>
            <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(24), letterSpacing: -nls(24) * 0.02 }}>{live.title}</Text>
          </View>
        </NL.Card>
        <NL.Card>
          <NL.Row first illo="ob-cal" title={longDay(live.date, t)} detail={live.time || undefined} />
          {live.isOnline || live.venue ? <NL.Row illo={live.isOnline ? "ob-globe" : "ob-church"} title={live.isOnline ? t("Online") : live.venue} /> : null}
        </NL.Card>
        <View style={{ flexDirection: "row", gap: nls(8), alignItems: "center" }}>
          {answerButton(live)}
          {live.isOnline && live.onlineUrl ? <NL.SmallButton onPress={() => openLink(live.onlineUrl)}>{t("Join online")}</NL.SmallButton> : null}
          <NL.SmallButton onPress={() => share(live)}>{t("Share")}</NL.SmallButton>
        </View>
      </Screen>
    );
  }

  const monthView = (
    <>
      {posters.length ? (
        <View style={{ gap: nls(8) }}>
          <NL.Label>{t("Coming up")}</NL.Label>
          <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: nls(10), paddingRight: nls(16) }} style={{ marginRight: -nls(16) }}>
            {posters.map((item, idx) => (
              <Pressable key={`${item.date}-${item.serviceId || item.eventId || item.title}-${idx}`} onPress={() => pick(item)} accessibilityRole="button" accessibilityLabel={item.title} style={{ width: nls(150) }}>
                {item.imageUrl ? (
                  <Image source={{ uri: item.imageUrl }} style={{ width: nls(150), height: nls(190), borderRadius: nls(14), backgroundColor: NLC.soft }} resizeMode="cover" />
                ) : (
                  <View style={{ width: nls(150), height: nls(190), borderRadius: nls(14), backgroundColor: NLC.soft, alignItems: "center", justifyContent: "center" }}>
                    <NL.Drawing id={item.illo || KIND_ICON[item.kind] || "ob-cal"} width={nls(96)} paper={NLC.soft} />
                  </View>
                )}
                <Text numberOfLines={1} style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(14), marginTop: nls(6) }}>{item.title}</Text>
                <Text numberOfLines={1} style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(12.5) }}>{`${dayOf(item.date)} ${t(MONTHS[monthOf(item.date)]).slice(0, 3)}${item.time ? ` · ${item.time}` : ""}`}</Text>
              </Pressable>
            ))}
          </ScrollView>
        </View>
      ) : null}

      <NL.Card>
        <View style={{ flexDirection: "row", alignItems: "center", paddingTop: nls(10), paddingBottom: nls(8) }}>
          <Text style={{ flex: 1, color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(18) }}>{`${t(MONTHS[month])} ${year}`}</Text>
          <Circ icon="chevron-back" label={t("Previous month")} size={32} onPress={() => stepMonth(-1)} />
          <View style={{ width: nls(6) }} />
          <Circ icon="chevron-forward" label={t("Next month")} size={32} onPress={() => stepMonth(1)} />
        </View>
        <View style={{ flexDirection: "row" }}>
          {WEEKDAYS.map((w, i) => (
            <Text key={i} style={{ flex: 1, textAlign: "center", color: NLC.faint, fontFamily: NLF.medium, fontSize: nls(11.5), paddingBottom: nls(4) }}>{w}</Text>
          ))}
        </View>
        {weeks.map((week, wi) => (
          <View key={wi} style={{ flexDirection: "row" }}>
            {week.map((iso, di) => {
              if (!iso) return <View key={di} style={{ flex: 1, height: nls(42) }} />;
              const has = byDay.has(iso) || pastorByDay.has(iso);
              const on = iso === picked, isToday = iso === today;
              return (
                <Pressable key={di} onPress={() => setPicked(iso)} accessibilityRole="button" accessibilityLabel={longDay(iso, t)} accessibilityState={{ selected: on }} style={{ flex: 1, height: nls(42), alignItems: "center", justifyContent: "center" }}>
                  <View style={{ width: nls(36), height: nls(36), borderRadius: nls(12), alignItems: "center", justifyContent: "center", backgroundColor: on ? NLC.ink : "transparent", borderWidth: isToday && !on ? 1 : 0, borderColor: NLC.ink }}>
                    <Text style={{ color: on ? NLC.white : NLC.ink, fontFamily: on || isToday ? NLF.semibold : NLF.regular, fontSize: nls(14) }}>{Number(iso.slice(8, 10))}</Text>
                    <View style={{ width: nls(5), height: nls(5), borderRadius: nls(3), marginTop: nls(1), backgroundColor: has ? (on ? NLC.white : NLC.teal) : "transparent" }} />
                  </View>
                </Pressable>
              );
            })}
          </View>
        ))}
        <View style={{ height: nls(8) }} />
      </NL.Card>

      <NL.Card>
        <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(16), paddingTop: nls(10) }}>{longDay(picked, t)}</Text>
        {!dayItems.length && !dayPastors.length ? (
          <Text style={{ color: NLC.muted, fontFamily: NLF.regular, fontSize: nls(13.5), paddingVertical: nls(10) }}>{t("Nothing on this day")}</Text>
        ) : null}
        {dayItems.map((item, idx) => (
          <NL.Row
            key={`${item.serviceId || item.eventId || item.title}-${idx}`}
            first={idx === 0}
            illo={item.illo || KIND_ICON[item.kind] || "ob-cal"}
            image={pictureOf(item) || undefined}
            title={item.title}
            word={item.isOnline ? t("Online") : undefined}
            detail={metaFor(item)}
            right={answerButton(item)}
            onPress={() => pick(item)}
          />
        ))}
        {dayPastors.map((e, idx) => (
          <NL.Row key={`p-${e.id}`} first={!dayItems.length && idx === 0} illo={e.isOnline ? "ob-globe" : "ob-church"} title={e.title} detail={pastorLine(e)} />
        ))}
      </NL.Card>
    </>
  );

  return (
    <Screen backgroundColor={NLC.paper} horizontalPadding={nls(16)} verticalPadding={nls(12)} sectionGap={nls(12)}>
      <Ttl title={t("What's on")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      <NL.Chips options={[{ value: "month", label: t("Month") }, { value: "list", label: t("List") }]} value={view} onChange={setView} />
      {error ? <EmptyState icon="ob-cal" title={t("Not right now")} text={error} actionLabel={t("Try again")} onAction={load} failed /> : null}
      {notice ? <Text style={{ color: NLC.tealInk, fontFamily: NLF.medium, fontSize: nls(13), textAlign: "center" }}>{notice}</Text> : null}

      {!loading && !error && loadedYear === year && view === "month" ? monthView : null}

      {view === "list" ? <View style={{ flexDirection: "row", alignItems: "center", gap: nls(8) }}>
        <NL.Chips
          options={[{ value: "ahead", label: t("Still to come") }, { value: "all", label: t("Whole year") }]}
          value={range}
          onChange={setRange}
          style={{ flex: 1 }}
        />
        <Circ icon="chevron-back" label={t("Previous year")} size={32} onPress={() => setYear((y) => y - 1)} />
        <Text style={{ color: NLC.ink, fontFamily: NLF.medium, fontSize: nls(13) }}>{year}</Text>
        <Circ icon="chevron-forward" label={t("Next year")} size={32} onPress={() => setYear((y) => y + 1)} />
      </View> : null}

      {loading ? (
        <SkeletonCards count={3} />
      ) : null}

      {view === "list" && !loading && !error && loadedYear === year && !months.length ? (
        <EmptyState
          icon="ob-cal"
          title={t("Nothing on the calendar yet")}
          band
        />
      ) : null}

      {view === "list" && !loading && loadedYear === year && nextUp && range === "ahead" ? (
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

      {view === "list" && pastorItems.length ? (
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

      {view === "list" && !loading && loadedYear === year ? months.map(([m, list]) => (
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
                  image={pictureOf(item) || undefined}
                  title={`${dayOf(item.date)} · ${item.title}`}
                  word={item.isOnline ? t("Online") : undefined}
                  detail={metaFor(item)}
                  right={answerButton(item)}
                  onPress={() => pick(item)}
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
