import { isoDateFieldProps } from "../utils/dateTyping";
import React, { useCallback, useEffect, useState } from "react";
import { Keyboard, RefreshControl, Text, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, Row, StatusWord, SectionLabel as Mon, EmptyState, Field, SmallButton, WideButton, AltRow, Illo, servingIllo } from "../components/ui/sunset";
import {
  getServingSchedule,
  getServingAvailability,
  saveServingAvailability,
  deleteServingAvailability,
  respondToServingAssignment,
  requestServingReplacement,
  cancelServingReplacement,
} from "../api";

// Rebuilt in the lock language (2026-09-26): title bar with back, section labels, cards with a status word,
// pill buttons, and the unavailable-dates form as tinted fields. Same actions and API calls as before.
const statusFor = (a) => {
  if (a.replacement_request_id) return { kind: "wait", word: "Replacement asked" };
  const s = String(a.status || "").toUpperCase();
  if (s === "CONFIRMED") return { kind: "ok", word: "Confirmed" };
  if (s === "DECLINED") return { kind: "late", word: "Declined" };
  if (s === "ASSIGNED") return { kind: "new", word: "Please reply" };
  return { kind: "off", word: s ? s.charAt(0) + s.slice(1).toLowerCase() : "" };
};
const dayLabel = (value) => {
  // a plain date (2026-10-10) is a calendar day; a timestamp is read in the phone's own time zone
  const raw = String(value || "");
  const d = /^\d{4}-\d{2}-\d{2}$/.test(raw.slice(0, 10)) && raw.length <= 10 ? new Date(raw + "T12:00:00") : new Date(raw);
  return Number.isFinite(d.getTime()) ? d.toLocaleDateString("en-ZA", { weekday: "short", day: "numeric", month: "short" }) : "";
};
const timeLabel = (value) => {
  const d = value ? new Date(value) : null;
  return d && Number.isFinite(d.getTime()) ? `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}` : "Time to be confirmed";
};

export function ServingScheduleScreen({ navigation }) {
  const { palette, fonts, art } = useTheme();
  const [assignments, setAssignments] = useState([]),
    [blockouts, setBlockouts] = useState([]),
    [busy, setBusy] = useState(false),
    [refreshing, setRefreshing] = useState(false),
    [message, setMessage] = useState(""),
    [messageKind, setMessageKind] = useState("ok"),
    [start, setStart] = useState(""),
    [end, setEnd] = useState(""),
    [reason, setReason] = useState(""),
    [replacementOpen, setReplacementOpen] = useState(null),
    [replacementReasons, setReplacementReasons] = useState({});
  const load = useCallback(async () => {
    const [a, b] = await Promise.all([getServingSchedule(), getServingAvailability()]);
    setAssignments(a.assignments || []);
    setBlockouts(b.blockouts || []);
  }, []);
  const run = async (fn) => {
    if (busy) return;
    setBusy(true);
    setMessage("");
    try {
      const result = await fn();
      await load();
      setMessageKind("ok");
      setMessage(
        result?.affectedAssignments?.length
          ? "Saved. You already serve during these dates: decline them or ask for a replacement above."
          : "Saved."
      );
    } catch (e) {
      setMessageKind("error");
      setMessage(e.message || "Could not save. Please retry.");
    } finally {
      setBusy(false);
    }
  };
  useEffect(() => {
    load().catch((e) => { setMessageKind("error"); setMessage(e.message); });
  }, [load]);
  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    try { await load(); } catch (e) { setMessageKind("error"); setMessage(e.message); } finally { setRefreshing(false); }
  }, [load]);
  const dateInput = (value) => {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) throw new Error("Use YYYY-MM-DD for dates.");
    const d = new Date(value + "T00:00:00+02:00");
    if (!Number.isFinite(d.getTime()) || new Date(d.getTime() + 7200000).toISOString().slice(0, 10) !== value)
      throw new Error("Enter a valid date.");
    return d;
  };
  const note = message ? (
    <View accessibilityLiveRegion="polite" style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: art.pale2, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
      <Ionicons name={messageKind === "error" ? "alert-circle-outline" : "checkmark-circle-outline"} size={ui(18)} color={messageKind === "error" ? art.artDark : palette.primary} />
      <Text style={{ flex: 1, color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{message}</Text>
    </View>
  ) : null;

  return (
    <Screen
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      backgroundColor={palette.background}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
    >
      <Ttl title="My serving" left={<Circ icon="chevron-back" label="Back" onPress={() => navigation.goBack()} />} />
      {note}

      <Mon>Where you serve</Mon>
      {assignments.length ? (
        assignments.map((a) => {
          const status = statusFor(a);
          const canRespond = ["ASSIGNED", "CONFIRMED", "DECLINED"].includes(a.status);
          const canReplace = ["ASSIGNED", "CONFIRMED"].includes(a.status);
          return (
            <View key={a.id} style={{ backgroundColor: palette.card, borderRadius: ui(18), padding: ui(12), gap: ui(10) }}>
              <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
                <Illo id={servingIllo({ roleName: a.role_name, teamName: a.team_name, teamIllo: a.team_illo })} width={ui(40)} />
                <View style={{ flex: 1, minWidth: 0 }}>
                  <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13.5) }}>{a.title}</Text>
                  <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>
                    {[a.role_name && !/^(member|volunteer)$/i.test(a.role_name) ? a.role_name : null, dayLabel(a.schedule_date), timeLabel(a.starts_at)].filter(Boolean).join(" · ")}
                  </Text>
                </View>
                <StatusWord kind={status.kind}>{status.word}</StatusWord>
              </View>
              {canRespond ? (
                <View style={{ flexDirection: "row", gap: ui(8) }}>
                  <SmallButton
                    label={a.status === "CONFIRMED" ? "Accepted" : "Accept"}
                    icon="checkmark"
                    disabled={busy || a.status === "CONFIRMED"}
                    onPress={() => run(() => respondToServingAssignment(a.id, { status: "CONFIRMED", version: a.version }))}
                  />
                  <SmallButton
                    label={a.status === "DECLINED" ? "Declined" : "Can't make it"}
                    tone="ghost"
                    disabled={busy || a.status === "DECLINED"}
                    onPress={() => run(() => respondToServingAssignment(a.id, { status: "DECLINED", version: a.version }))}
                  />
                </View>
              ) : null}
              {canReplace && replacementOpen === a.id ? (
                <>
                  <Field
                    label="Why you need someone to stand in"
                    value={replacementReasons[a.id] || ""}
                    onChangeText={(v) => setReplacementReasons((x) => ({ ...x, [a.id]: v }))}
                    placeholder="e.g. Travelling that weekend"
                    style={{ backgroundColor: palette.background }}
                  />
                  <SmallButton
                    label={a.replacement_request_id ? "Update request" : "Ask for a replacement"}
                    icon="swap-horizontal"
                    disabled={busy || !String(replacementReasons[a.id] || "").trim()}
                    onPress={() => run(async () => { const r = await requestServingReplacement(a.id, { reason: replacementReasons[a.id] }); setReplacementOpen(null); return r; })}
                  />
                </>
              ) : null}
              <AltRow
                actions={[
                  canReplace && replacementOpen !== a.id ? { label: a.replacement_request_id ? "Change the replacement request" : "Ask for a replacement", onPress: () => setReplacementOpen(a.id) } : null,
                  a.replacement_request_id ? { label: "Cancel replacement request", muted: true, onPress: () => run(() => cancelServingReplacement(a.id)) } : null,
                ]}
              />
            </View>
          );
        })
      ) : (
        <EmptyState icon="ob-shirt" title="Nothing to serve on yet" text="When your team leader schedules you, it shows here to accept or decline." />
      )}

      <Mon>{"Dates you can't serve"}</Mon>
      {blockouts.map((b) => (
        <Row
          key={b.id}
          icon="ob-cal"
          title={`${dayLabel(b.starts_at)} – ${dayLabel(new Date(new Date(b.ends_at).getTime() - 1).toISOString())}`}
          meta={b.reason || "Unavailable"}
          trailing={<SmallButton label="Remove" tone="ghost" disabled={busy} onPress={() => run(() => deleteServingAvailability(b.id))} />}
        />
      ))}
      <View style={{ flexDirection: "row", gap: ui(8) }}>
        <Field style={{ flex: 1 }} label="First day" value={start} {...isoDateFieldProps(setStart)} />
        <Field style={{ flex: 1 }} label="Last day" value={end} {...isoDateFieldProps(setEnd)} />
      </View>
      <Field label="Reason · optional" value={reason} onChangeText={setReason} placeholder="e.g. Family holiday" />
      <WideButton
        icon="calendar-outline"
        label={busy ? "Saving…" : "Save these dates"}
        disabled={busy || !start || !end}
        loading={busy}
        onPress={() =>
          run(async () => {
            Keyboard.dismiss();
            const from = dateInput(start),
              to = dateInput(end);
            to.setUTCDate(to.getUTCDate() + 1);
            const result = await saveServingAvailability({
              startsAt: from.toISOString(),
              endsAt: to.toISOString(),
              reason,
            });
            setStart("");
            setEnd("");
            setReason("");
            return result;
          })
        }
      />
    </Screen>
  );
}
