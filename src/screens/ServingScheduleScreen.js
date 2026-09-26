import { isoDateFieldProps } from "../utils/dateTyping";
import React, { useCallback, useEffect, useState } from "react";
import { Keyboard, Text, View } from "react-native";
import { Screen } from "../components/ui/Screen";
import { TextField } from "../components/ui/TextField";
import { PrimaryButton } from "../components/ui/PrimaryButton";
import { useTheme } from "../components/ui/theme";
import {
  getServingSchedule,
  getServingAvailability,
  saveServingAvailability,
  deleteServingAvailability,
  respondToServingAssignment,
  requestServingReplacement,
  cancelServingReplacement,
} from "../api";
export function ServingScheduleScreen({ navigation }) {
  const { palette, spacing } = useTheme();
  const [assignments, setAssignments] = useState([]),
    [blockouts, setBlockouts] = useState([]),
    [busy, setBusy] = useState(false),
    [message, setMessage] = useState(""),
    [start, setStart] = useState(""),
    [end, setEnd] = useState(""),
    [reason, setReason] = useState(""),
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
      setMessage(
        result?.affectedAssignments?.length
          ? "Saved. You already have assignments during this time. Decline them or request replacements below."
          : "Saved."
      );
    } catch (e) {
      setMessage(e.message || "Could not save. Please retry.");
    } finally {
      setBusy(false);
    }
  };
  useEffect(() => {
    load().catch((e) => setMessage(e.message));
  }, [load]);
  const dateInput = (value) => {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) throw new Error("Use YYYY-MM-DD for dates.");
    const d = new Date(value + "T00:00:00+02:00");
    if (!Number.isFinite(d.getTime()) || new Date(d.getTime() + 7200000).toISOString().slice(0, 10) !== value)
      throw new Error("Enter a valid date.");
    return d;
  };
  return (
    <Screen>
      <PrimaryButton label="Back to Church Life" variant="ghost" onPress={() => navigation.goBack()} />
      <Text style={{ fontSize: 26, fontWeight: "700", color: palette.text }}>My serving schedule</Text>
      <Text style={{ color: palette.muted }}>
        Respond to each assignment and keep your unavailable dates up to date.
      </Text>
      {message ? (
        <Text accessibilityLiveRegion="polite" style={{ color: palette.text }}>
          {message}
        </Text>
      ) : null}
      <PrimaryButton label="Refresh schedule" variant="ghost" disabled={busy} onPress={() => run(load)} />
      {assignments.map((a) => (
        <View
          key={a.id}
          style={{ borderTopWidth: 1, borderColor: palette.border, paddingVertical: spacing.md, gap: spacing.sm }}
        >
          <Text style={{ color: palette.text, fontWeight: "700" }}>{a.title}</Text>
          <Text style={{ color: palette.muted }}>
            {String(a.schedule_date).slice(0, 10)} ·{" "}
            {a.starts_at ? new Date(a.starts_at).toLocaleTimeString() : "Time to be confirmed"} ·{" "}
            {a.status.toLowerCase()}
          </Text>
          {["ASSIGNED", "CONFIRMED", "DECLINED"].includes(a.status) ? (
            <>
              <PrimaryButton
                label="Accept assignment"
                disabled={busy || a.status === "CONFIRMED"}
                onPress={() => run(() => respondToServingAssignment(a.id, { status: "CONFIRMED", version: a.version }))}
              />
              <PrimaryButton
                label="Decline assignment"
                variant="ghost"
                disabled={busy || a.status === "DECLINED"}
                onPress={() => run(() => respondToServingAssignment(a.id, { status: "DECLINED", version: a.version }))}
              />
            </>
          ) : null}
          {a.replacement_request_id ? (
            <PrimaryButton
              label="Cancel replacement request"
              variant="ghost"
              disabled={busy}
              onPress={() => run(() => cancelServingReplacement(a.id))}
            />
          ) : null}
          {["ASSIGNED", "CONFIRMED"].includes(a.status) ? (
            <>
              <TextField
                label="Replacement request reason"
                value={replacementReasons[a.id] || ""}
                onChangeText={(v) => setReplacementReasons((x) => ({ ...x, [a.id]: v }))}
              />
              <PrimaryButton
                label={a.replacement_request_id ? "Update replacement request" : "Ask for a replacement"}
                variant="ghost"
                disabled={busy}
                onPress={() => run(() => requestServingReplacement(a.id, { reason: replacementReasons[a.id] }))}
              />
            </>
          ) : null}
        </View>
      ))}
      {!assignments.length ? <Text style={{ color: palette.muted }}>No published assignments for you yet.</Text> : null}
      <Text style={{ fontSize: 21, fontWeight: "700", color: palette.text }}>Unavailable dates</Text>
      {blockouts.map((b) => (
        <View key={b.id} style={{ paddingVertical: spacing.sm }}>
          <Text style={{ color: palette.text }}>
            {new Date(b.starts_at).toLocaleDateString()} –{" "}
            {new Date(new Date(b.ends_at).getTime() - 1).toLocaleDateString()} · {b.reason || "Unavailable"}
          </Text>
          <PrimaryButton
            label="Remove unavailable dates"
            variant="ghost"
            disabled={busy}
            onPress={() => run(() => deleteServingAvailability(b.id))}
          />
        </View>
      ))}
      <TextField label="First day · YYYY-MM-DD" value={start} {...isoDateFieldProps(setStart)} />
      <TextField label="Last day · YYYY-MM-DD" value={end} {...isoDateFieldProps(setEnd)} />
      <TextField label="Reason · optional" value={reason} onChangeText={setReason} />
      <PrimaryButton
        label="Save unavailable dates"
        disabled={busy}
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
