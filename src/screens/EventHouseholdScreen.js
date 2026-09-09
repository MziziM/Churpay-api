import React, { useEffect, useRef, useState } from "react";
import { Text, View, Switch, Linking } from "react-native";
import { Screen } from "../components/ui/Screen";
import { PrimaryButton } from "../components/ui/PrimaryButton";
import { useTheme } from "../components/ui/theme";
import {
  getEventHousehold,
  createEventHousehold,
  updateEventHousehold,
  listEventHouseholdBookings,
  listMemberEventRefunds,
} from "../api";
// Retry references are identifiers, never authentication credentials.
function actionId() {
  if (typeof globalThis.crypto?.randomUUID === "function") return globalThis.crypto.randomUUID();
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const n = Math.floor(Math.random() * 16);
    return (c === "x" ? n : (n & 3) | 8).toString(16);
  });
}
const refundLabels = {
  REQUESTED: "Queued",
  SUBMITTING: "Awaiting provider verification",
  SUBMITTED: "Submitted to the provider",
  COMPLETED: "Completed",
  NEEDS_REVIEW: "Church follow-up needed",
};
export function EventHouseholdScreen({ navigation, route }) {
  const { palette, spacing } = useTheme();
  const [selected, setSelected] = useState(
    route.params?.eventId ? { id: route.params.eventId, title: route.params.eventTitle } : null
  );
  const [detail, setDetail] = useState(null),
    [bookings, setBookings] = useState({ events: [], total: 0 }),
    [refunds, setRefunds] = useState({ requests: [], total: 0 });
  const [bookOffset, setBookOffset] = useState(0),
    [refundOffset, setRefundOffset] = useState(0),
    [ids, setIds] = useState([]),
    [ack, setAck] = useState(false),
    [waitlist, setWaitlist] = useState(false),
    [notice, setNotice] = useState(""),
    [busy, setBusy] = useState(false);
  const mounted = useRef(true),
    locked = useRef(false),
    retry = useRef(actionId());
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);
  async function load(event = selected, offset = bookOffset, refundPage = refundOffset) {
    if (event) {
      const data = await getEventHousehold(event.id);
      if (!mounted.current) return;
      setDetail(data);
      setSelected(event);
      setIds([]);
      setAck(false);
      setWaitlist(false);
      retry.current = actionId();
    } else {
      const [mine, history] = await Promise.all([
        listEventHouseholdBookings(offset),
        listMemberEventRefunds(refundPage),
      ]);
      if (!mounted.current) return;
      setSelected(null);
      setDetail(null);
      setBookings(mine);
      setRefunds(history);
      setBookOffset(offset);
      setRefundOffset(refundPage);
    }
  }
  async function run(fn) {
    if (locked.current) return;
    locked.current = true;
    setBusy(true);
    setNotice("");
    try {
      await fn();
    } catch (e) {
      if (mounted.current) setNotice(e.message);
    } finally {
      locked.current = false;
      if (mounted.current) setBusy(false);
    }
  }
  useEffect(() => {
    run(() => load());
  }, []);
  const text = { color: palette.text };
  const block = {
    gap: spacing.sm,
    paddingVertical: spacing.md,
    borderBottomWidth: 1,
    borderBottomColor: palette.border,
  };
  function toggle(label, value, set) {
    return (
      <View style={{ flexDirection: "row", alignItems: "center", gap: spacing.sm }}>
        <Switch accessibilityLabel={label} value={value} onValueChange={set} disabled={busy} />
        <Text style={{ ...text, flex: 1 }}>{label}</Text>
      </View>
    );
  }
  async function ticket(url) {
    if (!/^https:\/\//i.test(url) && !/^http:\/\/(127\.0\.0\.1|localhost)(:\d+)?\//i.test(url))
      throw new Error("The ticket link is unavailable securely. Contact your church.");
    await Linking.openURL(url);
  }
  const unavailable = new Set((detail?.bookings || []).flatMap((b) => b.attendees.map((a) => a.memberPk)));
  return (
    <Screen>
      <PrimaryButton
        label={selected ? "Back to my bookings" : "Back to Church Life"}
        variant="ghost"
        disabled={busy}
        onPress={() => (selected ? run(() => load(null)) : navigation.goBack())}
      />
      <Text style={{ ...text, fontSize: 26, fontWeight: "700" }}>
        {selected?.title || "Household events and refunds"}
      </Text>
      {!!notice && (
        <Text accessibilityLiveRegion="polite" style={text}>
          {notice}
        </Text>
      )}
      <PrimaryButton
        label={busy ? "Loading…" : "Refresh"}
        disabled={busy}
        variant="ghost"
        onPress={() => run(() => load())}
      />
      {!selected ? (
        <>
          <Text style={{ ...text, fontSize: 21, fontWeight: "700" }}>My household bookings</Text>
          {!bookings.events.length && (
            <Text style={text}>
              No household bookings on this page. Open an event in Church Life to choose attendees.
            </Text>
          )}
          {bookings.events.map((event) => (
            <View key={event.id} style={block}>
              <Text style={{ ...text, fontWeight: "700" }}>{event.title}</Text>
              <Text style={text}>
                {event.booking_count} household bookings
                {event.status !== "PUBLISHED" ? " · Event " + event.status.toLowerCase() : ""}
              </Text>
              <PrimaryButton
                label="Review household booking"
                disabled={busy}
                variant="secondary"
                onPress={() => run(() => load(event))}
              />
            </View>
          ))}
          <Text style={text}>{bookings.total} booked events</Text>
          <PrimaryButton
            label="Previous household events"
            variant="ghost"
            disabled={busy || bookOffset === 0}
            onPress={() => run(() => load(null, Math.max(0, bookOffset - 50)))}
          />
          <PrimaryButton
            label="Next household events"
            variant="ghost"
            disabled={busy || bookOffset + bookings.events.length >= bookings.total}
            onPress={() => run(() => load(null, bookOffset + 50))}
          />
          <Text style={{ ...text, fontSize: 21, fontWeight: "700" }}>Ticket refunds</Text>
          {refunds.requests.map((refund) => (
            <View key={refund.id} style={block}>
              <Text style={{ ...text, fontWeight: "700" }}>{refund.title}</Text>
              <Text style={text}>
                R {Number(refund.amount).toFixed(2)} · {refundLabels[refund.status] || refund.status}
              </Text>
              {!!refund.provider_reference && <Text style={text}>Reference: {refund.provider_reference}</Text>}
            </View>
          ))}
          {!refunds.total && <Text style={text}>No ticket refund requests.</Text>}
          <PrimaryButton
            label="Previous refunds"
            variant="ghost"
            disabled={busy || refundOffset === 0}
            onPress={() => run(() => load(null, bookOffset, Math.max(0, refundOffset - 50)))}
          />
          <PrimaryButton
            label="Next refunds"
            variant="ghost"
            disabled={busy || refundOffset + refunds.requests.length >= refunds.total}
            onPress={() => run(() => load(null, bookOffset, refundOffset + 50))}
          />
        </>
      ) : detail ? (
        <>
          {!detail.options.open && (
            <Text style={text}>
              This event is{" "}
              {detail.options.eventStatus === "PUBLISHED"
                ? "past its registration time"
                : detail.options.eventStatus.toLowerCase()}
              . You can still review or cancel your booking.
            </Text>
          )}
          {!!detail.options.consentText && <Text style={text}>{detail.options.consentText}</Text>}
          {detail.options.open && toggle("I have reviewed the current event information", ack, setAck)}
          {detail.bookings.map((b) => (
            <View key={b.id} style={block}>
              <Text style={{ ...text, fontSize: 20, fontWeight: "700" }}>
                {b.status === "WAITLISTED" ? "Waiting for places" : "Places confirmed"}
              </Text>
              {b.status === "WAITLISTED" && (
                <Text style={text}>The church will confirm all attendees together when places become available.</Text>
              )}
              {b.attendees.map((a) => (
                <View key={a.memberPk} style={{ gap: spacing.xs }}>
                  <Text style={text}>
                    {a.name}
                    {a.seatLabel ? " · " + a.seatLabel : ""}
                  </Text>
                  {!!a.ticket?.webTicketUrl && (
                    <PrimaryButton
                      label={"Open ticket for " + a.name}
                      variant="secondary"
                      disabled={busy}
                      onPress={() => run(() => ticket(a.ticket.webTicketUrl))}
                    />
                  )}
                </View>
              ))}
              {b.status === "WAITLISTED" && b.consentVersion !== detail.options.version && (
                <>
                  <Text style={text}>Review the updated information before the church can confirm your household.</Text>
                  <PrimaryButton
                    label="Save updated review"
                    disabled={busy || !ack || !detail.options.open}
                    onPress={() =>
                      run(async () => {
                        await updateEventHousehold(selected.id, b.id, "review", {
                          version: b.version,
                          optionsVersion: detail.options.version,
                          consentAccepted: true,
                        });
                        await load();
                        setNotice("Updated event review saved.");
                      })
                    }
                  />
                </>
              )}
              <PrimaryButton
                label="Cancel this household booking"
                variant="ghost"
                disabled={busy}
                onPress={() =>
                  run(async () => {
                    await updateEventHousehold(selected.id, b.id, "cancel", { version: b.version });
                    await load();
                    setNotice("All attendees in this household booking were cancelled.");
                  })
                }
              />
            </View>
          ))}
          {detail.options.enabled && detail.options.open && detail.eligible.some((p) => !unavailable.has(p.id)) && (
            <View style={block}>
              <Text style={{ ...text, fontSize: 20, fontWeight: "700" }}>Choose attendees</Text>
              <Text style={text}>
                Choose yourself or linked children. Add a missing child in Household; ask your church to verify an
                existing child profile.
              </Text>
              {detail.eligible
                .filter((p) => !unavailable.has(p.id))
                .map((p) => (
                  <View key={p.id}>
                    {toggle(p.full_name, ids.includes(p.id), (value) =>
                      setIds((old) => (value ? [...old, p.id] : old.filter((id) => id !== p.id)))
                    )}
                  </View>
                ))}
              {detail.options.waitlistEnabled &&
                toggle("If there are not enough places, add everyone selected to the waitlist", waitlist, setWaitlist)}
              <PrimaryButton
                label="Submit household registration"
                disabled={busy || !ack || !ids.length}
                onPress={() =>
                  run(async () => {
                    const result = await createEventHousehold(selected.id, {
                      clientActionId: retry.current,
                      memberIds: ids,
                      optionsVersion: detail.options.version,
                      consentAccepted: true,
                      joinWaitlist: waitlist,
                    });
                    await load();
                    setNotice(
                      result.booking.status === "WAITLISTED"
                        ? "Your household is waiting. Places are not confirmed yet."
                        : "Your household places are confirmed."
                    );
                  })
                }
              />
              <PrimaryButton
                label="Cancel selection"
                variant="ghost"
                disabled={busy}
                onPress={() => run(() => load())}
              />
            </View>
          )}
        </>
      ) : null}
    </Screen>
  );
}
