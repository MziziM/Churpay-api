import React, { useEffect, useRef, useState } from "react";
import { Text, View, Linking } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, Row, StatusWord, SectionLabel as Mon, EmptyState, OptToggle, SmallButton, WideButton, AltRow } from "../components/ui/sunset";
import {
  getEventHousehold,
  createEventHousehold,
  updateEventHousehold,
  listEventHouseholdBookings,
  listMemberEventRefunds,
} from "../api";
// tr() reads the language in use; every component here calls useI18n() so it redraws when the language changes.
import { tr as t, tk, useI18n } from "../lib/i18n";
// Retry references are identifiers, never authentication credentials.
function actionId() {
  if (typeof globalThis.crypto?.randomUUID === "function") return globalThis.crypto.randomUUID();
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const n = Math.floor(Math.random() * 16);
    return (c === "x" ? n : (n & 3) | 8).toString(16);
  });
}
// Rebuilt in the lock language (2026-09-26): title bar with back, section labels, rows with status words, people
// picked by tapping a row, toggles as OptToggle, one wide action. Loading, retries and API calls are unchanged.
const refundKind = { REQUESTED: "wait", SUBMITTING: "wait", SUBMITTED: "wait", COMPLETED: "ok", NEEDS_REVIEW: "late" };
const refundLabels = {
  REQUESTED: tk("Queued"),
  SUBMITTING: tk("Awaiting provider verification"),
  SUBMITTED: tk("Submitted to the provider"),
  COMPLETED: tk("Completed"),
  NEEDS_REVIEW: tk("Church follow-up needed"),
};
export function EventHouseholdScreen({ navigation, route }) {
  const { palette, fonts, art } = useTheme();
  useI18n();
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
    [noticeError, setNoticeError] = useState(false),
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
    setNoticeError(false);
    try {
      await fn();
    } catch (e) {
      if (mounted.current) { setNoticeError(true); setNotice(e.message); }
    } finally {
      locked.current = false;
      if (mounted.current) setBusy(false);
    }
  }
  useEffect(() => {
    run(() => load());
  }, []);
  const para = { color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5), lineHeight: ui(18) };
  const card = { backgroundColor: palette.card, borderRadius: ui(18), padding: ui(12), gap: ui(10) };
  function toggle(label, value, set) {
    return <OptToggle title={label} value={value} onValueChange={set} disabled={busy} />;
  }
  async function ticket(url) {
    if (!/^https:\/\//i.test(url) && !/^http:\/\/(127\.0\.0\.1|localhost)(:\d+)?\//i.test(url))
      throw new Error(t("The ticket link is unavailable securely. Contact your church."));
    await Linking.openURL(url);
  }
  const unavailable = new Set((detail?.bookings || []).flatMap((b) => b.attendees.map((a) => a.memberPk)));
  const note = notice ? (
    <View accessibilityLiveRegion="polite" style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: art.pale2, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
      <Ionicons name={noticeError ? "alert-circle-outline" : "checkmark-circle-outline"} size={ui(18)} color={noticeError ? art.artDark : palette.primary} />
      <Text style={{ flex: 1, color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{notice}</Text>
    </View>
  ) : null;
  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background}>
      <Ttl
        title={selected?.title || t("Event bookings")}
        left={<Circ icon="chevron-back" label={t("Back")} onPress={() => (busy ? null : selected && !route.params?.eventId ? run(() => load(null)) : navigation.goBack())} />}
      />
      {note}
      {!selected ? (
        <>
          <Mon>{t("My household bookings")}</Mon>
          {bookings.events.length ? (
            bookings.events.map((event) => (
              <Row
                key={event.id}
                icon="ob-tent"
                title={event.title}
                meta={t(Number(event.booking_count) === 1 ? tk("1 booking") : tk("{n} bookings"), { n: event.booking_count }) + (event.status !== "PUBLISHED" ? " · " + t("event {status}", { status: String(event.status).toLowerCase() }) : "")}
                onPress={busy ? undefined : () => run(() => load(event))}
              />
            ))
          ) : (
            <EmptyState icon="ob-tent" title={t("No bookings yet")} text={t("Open an event in Church Life to book yourself and your children.")} />
          )}
          <AltRow
            actions={[
              bookOffset > 0 ? { label: t("Newer"), onPress: () => run(() => load(null, Math.max(0, bookOffset - 50))) } : null,
              bookOffset + bookings.events.length < bookings.total ? { label: t("Older"), onPress: () => run(() => load(null, bookOffset + 50)) } : null,
            ]}
          />
          <Mon>{t("Ticket refunds")}</Mon>
          {refunds.requests.length ? (
            refunds.requests.map((refund) => (
              <Row
                key={refund.id}
                icon="ob-coins"
                title={refund.title}
                meta={[`R ${Number(refund.amount).toFixed(2)}`, refund.provider_reference ? t("Ref {ref}", { ref: refund.provider_reference }) : null].filter(Boolean).join(" · ")}
                trailing={<StatusWord kind={refundKind[refund.status] || "off"}>{t(refundLabels[refund.status] || refund.status)}</StatusWord>}
              />
            ))
          ) : (
            <Text style={para}>{t("No ticket refunds.")}</Text>
          )}
          <AltRow
            actions={[
              refundOffset > 0 ? { label: t("Newer"), onPress: () => run(() => load(null, bookOffset, Math.max(0, refundOffset - 50))) } : null,
              refundOffset + refunds.requests.length < refunds.total ? { label: t("Older"), onPress: () => run(() => load(null, bookOffset, refundOffset + 50)) } : null,
            ]}
          />
        </>
      ) : detail ? (
        <>
          {!detail.options.open && (
            <Text style={para}>
              {t(detail.options.eventStatus === "PUBLISHED" ? tk("This event is past its registration time. You can still see or cancel your booking.") : tk("This event is {status}. You can still see or cancel your booking."), { status: String(detail.options.eventStatus).toLowerCase() })}
            </Text>
          )}
          {detail.bookings.map((b) => (
            <View key={b.id} style={card}>
              <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}>
                <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(14) }}>{t("Your booking")}</Text>
                <StatusWord kind={b.status === "WAITLISTED" ? "wait" : "ok"}>{b.status === "WAITLISTED" ? t("Waiting for places") : t("Places confirmed")}</StatusWord>
              </View>
              {b.status === "WAITLISTED" && <Text style={para}>{t("The church confirms everyone together when places open.")}</Text>}
              {b.attendees.map((a) => (
                <Row
                  key={a.memberPk}
                  icon="ob-profile"
                  title={a.name}
                  meta={a.seatLabel || (a.ticket?.webTicketUrl ? t("Ticket ready") : t("Booked"))}
                  style={{ backgroundColor: palette.background }}
                  trailing={a.ticket?.webTicketUrl ? <SmallButton label={t("Ticket")} icon="qr-code-outline" disabled={busy} onPress={() => run(() => ticket(a.ticket.webTicketUrl))} /> : null}
                />
              ))}
              {b.status === "WAITLISTED" && b.consentVersion !== detail.options.version && (
                <>
                  <Text style={para}>{t("The event details changed. Review them so the church can confirm your household.")}</Text>
                  <SmallButton
                    label={t("Save my review")}
                    disabled={busy || !ack || !detail.options.open}
                    onPress={() =>
                      run(async () => {
                        await updateEventHousehold(selected.id, b.id, "review", {
                          version: b.version,
                          optionsVersion: detail.options.version,
                          consentAccepted: true,
                        });
                        await load();
                        setNotice(t("Updated event review saved."));
                      })
                    }
                  />
                </>
              )}
              <AltRow
                actions={[
                  {
                    label: t("Cancel this booking"),
                    muted: true,
                    onPress: () =>
                      run(async () => {
                        await updateEventHousehold(selected.id, b.id, "cancel", { version: b.version });
                        await load();
                        setNotice(t("Everyone in this booking was cancelled."));
                      }),
                  },
                ]}
              />
            </View>
          ))}
          {detail.options.enabled && detail.options.open && detail.eligible.some((p) => !unavailable.has(p.id)) && (
            <>
              <Mon>{t("Who is coming")}</Mon>
              <Text style={para}>{t("Tap yourself and the children who are coming. A child missing here is added under My family.")}</Text>
              {detail.eligible
                .filter((p) => !unavailable.has(p.id))
                .map((p) => {
                  const on = ids.includes(p.id);
                  return (
                    <Row
                      key={p.id}
                      icon="ob-profile"
                      title={p.full_name}
                      selected={on}
                      onPress={busy ? undefined : () => setIds((old) => (on ? old.filter((id) => id !== p.id) : [...old, p.id]))}
                      trailing={<Ionicons name={on ? "checkmark-circle" : "ellipse-outline"} size={ui(22)} color={on ? palette.primary : palette.faint} />}
                    />
                  );
                })}
              {!!detail.options.consentText && <Text style={para}>{detail.options.consentText}</Text>}
              {toggle(t("I have read the event information"), ack, setAck)}
              {detail.options.waitlistEnabled && toggle(t("If it is full, put us all on the waitlist"), waitlist, setWaitlist)}
              <WideButton
                icon="checkmark"
                label={busy ? t("Booking…") : ids.length ? t(ids.length === 1 ? tk("Book 1 person") : tk("Book {n} people"), { n: ids.length }) : t("Choose who is coming")}
                disabled={busy || !ack || !ids.length}
                loading={busy}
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
                        ? t("Your household is on the waitlist. Places are not confirmed yet.")
                        : t("Your household places are confirmed.")
                    );
                  })
                }
              />
            </>
          )}
          {detail.bookings.length && !detail.options.open ? null : detail.options.open && detail.bookings.length && !detail.eligible.some((p) => !unavailable.has(p.id)) ? (
            <Text style={para}>{t("Everyone in your household is already booked.")}</Text>
          ) : null}
        </>
      ) : null}
    </Screen>
  );
}
