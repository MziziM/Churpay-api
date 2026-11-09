// Someone needs help (2026-09-15): a member tells the church about a family that needs something. The family
// usually has nothing to do with the church, which is the point of it.
//
// What a member sees here is only what they reported and what they have been asked to go and do. There is no
// browsing of other people's needs: a need names a real household at a real address, often people who never
// asked to be listed. Locked member-app language.
//
// Pastors and admins also see what members reported (founder 2026-10-04: "someone needs help on pastor dont show
// when members record"): the church's open needs, the same list as the portal's Care page, with I'll go / Helped.
import React, { useCallback, useContext, useEffect, useRef, useState } from "react";
import { ActivityIndicator, Alert, BackHandler, Linking, Pressable, Text, View } from "react-native";
import { Screen } from "../components/ui/Screen";
import { TextField } from "../components/ui/TextField";
import { useTheme } from "../components/ui/theme";
import { useI18n } from "../lib/i18n";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, Row, StatusWord, SectionLabel, EmptyState, WideButton, Chips, Illo, SumRows } from "../components/ui/sunset";
import { raiseHelpRequest, listMyHelpRequests, listChurchHelpRequests, updateChurchHelpRequest } from "../api";
import { AuthContext } from "../context/AuthContext";
import { appAlert } from "../components/ui/notice";

const STAFF_ROLES = /^(pastor|admin|super|secretary|staff|finance)$/i;

const NEEDS = [
  { key: "FOOD", label: "Food" },
  { key: "CLOTHES", label: "Clothes" },
  { key: "REPAIRS", label: "Repairs" },
  { key: "SCHOOL", label: "School" },
  { key: "MEDICAL", label: "Medical" },
  { key: "FUNERAL", label: "Funeral" },
  { key: "OTHER", label: "Something else" },
];
const NEED_ICON = { FOOD: "ob-plate", CLOTHES: "ob-clothes", REPAIRS: "ob-window", SCHOOL: "ob-cert", MEDICAL: "ob-medical", FUNERAL: "ob-candle", OTHER: "ob-house" };
const STATUS_WORD = {
  NEW: ["wait", "With the church"],
  ASSIGNED: ["ok", "Someone is going"],
  IN_PROGRESS: ["ok", "Being helped"],
  HELPED: ["ok", "Helped"],
  DECLINED: ["off", "Not taken up"],
  DUPLICATE: ["off", "Already reported"],
};

const EMPTY = { needType: "FOOD", title: "", householdName: "", addressLine1: "", suburb: "", city: "", directions: "", details: "", contactName: "", contactPhone: "" };

export function HelpNeededScreen({ navigation, route }) {
  const { palette, fonts, typography, radius, art } = useTheme();
  const { t } = useI18n();
  const [mode, setMode] = useState("list"); // list | report
  const [loading, setLoading] = useState(true);
  const [raised, setRaised] = useState([]);
  const [assigned, setAssigned] = useState([]);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false);
  const [form, setForm] = useState(EMPTY);
  const [urgency, setUrgency] = useState("NORMAL");
  const [knows, setKnows] = useState(false);
  // who the help is for (founder 2026-11-09): me (the pastor only sees it), a church member, or someone outside
  const [forWhom, setForWhom] = useState("COMMUNITY");
  const auth = useContext(AuthContext);
  const profile = auth?.profile || null;
  const isStaff = STAFF_ROLES.test(String(profile?.role || ""));
  const [church, setChurch] = useState([]);
  // one need, opened in full (founder 2026-10-04 sent the phone's plain alert: title cut off, not the app's look)
  const [open, setOpen] = useState(null);
  const [acting, setActing] = useState("");
  const openId = route?.params?.openId || null;

  const load = useCallback(async () => {
    setError("");
    setLoading(true);
    try {
      const [out, queue] = await Promise.all([
        listMyHelpRequests(),
        // staff only; a role without the follow-ups permission just gets no list
        isStaff ? listChurchHelpRequests().catch(() => null) : Promise.resolve(null),
      ]);
      setRaised(Array.isArray(out?.raised) ? out.raised : []);
      setAssigned(Array.isArray(out?.assigned) ? out.assigned : []);
      setChurch(Array.isArray(queue?.requests) ? queue.requests : []);
    } catch (e) {
      setError(e?.message || t("Could not load what you reported."));
    } finally {
      setLoading(false);
    }
  }, [t, isStaff]);
  useEffect(() => { load(); }, [load]);

  const act = (r) => setOpen(r);
  // the pastor app's Care tab opens a need straight away, once: Back then returns to Care (founder 2026-10-04:
  // "cant go back" — closing it let this open the same need again at once)
  const openedFromRoute = useRef(false);
  const routeConsumed = useRef(false);
  useEffect(() => {
    if (!openId || routeConsumed.current) return;
    const hit = church.find((r) => String(r.id) === String(openId));
    if (hit) { routeConsumed.current = true; openedFromRoute.current = true; setOpen(hit); }
  }, [openId, church]);
  // opened from a notification there may be nothing behind this screen: go home rather than nowhere
  const leave = useCallback(() => {
    if (navigation.canGoBack()) navigation.goBack();
    else navigation.navigate("MemberTabs");
  }, [navigation]);
  const closeOpen = useCallback(() => {
    if (openedFromRoute.current) { openedFromRoute.current = false; leave(); return; }
    setOpen(null);
  }, [leave]);
  // the phone's own back button closes the need first, then the screen
  useEffect(() => {
    if (!open) return undefined;
    const sub = BackHandler.addEventListener("hardwareBackPress", () => { closeOpen(); return true; });
    return () => sub.remove();
  }, [open, closeOpen]);
  const update = async (r, body, done) => {
    setActing(body.status ? "helped" : "go");
    try {
      await updateChurchHelpRequest(r.id, body);
      setNotice(done);
      openedFromRoute.current = false;
      setOpen(null);
      await load();
    } catch (e) {
      appAlert(t("Someone needs help"), e?.message || t("Something went wrong."));
    } finally {
      setActing("");
    }
  };

  const set = (k, v) => setForm((f) => ({ ...f, [k]: v }));

  const submit = async () => {
    if (busy) return;
    if (!form.title.trim()) { appAlert(t("Someone needs help"), t("Say in a few words what is needed.")); return; }
    setBusy(true);
    setNotice("");
    try {
      if (forWhom === "MEMBER" && !form.householdName.trim()) { appAlert(t("Someone needs help"), t("Write which member this is for.")); setBusy(false); return; }
      const body = forWhom === "SELF"
        ? { needType: form.needType, title: form.title, details: form.details }
        : forWhom === "MEMBER"
          ? { needType: form.needType, title: form.title, details: form.details, householdName: form.householdName, contactPhone: form.contactPhone, householdKnows: knows }
          : { ...form, householdKnows: knows };
      const out = await raiseHelpRequest({ ...body, forWhom, urgency });
      setForm(EMPTY); setUrgency("NORMAL"); setKnows(false); setForWhom("COMMUNITY");
      setMode("list");
      setNotice(out?.message || t("Thank you."));
      await load();
    } catch (e) {
      appAlert(t("Someone needs help"), e?.message || t("Something went wrong."));
    } finally {
      setBusy(false);
    }
  };

  const label = { color: palette.muted, fontFamily: fonts.body, fontSize: typography.tiny };
  const body = { color: palette.text, fontFamily: fonts.body, fontSize: typography.small, lineHeight: ui(19) };
  const cardStyle = { backgroundColor: palette.card, borderRadius: radius.lg, padding: ui(14), gap: ui(10) };

  const requestRow = (r, showWhere, onPress) => {
    const [kind, word] = STATUS_WORD[r.status] || ["wait", r.status];
    const meta = [onPress && r.raisedByName ? t("from {name}", { name: r.raisedByName }) : null, r.householdName, showWhere ? (r.addressLine1 || r.area) : r.area, onPress && r.urgency === "URGENT" ? t("Urgent") : null].filter(Boolean).join(" · ");
    return <Row key={r.id} icon={NEED_ICON[r.needType] || "ob-more"} title={r.title} meta={meta} trailing={<StatusWord kind={r.urgency === "URGENT" && r.status === "NEW" ? "late" : kind}>{t(word)}</StatusWord>} onPress={onPress ? () => onPress(r) : undefined} />;
  };

  if (open) {
    const r = open;
    const meId = profile?.id || profile?.memberId || null;
    const [kind, word] = STATUS_WORD[r.status] || ["wait", r.status];
    const closed = ["HELPED", "DECLINED", "DUPLICATE"].includes(String(r.status || "").toUpperCase());
    const where = [r.addressLine1, r.suburb, r.city].filter(Boolean).join(", ") || r.area || "";
    const phone = String(r.contactPhone || "").trim();
    const wrapText = (v) => <Text style={[body, { flexShrink: 1, textAlign: "right" }]}>{v}</Text>;
    return (
      <Screen>
        <Ttl title={t("Someone needs help")} left={<Circ icon="chevron-back" label={t("Back")} onPress={closeOpen} />} />
        <View style={[cardStyle, { flexDirection: "row", alignItems: "center", gap: ui(12) }]}>
          <Illo id={NEED_ICON[r.needType] || "ob-house"} width={ui(48)} />
          <View style={{ flex: 1, gap: ui(4) }}>
            <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium || fonts.body, fontSize: ui(16), lineHeight: ui(21) }}>{r.title}</Text>
            <StatusWord kind={r.urgency === "URGENT" && r.status === "NEW" ? "late" : kind}>{[t(word), r.urgency === "URGENT" ? t("Urgent") : null].filter(Boolean).join(" · ")}</StatusWord>
          </View>
        </View>
        <SumRows
          rows={[
            r.raisedByName ? { label: t("Reported by"), value: r.raisedByName } : null,
            r.householdName ? { label: t("The family or person"), value: wrapText(r.householdName) } : null,
            where ? { label: t("Street address"), value: wrapText(where) } : null,
            r.directions ? { label: t("How to find it"), value: wrapText(r.directions) } : null,
            phone ? { label: t("Phone"), value: <Pressable onPress={() => Linking.openURL(`tel:${phone.replace(/[^0-9+]/g, "")}`)} accessibilityRole="button" style={({ pressed }) => ({ alignSelf: "flex-start", height: ui(30), paddingHorizontal: ui(12), borderRadius: 999, borderWidth: 1, borderColor: palette.border, flexDirection: "row", alignItems: "center", gap: ui(6), opacity: pressed ? 0.75 : 1 })}><Text style={[body, { color: palette.text, fontSize: ui(12) }]}>{t("Call")} {phone}</Text></Pressable> } : null,
            { label: t("Do they know?"), value: wrapText(r.householdKnows ? t("Yes, they asked") : t("No, I noticed it")) },
            { label: t("Going"), value: r.assignedName || t("Nobody yet") },
          ]}
        />
        {r.details ? (
          <View style={cardStyle}>
            <Text style={label}>{t("Anything else the church should know")}</Text>
            <Text style={body}>{r.details}</Text>
          </View>
        ) : null}
        {!r.householdKnows ? <Text style={[label, { textAlign: "center" }]}>{t("They did not ask. Start gently when you visit.")}</Text> : null}
        {!closed && meId && String(r.assignedMemberPk || "") !== String(meId) ? (
          <WideButton label={t("I'll go")} onPress={() => update(r, { assignedMemberPk: meId }, t("You are going. It is in your list."))} loading={acting === "go"} disabled={!!acting} />
        ) : null}
        {!closed ? <WideButton label={t("Helped")} tone="ghost" onPress={() => update(r, { status: "HELPED" }, t("Marked helped."))} loading={acting === "helped"} disabled={!!acting} /> : null}
      </Screen>
    );
  }

  if (mode === "report") {
    return (
      <Screen>
        <Ttl title={t("Someone needs help")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => setMode("list")} />} />
        <SectionLabel>{t("Who needs help?")}</SectionLabel>
        <Chips
          options={[{ key: "SELF", label: t("Me") }, { key: "MEMBER", label: t("A church member") }, { key: "COMMUNITY", label: t("Someone outside") }]}
          value={forWhom}
          onChange={setForWhom}
        />
        <View style={[cardStyle, { backgroundColor: art.pale2 }]}>
          <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
            <Illo id={forWhom === "SELF" ? "ob-church" : forWhom === "MEMBER" ? "ob-people" : "ob-house"} width={ui(40)} />
            <Text style={[body, { flex: 1 }]}>
              {forWhom === "SELF"
                ? t("Only your pastor sees this. It is never shown to the care team or the congregation.")
                : forWhom === "MEMBER"
                  ? t("Only your church staff and whoever they send can see what you report. It is never shown to the congregation.")
                  : t("They do not have to come to your church. Tell your church what you saw and they decide who goes.")}
            </Text>
          </View>
        </View>

        <SectionLabel>{t("What is needed")}</SectionLabel>
        <Chips options={NEEDS.map((n) => ({ key: n.key, label: t(n.label) }))} value={form.needType} onChange={(v) => set("needType", v)} />
        <TextField label={t("In a few words")} value={form.title} onChangeText={(v) => set("title", v)} placeholder={t("Two broken windows since the storm")} />
        <TextField label={forWhom === "SELF" ? t("Anything else your pastor should know") : t("Anything else the church should know")} value={form.details} onChangeText={(v) => set("details", v)} placeholder={forWhom === "SELF" ? "" : t("A grandmother and three children live there")} />

        {forWhom === "MEMBER" ? (
          <>
            <TextField label={t("Which member")} value={form.householdName} onChangeText={(v) => set("householdName", v)} placeholder="Thandi Mokoena" />
            <TextField label={t("A phone number, if you have one")} value={form.contactPhone} onChangeText={(v) => set("contactPhone", v)} keyboardType="phone-pad" placeholder="083 000 0000" />
          </>
        ) : null}

        {forWhom === "COMMUNITY" ? (<>
        <SectionLabel>{t("Who and where")}</SectionLabel>
        <TextField label={t("The family or person")} value={form.householdName} onChangeText={(v) => set("householdName", v)} placeholder={t("The Dlamini family")} />
        <TextField label={t("Street address")} value={form.addressLine1} onChangeText={(v) => set("addressLine1", v)} placeholder="27 Vilakazi Street" />
        <TextField label={t("Suburb")} value={form.suburb} onChangeText={(v) => set("suburb", v)} placeholder="Orlando West" />
        <TextField label={t("How to find it")} value={form.directions} onChangeText={(v) => set("directions", v)} placeholder={t("Blue gate opposite the spaza")} />
        <TextField label={t("A phone number, if you have one")} value={form.contactPhone} onChangeText={(v) => set("contactPhone", v)} keyboardType="phone-pad" placeholder="083 000 0000" />
        </>) : null}

        <SectionLabel>{t("How soon")}</SectionLabel>
        <Chips
          options={[{ key: "URGENT", label: t("Urgent") }, { key: "NORMAL", label: t("Soon") }, { key: "LOW", label: t("When there is time") }]}
          value={urgency}
          onChange={setUrgency}
        />

        {forWhom !== "SELF" ? (<View style={cardStyle}>
          <Text style={body}>{t("Do they know you are telling the church?")}</Text>
          <Chips
            options={[{ key: "yes", label: t("Yes, they asked") }, { key: "no", label: t("No, I noticed it") }]}
            value={knows ? "yes" : "no"}
            onChange={(v) => setKnows(v === "yes")}
          />
          <Text style={label}>
            {t("This is only so whoever goes knows how to start. Nobody else in the church sees this.")}
          </Text>
        </View>) : null}

        <WideButton label={forWhom === "SELF" ? t("Tell my pastor") : t("Tell my church")} onPress={submit} loading={busy} disabled={!form.title.trim()} />
        <WideButton label={t("Cancel")} tone="ghost" onPress={() => setMode("list")} />
      </Screen>
    );
  }

  return (
    <Screen>
      <Ttl title={t("Someone needs help")} left={<Circ icon="chevron-back" label={t("Back")} onPress={leave} />} />
      {error ? <EmptyState icon="ob-people" title={t("Not right now")} text={error} actionLabel={t("Try again")} onAction={load} failed /> : null}
      {notice ? <Text style={{ ...body, color: palette.primary, textAlign: "center" }}>{notice}</Text> : null}

      <WideButton label={t("Report a need")} icon="add-outline" onPress={() => setMode("report")} />

      {loading ? (
        <View style={{ paddingVertical: ui(24), alignItems: "center", gap: ui(8) }}>
          <ActivityIndicator color={palette.primary} />
          <Text style={label}>{t("Loading…")}</Text>
        </View>
      ) : null}

      {!loading && church.length ? (
        <>
          <SectionLabel>{t("Reported by members")}</SectionLabel>
          {church.map((r) => requestRow(r, true, act))}
        </>
      ) : null}

      {!loading && assigned.length ? (
        <>
          <SectionLabel>{t("Your church asked you to go")}</SectionLabel>
          {assigned.map((r) => requestRow(r, true))}
        </>
      ) : null}

      {!loading && raised.length ? (
        <>
          <SectionLabel>{t("What you reported")}</SectionLabel>
          {raised.map((r) => requestRow(r, true))}
        </>
      ) : null}

      {!loading && !error && !raised.length && !assigned.length && !church.length ? (
        <EmptyState
          icon="ob-house"
          title={t("Nothing reported yet")}
          text={t("If you see a family that needs food, clothes, repairs or anything else, tell your church here. They do not have to be members.")}
          band
        />
      ) : null}

      {!loading ? (
        <View style={{ flexDirection: "row", alignItems: "center", gap: ui(8), paddingVertical: ui(6) }}>
          <Illo id="ob-church" width={ui(28)} />
          <Text style={[label, { flex: 1 }]}>
            {t("Only your church staff and whoever they send can see what you report. It is never shown to the congregation.")}
          </Text>
        </View>
      ) : null}
    </Screen>
  );
}

export default HelpNeededScreen;
