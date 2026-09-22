// Household (2026-09-13): who lives with you. One address for everyone, people confirmed by
// the people themselves, kids from the parents' records. Locked member-app language.
import React, { useCallback, useEffect, useState } from "react";
import { Alert, Text, View } from "react-native";
import { Screen } from "../components/ui/Screen";
import { TextField } from "../components/ui/TextField";
import { useTheme } from "../components/ui/theme";
import { useI18n } from "../lib/i18n";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, Row, StatusWord, SectionLabel, EmptyState, WideButton, AltRow, Illo } from "../components/ui/sunset";
import { getMyHousehold, createMyHousehold, updateMyHouseholdAddress, inviteToMyHousehold, confirmHousehold, removeFromMyHousehold, cancelHouseholdInvite, searchHouseholdPeople } from "../api";

const ROLE_WORD = { HEAD: "Head of household", SPOUSE: "Spouse", PARENT: "Parent", CHILD: "Child", RELATIVE: "Relative", LODGER: "Lives here", MEMBER: "Lives here" };
const REASON_WORD = { address: "same address", surname: "same address and surname", kids: "parent of a child on record", invited: "invited you", import: "church records", admin: "added by the church", member: "you created it" };

export function HouseholdScreen({ navigation }) {
  const { palette, fonts, typography, spacing, radius, art } = useTheme();
  const { t } = useI18n();
  const [data, setData] = useState(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [mode, setMode] = useState("view"); // view | address | find | invite
  const [address, setAddress] = useState({ addressLine1: "", addressLine2: "", suburb: "", city: "", postalCode: "" });
  const [invitePhone, setInvitePhone] = useState("");
  const [inviteName, setInviteName] = useState("");
  const [inviteRole, setInviteRole] = useState("SPOUSE");
  const [notice, setNotice] = useState("");
  const [findName, setFindName] = useState("");
  const [found, setFound] = useState(null); // null until a search has answered
  const [finding, setFinding] = useState(false);
  const [findError, setFindError] = useState("");

  const load = useCallback(async () => {
    try {
      setError("");
      const next = await getMyHousehold();
      setData(next);
      const a = next.household || next.myAddress || {};
      setAddress({ addressLine1: a.addressLine1 || "", addressLine2: a.addressLine2 || "", suburb: a.suburb || "", city: a.city || "", postalCode: a.postalCode || "" });
    } catch (e) {
      setError(e?.message || t("Could not load your household."));
    }
  }, [t]);
  useEffect(() => { load(); }, [load]);

  // Look up the name while they type, one search per pause rather than one per keystroke.
  useEffect(() => {
    if (mode !== "find") return undefined;
    const q = findName.trim();
    if (q.length < 2) { setFound(null); setFinding(false); return undefined; }
    let live = true;
    setFinding(true);
    setFindError("");
    const timer = setTimeout(() => {
      searchHouseholdPeople(q)
        .then((out) => { if (live) { setFound(Array.isArray(out?.people) ? out.people : []); setFindError(""); } })
        // a failed search is not proof that nobody matches: saying "no one by that name" here would push
        // people into inviting someone who is already in the church
        .catch((e) => { if (live) { setFound(null); setFindError(e?.message || t("That search could not be completed.")); } })
        .finally(() => { if (live) setFinding(false); });
    }, 300);
    return () => { live = false; clearTimeout(timer); };
  }, [findName, mode]);

  const leaveAdd = () => { setMode("view"); setFindName(""); setFound(null); setFinding(false); setFindError(""); };

  const run = async (fn, okMessage) => {
    if (busy) return;
    setBusy(true);
    setNotice("");
    try {
      const out = await fn();
      if (out?.household !== undefined || out?.ok) setData((prev) => ({ ...(prev || {}), ...out, kids: out.kids ?? prev?.kids ?? [], suggestions: out.suggestions ?? (out.household ? [] : prev?.suggestions ?? []) }));
      if (okMessage || out?.message) setNotice(out?.message || okMessage);
      setMode("view");
      await load();
    } catch (e) {
      Alert.alert(t("Household"), e?.message || t("Something went wrong."));
    } finally {
      setBusy(false);
    }
  };

  const household = data?.household || null;
  const suggestions = data?.suggestions || [];
  // church_household_children holds everyone attached to an adult in this home and records which they
  // are. Rendering that whole table under "Children" is what showed a wife as a kid.
  const householdRelations = data?.kids || [];
  const kids = householdRelations.filter((k) => (k.role || "CHILD") === "CHILD");
  const otherRelations = householdRelations.filter((k) => (k.role || "CHILD") !== "CHILD");
  const invites = data?.invites || [];
  const members = household?.members || [];
  const prettyPhone = (digits) => { const d = String(digits || ""); return d.length >= 10 ? `${d.slice(0, 3)} ${d.slice(3, 6)} ${d.slice(6)}` : d; };
  const confirmed = members.filter((m) => m.status === "CONFIRMED");
  const pending = members.filter((m) => m.status !== "CONFIRMED");
  const cardStyle = { backgroundColor: palette.card, borderRadius: radius.lg, padding: ui(14), gap: ui(8) };
  const label = { color: palette.muted, fontFamily: fonts.body, fontSize: typography.tiny };
  const body = { color: palette.text, fontFamily: fonts.body, fontSize: typography.small, lineHeight: ui(19) };

  const addressForm = (
    <View style={{ gap: ui(8) }}>
      <TextField label={t("Street address")} value={address.addressLine1} onChangeText={(v) => setAddress((a) => ({ ...a, addressLine1: v }))} placeholder="12 Vilakazi Street" />
      <TextField label={t("Unit or complex (optional)")} value={address.addressLine2} onChangeText={(v) => setAddress((a) => ({ ...a, addressLine2: v }))} placeholder="Unit 4" />
      <TextField label={t("Suburb")} value={address.suburb} onChangeText={(v) => setAddress((a) => ({ ...a, suburb: v }))} placeholder="Orlando West" />
      <TextField label={t("City")} value={address.city} onChangeText={(v) => setAddress((a) => ({ ...a, city: v }))} placeholder="Johannesburg" />
      <TextField label={t("Postal code")} value={address.postalCode} onChangeText={(v) => setAddress((a) => ({ ...a, postalCode: v }))} placeholder="1804" keyboardType="number-pad" />
    </View>
  );

  // Who they are to you. The same choice applies whether you find them by name or invite them by phone.
  const roleChips = (
    <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(6) }}>
      {["SPOUSE", "PARENT", "CHILD", "RELATIVE", "LODGER"].map((r) => (
        <Text key={r} onPress={() => setInviteRole(r)} style={{ paddingVertical: ui(6), paddingHorizontal: ui(12), borderRadius: 999, overflow: "hidden", backgroundColor: inviteRole === r ? palette.primary : palette.background, color: inviteRole === r ? palette.onPrimary || "#fff" : palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.tiny }}>{t(ROLE_WORD[r])}</Text>
      ))}
    </View>
  );

  return (
    <Screen>
      <Ttl title={t("Household")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      {error ? <EmptyState icon="ob-house" title={t("Not right now")} text={error} actionLabel={t("Try again")} onAction={load} failed /> : null}
      {notice ? <Text style={{ ...body, color: palette.primary, textAlign: "center" }}>{notice}</Text> : null}

      {suggestions.map((s) => (
        <View key={s.id} style={[cardStyle, { backgroundColor: art.pale2 }]}>
          <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
            <Illo id="ob-house" width={ui(44)} />
            <View style={{ flex: 1 }}>
              <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.small }}>{t("Do you live with")} {[...s.members.filter((m) => m.memberPk === s.headMemberPk), ...s.members.filter((m) => m.status === "CONFIRMED" && m.memberPk !== s.headMemberPk && m.role !== "CHILD")].map((m, i) => (i === 0 ? m.name : m.name.split(" ")[0])).slice(0, 3).join(", ") || s.name}?</Text>
              <Text style={label}>{s.address || s.name} · {REASON_WORD[s.myReason] || t("suggested")}</Text>
            </View>
          </View>
          <View style={{ flexDirection: "row", gap: ui(8) }}>
            <WideButton label={t("Yes, that's my home")} onPress={() => run(() => confirmHousehold(s.id), t("Welcome home."))} loading={busy} style={{ flex: 1 }} />
            <WideButton label={t("No")} tone="ghost" onPress={() => run(() => confirmHousehold(s.id, { decline: true }))} disabled={busy} style={{ flex: 0.5 }} />
          </View>
        </View>
      ))}

      {!household && data && !suggestions.length ? (
        <>
          <EmptyState icon="ob-church" title={t("No household yet")} text={t("Add your address once. Family at the same address is found for you, and your children and pickup rights follow it.")} band />
          {addressForm}
          <WideButton label={t("Create my household")} onPress={() => run(() => createMyHousehold(address), t("Household created."))} loading={busy} />
        </>
      ) : null}

      {household ? (
        <>
          <View style={cardStyle}>
            <Text style={label}>{t("Address")}</Text>
            {mode === "address" ? (
              <>
                {addressForm}
                <View style={{ flexDirection: "row", gap: ui(8) }}>
                  <WideButton label={t("Save for everyone")} onPress={() => run(() => updateMyHouseholdAddress(address), t("Address updated for the whole household."))} loading={busy} style={{ flex: 1 }} />
                  <WideButton label={t("Cancel")} tone="ghost" onPress={() => setMode("view")} style={{ flex: 0.6 }} />
                </View>
              </>
            ) : (
              <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
                <Text style={[body, { flex: 1 }]}>{household.address || t("No address yet")}</Text>
                <Circ icon="create-outline" label={t("Edit address")} onPress={() => setMode("address")} />
              </View>
            )}
            <Text style={label}>{t("One address for everyone here. Editing it updates every member's profile.")}</Text>
          </View>

          <SectionLabel>{t("Who lives here")}</SectionLabel>
          {confirmed.map((m) => (
            <Row
              key={m.memberPk}
              icon={m.role === "CHILD" ? "ob-tent" : "ob-people"}
              title={m.name}
              meta={t(ROLE_WORD[m.role] || "Lives here")}
              trailing={
                household.isHead && m.memberPk !== household.headMemberPk ? (
                  <Circ icon="close" label={t("Remove")} size={30} onPress={() => Alert.alert(t("Remove from household?"), m.name, [{ text: t("Keep"), style: "cancel" }, { text: t("Remove"), style: "destructive", onPress: () => run(() => removeFromMyHousehold(m.memberPk)) }])} />
                ) : (
                  <StatusWord kind="ok">{m.memberPk === household.headMemberPk ? t("Head") : t("Confirmed")}</StatusWord>
                )
              }
            />
          ))}
          {pending.map((m) => (
            <Row key={m.memberPk} icon="ob-people" title={m.name} meta={m.reason === "invited" ? t("Invited, waiting for their yes") : t("Suggested from the address")} trailing={<StatusWord kind="wait">{t("Waiting")}</StatusWord>} />
          ))}
          {invites.map((inv) => (
            <Row
              key={inv.id}
              icon="ob-people"
              title={inv.displayName || prettyPhone(inv.phone)}
              meta={t("Not on Churpay yet. They join the moment they sign up with") + " " + prettyPhone(inv.phone)}
              trailing={<Circ icon="close" label={t("Cancel invite")} size={30} onPress={() => run(() => cancelHouseholdInvite(inv.id), t("Invite cancelled."))} />}
            />
          ))}

          {mode === "find" ? (
            <View style={cardStyle}>
              {roleChips}
              <TextField label={t("Their name")} value={findName} onChangeText={setFindName} placeholder="Nomsa Khumalo" autoCapitalize="words" autoCorrect={false} helper={t("Anyone in your church. They say yes in their own app before they join your household.")} />
              {finding ? <Text style={label}>{t("Looking…")}</Text> : null}
              {!finding && findError ? (
                <View style={{ gap: ui(6) }}>
                  <Text style={[body, { color: palette.danger || palette.text }]}>{findError}</Text>
                  <WideButton label={t("Try again")} tone="ghost" onPress={() => setFindName((v) => `${v} `.trim())} />
                </View>
              ) : null}
              {!finding && !findError && found ? (
                found.length ? found.map((p) => (
                  <Row
                    key={p.memberPk}
                    icon="ob-people"
                    title={p.name}
                    meta={p.inHousehold ? t("Already in a household") : ([p.sameAddress ? t("Same address as you") : null, p.where].filter(Boolean).join(" · ") || t("In your church"))}
                    onPress={p.inHousehold ? undefined : () => run(async () => { const out = await inviteToMyHousehold({ memberPk: p.memberPk, role: inviteRole }); setFindName(""); setFound(null); return out; })}
                    trailing={p.inHousehold ? <StatusWord kind="off">{t("Taken")}</StatusWord> : <StatusWord kind="ok">{t("Add")}</StatusWord>}
                  />
                )) : <Text style={label}>{t("No one by that name in your church. If they have not joined Churpay yet, add them by phone instead.")}</Text>
              ) : null}
              <View style={{ flexDirection: "row", gap: ui(8) }}>
                <WideButton label={t("Not on Churpay yet")} tone="ghost" onPress={() => setMode("invite")} style={{ flex: 1 }} />
                <WideButton label={t("Cancel")} tone="ghost" onPress={leaveAdd} style={{ flex: 0.6 }} />
              </View>
            </View>
          ) : mode === "invite" ? (
            <View style={cardStyle}>
              {roleChips}
              <TextField label={t("Their phone number")} value={invitePhone} onChangeText={setInvitePhone} placeholder="083 000 0000" keyboardType="phone-pad" helper={t("If they are on Churpay they get a notification and confirm in their app. If not yet, they join your household the moment they sign up with this number.")} />
              <TextField label={t("Their name (optional)")} value={inviteName} onChangeText={setInviteName} placeholder="Nomsa" />
              <View style={{ flexDirection: "row", gap: ui(8) }}>
                <WideButton label={t("Send invite")} onPress={() => run(async () => { const out = await inviteToMyHousehold({ phone: invitePhone, role: inviteRole, name: inviteName }); setInvitePhone(""); setInviteName(""); return out; })} loading={busy} disabled={!invitePhone.trim()} style={{ flex: 1 }} />
                <WideButton label={t("Search by name")} tone="ghost" onPress={() => setMode("find")} style={{ flex: 0.8 }} />
              </View>
            </View>
          ) : (
            <WideButton label={t("Add someone")} tone="ghost" icon="person-add-outline" onPress={() => setMode("find")} />
          )}

          {otherRelations.length ? (
            <>
              <SectionLabel>{t("Also in this home")}</SectionLabel>
              {otherRelations.map((k) => (
                <Row key={k.id} icon="ob-people" title={k.childName} meta={t(ROLE_WORD[k.role] || "Lives here")} />
              ))}
            </>
          ) : null}

          <SectionLabel>{t("Children")}</SectionLabel>
          {kids.length ? kids.map((k) => (
            <Row key={k.id} icon="ob-tent" title={k.childName} meta={k.parentName ? `${t("Parent")}: ${k.parentName.split(" ")[0]}` : ""} onPress={() => navigation.navigate("ChildSafety", { childId: k.id })} />
          )) : (
            <Text style={label}>{t("Children added under My children appear here for every adult in the household.")}</Text>
          )}
          <AltRow actions={[{ label: t("My children"), onPress: () => navigation.navigate("MemberTabs", { screen: "ChurchLife", params: { action: "household" } }) }]} />
        </>
      ) : null}
    </Screen>
  );
}
