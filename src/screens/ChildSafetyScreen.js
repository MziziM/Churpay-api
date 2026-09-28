import React, { useCallback, useEffect, useState } from "react";
import { Keyboard, RefreshControl, Text, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, Row, StatusWord, SectionLabel as Mon, Chips, Field, WideButton, Illo, EmptyState } from "../components/ui/sunset";
import { getChildSafety, saveChildSafety } from "../api";
// tr() reads the language in use; every component here calls useI18n() so it redraws when the language changes.
import { tr as t, tk, useI18n } from "../lib/i18n";

// Rebuilt in the lock language (2026-09-26): title bar with back, the child as a card, allergy status as chips,
// tinted fields, collectors as rows with a status word. Same load/save calls as before.
const ALLERGY_OPTIONS = [
  { key: "UNKNOWN", label: tk("Not confirmed yet") },
  { key: "NONE", label: tk("No known allergies") },
  { key: "RECORDED", label: tk("Has allergies") },
];

export function ChildSafetyScreen({ route, navigation }) {
  const { palette, fonts, art } = useTheme();
  useI18n();
  const [child, setChild] = useState(null),
    [collectors, setCollectors] = useState([]),
    [busy, setBusy] = useState(false),
    [loading, setLoading] = useState(true),
    [message, setMessage] = useState(""),
    [messageKind, setMessageKind] = useState("ok");
  const id = route.params?.childId;
  const load = useCallback(async () => {
    try {
      const data = await getChildSafety(id);
      setChild(data.child);
      setCollectors(data.collectors || []);
      setMessage("");
    } catch (e) {
      setMessageKind("error");
      setMessage(e.message);
    } finally {
      setLoading(false);
    }
  }, [id]);
  useEffect(() => {
    load();
  }, [load]);
  const [refreshing, setRefreshing] = useState(false);
  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    await load();
    setRefreshing(false);
  }, [load]);
  const change = (key, value) => setChild((c) => ({ ...c, [key]: value }));
  const save = async () => {
    if (!child || busy) return;
    Keyboard.dismiss();
    setBusy(true);
    try {
      const data = await saveChildSafety(id, {
        version: child.safety_version,
        allergyStatus: child.allergy_status,
        allergyNotes: child.allergy_notes,
        medicalNotes: child.medical_notes,
        emergencyContactName: child.emergency_contact_name,
        emergencyContactPhone: child.emergency_contact_phone,
      });
      setChild(data.child);
      setMessageKind("ok");
      setMessage(t("Saved. The children's team sees this at check-in."));
    } catch (e) {
      setMessageKind("error");
      setMessage(e.message);
    } finally {
      setBusy(false);
    }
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
      <Ttl title={t("Safety and collectors")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      {note}
      {child ? (
        <>
          <View style={{ flexDirection: "row", alignItems: "center", gap: ui(12), backgroundColor: palette.card, borderRadius: ui(18), padding: ui(12) }}>
            <Illo id="ob-profile" width={ui(44)} />
            <View style={{ flex: 1, minWidth: 0 }}>
              <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(15) }}>{child.child_name}</Text>
              <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Only the children's team and your church office see this.")}</Text>
            </View>
          </View>

          <Mon>{t("Allergies")}</Mon>
          <Chips
            options={ALLERGY_OPTIONS.map((o) => ({ key: o.key, label: t(o.label) }))}
            value={child.allergy_status || "UNKNOWN"}
            onChange={(key) => change("allergy_status", key)}
          />
          {child.allergy_status === "RECORDED" ? (
            <Field
              label={t("Allergies and what to do")}
              value={child.allergy_notes || ""}
              onChangeText={(v) => change("allergy_notes", v)}
              placeholder={t("e.g. Peanuts: EpiPen in the nappy bag")}
              multiline
              minHeight={ui(70)}
            />
          ) : null}

          <Mon>{t("Health")}</Mon>
          <Field
            label={t("Anything the children's team should know")}
            value={child.medical_notes || ""}
            onChangeText={(v) => change("medical_notes", v)}
            placeholder={t("e.g. Asthma pump in the bag")}
            multiline
            minHeight={ui(70)}
          />

          <Mon>{t("Emergency contact")}</Mon>
          <Field label={t("Name")} value={child.emergency_contact_name || ""} onChangeText={(v) => change("emergency_contact_name", v)} placeholder={t("Who to call first")} />
          <Field label={t("Phone")} value={child.emergency_contact_phone || ""} onChangeText={(v) => change("emergency_contact_phone", v)} placeholder="082 000 0000" keyboardType="phone-pad" />
          <WideButton icon="shield-checkmark-outline" label={busy ? t("Saving…") : t("Save safety details")} disabled={busy} loading={busy} onPress={save} />

          <Mon>{t("Who may collect")}</Mon>
          {collectors.map((c) => (
            <Row
              key={c.id}
              icon="ob-people"
              title={c.full_name}
              meta={c.relationship || c.phone || t("Collector")}
              trailing={<StatusWord kind={c.status === "APPROVED" ? "ok" : "off"}>{c.status === "APPROVED" ? t("Allowed") : t("Not allowed")}</StatusWord>}
            />
          ))}
          {!child.collectors_reviewed_at ? (
            <View style={{ flexDirection: "row", gap: ui(10), alignItems: "center", backgroundColor: art.pale2, borderRadius: ui(16), paddingVertical: ui(10), paddingHorizontal: ui(12) }}>
              <Ionicons name="time-outline" size={ui(18)} color={art.artDark} />
              <Text style={{ flex: 1, color: palette.text, fontFamily: fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>
                A supervisor still has to review who may collect. Until then, collect at the kids desk.
              </Text>
            </View>
          ) : (
            <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), lineHeight: ui(17) }}>
              {t("To change who may collect, ask your church's children's supervisor.")}
            </Text>
          )}
        </>
      ) : !loading ? (
        <EmptyState failed title={t("Couldn't load this child")} text={t("Pull down to try again.")} />
      ) : null}
    </Screen>
  );
}
