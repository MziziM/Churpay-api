import React, { useEffect, useState } from "react";
import { Text, View } from "react-native";
import { Screen } from "../components/ui/Screen";
import { TextField } from "../components/ui/TextField";
import { PrimaryButton } from "../components/ui/PrimaryButton";
import { useTheme } from "../components/ui/theme";
import { getChildSafety, saveChildSafety } from "../api";
export function ChildSafetyScreen({ route, navigation }) {
  const { palette, spacing } = useTheme();
  const [child, setChild] = useState(null),
    [collectors, setCollectors] = useState([]),
    [busy, setBusy] = useState(false),
    [message, setMessage] = useState("");
  const id = route.params?.childId;
  const load = async () => {
    try {
      setBusy(true);
      const data = await getChildSafety(id);
      setChild(data.child);
      setCollectors(data.collectors || []);
      setMessage("");
    } catch (e) {
      setMessage(e.message);
    } finally {
      setBusy(false);
    }
  };
  useEffect(() => {
    load();
  }, [id]);
  const change = (key, value) => setChild((c) => ({ ...c, [key]: value }));
  const save = async () => {
    if (!child || busy) return;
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
      setMessage("Safety information saved for the church team.");
    } catch (e) {
      setMessage(e.message);
    } finally {
      setBusy(false);
    }
  };
  return (
    <Screen>
      <PrimaryButton label="Back" variant="ghost" onPress={() => navigation.goBack()} />
      <Text style={{ color: palette.text, fontWeight: "700", fontSize: 25 }}>Child safety information</Text>
      {message ? (
        <Text accessibilityLiveRegion="polite" style={{ color: palette.text }}>
          {message}
        </Text>
      ) : null}
      <PrimaryButton label="Reload saved information" variant="ghost" onPress={load} disabled={busy} />
      {child ? (
        <>
          <Text style={{ color: palette.text, fontWeight: "700" }}>{child.child_name}</Text>
          <Text style={{ color: palette.muted }}>Allergy status</Text>
          {[
            ["UNKNOWN", "Not yet confirmed"],
            ["NONE", "No known allergies"],
            ["RECORDED", "Allergies to record"],
          ].map(([key, label]) => (
            <PrimaryButton
              key={key}
              label={(child.allergy_status === key ? "✓ " : "") + label}
              variant="ghost"
              onPress={() => change("allergy_status", key)}
              disabled={busy}
            />
          ))}
          {child.allergy_status === "RECORDED" ? (
            <TextField
              label="Allergies and instructions"
              value={child.allergy_notes || ""}
              onChangeText={(v) => change("allergy_notes", v)}
              multiline
            />
          ) : null}
          <TextField
            label="Medical information the children’s team needs"
            value={child.medical_notes || ""}
            onChangeText={(v) => change("medical_notes", v)}
            multiline
          />
          <TextField
            label="Emergency contact name"
            value={child.emergency_contact_name || ""}
            onChangeText={(v) => change("emergency_contact_name", v)}
          />
          <TextField
            label="Emergency contact phone"
            value={child.emergency_contact_phone || ""}
            onChangeText={(v) => change("emergency_contact_phone", v)}
            keyboardType="phone-pad"
          />
          <PrimaryButton label={busy ? "Saving…" : "Save safety information"} disabled={busy} onPress={save} />
          <View style={{ gap: spacing.sm }}>
            <Text style={{ color: palette.text, fontWeight: "700" }}>Collector permissions</Text>
            <Text style={{ color: palette.muted }}>
              Ask your church supervisor to review or change collection permissions.
            </Text>
            {collectors.map((c) => (
              <Text key={c.id} style={{ color: palette.text }}>
                {c.full_name} · {c.status === "APPROVED" ? "Approved" : "Not permitted"}
              </Text>
            ))}
            {!child.collectors_reviewed_at ? (
              <Text style={{ color: palette.muted }}>Collector review is still required before release.</Text>
            ) : null}
          </View>
        </>
      ) : null}
    </Screen>
  );
}
