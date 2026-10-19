// The Churpay pass (2026-09-24): a member visiting another church shows this instead of being typed in again.
//
// The QR holds a 15-minute token, never an id — a photo of someone's pass stops working before it is useful, and
// the kiosk exchanges it server-side. A church that scans it sees a name and a home church. Phone, birthday,
// address and giving stay with the member's own church. Locked member-app language: MemberCard, SumRows.
import React, { useCallback, useEffect, useRef, useState } from "react";
import { ActivityIndicator, Text, View } from "react-native";
import QRCode from "react-native-qrcode-svg";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { useI18n } from "../lib/i18n";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, SectionLabel, SumRows, MemberCard, Avatar, EmptyState, Illo, BigObj, Youre, OptToggle, WideButton } from "../components/ui/sunset";
import { getChurpayPass, setVisitingRequestContact } from "../api";

// The token lives 15 minutes; fetch a fresh one well before that while the pass stays open.
const PASS_REFRESH_MS = 10 * 60 * 1000;

export function ChurpayPassScreen({ navigation }) {
  const { palette, fonts } = useTheme();
  const { t } = useI18n();
  const [pass, setPass] = useState(null);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(true);
  const timer = useRef(null);

  const load = useCallback(async () => {
    try {
      setError("");
      const next = await getChurpayPass();
      setPass(next);
    } catch (e) {
      setError(e?.message || t("Couldn't load your pass"));
    } finally {
      setLoading(false);
    }
  }, [t]);

  useEffect(() => {
    load();
    timer.current = setInterval(load, PASS_REFRESH_MS);
    return () => clearInterval(timer.current);
  }, [load]);

  const church = pass?.churchName || t("Your church");
  return (
    <Screen backgroundColor={palette.background} horizontalPadding={16} verticalPadding={12} sectionGap={12}>
      <Ttl title={t("My Churpay pass")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />

      {loading ? (
        <View style={{ paddingVertical: ui(60), alignItems: "center" }}>
          <ActivityIndicator color={palette.primary} />
        </View>
      ) : error && !pass ? (
        <EmptyState failed title={t("Couldn't load your pass")} text={error} actionLabel={t("Try again")} onAction={load} />
      ) : (
        <>
          <MemberCard
            name={pass?.name || ""}
            church={church}
            avatar={<Avatar size={ui(56)} name={pass?.name} />}
            footer={
              <>
                <View style={{ alignSelf: "center", backgroundColor: "#FFFFFF", borderRadius: ui(16), padding: ui(14) }}>
                  {pass?.token ? <QRCode value={pass.token} size={ui(196)} /> : null}
                </View>
                <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), paddingTop: ui(10), borderTopWidth: 1, borderTopColor: "rgba(255,255,255,0.12)" }}>
                  <Illo id="ob-church" width={ui(40)} />
                  <Text style={{ flex: 1, color: palette.onAction, opacity: 0.7, fontFamily: fonts.body, fontSize: ui(12) }}>
                    {t("Show this at any Churpay church. They see your name and home church.")}
                  </Text>
                </View>
              </>
            }
          />
          <SectionLabel>{t("What a church sees")}</SectionLabel>
          <SumRows rows={[{ label: t("Name"), value: pass?.name || "" }, { label: t("Home church"), value: church }]} />
          <SectionLabel>{t("Stays private")}</SectionLabel>
          <SumRows
            rows={[
              { label: t("Phone, birthday, address"), value: t("Only {church}").replace("{church}", church) },
              { label: t("Your giving"), value: t("Only {church}").replace("{church}", church) },
            ]}
          />
        </>
      )}
    </Screen>
  );
}

/** After "Yes, it's me": where they are checked in, what that church saw, and whether it may call them. */
export function VisitingCheckedInScreen({ navigation, route }) {
  const { palette } = useTheme();
  const { t } = useI18n();
  const p = route?.params || {};
  const church = String(p.churchName || t("this church"));
  const [allowContact, setAllowContact] = useState(p.allowContact === true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");

  const time = (() => {
    const at = Date.parse(p.startsAt || "");
    if (!Number.isFinite(at)) return "";
    return new Date(at).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hour12: false });
  })();

  const onContact = async (next) => {
    const previous = allowContact;
    setAllowContact(next);
    setSaving(true);
    setError("");
    try {
      await setVisitingRequestContact(p.requestId, next);
    } catch (e) {
      setAllowContact(previous);
      setError(e?.message || t("Could not save that. Try again."));
    } finally {
      setSaving(false);
    }
  };

  const done = () => (navigation.canGoBack() ? navigation.goBack() : navigation.navigate("MemberTabs"));
  return (
    <Screen backgroundColor={palette.background} horizontalPadding={16} verticalPadding={12} sectionGap={12}>
      <Ttl title={t("Checked in")} right={<Circ icon="close" label={t("Close")} onPress={done} />} />
      <BigObj id="ob-church" />
      <Youre
        label={t("Visiting {church}").replace("{church}", church)}
        amount={t("You're checked in")}
        sub={[p.serviceName, time].filter(Boolean).join(" · ")}
      />
      <SumRows
        rows={[
          { label: t("They see"), value: [t("Your name"), p.homeChurchName].filter(Boolean).join(" · ") },
          { label: t("Stayed private"), value: t("Phone, birthday, giving") },
        ]}
      />
      <OptToggle
        title={t("Let {church} contact you").replace("{church}", church)}
        text={allowContact ? t("They can call you about your visit") : t("Off · they can't message you unless you turn this on")}
        value={allowContact}
        onValueChange={onContact}
        disabled={saving || !p.requestId}
      />
      {error ? <Text style={{ color: palette.danger, fontSize: ui(12), textAlign: "center" }}>{error}</Text> : null}
      <WideButton label={t("Done")} onPress={done} style={{ marginTop: ui(8) }} />
    </Screen>
  );
}
