// Profile › Language and Profile › Login shortcuts (member settings, locked 2026-09-11).
import React, { useCallback, useEffect, useState } from "react";
import { Pressable, Text, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Row } from "../components/ui/sunset";
import { LANGUAGES, useI18n } from "../lib/i18n";
import { SHORTCUT_OPTIONS, MAX_SHORTCUTS, getShortcuts, setShortcuts } from "../lib/loginPrefs";

const Radio = ({ on }) => {
  const { palette } = useTheme();
  const { t } = useI18n();
  return <Ionicons name={on ? "checkmark-circle" : "ellipse-outline"} size={ui(20)} color={on ? palette.primary : palette.faint} />;
};

export function LanguageWorkspace() {
  const { palette, fonts, typography, radius } = useTheme();
  const { lang, setLang, t } = useI18n();
  return (
    <View style={{ gap: ui(8) }}>
      <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: typography.small }}>{t("Amounts and dates stay in South African format.")}) === "profile.language.hint" ? "Amounts and dates stay in South African format." : t("profile.language.hint")}</Text>
      {LANGUAGES.map((l) => (
        <Pressable
          key={l.code}
          accessibilityRole="radio"
          accessibilityState={{ selected: lang === l.code }}
          onPress={() => setLang(l.code)}
          style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", backgroundColor: palette.card, borderRadius: radius.md, paddingVertical: ui(14), paddingHorizontal: ui(16) }}
        >
          <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: typography.body }}>{l.label}</Text>
          <Radio on={lang === l.code} />
        </Pressable>
      ))}
    </View>
  );
}

export function ShortcutsWorkspace({ onToast }) {
  const { palette, fonts, typography } = useTheme();
  const { t } = useI18n();
  const [picked, setPicked] = useState([]);
  useEffect(() => { getShortcuts().then(setPicked).catch(() => {}); }, []);
  const toggle = useCallback((key) => {
    setPicked((current) => {
      const has = current.includes(key);
      if (has && current.length === 1) { onToast && onToast("Keep at least one shortcut"); return current; }
      if (!has && current.length >= MAX_SHORTCUTS) { onToast && onToast(`${MAX_SHORTCUTS} shortcuts. Remove one first.`); return current; }
      const next = has ? current.filter((k) => k !== key) : [...current, key];
      setShortcuts(next).catch(() => {});
      return next;
    });
  }, [onToast]);
  return (
    <View style={{ gap: ui(8) }}>
      <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: typography.small }}>Choose {MAX_SHORTCUTS} to show before you sign in. Login is always first.</Text>
      {SHORTCUT_OPTIONS.map((o) => (
        <Row key={o.key} icon={o.icon} title={o.label} onPress={() => toggle(o.key)} trailing={<Radio on={picked.includes(o.key)} />} />
      ))}
    </View>
  );
}
