// Profile › Language and Profile › Login shortcuts (member settings, locked 2026-09-11).
import React, { useCallback, useEffect, useState } from "react";
import { Pressable, Text, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Row } from "../components/ui/sunset";
import { LANGUAGES, useI18n } from "../lib/i18n";
import { C as NLC, F as NLF, s as nls } from "../components/newlook/tokens";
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
      <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: typography.small }}>{t("Amounts and dates stay in South African format.")}</Text>
      {/* artifact "language": the chosen one teal (pale fill, teal border, teal tick), the others white */}
      {LANGUAGES.map((l) => {
        const on = lang === l.code;
        return (
          <Pressable
            key={l.code}
            accessibilityRole="radio"
            accessibilityState={{ selected: on }}
            onPress={() => setLang(l.code)}
            style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: nls(10), backgroundColor: on ? NLC.tealPale : NLC.white, borderWidth: 1, borderColor: on ? NLC.teal : NLC.line, borderRadius: nls(14), paddingVertical: nls(13), paddingHorizontal: nls(14), opacity: pressed ? 0.85 : 1 })}
          >
            <Text style={{ color: NLC.ink, fontFamily: NLF.semibold, fontSize: nls(15) }}>{l.label}</Text>
            <Ionicons name={on ? "checkmark-circle" : "ellipse-outline"} size={nls(22)} color={on ? NLC.teal : NLC.line} />
          </Pressable>
        );
      })}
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
