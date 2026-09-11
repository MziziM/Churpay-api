// Member-app strings. English is the source; isiZulu and Sesotho drafts need native review before release.
import React, { createContext, useCallback, useContext, useEffect, useMemo, useState } from "react";
import AsyncStorage from "@react-native-async-storage/async-storage";
import en from "../i18n/en.json";
import zu from "../i18n/zu.json";
import st from "../i18n/st.json";

const KEY = "churpay.language";
const TABLES = { en, zu, st };
export const LANGUAGES = [
  { code: "en", label: "English" },
  { code: "zu", label: "isiZulu" },
  { code: "st", label: "Sesotho" },
];

const deviceDefault = () => {
  try {
    const locale = String((typeof Intl !== "undefined" && Intl.DateTimeFormat().resolvedOptions().locale) || "");
    const code = locale.split(/[-_]/)[0].toLowerCase();
    return code === "zu" || code === "st" ? code : "en";
  } catch (_err) {
    return "en";
  }
};

const I18nContext = createContext({ lang: "en", t: (k) => en[k] || k, setLang: () => {} });

export function I18nProvider({ children }) {
  const [lang, setLangState] = useState("en");
  useEffect(() => {
    AsyncStorage.getItem(KEY).then((saved) => setLangState(saved && TABLES[saved] ? saved : deviceDefault())).catch(() => {});
  }, []);
  const setLang = useCallback((code) => {
    const next = TABLES[code] ? code : "en";
    setLangState(next);
    AsyncStorage.setItem(KEY, next).catch(() => {});
  }, []);
  const t = useCallback((key, vars) => {
    let out = (TABLES[lang] && TABLES[lang][key]) || en[key] || key;
    if (vars) Object.keys(vars).forEach((k) => { out = out.replace(`{${k}}`, String(vars[k])); });
    return out;
  }, [lang]);
  const value = useMemo(() => ({ lang, t, setLang }), [lang, t, setLang]);
  return <I18nContext.Provider value={value}>{children}</I18nContext.Provider>;
}

export const useI18n = () => useContext(I18nContext);
