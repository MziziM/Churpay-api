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

// The language in use, for code that translates outside a hook (helpers, lists built at render). A screen that
// uses tr() must still call useI18n() so it re-renders when the language changes; tr() then reads the new one.
let currentLang = "en";
const lookup = (lang, key, vars) => {
  let out = (TABLES[lang] && TABLES[lang][key]) || en[key] || key;
  if (vars) Object.keys(vars).forEach((k) => { out = out.replace(`{${k}}`, String(vars[k])); });
  return out;
};
export const tr = (key, vars) => lookup(currentLang, key, vars);
// Marks a string in a list built once at load (tab names, plan item kinds) as one to translate where it is shown
// with tr(). It returns the key unchanged; the i18n scanner counts tk() keys like t() keys.
export const tk = (key) => key;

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
  currentLang = lang; // before the children render, so tr() in them reads this language
  const t = useCallback((key, vars) => lookup(lang, key, vars), [lang]);
  const value = useMemo(() => ({ lang, t, setLang }), [lang, t, setLang]);
  return <I18nContext.Provider value={value}>{children}</I18nContext.Provider>;
}

export const useI18n = () => useContext(I18nContext);
