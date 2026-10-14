// Every pop-up in the app's own look, in the middle of the screen (founder 2026-10-14: 'the modal of google meet and
// biometric should use our ui/ux with illustration', 'every pop up should use our ux/ui and it should be in the middle
// not from below'). One centred card with an illustration, a title, a line and the buttons, instead of the phone's
// plain Alert. NoticeHost is rendered once at the app's root; appAlert() takes the same arguments as Alert.alert, so
// any screen swaps one for the other, and it falls back to Alert when the host is not on screen.
import React, { useEffect, useState } from "react";
import { Alert, Modal, Pressable, ScrollView, Text, View, useColorScheme } from "react-native";
import { Brand } from "../../../brand/brand";
import { ui } from "./scale";
import { Illo } from "./sunset";

let openNotice = null;

/** notice: { illo, title, text, actions: [{ label, primary, danger, onPress }], onClose } */
export function showNotice(notice) {
  if (!openNotice || !notice) return false;
  openNotice(notice);
  return true;
}

// a picture that fits what the message is about, when the caller does not choose one
function illoFor(title, text) {
  const words = `${title || ""} ${text || ""}`.toLowerCase();
  if (/biometric|fingerprint|face id|password|sign in|signed out|pin\b|lock|secure/.test(words)) return "il-keys";
  if (/online|meet|zoom|stream|youtube/.test(words)) return "ob-laptop";
  if (/check(ed)? in|checked-in|service/.test(words)) return "ob-church";
  if (/give|gift|payment|paid|refund|ticket|receipt/.test(words)) return "ob-gift";
  if (/delete|remove|cancel|could not|couldn't|failed|error|problem|try again|not available/.test(words)) return "il-support";
  if (/saved|sent|done|thank|added|updated|success/.test(words)) return "ob-cert";
  if (/family|household|child|kid/.test(words)) return "ob-people";
  if (/calendar|event|date/.test(words)) return "ob-cal";
  return "ob-bell";
}

/** Alert.alert(title, message, buttons, options), in the app's look. */
export function appAlert(title, message, buttons, options) {
  const list = Array.isArray(buttons) && buttons.length ? buttons : [{ text: "OK" }];
  // like the phone's own dialog, the last button that is not Cancel is the main one
  let mainIndex = -1;
  list.forEach((b, i) => {
    if (b?.style !== "cancel") mainIndex = i;
  });
  const cancel = list.find((b) => b?.style === "cancel");
  const shown = showNotice({
    illo: options?.illo || illoFor(title, message),
    title: String(title || ""),
    text: message ? String(message) : "",
    actions: list.map((b, i) => ({
      label: String(b?.text || "OK"),
      primary: i === mainIndex,
      danger: b?.style === "destructive",
      onPress: b?.onPress,
    })),
    // Android back closes it like Cancel would
    onClose: () => {
      if (cancel?.onPress) cancel.onPress();
      else if (options?.onDismiss) options.onDismiss();
    },
  });
  if (!shown) Alert.alert(title, message, buttons, options);
}

export function NoticeHost() {
  const [notice, setNotice] = useState(null);
  const scheme = useColorScheme() === "dark" ? "dark" : "light";
  const palette = Brand.colors[scheme] || Brand.colors.light;
  useEffect(() => {
    openNotice = setNotice;
    return () => {
      if (openNotice === setNotice) openNotice = null;
    };
  }, []);
  if (!notice) return null;
  const actions = Array.isArray(notice.actions) && notice.actions.length ? notice.actions : [{ label: "OK", primary: true }];
  const choose = (action) => {
    setNotice(null);
    try {
      action?.onPress?.();
    } catch (_err) {
      // the notice is gone either way
    }
  };
  const close = () => {
    setNotice(null);
    try {
      notice.onClose?.();
    } catch (_err) {
      // nothing more to do
    }
  };
  const stacked = actions.length > 2 || actions.some((a) => String(a.label || "").length > 18);
  const button = (action) => {
    const filled = action.primary;
    const bg = filled ? (action.danger ? palette.danger : palette.text) : "transparent";
    const fg = filled ? palette.background : action.danger ? palette.danger : palette.text;
    return (
      <Pressable
        key={`${action.label}`}
        accessibilityRole="button"
        onPress={() => choose(action)}
        style={({ pressed }) => ({
          minHeight: ui(40),
          paddingHorizontal: ui(16),
          borderRadius: 999,
          alignItems: "center",
          justifyContent: "center",
          backgroundColor: bg,
          borderWidth: filled ? 0 : 1,
          borderColor: palette.border,
          opacity: pressed ? 0.8 : 1,
          alignSelf: stacked ? "stretch" : "auto",
        })}
      >
        <Text style={{ color: fg, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{action.label}</Text>
      </Pressable>
    );
  };
  // the main button sits last (right, or at the bottom when stacked)
  const ordered = actions.filter((a) => !a.primary).concat(actions.filter((a) => a.primary));
  return (
    <Modal transparent animationType="fade" visible onRequestClose={close}>
      <View style={{ flex: 1, backgroundColor: "rgba(0,0,0,0.55)", justifyContent: "center", padding: ui(20) }}>
        <View style={{ backgroundColor: palette.background, borderRadius: ui(22), padding: ui(18), gap: ui(14), width: "100%", maxWidth: 440, maxHeight: "86%", alignSelf: "center" }}>
          <ScrollView style={{ flexGrow: 0 }} contentContainerStyle={{ gap: ui(10) }}>
            <View style={{ flexDirection: "row", alignItems: "center", gap: ui(12) }}>
              <Illo id={notice.illo || "ob-bell"} width={ui(56)} />
              <Text style={{ flex: 1, minWidth: 0, color: palette.text, fontFamily: Brand.fonts.display, fontSize: ui(19), lineHeight: ui(24) }}>{notice.title}</Text>
            </View>
            {notice.text ? <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(14), lineHeight: ui(20) }}>{notice.text}</Text> : null}
          </ScrollView>
          <View style={stacked ? { gap: ui(8) } : { flexDirection: "row", justifyContent: "flex-end", gap: ui(8) }}>{ordered.map(button)}</View>
        </View>
      </View>
    </Modal>
  );
}
