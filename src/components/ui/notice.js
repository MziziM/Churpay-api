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

/** The pill buttons every pop-up uses: the main one dark and last; three or more (or long words) stack. */
export function NoticeButtons({ actions = [], palette: given }) {
  const scheme = useColorScheme() === "dark" ? "dark" : "light";
  const palette = given || Brand.colors[scheme] || Brand.colors.light;
  const list = actions.filter(Boolean);
  const stacked = list.length > 2 || list.some((a) => String(a.label || "").length > 18);
  const ordered = list.filter((a) => !a.primary).concat(list.filter((a) => a.primary));
  return (
    <View style={stacked ? { gap: ui(8) } : { flexDirection: "row", justifyContent: "flex-end", gap: ui(8) }}>
      {ordered.map((action) => {
        const filled = action.primary;
        const off = action.disabled === true;
        const bg = filled ? (action.danger ? palette.danger : palette.text) : "transparent";
        const fg = filled ? palette.background : action.danger ? palette.danger : palette.text;
        return (
          <Pressable
            key={`${action.label}`}
            accessibilityRole="button"
            accessibilityState={{ disabled: off }}
            disabled={off}
            onPress={action.onPress}
            style={({ pressed }) => ({
              minHeight: ui(40),
              paddingHorizontal: ui(16),
              borderRadius: 999,
              alignItems: "center",
              justifyContent: "center",
              backgroundColor: bg,
              borderWidth: filled ? 0 : 1,
              borderColor: palette.border,
              opacity: off ? 0.5 : pressed ? 0.8 : 1,
              alignSelf: stacked ? "stretch" : "auto",
            })}
          >
            <Text style={{ color: fg, fontFamily: Brand.fonts.bodyMedium, fontSize: ui(14) }}>{action.label}</Text>
          </Pressable>
        );
      })}
    </View>
  );
}

/**
 * The centred pop-up card every pop-up uses (2026-10-14): an illustration beside the title, a muted line under it,
 * then whatever the pop-up needs (fields, a switch, a list) and the pill buttons. Put it inside a transparent Modal.
 */
export function NoticeCard({ illo = "ob-bell", title, subtitle, text, children, actions = [], scroll = true }) {
  const scheme = useColorScheme() === "dark" ? "dark" : "light";
  const palette = Brand.colors[scheme] || Brand.colors.light;
  const Body = scroll ? ScrollView : View;
  const bodyProps = scroll ? { style: { flexGrow: 0 }, contentContainerStyle: { gap: ui(12) }, keyboardShouldPersistTaps: "handled" } : { style: { gap: ui(12) } };
  return (
    <View style={{ flex: 1, backgroundColor: "rgba(0,0,0,0.55)", justifyContent: "center", padding: ui(20) }}>
      <View style={{ backgroundColor: palette.background, borderRadius: ui(22), padding: ui(18), gap: ui(14), width: "100%", maxWidth: 480, maxHeight: "88%", alignSelf: "center" }}>
        <Body {...bodyProps}>
          <View style={{ flexDirection: "row", alignItems: "center", gap: ui(12) }}>
            <Illo id={illo} width={ui(56)} />
            <View style={{ flex: 1, minWidth: 0, gap: ui(2) }}>
              <Text style={{ color: palette.text, fontFamily: Brand.fonts.display, fontSize: ui(19), lineHeight: ui(24) }}>{title}</Text>
              {subtitle ? <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(13), lineHeight: ui(18) }}>{subtitle}</Text> : null}
            </View>
          </View>
          {text ? <Text style={{ color: palette.muted, fontFamily: Brand.fonts.body, fontSize: ui(14), lineHeight: ui(20) }}>{text}</Text> : null}
          {children}
        </Body>
        <NoticeButtons actions={actions} palette={palette} />
      </View>
    </View>
  );
}

export function NoticeHost() {
  const [notice, setNotice] = useState(null);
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
  return (
    <Modal transparent animationType="fade" visible onRequestClose={close}>
      <NoticeCard
        illo={notice.illo || "ob-bell"}
        title={notice.title}
        text={notice.text}
        actions={actions.map((action) => ({ ...action, onPress: () => choose(action) }))}
      />
    </Modal>
  );
}
