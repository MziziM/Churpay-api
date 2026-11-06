// Talks to WAPPoint's payment app (WiseCashier) on the same machine.
// Spec (developers.paycloud.africa, SameTerminalAppIntegration, read 2026-11-05):
//   action "com.wiseasy.transaction.call", extras version "A01", appId (18), transType "SALE",
//   transData JSON { businessOrderNo, paymentScenario "CARD", amt (cents, 12 digits), notifyUrl, POSMode "1" }.
//   The answer comes back as extras: result ("00" = approved), resultMsg, transData (JSON text).
// The server decides whether a gift is paid (WAPPoint's signed notice); this only reports what the machine said.
import { Platform } from "react-native";

export const APPROVED = "00";
// WAPPoint codes for "the giver or usher stopped it" (not a decline): PIN entry cancelled, cancelled by the operator
const CANCEL_CODES = new Set(["G003", "K026"]);
// The network or the bank didn't answer, so the card MAY have been charged (same list as the server's card-machine.js).
// No answer at all counts too. The app then waits for WAPPoint's notice and never offers "Try again".
const UNCLEAR_CODES = new Set(["J000", "J001", "J002", "J003", "J004", "J005", "J006", "K027", "K037", "N002", "N003", "Z000"]);

export function readTerminalAnswer(extra) {
  const data = extra && typeof extra === "object" ? extra : {};
  const result = String(data.result ?? "").trim();
  let transData = data.transData ?? null;
  if (typeof transData === "string") {
    try {
      transData = JSON.parse(transData);
    } catch (_err) {
      transData = null;
    }
  }
  const cardNo = transData && transData.cardNo ? String(transData.cardNo) : "";
  return {
    result,
    resultMsg: String(data.resultMsg ?? "").trim(),
    transData: transData && typeof transData === "object" ? transData : {},
    approved: result === APPROVED,
    cancelled: CANCEL_CODES.has(result),
    unclear: result !== APPROVED && (!result || UNCLEAR_CODES.has(result)),
    cardLast4: cardNo.replace(/\D+/g, "").slice(-4) || null,
  };
}

// Practice mode: no WiseCashier on this device (a phone, the web preview, or appId not set yet).
// The gift is never recorded: the server only records it from WAPPoint's notice.
async function practicePayment(terminal) {
  await new Promise((resolve) => setTimeout(resolve, 1800));
  return readTerminalAnswer({
    result: APPROVED,
    transData: JSON.stringify({
      businessOrderNo: terminal?.transData?.businessOrderNo,
      transactionID: "PRACTICE",
      cardNo: "400000****0002",
      amt: terminal?.transData?.amt,
    }),
  });
}

export function canUseTerminal(terminal) {
  if (terminal?.route === "halo") return Platform.OS === "android" && terminal.ready === true && Boolean(terminal.action);
  return Platform.OS === "android" && Boolean(terminal?.appId);
}

// Tap on Phone through Halo.Go / Halo.Link (docs.halodot.io, Transaction App to App). The answer comes back as
// result_transaction_type (Approved, Declined, Cancelled, NetworkError, Indeterminate, ...). Like WiseCashier's, it is
// only shown to the usher: Churpay's server asks Halo for the real outcome before anything is recorded.
const HALO_CANCEL = new Set(["Cancelled", "CardTapTimeOutExpired", "NFCDisabledError"]);
const HALO_UNCLEAR = new Set(["NetworkError", "ProcessingError", "Indeterminate"]);
const HALO_WORDS = {
  Declined: "The card was declined.",
  TryAnotherCard: "Try another card.",
  Cancelled: "Cancelled. The card was not charged.",
  CardTapTimeOutExpired: "No card was tapped in time. Nothing was charged.",
  NFCDisabledError: "Switch on NFC in the phone's settings, then try again.",
  NotAuthenticated: "Tap on Phone is not set up on this phone yet.",
  InvalidJWT: "Tap on Phone could not start. Try again.",
};
export function readHaloAnswer(res) {
  const extra = res && typeof res.extra === "object" && res.extra ? res.extra : {};
  const type = String(extra.result_transaction_type ?? "").trim();
  const approved = type === "Approved" || (!type && res?.resultCode === -1);
  return {
    route: "halo",
    result: type || (approved ? "Approved" : ""),
    resultMsg: HALO_WORDS[type] || "",
    transData: {},
    approved,
    cancelled: !approved && HALO_CANCEL.has(type),
    unclear: !approved && (!type || HALO_UNCLEAR.has(type)),
    cardLast4: null,
    halo: {
      type: type || null,
      errorCode: extra.result_transaction_error_code ?? null,
      transactionId: extra.result_transaction_id ?? null,
      resultCode: res?.resultCode ?? null,
    },
  };
}

export async function takeCardPayment(terminal) {
  if (!canUseTerminal(terminal)) {
    const answer = await practicePayment(terminal);
    return { ...answer, practice: true };
  }
  const IntentLauncher = require("expo-intent-launcher");
  if (terminal.route === "halo") {
    try {
      const res = await IntentLauncher.startActivityAsync(terminal.action, { extra: terminal.extras });
      return { ...readHaloAnswer(res), practice: false };
    } catch (err) {
      // Halo.Go / Halo.Link is not installed: no card was read
      return {
        route: "halo",
        result: "",
        resultMsg: "The Tap on Phone app (Halo) is not on this phone. Install it from WAPPoint, then try again.",
        transData: {},
        approved: false,
        cancelled: false,
        unclear: false,
        cardLast4: null,
        practice: false,
        halo: { type: "NotInstalled" },
        error: String(err?.message || err),
      };
    }
  }
  try {
    const res = await IntentLauncher.startActivityAsync(terminal.action, {
      extra: {
        version: terminal.version,
        appId: terminal.appId,
        transType: terminal.transType || "SALE",
        transData: JSON.stringify(terminal.transData),
      },
    });
    return { ...readTerminalAnswer(res?.extra), practice: false };
  } catch (err) {
    // WiseCashier is not installed or refused to open
    return {
      result: "",
      resultMsg: "WAPPoint's payment app did not open.",
      transData: {},
      approved: false,
      cancelled: false,
      unclear: false, // the payment app never opened, so no card was read
      cardLast4: null,
      practice: false,
      error: String(err?.message || err),
    };
  }
}
