// iPhone payment step. Apple's rule for apps that are not approved nonprofits (App Store guideline 3.2.2 iv) is that
// the money itself must be collected outside the app "such as via Safari". So on iPhone the giver chooses the fund,
// amount and frequency in the app's own Give screen, and only the Paystack page opens, outside the app:
//   "safari" (default)  the Safari app itself opens on Paystack's page. When Paystack sends the giver to the return
//                       page, that page opens churpaydemo://paystack/return and the giver is back on the app's status
//                       screen. This is the plain reading of the rule, so it is what ships unless the server says otherwise.
//   "sheet"             Safari's sheet over the app (SFSafariViewController), which closes itself on return. Smoother,
//                       but a reviewer may read it as "inside the app", so the server turns it on (GET /public/app-settings,
//                       IOS_CHECKOUT_PRESENTATION=sheet) and can turn it off again without a new build.
import { Linking, Platform } from "react-native";
import * as WebBrowser from "expo-web-browser";
import { getAppSettings } from "./api";

export const usesPaymentSheet = Platform.OS === "ios";

let checkoutPresentation = "safari";

/** Reads the server's choice once at start. Any failure keeps "safari". */
export async function loadCheckoutPresentation() {
  if (!usesPaymentSheet) return checkoutPresentation;
  try {
    const settings = await getAppSettings();
    checkoutPresentation = settings?.iosCheckout === "sheet" ? "sheet" : "safari";
  } catch (_err) {
    checkoutPresentation = "safari";
  }
  return checkoutPresentation;
}

const isPaymentReturnUrl = (url) => /^(churpaydemo|churpay):\/\/(paystack|payfast)\b/i.test(String(url || ""));

/**
 * Opens the checkout page and resolves with what happened:
 *   "opened"  Safari took over; the return link brings the giver back (App.js handles churpaydemo://paystack/...)
 *   "return"  sheet: Paystack finished and sent the giver back
 *   "cancel"  sheet: the giver cancelled on Paystack's page
 *   "closed"  sheet: the giver closed the sheet themselves
 */
export async function openPaymentSheet(checkoutUrl, { tint = "#087F73", background = "#FFFFFF" } = {}) {
  const url = String(checkoutUrl || "").trim();
  if (!url) throw new Error("Checkout link missing");
  if (checkoutPresentation !== "sheet") {
    await Linking.openURL(url);
    return "opened";
  }
  let outcome = "closed";
  const subscription = Linking.addEventListener("url", ({ url: incoming }) => {
    if (!isPaymentReturnUrl(incoming)) return;
    outcome = /\/cancel\b/i.test(incoming) ? "cancel" : "return";
    try {
      WebBrowser.dismissBrowser();
    } catch (_err) {
      // already closed
    }
  });
  try {
    await WebBrowser.openBrowserAsync(url, {
      presentationStyle: WebBrowser.WebBrowserPresentationStyle.PAGE_SHEET,
      dismissButtonStyle: "close",
      controlsColor: tint,
      toolbarColor: background,
      enableBarCollapsing: true,
      readerMode: false,
    });
  } finally {
    subscription.remove();
  }
  return outcome;
}
