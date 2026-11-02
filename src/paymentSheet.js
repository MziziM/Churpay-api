// iPhone payment step. Apple's rule for apps that are not approved nonprofits (App Store guideline 3.2.2 iv) is that
// the money itself must be collected outside the app "such as via Safari". So on iPhone the giver chooses the fund,
// amount and frequency in the app's own Give screen, and only Paystack's page opens, in Safari:
//   "sheet" (default)  Safari's sheet over the app (SFSafariViewController), dressed in the app's colours. When Paystack
//                      sends the giver to the return page, that page opens churpaydemo://paystack/return and this helper
//                      closes the sheet at once, so the giver never feels they left the app. Founder's choice, 2026-09-21.
//   "safari"           the Safari app itself. The fallback if App Review ever objects to the sheet: the server turns it
//                      on (GET /public/app-settings, IOS_CHECKOUT_PRESENTATION=safari) and phones follow within a minute,
//                      without a new build.
// Android uses the same sheet (Chrome's in-app tab) since 2026-10-27: inside the app's own web page Paystack cannot
// offer Google Pay, which only shows in a real browser (founder: 'why i dont see google pay on android'). The
// Safari-app setting stays iPhone-only.
import { Linking, Platform } from "react-native";
import * as WebBrowser from "expo-web-browser";
import { getAppSettings } from "./api";

export const usesPaymentSheet = Platform.OS === "ios" || Platform.OS === "android";

let checkoutPresentation = "sheet";

/** Reads the server's choice. A failure keeps the last known answer. */
export async function loadCheckoutPresentation() {
  if (Platform.OS !== "ios") return checkoutPresentation;
  try {
    const settings = await getAppSettings();
    checkoutPresentation = settings?.iosCheckout === "safari" ? "safari" : "sheet";
  } catch (_err) {
    // offline or the server is down: keep what we had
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
  if (checkoutPresentation === "safari") {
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
      // Android: Chrome's tab stays inside the app's own window. By default it opened as a separate, hidden task, so a
      // giver who left for their banking app to approve the card (3D Secure) came back to the app's Pending screen and
      // never saw Paystack's page again; every such gift ended "not completed" (NewLife, 1 Nov 2026).
      createTask: false,
    });
  } catch (err) {
    // An Android phone with no browser that can show the tab: hand the page to whatever opens links.
    if (Platform.OS !== "android") throw err;
    await Linking.openURL(url);
    return "opened";
  } finally {
    subscription.remove();
  }
  return outcome;
}
