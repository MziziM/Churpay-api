// iPhone payment step. Apple's rule for apps that are not approved nonprofits (App Store guideline 3.2.2 iv) is that
// the money itself must be collected outside the app "such as via Safari". So on iPhone the giver chooses the fund,
// amount and frequency in the app's own Give screen, and only the Paystack page opens, in the system Safari sheet
// (SFSafariViewController) dressed in the app's colours. When Paystack sends the giver to the return page, that page
// opens churpaydemo://paystack/return, and this helper closes the sheet at once, so the giver lands back on the app's
// own status screen without ever tapping "Done".
import { Linking, Platform } from "react-native";
import * as WebBrowser from "expo-web-browser";

export const usesPaymentSheet = Platform.OS === "ios";

const isPaymentReturnUrl = (url) => /^(churpaydemo|churpay):\/\/(paystack|payfast)\b/i.test(String(url || ""));

/**
 * Opens the checkout page as a sheet and resolves when it is gone:
 *   "return"  Paystack finished and sent the giver back
 *   "cancel"  the giver cancelled on Paystack's page
 *   "closed"  the giver closed the sheet themselves
 */
export async function openPaymentSheet(checkoutUrl, { tint = "#087F73", background = "#FFFFFF" } = {}) {
  const url = String(checkoutUrl || "").trim();
  if (!url) throw new Error("Checkout link missing");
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
