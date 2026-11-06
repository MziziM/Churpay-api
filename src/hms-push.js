// Huawei phones without Google services (AppGallery build, founder 2026-11-06): their push token comes from Huawei Push
// Kit instead of Expo/Google. The native module exists only in the AppGallery build, so everywhere else this is a no-op.
import { NativeModules, Platform } from "react-native";

const hms = () => (Platform.OS === "android" ? NativeModules.ChurpayHmsPush || null : null);

const withTimeout = (promise, ms) =>
  Promise.race([promise, new Promise((_, reject) => setTimeout(() => reject(new Error("timed out")), ms))]);

/**
 * The phone's push token and who delivers it: { token, provider: "expo" | "hms" }.
 * Google/Apple first (Expo); on a Huawei phone where that fails or hangs, Huawei Push Kit. A Huawei phone that does have
 * Google keeps using Expo, so it never gets each notification twice.
 */
export async function requestPhonePushToken(requestExpoToken) {
  const huawei = hms();
  let expoError = null;
  try {
    const token = huawei ? await withTimeout(requestExpoToken(), 12000) : await requestExpoToken();
    if (token) return { token, provider: "expo" };
  } catch (err) {
    expoError = err;
  }
  if (huawei && (await huawei.isAvailable().catch(() => false))) {
    const token = String((await huawei.getToken().catch(() => "")) || "").trim();
    if (token) return { token, provider: "hms" };
  }
  if (expoError) throw expoError;
  return { token: "", provider: "expo" };
}
