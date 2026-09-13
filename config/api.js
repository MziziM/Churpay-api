// API address for the apps. A production build never talks to anything but the production host:
// on 2026-09-13 an over-the-air update was bundled with a local test address baked in and every
// phone went dark. This guard makes that impossible even if the env slips through again.
const PRODUCTION_API_BASE = "https://api.churpay.com/api";
const configured = String(process.env.EXPO_PUBLIC_API_BASE_URL || "").trim();
const isLocalAddress = /^(http:\/\/)?(localhost|127\.0\.0\.1|10\.0\.2\.2|0\.0\.0\.0|192\.168\.|10\.)/i.test(configured);
const devBuild = typeof __DEV__ !== "undefined" && __DEV__;

export const API_BASE_URL = !configured ? PRODUCTION_API_BASE : devBuild ? configured : isLocalAddress || !/^https:\/\//i.test(configured) ? PRODUCTION_API_BASE : configured;
export const PILOT_CHURCH_ID = "09f9c0f2-c1b0-481b-8058-67853fb9b9dd";
