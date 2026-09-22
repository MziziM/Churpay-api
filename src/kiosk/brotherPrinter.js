import AsyncStorage from "@react-native-async-storage/async-storage";

const STORAGE_KEY = "churpay.kiosk.printer.v1";
const LABEL_SIZE = "LabelSizeDieCutW62H29";

let brotherModule = null;
let qrCodeModule = null;
let printModule = null;

function loadBrotherModule() {
  if (brotherModule !== null) return brotherModule;
  try {
    const { NativeModules } = require("react-native");
    const nativeModule = NativeModules?.ReactNativeBrotherPrinters;
    const hasNativePrinterApi =
      typeof nativeModule?.discoverPrinters === "function" &&
      typeof nativeModule?.pingPrinter === "function" &&
      typeof nativeModule?.printImage === "function";
    brotherModule = hasNativePrinterApi ? require("react-native-brother-printers") : false;
  } catch (_err) {
    brotherModule = false;
  }
  return brotherModule || null;
}

// The Brother SDK only ships an iOS implementation in this app, so Android has no direct path to the
// printer. Android's own print framework does: Brother publish a print service plugin for it, and any
// other printer the tablet already knows works too. The label is the same picture either way.
function loadPrintModule() {
  if (printModule !== null) return printModule;
  try {
    printModule = require("expo-print");
  } catch (_err) {
    printModule = false;
  }
  return printModule || null;
}

function loadQrCodeModule() {
  if (qrCodeModule !== null) return qrCodeModule;
  try {
    qrCodeModule = require("qrcode");
  } catch (_err) {
    qrCodeModule = false;
  }
  return qrCodeModule || null;
}

function escapeXml(value) {
  return String(value || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function dataUriFromSvg(svg) {
  return `data:image/svg+xml;charset=utf-8,${encodeURIComponent(svg)}`;
}

async function makeQrDataUri(value) {
  const QRCode = loadQrCodeModule();
  if (!QRCode?.toDataURL) return "";
  return QRCode.toDataURL(String(value || ""), {
    margin: 1,
    width: 220,
    errorCorrectionLevel: "M",
  });
}

async function renderKidsPickupLabel(data = {}) {
  const qrPayload = String(data.qrPayload || data.token || "").trim();
  const qrDataUri = qrPayload ? await makeQrDataUri(qrPayload) : "";
  const childName = escapeXml(data.childName || "Child");
  const parentName = escapeXml(data.parentName || "Parent");
  const serviceName = escapeXml(data.serviceName || "Service");
  const roomName = escapeXml(data.roomName || "");
  const allergy = data.allergyStatus === "NONE" ? "No known allergies reported" : data.allergyStatus === "RECORDED" ? "ALLERGY ALERT — check roster with guardian" : "Allergy information not confirmed";
  const token = escapeXml(data.token || "");
  const subtitle = [serviceName, roomName].filter(Boolean).join(" · ");
  return dataUriFromSvg(`
    <svg xmlns="http://www.w3.org/2000/svg" width="696" height="325" viewBox="0 0 696 325">
      <rect width="696" height="325" rx="18" fill="#ffffff"/>
      <text x="28" y="56" font-family="Arial, Helvetica, sans-serif" font-size="36" font-weight="800" fill="#050505">${childName}</text>
      <text x="28" y="93" font-family="Arial, Helvetica, sans-serif" font-size="20" font-weight="700" fill="#4f5756">Parent: ${parentName}</text>
      <text x="28" y="124" font-family="Arial, Helvetica, sans-serif" font-size="18" fill="#4f5756">${escapeXml(subtitle)}</text>
      <text x="28" y="154" font-family="Arial, Helvetica, sans-serif" font-size="16" font-weight="800" fill="#8f2d21">${escapeXml(allergy)}</text>
      ${qrDataUri ? `<image href="${qrDataUri}" x="470" y="24" width="190" height="190"/>` : ""}
      <rect x="28" y="178" width="402" height="74" rx="18" fill="#e7f7f4"/>
      <text x="48" y="225" font-family="Arial, Helvetica, sans-serif" font-size="36" font-weight="900" letter-spacing="4" fill="#0ba896">${token}</text>
      <text x="28" y="290" font-family="Arial, Helvetica, sans-serif" font-size="17" font-weight="700" fill="#050505">Scan QR or type code at pickup.</text>
    </svg>
  `);
}

async function renderVisitorBadge(data = {}) {
  const firstName = escapeXml(data.firstName || data.visitorName || "Guest");
  const serviceName = escapeXml(data.serviceName || "Service");
  const churchName = escapeXml(data.churchName || "ChurPay church");
  const today = escapeXml(data.dateLabel || new Date().toLocaleDateString());
  return dataUriFromSvg(`
    <svg xmlns="http://www.w3.org/2000/svg" width="696" height="325" viewBox="0 0 696 325">
      <rect width="696" height="325" rx="18" fill="#ffffff"/>
      <text x="34" y="66" font-family="Arial, Helvetica, sans-serif" font-size="20" font-weight="900" letter-spacing="3" fill="#0ba896">WELCOME</text>
      <text x="34" y="152" font-family="Arial, Helvetica, sans-serif" font-size="68" font-weight="900" fill="#050505">${firstName}</text>
      <text x="34" y="205" font-family="Arial, Helvetica, sans-serif" font-size="24" font-weight="700" fill="#4f5756">${serviceName} · ${today}</text>
      <rect x="34" y="236" width="620" height="48" rx="24" fill="#e7f7f4"/>
      <text x="58" y="268" font-family="Arial, Helvetica, sans-serif" font-size="21" font-weight="800" fill="#0b645b">Welcome to ${churchName}</text>
    </svg>
  `);
}

export async function getSavedPrinter() {
  const raw = await AsyncStorage.getItem(STORAGE_KEY);
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw);
    return parsed?.ip ? parsed : null;
  } catch (_err) {
    return null;
  }
}

export async function saveSelectedPrinter(printer) {
  if (!printer?.ip) throw new Error("Printer IP is required.");
  await AsyncStorage.setItem(STORAGE_KEY, JSON.stringify(printer));
}

export async function discoverPrinters() {
  const Brother = loadBrotherModule();
  if (!Brother?.discoverPrinters) {
    // Nothing to search for: this tablet prints through its own print service, which asks for the
    // printer at the moment the label is sent. Said in words a volunteer at the desk can act on.
    throw new Error("This tablet picks the printer when you print a label, so there is nothing to set up here.");
  }

  const discovered = [];
  const listenerKey = `churpay-discover-${Date.now()}`;
  let unsubscribe = null;

  if (typeof Brother.registerBrotherListener === "function") {
    unsubscribe = Brother.registerBrotherListener(listenerKey, (printer) => {
      if (!printer) return;
      const ip = String(printer.ip || printer.ipAddress || printer.address || "").trim();
      if (!ip || discovered.some((row) => row.ip === ip)) return;
      discovered.push({
        ip,
        model: String(printer.model || printer.modelName || "QL").trim(),
        name: String(printer.name || printer.model || ip).trim(),
      });
    });
  }

  await Brother.discoverPrinters({ timeout: 6 }).catch((err) => {
    throw new Error(err?.message || "Could not discover Brother printers.");
  });

  await new Promise((resolve) => setTimeout(resolve, 6500));
  if (typeof unsubscribe === "function") unsubscribe();
  return discovered;
}

export async function connectPrinter({ ip, model }) {
  const Brother = loadBrotherModule();
  if (!Brother?.pingPrinter) return false;
  return Brother.pingPrinter(ip, model ? { model } : undefined);
}

/** Hands the label to the tablet's own print service. Used where the Brother SDK is not available. */
async function printThroughTheSystem(uri) {
  const Print = loadPrintModule();
  if (!Print?.printAsync) {
    return { ok: false, error: "This tablet has no printing support installed." };
  }
  // 62x29mm die-cut, the same stock the Brother path prints. @page margin:0 keeps the driver from
  // adding its own border and shrinking the QR code out of scanning range.
  const html =
    `<html><head><meta charset="utf-8"><style>` +
    `@page{size:62mm 29mm;margin:0}html,body{margin:0;padding:0}` +
    `img{display:block;width:62mm;height:29mm;object-fit:contain}` +
    `</style></head><body><img src="${uri}"></body></html>`;
  await Print.printAsync({ html });
  return { ok: true, error: null };
}

export async function printLabel({ template, data } = {}) {
  try {
    const Brother = loadBrotherModule();
    const printer = await getSavedPrinter();
    const uri =
      template === "VISITOR_BADGE"
        ? await renderVisitorBadge(data)
        : await renderKidsPickupLabel(data);
    if (!Brother?.printImage) return printThroughTheSystem(uri);
    if (!printer?.ip) return { ok: false, error: "No Brother printer configured." };
    const labelSize = Brother.LabelSize?.[LABEL_SIZE] || Brother.LabelSize?.LabelSizeDieCutW62H29 || LABEL_SIZE;
    await Brother.printImage(
      { ip: printer.ip, model: printer.model || "QL" },
      uri,
      { labelSize, autoCut: true, copies: 1 }
    );
    return { ok: true, error: null };
  } catch (err) {
    return { ok: false, error: err?.message || "Could not print label." };
  }
}
