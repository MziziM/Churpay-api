import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const apiRoot = path.resolve(scriptDir, "..");
const repoRoot = path.resolve(apiRoot, "..");
const expectedAppId = "BH4AT32T9W.com.churgroup.churpaydemo";

const checks = [];
const failures = [];

function rel(filePath) {
  return path.relative(repoRoot, filePath);
}

function readRequired(filePath) {
  if (!existsSync(filePath)) {
    failures.push(`${rel(filePath)} is missing`);
    return "";
  }
  return readFileSync(filePath, "utf8");
}

function check(name, ok, detail = "") {
  checks.push(name);
  if (!ok) failures.push(detail || name);
}

function includesAll(text, values) {
  return values.every((value) => text.includes(value));
}

const apiAasa = readRequired(path.join(apiRoot, "public", ".well-known", "apple-app-site-association"));
const webAasaPath = path.join(repoRoot, "churpay-web", "public", ".well-known", "apple-app-site-association");
const webAasa = existsSync(webAasaPath) ? readRequired(webAasaPath) : "";
check("API AASA has production app ID", apiAasa.includes(expectedAppId), "API apple-app-site-association is missing the production app ID");
if (webAasa) {
  check("Web AASA has production app ID", webAasa.includes(expectedAppId), "Web apple-app-site-association is missing the production app ID");
  check("AASA has no placeholder Team ID", !apiAasa.includes("TODO_TEAM_ID") && !webAasa.includes("TODO_TEAM_ID"), "AASA still contains TODO_TEAM_ID");
} else {
  check("Web AASA check skipped outside monorepo", true);
  check("AASA has no placeholder Team ID", !apiAasa.includes("TODO_TEAM_ID"), "API AASA still contains TODO_TEAM_ID");
}

const formsPagePath = path.join(apiRoot, "public", "forms.html");
const indexJs = readRequired(path.join(apiRoot, "src", "index.js"));
const publicRoutes = readRequired(path.join(apiRoot, "src", "routes.public.js"));
const adminApp = readRequired(path.join(apiRoot, "public", "admin", "app.js"));
const betaHtml = readRequired(path.join(apiRoot, "public", "admin", "beta.html")) + readRequired(path.join(apiRoot, "public", "admin", "beta-app.js"));
check("Public forms page exists", existsSync(formsPagePath), "public/forms.html is missing");
check("Forms page route is registered", includesAll(indexJs, ["/forms/organizers/start", "sendFormsPage"]), "src/index.js is missing the public Forms page route");
check("Forms API routes are registered", includesAll(publicRoutes, ["/forms/context", "/forms/organizer-requests", "/forms/:formId/submissions"]), "src/routes.public.js is missing one or more Forms API routes");
check("Classic forms links use API host", adminApp.includes("https://api.churpay.com") && !adminApp.includes('return "https://churpay.com";'), "classic admin forms links must use https://api.churpay.com");
check("Beta forms links use API host", betaHtml.includes("https://api.churpay.com") && !betaHtml.includes("return 'https://churpay.com';"), "beta admin forms links must use https://api.churpay.com");

const appJsonPath = path.join(repoRoot, "app.json");
const iosPlistPath = path.join(repoRoot, "ios", "churpaydemo", "Info.plist");
const androidManifestPath = path.join(repoRoot, "android", "app", "src", "main", "AndroidManifest.xml");
if (existsSync(appJsonPath) && existsSync(iosPlistPath) && existsSync(androidManifestPath)) {
  const appJson = readRequired(appJsonPath);
  const iosPlist = readRequired(iosPlistPath);
  const androidManifest = readRequired(androidManifestPath);
  check("Expo config keeps both schemes", includesAll(appJson, ['"churpay"', '"churpaydemo"']), "app.json must keep both churpay and churpaydemo schemes");
  check("iOS keeps both schemes", includesAll(iosPlist, ["<string>churpay</string>", "<string>churpaydemo</string>"]), "iOS Info.plist must keep both churpay and churpaydemo schemes");
  check("Android keeps both schemes", includesAll(androidManifest, ['android:scheme="churpay"', 'android:scheme="churpaydemo"']), "AndroidManifest must keep both churpay and churpaydemo schemes");
} else {
  check("Mobile scheme checks skipped outside monorepo", true);
}

let trackedForbidden = [];
try {
  trackedForbidden = execFileSync(
    "git",
    [
      "ls-files",
      "--",
      ".env",
      "churpay-api/.env",
      "credentials",
      "credentials.json",
      "churpay-api/credentials",
      "churpay-api/credentials.json",
    ],
    { cwd: repoRoot, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }
  )
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean);
  check("No obvious secret files are tracked", trackedForbidden.length === 0, `Secret-like files are tracked: ${trackedForbidden.join(", ")}`);
} catch (_err) {
  check("Git secret tracking check skipped outside a checkout", true);
}

if (failures.length) {
  console.error(`Readiness guard failed (${failures.length}/${checks.length}):`);
  for (const failure of failures) console.error(`- ${failure}`);
  process.exitCode = 1;
} else {
  console.log(`Readiness guard passed (${checks.length} checks).`);
}
