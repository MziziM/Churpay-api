const fs = require("fs");

const ENV_FILE = "/etc/churpay/churpay-api.env";

function readEnvFile(filePath) {
  try {
    const content = fs.readFileSync(filePath, "utf8");
    const out = {};
    for (const rawLine of content.split(/\r?\n/)) {
      const line = rawLine.trim();
      if (!line || line.startsWith("#")) continue;
      const idx = line.indexOf("=");
      if (idx <= 0) continue;
      const key = line.slice(0, idx).trim();
      let value = line.slice(idx + 1).trim();
      if (
        (value.startsWith('"') && value.endsWith('"')) ||
        (value.startsWith("'") && value.endsWith("'"))
      ) {
        value = value.slice(1, -1);
      }
      out[key] = value;
    }
    return out;
  } catch (_err) {
    return {};
  }
}

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).trim().toLowerCase());
}

function parsePositiveInt(value, fallback) {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? Math.trunc(n) : fallback;
}

const fileEnv = readEnvFile(ENV_FILE);
const apiInstances = String(fileEnv.PM2_API_INSTANCES || fileEnv.API_INSTANCES || "max").trim() || "max";
const apiExecMode = String(fileEnv.PM2_API_EXEC_MODE || "cluster").trim().toLowerCase() === "fork" ? "fork" : "cluster";
const workerEnabled = parseBool(fileEnv.PM2_WORKER_ENABLED, true);
const workerInstances = parsePositiveInt(fileEnv.PM2_WORKER_INSTANCES, 1);

const baseEnv = {
  ...fileEnv,
  NODE_ENV: fileEnv.NODE_ENV || "production",
  PORT: fileEnv.PORT || "8080",
};

const apps = [
  {
    name: "churpay-api",
    cwd: "/var/www/churpay/repo/churpay-api",
    script: "src/index.js",
    interpreter: "node",
    env_file: "/etc/churpay/churpay-api.env",
    instances: apiInstances,
    exec_mode: apiExecMode,
    autorestart: true,
    max_memory_restart: "512M",
    watch: false,
    env: {
      ...baseEnv,
      APP_ROLE: "api",
    },
  },
];

if (workerEnabled) {
  apps.push({
    name: "churpay-workers",
    cwd: "/var/www/churpay/repo/churpay-api",
    script: "src/index.js",
    interpreter: "node",
    env_file: "/etc/churpay/churpay-api.env",
    instances: workerInstances,
    exec_mode: "fork",
    autorestart: true,
    max_memory_restart: "512M",
    watch: false,
    env: {
      ...baseEnv,
      APP_ROLE: "worker",
    },
  });
}

module.exports = {
  apps,
};
