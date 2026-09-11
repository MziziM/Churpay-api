// Runs checks only against an explicitly selected disposable local database.
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createRequire } from "node:module";
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../.."),
  api = path.join(root, "churpay-api");
const url = new URL(process.env.DATABASE_URL || "http://invalid");
if (
  process.env.ALLOW_LOCAL_READINESS !== "1" ||
  !["localhost", "127.0.0.1"].includes(url.hostname) ||
  !url.pathname.endsWith("_test")
)
  throw new Error("Set ALLOW_LOCAL_READINESS=1 and DATABASE_URL to a disposable localhost *_test database.");
if (Number(process.versions.node.split(".")[0]) !== 20)
  throw new Error("Use Node 20, matching the application release runtime.");
const env = {
  PATH: process.env.PATH,
  NODE_ENV: "test",
  JWT_SECRET: "readiness-local-test-only",
  DATABASE_URL: url.href,
  TEST_READINESS_DB: "1",
};
function run(args, cwd = api, overrides = {}) {
  const result = spawnSync(process.execPath, args, { cwd, env: { ...env, ...overrides }, stdio: "inherit" });
  if (result.status !== 0) throw new Error(`Check failed: ${args.join(" ")}`);
}
if (process.argv.includes("--bootstrap")) {
  const { Client } = await import("pg");
  const client = new Client({ connectionString: url.href });
  await client.connect();
  const { rows } = await client.query(
    "select count(*)::integer as count from information_schema.tables where table_schema='public'"
  );
  if (rows[0].count) throw new Error("Bootstrap is only for an empty disposable database.");
  await client.query(fs.readFileSync(path.join(api, "tests/fixtures/legacy-core.sql"), "utf8"));
  await client.end();
}
run(["scripts/check-migrations.mjs"]);
run(["scripts/run-migrations.mjs", "--no-env-file"]);
const tests = fs
  .readdirSync(path.join(api, "tests"))
  .filter((x) => /\.(integration|unit)\.test\.mjs$/.test(x))
  .map((x) => "tests/" + x);
run(["--test", ...tests]);
const parser = createRequire(path.join(root, "package.json"))("@babel/parser");
const changed = spawnSync("git", ["diff", "--name-only", "HEAD"], { cwd: root, encoding: "utf8" })
  .stdout.trim()
  .split("\n");
const added = spawnSync("git", ["ls-files", "--others", "--exclude-standard"], { cwd: root, encoding: "utf8" })
  .stdout.trim()
  .split("\n");
for (const name of new Set([...changed, ...added])) {
  if (!/\.(js|jsx|mjs|html)$/.test(name) || !fs.existsSync(path.join(root, name))) continue;
  const source = fs.readFileSync(path.join(root, name), "utf8");
  const sources = name.endsWith(".html")
    ? [...source.matchAll(/<script\b([^>]*)>([\s\S]*?)<\/script>/gi)]
        .filter((m) => !m[1].includes("src=") && !/type=["']application\//.test(m[1]))
        .map((m) => m[2])
    : [source];
  for (const code of sources) parser.parse(code, { sourceType: "unambiguous", plugins: ["jsx"] });
  console.log("Parsed", name);
}
run(
  [
    "--test",
    ...fs
      .readdirSync(path.join(root, "churpay-web/tests"))
      .filter((x) => x.endsWith(".test.mjs"))
      .map((x) => "tests/" + x),
  ],
  path.join(root, "churpay-web")
);
run(["node_modules/vite/bin/vite.js", "build"], path.join(root, "churpay-web"), { NODE_ENV: "production" });
console.log("Local verification completed. Skipped provider/device tests remain external acceptance requirements.");
