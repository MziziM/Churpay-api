// One save per click. A double click, or a retry on a slow line, used to do the thing twice (2026-11-28 test round:
// a broadcast went out twice). The first request claims a key made from who is asking and what they ask; an identical
// request inside `seconds` is told it is a repeat and can answer with the first one's result.
import crypto from "node:crypto";

export function repeatKey(scope, parts) {
  return `${scope}:${crypto.createHash("sha256").update(parts.map((p) => String(p ?? "")).join("\u0001")).digest("hex")}`;
}

/**
 * { first: true, done(resultId), release() } for the first request; { first: false, result() } for a repeat, where
 * result() waits a few seconds for the first request's saved id. Never blocks a save on its own failure.
 */
export async function claimOnce(db, scope, parts, { seconds = 60, wait = (ms) => new Promise((r) => setTimeout(r, ms)) } = {}) {
  const key = repeatKey(scope, parts);
  const window = Math.max(1, Math.min(3600, Math.round(Number(seconds) || 60)));
  try {
    await db.none(`delete from repeat_guards where created_at < now() - interval '1 hour' or (guard_key = $1 and created_at < now() - interval '${window} seconds')`, [key]);
    const row = await db.oneOrNone("insert into repeat_guards (guard_key) values ($1) on conflict (guard_key) do nothing returning guard_key", [key]);
    if (row) {
      return {
        first: true,
        key,
        done: (resultId) => db.none("update repeat_guards set result_id = $2 where guard_key = $1", [key, resultId]).catch(() => {}),
        release: () => db.none("delete from repeat_guards where guard_key = $1 and result_id is null", [key]).catch(() => {}),
      };
    }
    return {
      first: false,
      key,
      async result() {
        for (let i = 0; i < 24; i += 1) {
          const found = await db.oneOrNone("select result_id from repeat_guards where guard_key = $1", [key]);
          if (!found) return null;
          if (found.result_id) return found.result_id;
          await wait(250);
        }
        return null;
      },
    };
  } catch (err) {
    if (err?.code !== "42P01") console.error("[repeat-guard] claim failed", err?.message || err);
    return { first: true, key, done: async () => {}, release: async () => {} };
  }
}
