// PostgreSQL accepts UUID-shaped legacy IDs even when their version nibble is
// outside RFC 4122's 1-5 range, and historical member rows use those values.
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function normalizeSubscriptionAuditActorId(value) {
  const actorId = String(value || "").trim();
  return UUID_PATTERN.test(actorId) ? actorId : null;
}
