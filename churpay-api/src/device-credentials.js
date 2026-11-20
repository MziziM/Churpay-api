const DEVICE_USERNAME_PATTERN = /^[a-z][a-z0-9._-]{2,31}$/;
const DEVICE_PIN_PATTERN = /^\d{4,6}$/;

export function normalizeDeviceUsername(value) {
  const username = String(value || "")
    .trim()
    .toLowerCase();
  return DEVICE_USERNAME_PATTERN.test(username) ? username : null;
}

export function normalizeDevicePin(value) {
  const pin = String(value == null ? "" : value).trim();
  return DEVICE_PIN_PATTERN.test(pin) ? pin : null;
}

export function isPotentialDeviceUsername(value) {
  return normalizeDeviceUsername(value) !== null;
}

export const DEVICE_USERNAME_HINT = "Use 3-32 characters, starting with a letter; letters, numbers, dots, dashes, and underscores are allowed.";
export const DEVICE_PIN_HINT = "PIN must contain 4-6 digits.";

// A device username is shared by every church (a machine signs in with the username alone), so a name like "usher1"
// can be taken by a church the admin cannot see. These are the names to offer instead: the church's own join code
// makes one that is almost always free. Pure; the caller checks which is free.
export function deviceUsernameIdeas(username, joinCode) {
  const base = normalizeDeviceUsername(username);
  if (!base) return [];
  const tag = String(joinCode || "").toLowerCase().replace(/[^a-z0-9]+/g, " ").trim().split(" ")[0] || "";
  const ideas = [];
  if (tag && !base.includes(tag)) ideas.push(`${tag}.${base}`, `${base}.${tag}`);
  for (let n = 2; n <= 9; n += 1) ideas.push(`${base}-${n}`);
  return ideas.map((idea) => normalizeDeviceUsername(idea.slice(0, 32))).filter(Boolean);
}
