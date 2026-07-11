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
