// Date fields without a native picker (a picker needs a store build): members type digits on the number pad and
// the dashes go in for them, so 20261010 reads 2026-10-10. Pasted or already-dashed text is kept as typed digits.
export function typeIsoDate(raw) {
  const digits = String(raw || "").replace(/\D/g, "").slice(0, 8);
  if (digits.length <= 4) return digits;
  if (digits.length <= 6) return `${digits.slice(0, 4)}-${digits.slice(4)}`;
  return `${digits.slice(0, 4)}-${digits.slice(4, 6)}-${digits.slice(6)}`;
}

// Props for a YYYY-MM-DD field: number pad, dashes filled in.
export const isoDateFieldProps = (setter) => ({
  onChangeText: (v) => setter(typeIsoDate(v)),
  keyboardType: "number-pad",
  placeholder: "YYYY-MM-DD",
  maxLength: 10,
});
