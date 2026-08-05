const PLATFORM_STAT_DEFINITIONS = Object.freeze([
  { key: "givingProcessed", format: "zarCompact", label: "Giving processed" },
  { key: "membersManaged", format: "compactPlus", label: "People managed" },
  { key: "avgWeeklyAttendance", format: "compactPlus", label: "Avg. weekly attendance" },
  { key: "southAfricanBuilt", format: "percent", label: "South African built" },
]);

export function normalizePlatformStats(stats) {
  if (!Array.isArray(stats)) return [];

  const byKey = new Map(stats.map((item) => [String(item?.key || ""), item]));
  return PLATFORM_STAT_DEFINITIONS.flatMap((definition) => {
    const item = byKey.get(definition.key);
    const amount = Number(item?.amount);
    if (!Number.isFinite(amount) || amount < 0) return [];

    return [{
      key: definition.key,
      value: String(item?.value || "").trim(),
      amount,
      format: definition.format,
      label: definition.label,
    }];
  });
}
