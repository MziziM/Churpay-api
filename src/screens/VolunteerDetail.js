// A serving team's people, and one volunteer's page, for the people who look after them (founder 2026-09-29):
// team leaders in the member app (My team) and pastors in the pastors app (Volunteers) see each person's position,
// since when, how they are doing and every rating with its comment, and add their own. The volunteer never sees it.
import React, { useCallback, useEffect, useState } from "react";
import { Pressable, Text, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Illo, servingIllo, StatusWord, SectionLabel as Mon, Field, WideButton, Ttl, Circ } from "../components/ui/sunset";
import { tr as t, tk, useI18n } from "../lib/i18n";

const SCORE_WORDS = ["", tk("Needs support"), tk("Growing"), tk("Steady"), tk("Strong"), tk("Excellent")];
const RATER_WORDS = { LEADER: tk("Team leader"), PASTOR: tk("Pastor"), ADMIN: tk("Church office") };
const dateWord = (iso) => {
  const d = new Date(String(iso || "").length > 10 ? iso : `${String(iso || "").slice(0, 10)}T12:00:00`);
  return Number.isNaN(d.getTime()) ? "" : d.toLocaleDateString("en-ZA", { day: "numeric", month: "short", year: "numeric" }).replace(/,/g, "");
};
const plainRole = (name) => (/^(member|volunteer)$/i.test(String(name || "").trim()) ? "" : String(name || "").trim());

/** "★ 4.5 · 2 ratings", or "Not rated yet". */
export const ratingLine = (p) =>
  Number(p?.rating_count || 0)
    ? t(Number(p.rating_count) === 1 ? tk("★ {avg} · 1 rating") : tk("★ {avg} · {n} ratings"), { avg: Number(p.rating_avg || 0).toFixed(1), n: p.rating_count })
    : t("Not rated yet");

/** One team and its people; tapping a person opens their page. */
export function TeamPeopleCard({ team, todayIso, onPick }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const leads = (p) => (p?.role_type === "LEADER" || p?.role_type === "DEPUTY" ? 0 : 1);
  const people = (Array.isArray(team?.members) ? team.members : [])
    .slice()
    .sort((a, b) => leads(a) - leads(b) || String(a?.name || "").localeCompare(String(b?.name || "")));
  const leaders = people.filter((p) => p?.role_type === "LEADER" || p?.role_type === "DEPUTY").length;
  return (
    <View style={{ backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(9), paddingHorizontal: ui(12) }}>
      <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
        <Illo id={servingIllo({ teamName: team?.name, teamIllo: team?.illo, fallback: "ob-people" })} width={ui(44)} />
        <View style={{ flex: 1, minWidth: 0 }}>
          <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{team?.name || t("Team")}</Text>
          <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>
            {people.length
              ? [t(people.length === 1 ? tk("1 volunteer") : tk("{n} volunteers"), { n: people.length }), leaders ? t(leaders === 1 ? tk("1 leader") : tk("{n} leaders"), { n: leaders }) : null].filter(Boolean).join(" · ")
              : t("Nobody on it yet")}
          </Text>
        </View>
      </View>
      {people.map((p) => {
        const role = plainRole(p?.role_name);
        const reviewDue = p?.end_date && String(p.end_date).slice(0, 10) <= todayIso;
        const [kind, word] = p?.role_type === "LEADER" || p?.role_type === "DEPUTY" ? ["new", t("Leader")] : reviewDue ? ["wait", t("Review due")] : [null, null];
        return (
          <Pressable
            key={String(p?.term_id || p?.member_pk)}
            accessibilityRole="button"
            accessibilityLabel={t("Open {name}", { name: p?.name || t("Someone") })}
            onPress={onPick ? () => onPick(p, team) : undefined}
            style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: ui(10), paddingTop: ui(7), marginTop: ui(7), borderTopWidth: 1, borderTopColor: palette.border, paddingLeft: ui(8), opacity: pressed ? 0.7 : 1 })}
          >
            <Illo id={servingIllo({ roleName: role, fallback: "ob-profile" })} width={ui(30)} />
            <View style={{ flex: 1, minWidth: 0 }}>
              <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.body, fontSize: ui(12.5) }}>{p?.name || t("Someone")}</Text>
              <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11) }}>
                {[role, p?.start_date ? t("since {date}", { date: dateWord(p.start_date) }) : null, ratingLine(p)].filter(Boolean).join(" · ")}
              </Text>
            </View>
            {word ? <StatusWord kind={kind} size={ui(11.5)}>{word}</StatusWord> : null}
            {onPick ? <Ionicons name="chevron-forward" size={ui(16)} color={palette.faint || palette.muted} /> : null}
          </Pressable>
        );
      })}
    </View>
  );
}

/** One volunteer: facts, their ratings with comments, and a place to add yours. */
export function VolunteerDetail({ person, teamName, loadRatings, saveRating, onBack, onSaved }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const [ratings, setRatings] = useState(null);
  const [score, setScore] = useState(0);
  const [comment, setComment] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const termId = person?.term_id;
  const load = useCallback(
    () => loadRatings(termId).then((res) => setRatings(Array.isArray(res?.ratings) ? res.ratings : [])).catch((err) => { setRatings([]); setError(err?.message || t("Could not load the ratings.")); }),
    [loadRatings, termId]
  );
  useEffect(() => { load(); }, [load]);
  const save = async () => {
    if (!score) { setError(t("Choose a rating from 1 to 5.")); return; }
    setBusy(true); setError(""); setNotice("");
    try {
      await saveRating(termId, { score, comment: comment.trim() || undefined });
      setScore(0); setComment(""); setNotice(t("Rating saved."));
      await load();
      if (onSaved) onSaved();
    } catch (err) {
      setError(err?.message || t("Could not save the rating."));
    } finally {
      setBusy(false);
    }
  };
  const role = plainRole(person?.role_name);
  const list = ratings || [];
  const avg = list.length ? list.reduce((sum, r) => sum + Number(r.score || 0), 0) / list.length : 0;
  const facts = [
    [t("Serving since"), person?.start_date ? dateWord(person.start_date) : ""],
    [t("Next review"), person?.end_date ? dateWord(person.end_date) : ""],
    [t("Attendance"), person?.attendance_rate != null ? `${Math.round(Number(person.attendance_rate))}%` : ""],
    [t("Reliability"), person?.reliability_rate != null ? `${Math.round(Number(person.reliability_rate))}%` : ""],
  ].filter(([, value]) => value);
  const card = { backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(14) };
  return (
    <View style={{ gap: ui(12) }}>
      <Ttl title={person?.name || t("Volunteer")} left={<Circ icon="chevron-back" label={t("Back")} onPress={onBack} />} />
      <View style={[card, { flexDirection: "row", alignItems: "center", gap: ui(12) }]}>
        <Illo id={servingIllo({ roleName: role, teamName, fallback: "ob-profile" })} width={ui(56)} />
        <View style={{ flex: 1, minWidth: 0 }}>
          <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(15) }}>{person?.name || t("Someone")}</Text>
          <Text numberOfLines={2} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{[role, teamName, person?.role_type === "LEADER" ? t("Leader") : null].filter(Boolean).join(" · ")}</Text>
        </View>
        {list.length ? (
          <View style={{ alignItems: "flex-end" }}>
            <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(20) }}>★ {avg.toFixed(1)}</Text>
            <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11) }}>{t(list.length === 1 ? tk("1 rating") : tk("{n} ratings"), { n: list.length })}</Text>
          </View>
        ) : null}
      </View>
      {facts.length ? (
        <View style={card}>
          {facts.map(([label, value], i) => (
            <View key={label} style={{ flexDirection: "row", justifyContent: "space-between", paddingVertical: ui(6), borderTopWidth: i ? 1 : 0, borderTopColor: palette.border }}>
              <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{label}</Text>
              <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12.5) }}>{value}</Text>
            </View>
          ))}
        </View>
      ) : null}

      <Mon>{t("Rate how they are serving")}</Mon>
      <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(6) }}>
        {[1, 2, 3, 4, 5].map((n) => (
          <Pressable
            key={n}
            accessibilityRole="button"
            accessibilityState={{ selected: score === n }}
            onPress={() => { setScore(score === n ? 0 : n); setError(""); setNotice(""); }}
            style={({ pressed }) => ({ paddingVertical: ui(7), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: score === n ? palette.action : palette.card, opacity: pressed ? 0.85 : 1 })}
          >
            <Text style={{ color: score === n ? palette.onAction : palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{`${n} · ${t(SCORE_WORDS[n])}`}</Text>
          </Pressable>
        ))}
      </View>
      <Field label={t("Comment · optional")} value={comment} onChangeText={setComment} placeholder={t("What went well, what to work on")} multiline minHeight={ui(70)} />
      {error ? <Text style={{ color: palette.danger || palette.text, fontFamily: fonts.body, fontSize: ui(12.5) }}>{error}</Text> : null}
      {notice ? <Text style={{ color: palette.primary, fontFamily: fonts.bodyMedium, fontSize: ui(12.5) }}>{notice}</Text> : null}
      <WideButton label={busy ? t("Saving…") : t("Save rating")} icon="star-outline" onPress={save} disabled={busy || !score} />
      <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>{t("Only the team's leaders, the pastors and the church office see ratings. The volunteer does not.")}</Text>

      <Mon>{t("Ratings")}</Mon>
      {ratings === null ? (
        <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{t("Loading…")}</Text>
      ) : list.length ? (
        list.map((r) => (
          <View key={String(r.id)} style={[card, { gap: ui(3) }]}>
            <View style={{ flexDirection: "row", justifyContent: "space-between", gap: ui(8) }}>
              <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{`★ ${r.score} · ${t(SCORE_WORDS[r.score] || "")}`}</Text>
              <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>{dateWord(r.createdAt)}</Text>
            </View>
            {r.comment ? <Text style={{ color: palette.text, fontFamily: fonts.body, fontSize: ui(12.5) }}>{r.comment}</Text> : null}
            <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>{[r.ratedBy, t(RATER_WORDS[r.raterRole] || "Church office")].filter(Boolean).join(" · ")}</Text>
          </View>
        ))
      ) : (
        <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{t("No ratings yet. Be the first to rate how they are serving.")}</Text>
      )}
    </View>
  );
}
