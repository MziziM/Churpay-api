import React, { useCallback, useEffect, useMemo, useState } from "react";
import { RefreshControl, Text, View } from "react-native";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, EmptyState, SumRows, SectionLabel } from "../components/ui/sunset";
import { getMyTeams, getMyTeamRatings, rateMyTeamMember } from "../api";
import { tr as t, useI18n } from "../lib/i18n";
import { TeamPeopleCard, VolunteerDetail } from "./VolunteerDetail";

// R1 500 (no cents: a budget is read in whole rands); a minus sign when the team has overspent
const rand = (value) => {
  const n = Math.round(Number(value) || 0);
  return `${n < 0 ? "−" : ""}R${String(Math.abs(n)).replace(/\B(?=(\d{3})+(?!\d))/g, " ")}`;
};

// My team (founder 2026-09-29): a team leader sees the people on the teams they lead, opens one, and rates how they
// are serving with a comment. Pastors do the same from the pastors app; the volunteer never sees it.
export function MyTeamScreen({ navigation }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const [teams, setTeams] = useState(null);
  const [error, setError] = useState("");
  const [refreshing, setRefreshing] = useState(false);
  const [picked, setPicked] = useState(null);
  const todayIso = useMemo(() => new Date().toISOString().slice(0, 10), []);

  const load = useCallback(async () => {
    try {
      setError("");
      const res = await getMyTeams();
      setTeams(Array.isArray(res?.teams) ? res.teams : []);
    } catch (err) {
      setTeams((prev) => prev || []);
      setError(err?.message || t("Could not load your team."));
    }
  }, []);
  useEffect(() => { load(); }, [load]);
  const onRefresh = useCallback(async () => { setRefreshing(true); await load(); setRefreshing(false); }, [load]);

  if (picked) {
    return (
      <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background}>
        <VolunteerDetail
          person={picked.person}
          teamName={picked.teamName}
          loadRatings={getMyTeamRatings}
          saveRating={rateMyTeamMember}
          onBack={() => setPicked(null)}
          onSaved={load}
        />
      </Screen>
    );
  }
  return (
    <Screen
      horizontalPadding={16}
      verticalPadding={12}
      sectionGap={12}
      backgroundColor={palette.background}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
    >
      <Ttl title={t("My team")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />
      {error ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{error}</Text> : null}
      {teams === null ? (
        <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{t("Loading…")}</Text>
      ) : teams.length ? (
        <View style={{ gap: ui(10) }}>
          {teams.map((team) => (
            <View key={String(team?.id)} style={{ gap: ui(8) }}>
              <TeamPeopleCard team={team} todayIso={todayIso} onPick={(person, team_) => setPicked({ person, teamName: team_?.name })} />
              {/* the team's approved budget for the year (founder 2026-11-18: a ministry leader's own view): what it
                  may spend, what has gone, what is left, line by line. Nothing shows until the church approves one. */}
              {team?.budget ? (
                <>
                  <SectionLabel>{t("Budget for the year")}</SectionLabel>
                  <SumRows
                    rows={[
                      { label: t("Budget for the year"), value: rand(team.budget.budgetYear) },
                      { label: t("Spent so far"), value: rand(team.budget.spentToDate) },
                      ...(Array.isArray(team.budget.lines) ? team.budget.lines : []).map((line) => ({ label: String(line?.category || ""), value: t("{spent} of {budget}", { spent: rand(line?.spentToDate), budget: rand(line?.budgetYear) }) })),
                      { label: t("Left for the year"), value: rand(team.budget.left), total: true },
                    ]}
                  />
                </>
              ) : null}
            </View>
          ))}
        </View>
      ) : (
        <EmptyState icon="ob-people" title={t("You do not lead a team")} />
      )}
    </Screen>
  );
}
