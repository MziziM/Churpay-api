import React, { useCallback, useEffect, useMemo, useState } from "react";
import { RefreshControl, Text, View } from "react-native";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, EmptyState } from "../components/ui/sunset";
import { getMyTeams, getMyTeamRatings, rateMyTeamMember } from "../api";
import { tr as t, useI18n } from "../lib/i18n";
import { TeamPeopleCard, VolunteerDetail } from "./VolunteerDetail";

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
          <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Tap someone to see how they are serving and to rate them.")}</Text>
          {teams.map((team) => (
            <TeamPeopleCard key={String(team?.id)} team={team} todayIso={todayIso} onPick={(person, team_) => setPicked({ person, teamName: team_?.name })} />
          ))}
        </View>
      ) : (
        <EmptyState icon="ob-people" title={t("You do not lead a team")} text={t("When the church makes you a team's leader, its people appear here.")} />
      )}
    </Screen>
  );
}
