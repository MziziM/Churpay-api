// Member Home in the new look. Since 2026-11-11 it copies the sign-in screen (founder: "prefer the right hand side
// design", "uniformity is the order of the day"): the church's own top (ChurchTop: cover, logo, name, welcome line),
// "Welcome back to <church>.", six tiles (Give in teal, Scan, Check in, Apologies, Prayer, Children), then This Sunday
// and a project. Giving itself has its own screen (GiveForm).
import React, { useEffect, useState } from "react";
import { Linking, Text, View } from "react-native";
import { Screen } from "../../components/ui/Screen";
import { C, F, s } from "../../components/newlook/tokens";
import { Card, Row, SmallButton } from "../../components/newlook/parts";
import { ChurchTop, churchTopScreenProps } from "../../components/newlook/ChurchTop";
import { Tile as SunsetTile } from "../../components/ui/sunset";
import { contentWidthFor, tilesAcross, ui, useWindowWidth } from "../../components/ui/scale";
import { listChurchLifeServices, listChurpayProjects } from "../../api";
import { useI18n } from "../../lib/i18n";

const DAY = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
function timeOf(iso) {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "";
  return d.toLocaleTimeString("en-ZA", { hour: "2-digit", minute: "2-digit", hour12: false, timeZone: "Africa/Johannesburg" });
}
function dayLabel(iso) {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "";
  const today = new Date();
  const days = Math.round((Date.UTC(d.getFullYear(), d.getMonth(), d.getDate()) - Date.UTC(today.getFullYear(), today.getMonth(), today.getDate())) / 86400000);
  if (days === 0) return "Today";
  if (d.getDay() === 0 && days < 7) return "This Sunday";
  return `${DAY[d.getDay()]} ${d.getDate()}`;
}

/**
 * Props from GiveScreen (it already loads them): churchName, churchLook ({ coverUrl, welcomeLine, links }), logoUri,
 * firstName, givenThisYear (number), money (formatter), bottomBar (the tab bar), navigation, onGive.
 */
export default function NewLookHome({ navigation, churchName, churchLook, logoUri, firstName, givenThisYear, money, bottomBar, onGive }) {
  const { t } = useI18n();
  const [service, setService] = useState(null);
  const [project, setProject] = useState(null);

  useEffect(() => {
    let alive = true;
    listChurchLifeServices({ limit: 20 })
      .then((res) => {
        const now = Date.now() - 2 * 60 * 60 * 1000;
        const next = (Array.isArray(res?.services) ? res.services : [])
          .filter((x) => x?.published !== false && new Date(x?.startsAt || x?.serviceDate).getTime() >= now)
          .sort((a, b) => new Date(a.startsAt || a.serviceDate) - new Date(b.startsAt || b.serviceDate))[0];
        if (alive) setService(next || null);
      })
      .catch(() => {});
    listChurpayProjects({ limit: 10 })
      .then((res) => {
        const list = Array.isArray(res?.projects) ? res.projects : [];
        if (alive) setProject(list.find((p) => Number(p?.targetAmount || p?.target_amount || 0) > 0) || list[0] || null);
      })
      .catch(() => {});
    return () => {
      alive = false;
    };
  }, []);

  const links = Array.isArray(churchLook?.links) ? churchLook.links : [];
  // tiles sized exactly as on the sign-in screen (LoginHomeScreen tileWidth)
  const windowWidth = useWindowWidth();
  const tilesPerRow = tilesAcross(3, windowWidth);
  const tileWidth = Math.floor((contentWidthFor(windowWidth) - ui(16) * 2 - ui(10) * (tilesPerRow - 1)) / tilesPerRow);
  const lifeTool = (openAction, extra) => navigation.navigate("MemberTabs", { screen: "ChurchLife", params: { openAction, ...(extra || {}) } });

  // the project line: what is left and how many days (cover artifact: "R67 700 to go · 19 days"); the bar shows how far
  const projectLine = (() => {
    if (!project) return "";
    const target = Number(project.targetAmount || project.target_amount || 0);
    const raised = Number(project.raisedAmount || project.raised_amount || project.totalRaised || 0);
    const parts = [];
    if (target > 0) {
      if (target > raised) parts.push(`${money(target - raised).replace(/,00$/, "")} ${t("to go")}`);
    }
    const ends = project.endsAt || project.ends_at || project.deadline;
    if (ends) {
      const days = Math.ceil((new Date(ends).getTime() - Date.now()) / 86400000);
      if (days > 0) parts.push(`${days} ${days === 1 ? t("day") : t("days")}`);
    }
    return parts.join(" · ");
  })();

  const projectPct = (() => {
    const target = Number(project?.targetAmount || project?.target_amount || 0);
    if (!project || !(target > 0)) return null;
    const raised = Number(project.raisedAmount || project.raised_amount || project.totalRaised || 0);
    return Math.min(100, Math.round((raised / target) * 100));
  })();
  const serviceWhere = [service?.campusName, service?.location].filter(Boolean).join(", ") || churchName;
  const directions = service?.location || churchLook?.address || "";

  // The top follows the cover artifact (WhceVQUSTSDvysSkBvB1sE, founder 2026-11-11: "the church and car picture we
  // dropped for church brand"): the church's own cover runs edge to edge under the clock, its logo sits on the cover's
  // edge, then its name and welcome line, then the greeting on the page. No cover: the logo (or the church drawing),
  // the name and the welcome line, on the page.
  return (
    <Screen
      bottomBar={bottomBar}
      backgroundColor={C.paper}
      horizontalPadding={ui(16)}
      verticalPadding={s(10)}
      sectionGap={s(12)}
      {...churchTopScreenProps(churchLook?.coverUrl, ui(16))}
    >
      <ChurchTop churchName={churchName} coverUrl={churchLook?.coverUrl} coverFocus={churchLook?.coverFocus} logoUri={logoUri} welcomeLine={churchLook?.welcomeLine} pad={ui(16)} />

      <View style={{ gap: s(2) }}>
        {/* founder 2026-11-11: Home copies the sign-in screen ("prefer the right hand side design") — the same
            two-line welcome to the church, the same tiles, Give in teal */}
        <Text style={{ fontFamily: F.light, fontSize: s(34), letterSpacing: -s(34) * 0.03, lineHeight: s(36), color: C.ink }}>
          {churchName ? <>{t("Welcome back to")}{"\n"}<Text style={{ fontFamily: F.semibold }}>{`${churchName}.`}</Text></> : t("Welcome back to your church.")}
        </Text>
        {links.length ? (
          <View style={{ flexDirection: "row", flexWrap: "wrap", gap: s(6), marginTop: s(6) }}>
            {links.map((link) => (
              <SmallButton key={link.kind || link.url} onPress={() => Linking.openURL(link.url).catch(() => {})}>
                {t(link.label)}
              </SmallButton>
            ))}
          </View>
        ) : null}
      </View>

      <View style={{ flexDirection: "row", flexWrap: "wrap", gap: ui(10) }}>
        <SunsetTile icon="ob-coins" label={t("Give")} tone="give" style={{ width: tileWidth }} onPress={onGive} />
        <SunsetTile icon="ob-qr" label={t("Scan")} style={{ width: tileWidth }} onPress={() => lifeTool("checkin", { checkInMethod: "QR" })} />
        <SunsetTile icon="ob-phone" label={t("Check in")} style={{ width: tileWidth }} onPress={() => lifeTool("checkin")} />
        <SunsetTile icon="ob-cal" label={t("Apologies")} style={{ width: tileWidth }} onPress={() => lifeTool("apologies")} />
        <SunsetTile icon="ob-pray" label={t("Prayer")} style={{ width: tileWidth }} onPress={() => lifeTool("prayer")} />
        <SunsetTile icon="ob-child" label={t("Children")} style={{ width: tileWidth }} onPress={() => lifeTool("children")} />
      </View>

      {/* This Sunday with its time in an ink chip; the project with what is left and its teal bar (cover artifact) */}
      {service ? (
        <Card>
          <Row
            first
            illo="ob-church"
            title={t(dayLabel(service.startsAt || service.serviceDate) || "This Sunday")}
            detail={serviceWhere}
            onPress={directions ? () => Linking.openURL(`https://maps.google.com/?q=${encodeURIComponent(directions)}`).catch(() => {}) : () => lifeTool("checkin")}
            right={
              timeOf(service.startsAt) ? (
                <View style={{ height: s(30), paddingHorizontal: s(12), borderRadius: 999, backgroundColor: C.ink, justifyContent: "center" }}>
                  <Text style={{ fontFamily: F.medium, fontSize: s(12.5), color: C.white }}>{timeOf(service.startsAt)}</Text>
                </View>
              ) : null
            }
          />
        </Card>
      ) : null}
      {project ? (
        <Card style={{ paddingBottom: s(12) }}>
          <Row
            first
            illo="ob-roof"
            title={project.title || project.name || t("Project")}
            detail={projectLine}
            onPress={() => navigation.navigate("MemberTabs", { screen: "Projects", params: { projectId: project.id } })}
          />
          {projectPct !== null ? (
            <View style={{ marginLeft: s(52), height: s(6), borderRadius: 999, backgroundColor: C.soft, overflow: "hidden" }}>
              <View style={{ width: `${Math.max(projectPct ? 3 : 0, projectPct)}%`, height: "100%", borderRadius: 999, backgroundColor: C.teal }} />
            </View>
          ) : null}
        </Card>
      ) : null}
    </Screen>
  );
}
