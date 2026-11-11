import React, { useCallback, useContext, useEffect, useMemo, useState } from "react";
import { ActivityIndicator, Pressable, RefreshControl, Text, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { AuthContext } from "../context/AuthContext";
import { Screen, TwoColumns } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Illo, StatusWord, Field } from "../components/ui/sunset";
import {
  StaffPillBar,
  PMon,
  PTtl,
  PGroup,
  PRow,
  PPersonRow,
  PTwo,
  PTrio,
  PAlt,
  PMonthBars,
  LoadingCards,
  ErrorBanner,
  formatPastorMoney,
  formatPastorCurrency,
  formatPastorLongDate,
  GROWTH_ONLY_MESSAGE,
  isGrowthOnlyError,
} from "./PastorScreens";
import {
  getAdminNextPayoutEstimate,
  getAdminOperationsOverview,
  getAdminDigitalGrowthReport,
  getAdminRecentTransactions,
  getChurchPaystackStatus,
  getMyChurchProfile,
  getPastorOverview,
  listAdminCashGivings,
  listAdminChurchLifeCashCounts,
  listAdminChurchLifeChildrenCheckIns,
  listAdminChurchLifeFollowups,
  listAdminChurchLifeLiveCheckIns,
  listAdminChurchLifeServices,
  listAdminDeviceAccounts,
  listFunds,
  searchAdminChurchLifeCheckInMembers,
} from "../api";
// tr() reads the language in use; every component here calls useI18n() so it redraws when the language changes.
import { tr as t, tk, useI18n } from "../lib/i18n";
import { appAlert } from "../components/ui/notice";
import * as NL from "../components/newlook";
import { useChurchLook } from "../components/ui/ChurchHeader";

const CLOSED = new Set(["DONE", "CLOSED", "COMPLETED", "CANCELLED", "CANCELED"]);
const ATTENDANCE_KEYS = ["attendanceTotal", "totalAttendance", "totalCheckInsCount", "checkInsCount", "attendanceCount"];
const VISITOR_KEYS = ["firstTimeGuests", "firstTimeVisitors", "firstTimeVisitorsCount", "visitorsCount", "visitorCount"];
const PAID = new Set(["PAID", "CONFIRMED", "COMPLETED", "SETTLED", "PROCESSED"]);

const normalRole = (value) => String(value || "").trim().toLowerCase();
const isAdmin = (profile) => ["admin", "super"].includes(normalRole(profile?.role));
const isDevice = (profile) => String(profile?.accountType || profile?.account_type || "").toUpperCase() === "DEVICE" || profile?.capabilities?.kioskMode === true;
const rowsFrom = (value, key) => Array.isArray(value?.[key]) ? value[key] : [];
const numberFrom = (row, keys) => {
  for (const key of keys) {
    const value = Number(row?.[key]);
    if (Number.isFinite(value) && value > 0) return value;
  }
  return 0;
};
const money = (value) => `R ${Math.round(Number(value || 0)).toLocaleString("en-ZA")}`;
const percentage = (current, previous) => {
  const now = Number(current || 0);
  const before = Number(previous || 0);
  return before ? Math.round(((now - before) / before) * 100) : now > 0 ? 100 : 0;
};
const initials = (value) => {
  const words = String(value || "").trim().split(/\s+/).filter(Boolean);
  return (words.length > 1 ? `${words[0][0]}${words.at(-1)[0]}` : words[0]?.slice(0, 2) || "CP").toUpperCase();
};
const firstName = (profile) => String(profile?.fullName || profile?.name || t("Admin")).trim().split(/\s+/)[0] || t("Admin");
const todayIso = () => new Date().toISOString().slice(0, 10);
const startOfWeekIso = () => {
  const date = new Date();
  date.setHours(0, 0, 0, 0);
  date.setDate(date.getDate() - date.getDay());
  return date.toISOString().slice(0, 10);
};
const readOptional = async (reader, fallback) => {
  try {
    return await reader();
  } catch (error) {
    if ([403, 404, 503].includes(Number(error?.status || 0))) return { ...fallback, featureUnavailable: true };
    // a Growth part on a Starter church (2026-11-10): empty, the rest still loads, one quiet note shows
    if (isGrowthOnlyError(error)) return { ...fallback, featureUnavailable: true, growthOnly: true };
    throw error;
  }
};
const serviceTime = (row) => {
  const date = new Date(`${row?.serviceDate || ""}T${row?.startTime || row?.startsAt || "00:00"}`);
  return Number.isFinite(date.getTime()) ? date.getTime() : 0;
};

// The admin workspace in the lock's staff language (pastor-sunset.html): the pastor app's cards, rows,
// time labels and pill bar, so an admin and a pastor see one app. Data and routes are unchanged.
const TABS = [
  { key: "home", label: tk("Home"), icon: "ChurchLife" },
  { key: "money", label: tk("Money"), icon: "Give" },
  { key: "people", label: tk("People"), icon: "Profile" },
  { key: "sunday", label: tk("Sunday"), icon: "PastorServices" },
  { key: "setup", label: tk("Setup"), icon: "PastorMore" },
];

const greetingWord = () => {
  const hour = new Date().getHours();
  return hour < 12 ? t("Morning") : hour < 17 ? t("Afternoon") : t("Evening");
};
const delta = (value) => `${value >= 0 ? "\u25b2" : "\u25bc"}${Math.abs(value)}%`;

function Quiet({ children }) {
  useI18n();
  return (
    <NL.Card style={{ paddingVertical: NL.s(12) }}>
      <Text style={{ color: NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(13) }}>{children}</Text>
    </NL.Card>
  );
}

function MoneyFigure({ eyebrow, amount, change, changeLabel, note, children }) {
  useI18n();
  return (
    <NL.Card style={{ paddingTop: NL.s(12), paddingBottom: children ? NL.s(4) : NL.s(12) }}>
      <NL.Label>{eyebrow}</NL.Label>
      <Text adjustsFontSizeToFit numberOfLines={1} style={{ color: NL.C.ink, fontFamily: NL.F.light, fontSize: NL.s(40), letterSpacing: -NL.s(40) * 0.04 }}>{formatPastorMoney(amount)}</Text>
      {change !== undefined || note ? (
        <Text style={{ color: NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(13) }}>
          {/* a fall is warm and a rise is teal */}
          {change !== undefined ? <Text style={{ color: change < 0 ? "#B3261E" : NL.C.tealInk, fontFamily: NL.F.medium }}>{delta(change)}</Text> : null}
          {[change !== undefined && changeLabel ? ` ${changeLabel}` : null, note ? ` · ${note}` : null].filter(Boolean).join("")}
        </Text>
      ) : null}
      {children}
    </NL.Card>
  );
}

const cashRow = (navigation, count, status = t("Review")) => ({
  key: `cash-${count.id}`,
  icon: "ob-coins",
  title: t("Sunday\u2019s cash count"),
  meta: `${formatPastorMoney(count.amount)} \u00b7 ${count.recorder} + ${count.witness}${count.device ? ` \u00b7 ${count.device}` : ""}`,
  status,
  kind: "wait",
  onPress: () => navigation.navigate("AdminTransactions", { focus: "cash", cashCountId: count.id }),
});
const payoutRow = (navigation, payout) => ({ key: "payout", icon: "ob-church", title: payout.title, meta: payout.meta, status: "On track", kind: "ok", onPress: () => navigation.navigate("AdminTransactions") });

function HomeTab({ navigation, data, profile }) {
  const first = String(profile?.fullName || profile?.name || "").trim().split(/\s+/)[0] || "there";
  const waiting = [data.cashCounts[0] ? cashRow(navigation, data.cashCounts[0]) : null, data.payout ? payoutRow(navigation, data.payout) : null].filter(Boolean).slice(0, 2);
  const monthName = new Date().toLocaleDateString("en-ZA", { month: "long" });
  const look = useChurchLook(profile, getMyChurchProfile);
  const churchName = data.church?.name || profile?.churchName || t("Your church");
  const logo = String(data.church?.logoUrl || profile?.churchLogoUrl || profile?.organizationLogoUrl || "").trim();
  const summary = waiting.map((row) => row.title).join(" \u00b7 ");
  return (
    <>
      {/* church admin app demo (founder 2026-11-11): Home is one card — the church's cover, logo and name, then
          the greeting and what is waiting */}
      <NL.HomeCard coverUri={look?.coverUrl} coverFocus={look?.coverFocus} logoUri={logo} initials={initials(churchName)} churchName={churchName} place={look?.welcomeLine || formatPastorLongDate()} greeting={`${greetingWord()}, ${first}.`}>
        {summary ? <Text style={{ color: NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(13) }}>{summary}</Text> : null}
      </NL.HomeCard>
      <MoneyFigure eyebrow={t(data.weekGiftCount === 1 ? tk("Given since Sunday · 1 gift") : tk("Given since Sunday · {n} gifts"), { n: data.weekGiftCount })} amount={data.weekGiving} />
      {waiting.length ? <PGroup title={t("Needs you")}>{waiting.map(({ key, ...row }) => <PRow key={key} {...row} status={row.kind === "wait" ? t("Waiting") : row.status} action={row.kind === "wait" ? row.status : undefined} />)}</PGroup> : <Quiet>{t("Nothing is waiting on you.")}</Quiet>}
      <PMon>{t("Last Sunday")}</PMon>
      <PTrio attendance={data.lastSunday.attendance} delta={data.lastSunday.attendanceDelta} visitors={data.lastSunday.visitors} converts={data.lastSunday.newConverts} onPressConverts={() => navigation.navigate("AdminCheckIns", { mode: "members" })} />
      <PGroup title={t("This month")}>
        <PRow icon="ob-coins" title={t("Given in {month}", { month: monthName })} status={formatPastorCurrency(data.monthGiving)} meta={`${delta(data.monthChange)} ${t("vs last month")}`} onPress={() => navigation.navigate("AdminTransactions")} />
        {data.membersJoinedAvailable ? <PRow icon="ob-people" title={t("New members")} status={String(data.membersJoined)} /> : <PRow icon="ob-people" title={t("Members")} status={String(data.totalMembers)} />}
      </PGroup>
    </>
  );
}

function MoneyTab({ navigation, data }) {
  const waiting = [...data.cashCounts.map((count) => cashRow(navigation, count, t("Approve"))), ...(data.payout ? [payoutRow(navigation, data.payout)] : [])].slice(0, 4);
  const monthKey = new Date().toISOString().slice(0, 7);
  const currentIndex = data.monthlyGiving.findIndex((row) => row?.month === monthKey);
  return (
    <>
      <PTtl title={t("Money")} />
      <MoneyFigure eyebrow={t("Given so far")} amount={data.monthGiving} change={data.monthChange} changeLabel={t("vs last month")}>
        {data.monthlyGiving.length ? <PMonthBars data={data.monthlyGiving} currentIndex={currentIndex} /> : null}
      </MoneyFigure>
      {waiting.length ? <PGroup title={t("Waiting on you")}>{waiting.map(({ key, ...row }) => <PRow key={key} {...row} status={row.kind === "wait" ? t("Waiting") : row.status} action={row.kind === "wait" ? row.status : undefined} />)}</PGroup> : <Quiet>{t("You’re all caught up.")}</Quiet>}
      <PGroup title={t("More")}>
        <PRow icon="ob-statement" title={t("All transactions")} meta={t("Giving, cash and reconciliation")} onPress={() => navigation.navigate("AdminTransactions")} />
        <PRow icon="ob-coins" title={t("Funds")} meta={t("{n} active", { n: data.activeFunds })} onPress={() => navigation.navigate("AdminFunds")} />
      </PGroup>
    </>
  );
}

function PeopleTab({ navigation, data }) {
  const [query, setQuery] = useState("");
  const [results, setResults] = useState([]);
  const [searching, setSearching] = useState(false);
  useEffect(() => {
    const text = query.trim();
    if (text.length < 2) { setResults([]); setSearching(false); return undefined; }
    let alive = true;
    const timer = setTimeout(async () => {
      setSearching(true);
      try { const response = await searchAdminChurchLifeCheckInMembers({ search: text, limit: 8 }); if (alive) setResults(rowsFrom(response, "members")); }
      catch { if (alive) setResults([]); }
      finally { if (alive) setSearching(false); }
    }, 250);
    return () => { alive = false; clearTimeout(timer); };
  }, [query]);
  return (
    <>
      <PTtl title={t("People")} />
      <PTwo items={[
        { value: String(data.totalMembers), label: t("Members") },
        data.membersJoinedAvailable ? { value: String(data.membersJoined), label: t("Joined this month") } : null,
      ].filter(Boolean)} />
      <Field value={query} onChangeText={setQuery} placeholder={t("Search a member")} autoCapitalize="words" returnKeyType="search" />
      {searching ? <ActivityIndicator color="#087F73" /> : null}
      {results.length ? (
        <PGroup>
          {results.map((row, index) => (
            <PPersonRow
              key={row?.id || row?.memberPk || index}
              name={row?.fullName || row?.name || t("Member")}
              meta={row?.phone || row?.email || t("Church member")}
              onPress={() => navigation.navigate("AdminCheckIns", { mode: "members", memberId: row?.id || row?.memberPk, search: query })}
            />
          ))}
        </PGroup>
      ) : null}
      {data.arrivals.length ? (
        <PGroup title={t("This week")}>
          {data.arrivals.map((row, index) => (
            <PPersonRow key={row.id || index} name={row.name} meta={row.meta} status={row.right} kind={row.right === "Done" ? "ok" : "wait"} onPress={() => navigation.navigate("AdminCheckIns", { mode: "members" })} />
          ))}
        </PGroup>
      ) : <Quiet>{t("No new arrivals need attention this week.")}</Quiet>}
    </>
  );
}

function SundayTab({ navigation, data }) {
  const live = data.liveService;
  const checked = live ? data.liveCheckIns : data.lastSunday.attendance;
  const kids = live ? data.liveKids : data.lastSundayKids;
  return (
    <>
      <PTtl title={t("Sunday")} />
      <PMon>{live ? t("Live now · {service}", { service: live?.serviceName || t("Service") }) : t("Last Sunday")}</PMon>
      <PTwo items={[
        { value: String(checked), label: t("Checked in") },
        data.kidsAvailable ? { value: String(kids), label: live ? t("Kids still in") : t("Kids checked in") } : null,
      ].filter(Boolean)} />
      <PGroup title={t("Desks")}>
        <PRow icon="ob-phone" title={t("Door desk")} meta={t("Members and visitors")} onPress={() => navigation.navigate("AdminCheckIns", { mode: "members" })} />
        <PRow icon="ob-child" title={t("Kids desk")} meta={t("Check-in, labels and pickup")} onPress={() => navigation.navigate("AdminCheckIns", { mode: "children" })} />
        <PRow icon="ob-qr" title={t("QR posters")} meta={t("Service check-in links")} onPress={() => navigation.navigate("AdminQr", { mode: "checkin", serviceId: live?.id || data.nextService?.id })} />
      </PGroup>
      {data.devicesAvailable && data.devices.length ? (
        <>
          <PGroup title={t("Tablets")}>
            {data.devices.map((device, index) => (
              <PRow
                key={device.id || index}
                icon="ob-phone"
                title={device.fullName || device.username || t("Church tablet")}
                meta={[device.deviceMode ? t({ DOOR: tk("Door desk"), KIDS: tk("Kids desk"), VISITOR: tk("Visitor desk") }[String(device.deviceMode).toUpperCase()] || tk("Church tablet")) : null, device.username].filter(Boolean).join(" \u00b7 ")}
                status={device.online ? t("Online") : undefined}
                kind="ok"
              />
            ))}
          </PGroup>
        </>
      ) : null}
    </>
  );
}

function SetupTab({ navigation, data }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const church = data.church || {};
  const location = [church.city, data.totalMembers ? t("{n} members", { n: data.totalMembers }) : null].filter(Boolean).join(" \u00b7 ");
  const bankLast4 = data.paystack?.accountLast4;
  return (
    <>
      <PTtl title={t("Setup")} />
      <View style={{ flexDirection: "row", alignItems: "center", gap: NL.s(12), backgroundColor: NL.C.white, borderWidth: 1, borderColor: NL.C.line, borderRadius: NL.s(20), padding: NL.s(14) }}>
        <View style={{ width: NL.s(52), height: NL.s(52), borderRadius: NL.s(26), backgroundColor: NL.C.soft, alignItems: "center", justifyContent: "center" }}>
          <Text style={{ fontFamily: NL.F.monoMedium, fontSize: NL.s(15), color: NL.C.ink }}>{initials(church.name || t("Your church"))}</Text>
        </View>
        <View style={{ flex: 1, minWidth: 0 }}>
          <Text numberOfLines={1} style={{ color: NL.C.ink, fontFamily: NL.F.bold, fontSize: NL.s(17) }}>{church.name || t("Your church")}</Text>
          {location ? <Text numberOfLines={1} style={{ color: NL.C.muted, fontFamily: NL.F.regular, fontSize: NL.s(12.5) }}>{location}</Text> : null}
        </View>
        <NL.SmallButton onPress={() => navigation.navigate("AdminChurch")}>{t("Edit")}</NL.SmallButton>
      </View>
      <PGroup title={t("Money")}>
        <PRow icon="ob-bank" title={t("Get paid")} meta={`Paystack${bankLast4 ? ` \u00b7 \u00b7\u00b7\u00b7\u00b7 ${bankLast4}` : ""}`} status={data.paystack?.connected ? t("Connected") : t("Not connected")} kind={data.paystack?.connected ? "ok" : "wait"} onPress={() => navigation.navigate("AdminChurch", { focus: "paystack" })} />
        <PRow icon="ob-coins" title={t("Funds")} meta={t("{n} active", { n: data.activeFunds })} onPress={() => navigation.navigate("AdminFunds")} />
      </PGroup>
      <PGroup title={t("Church")}>
        <PRow icon="ob-camera" title={t("Profile & logo")} meta={t("Name, join code and identity")} onPress={() => navigation.navigate("AdminChurch", { focus: "profile" })} />
        <PRow icon="ob-people" title={t("Team & roles")} meta={t("Staff access and permissions")} onPress={() => appAlert(t("Team & roles"), t("Staff roles are given in the Churpay portal on a computer: Admin \u203a Access \u203a Staff access."), undefined, { illo: "ob-people" })} />
        <PRow icon="ob-switch" title={t("Devices & access")} meta={t("Kiosk logins and counter PINs")} onPress={() => appAlert(t("Devices & access"), t("Kiosk and children logins and offering counter PINs are set in the Churpay portal on a computer: Admin \u203a Access."), undefined, { illo: "ob-qr" })} />
      </PGroup>
      <PGroup title={t("You")}>
        <PRow icon="ob-profile" title={t("My profile")} meta={t("Your details, sign-in and app settings")} onPress={() => navigation.navigate("Profile")} />
      </PGroup>
    </>
  );
}

export function AdminWorkspaceScreen({ navigation }) {
  const { profile, booting } = useContext(AuthContext);
  const { palette } = useTheme();
  useI18n();
  const [tab, setTab] = useState("home");
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [raw, setRaw] = useState({});

  const load = useCallback(async ({ silent = false } = {}) => {
    if (!profile || !isAdmin(profile) || isDevice(profile)) return;
    if (!silent) setLoading(true);
    setError("");
    try {
      const from = startOfWeekIso();
      const to = todayIso();
      const [finance, operations, pastor, servicesResult, followups, church, paystack, funds, cash, cashCounts, transactions, payout, devices] = await Promise.all([
        readOptional(() => getAdminDigitalGrowthReport({ weeks: 12 }), null),
        readOptional(() => getAdminOperationsOverview(), {}),
        readOptional(() => getPastorOverview(), {}),
        readOptional(() => listAdminChurchLifeServices({ limit: 120 }), { services: [] }),
        readOptional(() => listAdminChurchLifeFollowups({ limit: 120 }), { followups: [] }),
        readOptional(() => getMyChurchProfile(), {}),
        readOptional(() => getChurchPaystackStatus(), null),
        readOptional(() => listFunds(true), { funds: [] }),
        readOptional(() => listAdminCashGivings({ limit: 100 }), { cashGivings: [] }),
        readOptional(() => listAdminChurchLifeCashCounts({ status: "PENDING", limit: 50 }), { cashCounts: [] }),
        readOptional(() => getAdminRecentTransactions({ limit: 100, from, to }), { transactions: [] }),
        readOptional(() => getAdminNextPayoutEstimate(), null),
        readOptional(() => listAdminDeviceAccounts(), { accounts: [] }),
      ]);
      const services = rowsFrom(servicesResult, "services");
      const now = Date.now();
      const liveService = services.find((row) => {
        if (String(row?.serviceDate || "") !== to) return false;
        const start = serviceTime(row);
        const end = row?.endTime || row?.endsAt ? new Date(`${row.serviceDate}T${row.endTime || row.endsAt}`).getTime() : start + 3 * 60 * 60 * 1000;
        return start > 0 && now >= start && now <= end;
      }) || null;
      const liveReads = liveService ? await Promise.all([
        readOptional(() => listAdminChurchLifeLiveCheckIns({ serviceId: liveService.id, limit: 300 }), { checkIns: [] }),
        readOptional(() => listAdminChurchLifeChildrenCheckIns({ serviceId: liveService.id, status: "open", limit: 300 }), { checkIns: [] }),
      ]) : [];
      setRaw({ finance, operations, pastor, servicesResult, followups, church, paystack, funds, cash, cashCounts, transactions, payout, devices, liveService, livePeople: liveReads[0], liveKids: liveReads[1] });
      if ([finance, operations, pastor, servicesResult, followups, cashCounts, ...liveReads].some((r) => r?.growthOnly)) setError(GROWTH_ONLY_MESSAGE);
    } catch (loadError) {
      setError(loadError?.message || t("Could not load the admin workspace."));
    } finally {
      if (!silent) setLoading(false);
    }
  }, [profile]);

  useEffect(() => {
    if (booting) return undefined;
    if (!profile) { navigation.replace("Login"); return undefined; }
    if (isDevice(profile)) { navigation.replace("AdminCheckIns"); return undefined; }
    if (!isAdmin(profile)) { navigation.replace("PastorHome"); return undefined; }
    load();
    return navigation.addListener("focus", () => load({ silent: true }));
  }, [booting, load, navigation, profile]);

  const data = useMemo(() => {
    const finance = raw.finance || {};
    const operations = raw.operations || {};
    const pastor = raw.pastor || {};
    const services = rowsFrom(raw.servicesResult, "services");
    const followupRows = rowsFrom(raw.followups, "followups");
    const cashRows = rowsFrom(raw.cash, "cashGivings");
    const transactionRows = rowsFrom(raw.transactions, "transactions").filter((row) => PAID.has(String(row?.status || "").toUpperCase()));
    const funds = rowsFrom(raw.funds, "funds");
    const past = services.filter((row) => String(row?.serviceDate || "") < todayIso()).sort((a, b) => String(b?.serviceDate || "").localeCompare(String(a?.serviceDate || "")));
    const nextService = services.filter((row) => row?.published !== false && String(row?.serviceDate || "") >= todayIso()).sort((a, b) => String(a?.serviceDate || "").localeCompare(String(b?.serviceDate || "")))[0] || null;
    const lastService = past[0] || null;
    const priorService = past[1] || null;
    const newConvertFeatureAvailable = raw.followups?.featureUnavailable !== true;
    const lastConverts = followupRows.filter((row) => String(row?.followupType || "").toUpperCase() === "NEW_CONVERTS" && (!lastService?.serviceDate || String(row?.serviceDate || "") === String(lastService.serviceDate))).length;
    const cashMap = new Map();
    rowsFrom(raw.cashCounts, "cashCounts").forEach((row) => {
      cashMap.set(row.id, {
        id: row.id,
        amount: Number(row?.totalAmountCents || 0) / 100,
        recorder: row?.recorderName || t("Recorder"),
        witness: row?.witnessName || t("Witness"),
        device: row?.deviceLabel || "",
      });
    });
    cashRows.filter((row) => row?.cashCountId && !["CONFIRMED", "REJECTED"].includes(String(row?.cashCountStatus || "").toUpperCase())).forEach((row) => {
      const current = cashMap.get(row.cashCountId) || { id: row.cashCountId, amount: 0, recorder: row.recordedByMemberName || t("Recorder"), witness: row.witnessedByMemberName || t("Witness"), device: row.cashCountDeviceLabel || "" };
      current.amount += Number(row?.amountGross || row?.amount || 0);
      cashMap.set(row.cashCountId, current);
    });
    const monthly = Array.isArray(finance?.monthlyGiving)
      ? finance.monthlyGiving
      : Array.isArray(finance?.monthlyTrend)
        ? finance.monthlyTrend.map((row) => ({
            month: String(row?.monthStart || "").slice(0, 7),
            label: row?.monthStart ? new Date(`${String(row.monthStart).slice(0, 10)}T00:00:00`).toLocaleDateString("en-ZA", { month: "short" }) : "",
            amount: Number(row?.income || 0),
          }))
        : [];
    const monthKey = todayIso().slice(0, 7);
    const monthIndex = monthly.findIndex((row) => row?.month === monthKey);
    const monthGiving = Number(finance?.thisMonthGiving ?? finance?.overview?.thisMonthAmount ?? monthly[monthIndex]?.amount ?? 0);
    const previousMonth = Number(finance?.overview?.previousMonthAmount ?? monthly[monthIndex - 1]?.amount ?? 0);
    const joined = operations?.summary?.membersJoinedThisMonth;
    const payoutAvailable = raw.payout && raw.payout.featureUnavailable !== true && Number(raw.payout?.estimateZar || 0) > 0;
    const settlement = raw.payout?.expectedSettlementDate ? new Date(raw.payout.expectedSettlementDate) : null;
    const payout = payoutAvailable ? { title: settlement && Number.isFinite(settlement.getTime()) ? t("Payout on {day}", { day: settlement.toLocaleDateString("en-ZA", { weekday: "long" }) }) : t("Next payout"), meta: t("{amount} ready", { amount: money(raw.payout.estimateZar) }) + (raw.paystack?.accountLast4 ? ` · ${t("bank")} ···· ${raw.paystack.accountLast4}` : "") } : null;
    const weekArrivals = followupRows.filter((row) => String(row?.followupType || "").toUpperCase() === "NEW_CONVERTS" && String(row?.createdAt || row?.decisionDate || row?.serviceDate || "").slice(0, 10) >= startOfWeekIso()).map((row) => ({ id: row.id, name: row.personName || row.fullName || row.title || t("New convert"), meta: t(CLOSED.has(String(row?.status || "").toUpperCase()) ? tk("New convert · welcome follow-up done") : tk("New convert · welcome follow-up open")), right: CLOSED.has(String(row?.status || "").toUpperCase()) ? tk("Done") : tk("Open"), tone: "teal" })).slice(0, 5);
    const livePeopleTotal = Number(raw.livePeople?.summary?.checkedInPeopleTotal ?? raw.livePeople?.summary?.total ?? rowsFrom(raw.livePeople, "rows").length);
    const liveKidsRows = rowsFrom(raw.liveKids, "checkIns");
    const lastSundayKids = numberFrom(lastService, ["childrenCheckInsCount", "childrenAttendance", "childrenCount"]);
    const kidsAvailable = raw.liveService ? raw.liveKids?.featureUnavailable !== true : lastSundayKids > 0;
    return {
      weekGiving: transactionRows.reduce((sum, row) => sum + Number(row?.amountGross || row?.amount || 0), 0),
      weekGiftCount: transactionRows.length,
      cashCounts: [...cashMap.values()],
      payout,
      lastSunday: { attendance: numberFrom(lastService, ATTENDANCE_KEYS) || Number(pastor?.snapshot?.attendanceThisSunday || 0), attendanceDelta: numberFrom(lastService, ATTENDANCE_KEYS) - numberFrom(priorService, ATTENDANCE_KEYS), visitors: numberFrom(lastService, VISITOR_KEYS) || Number(pastor?.attention?.firstTimeGuests || 0), newConverts: lastConverts, newConvertsAvailable: newConvertFeatureAvailable },
      monthGiving,
      monthChange: percentage(monthGiving, previousMonth),
      monthlyGiving: monthly,
      totalMembers: Number(operations?.summary?.members || 0),
      membersJoined: Number(joined || 0),
      membersJoinedAvailable: Number.isFinite(Number(joined)),
      activeFunds: funds.filter((fund) => fund?.active !== false).length,
      arrivals: weekArrivals,
      liveService: raw.liveService,
      liveCheckIns: livePeopleTotal,
      liveKids: liveKidsRows.length,
      kidsAvailable,
      lastSundayKids,
      lastService,
      nextService,
      devices: rowsFrom(raw.devices, "accounts").map((device) => ({ ...device, online: device?.lastSeenAt ? Date.now() - new Date(device.lastSeenAt).getTime() < 10 * 60 * 1000 : false })),
      devicesAvailable: raw.devices?.featureUnavailable !== true,
      church: raw.church?.church || pastor?.church || null,
      paystack: raw.paystack,
    };
  }, [raw]);

  const onRefresh = useCallback(async () => { setRefreshing(true); await load({ silent: true }); setRefreshing(false); }, [load]);
  const Tab = { money: MoneyTab, people: PeopleTab, sunday: SundayTab, setup: SetupTab }[tab] || HomeTab;

  return (
    <Screen
      tabletWide
      horizontalPadding={16} verticalPadding={ui(12)} sectionGap={ui(12)}
      contentContainerStyle={{ flexGrow: 1 }}
      bottomBar={<StaffPillBar tabs={TABS.map((x) => ({ ...x, label: t(x.label) }))} active={tab} onChange={setTab} />}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}
    >
      {booting || loading ? (
        <LoadingCards count={3} />
      ) : (
        <View style={{ flex: 1, gap: ui(12) }}>
          <TwoColumns left={<Tab navigation={navigation} data={data} profile={profile} />} />
        </View>
      )}
      <ErrorBanner message={error} />
    </Screen>
  );
}
