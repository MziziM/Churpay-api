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
  PChurchHd,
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
const firstName = (profile) => String(profile?.fullName || profile?.name || "Admin").trim().split(/\s+/)[0] || "Admin";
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
  { key: "home", label: "Home", icon: "ChurchLife" },
  { key: "money", label: "Money", icon: "Give" },
  { key: "people", label: "People", icon: "Profile" },
  { key: "sunday", label: "Sunday", icon: "PastorServices" },
  { key: "setup", label: "Setup", icon: "PastorMore" },
];

const greetingWord = () => {
  const hour = new Date().getHours();
  return hour < 12 ? "Morning" : hour < 17 ? "Afternoon" : "Evening";
};
const delta = (value) => `${value >= 0 ? "\u25b2" : "\u25bc"}${Math.abs(value)}%`;

function Quiet({ children }) {
  const { palette, fonts } = useTheme();
  return (
    <View style={{ backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(12), paddingHorizontal: ui(14) }}>
      <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{children}</Text>
    </View>
  );
}

function MoneyFigure({ eyebrow, amount, change, changeLabel }) {
  const { palette, fonts } = useTheme();
  return (
    <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: palette.card, borderRadius: ui(16), paddingVertical: ui(8), paddingHorizontal: ui(12) }}>
      <Illo id="ob-coins" width={ui(40)} />
      <View style={{ flex: 1, minWidth: 0 }}>
        <Text style={{ color: palette.faint || palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{eyebrow}</Text>
        <Text adjustsFontSizeToFit numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(24) }}>{formatPastorMoney(amount)}</Text>
      </View>
      {change !== undefined ? (
        <View style={{ alignItems: "flex-end" }}>
          <View style={{ paddingVertical: ui(4), paddingHorizontal: ui(9), borderRadius: 999, backgroundColor: "#E3F5F2" }}>
            <Text style={{ color: "#087F73", fontFamily: fonts.bodyMedium, fontSize: ui(12) }}>{delta(change)}</Text>
          </View>
          {changeLabel ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), marginTop: ui(2) }}>{changeLabel}</Text> : null}
        </View>
      ) : null}
    </View>
  );
}

const cashRow = (navigation, count, status = "Review") => ({
  key: `cash-${count.id}`,
  icon: "ob-coins",
  title: "Sunday\u2019s cash count",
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
  return (
    <>
      <PChurchHd eyebrow={formatPastorLongDate()} title={`${greetingWord()}, ${first}.`} />
      <PMon>This week</PMon>
      <MoneyFigure eyebrow={`Given since Sunday \u00b7 ${data.weekGiftCount} gift${data.weekGiftCount === 1 ? "" : "s"}`} amount={data.weekGiving} />
      {waiting.length ? <View style={{ gap: ui(8) }}>{waiting.map(({ key, ...row }) => <PRow key={key} {...row} />)}</View> : <Quiet>Nothing is waiting on you.</Quiet>}
      <PMon>Last Sunday</PMon>
      <PTrio attendance={data.lastSunday.attendance} delta={data.lastSunday.attendanceDelta} visitors={data.lastSunday.visitors} converts={data.lastSunday.newConverts} onPressConverts={() => navigation.navigate("AdminCheckIns", { mode: "members" })} />
      <PMon>This month</PMon>
      <PTwo items={[
        { value: formatPastorCurrency(data.monthGiving), label: "Given \u00b7 ", em: delta(data.monthChange), tail: ` in ${monthName}` },
        data.membersJoinedAvailable ? { value: String(data.membersJoined), label: "New members" } : { value: String(data.totalMembers), label: "Members" },
      ]} />
    </>
  );
}

function MoneyTab({ navigation, data }) {
  const waiting = [...data.cashCounts.map((count) => cashRow(navigation, count, "Approve")), ...(data.payout ? [payoutRow(navigation, data.payout)] : [])].slice(0, 4);
  const monthKey = new Date().toISOString().slice(0, 7);
  const currentIndex = data.monthlyGiving.findIndex((row) => row?.month === monthKey);
  return (
    <>
      <PTtl title="Money" />
      <PMon>This month</PMon>
      <MoneyFigure eyebrow="Given so far" amount={data.monthGiving} change={data.monthChange} changeLabel="vs last month" />
      {data.monthlyGiving.length ? <PMonthBars data={data.monthlyGiving} currentIndex={currentIndex} /> : null}
      <PMon>Waiting on you</PMon>
      {waiting.length ? <View style={{ gap: ui(8) }}>{waiting.map(({ key, ...row }) => <PRow key={key} {...row} />)}</View> : <Quiet>You\u2019re all caught up.</Quiet>}
      <PMon>More</PMon>
      <View style={{ gap: ui(8) }}>
        <PRow icon="ob-coins" title="All transactions" meta="Giving, cash and reconciliation" onPress={() => navigation.navigate("AdminTransactions")} />
        <PRow icon="il-give" title="Funds" meta={`${data.activeFunds} active`} onPress={() => navigation.navigate("AdminFunds")} />
      </View>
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
      <PTtl title="People" />
      <PMon>This month</PMon>
      <PTwo items={[
        { value: String(data.totalMembers), label: "Members" },
        data.membersJoinedAvailable ? { value: String(data.membersJoined), label: "Joined this month" } : null,
      ].filter(Boolean)} />
      <Field value={query} onChangeText={setQuery} placeholder="Search a member" autoCapitalize="words" returnKeyType="search" />
      {searching ? <ActivityIndicator color="#087F73" /> : null}
      {results.length ? (
        <View style={{ gap: ui(8) }}>
          {results.map((row, index) => (
            <PPersonRow
              key={row?.id || row?.memberPk || index}
              name={row?.fullName || row?.name || "Member"}
              meta={row?.phone || row?.email || "Church member"}
              onPress={() => navigation.navigate("AdminCheckIns", { mode: "members", memberId: row?.id || row?.memberPk, search: query })}
            />
          ))}
        </View>
      ) : null}
      <PMon>This week</PMon>
      {data.arrivals.length ? (
        <View style={{ gap: ui(8) }}>
          {data.arrivals.map((row, index) => (
            <PPersonRow key={row.id || index} name={row.name} meta={row.meta} status={row.right} kind={row.right === "Done" ? "ok" : "wait"} onPress={() => navigation.navigate("AdminCheckIns", { mode: "members" })} />
          ))}
        </View>
      ) : <Quiet>No new arrivals need attention this week.</Quiet>}
    </>
  );
}

function SundayTab({ navigation, data }) {
  const live = data.liveService;
  const checked = live ? data.liveCheckIns : data.lastSunday.attendance;
  const kids = live ? data.liveKids : data.lastSundayKids;
  return (
    <>
      <PTtl title="Sunday" />
      <PMon>{live ? `Live now \u00b7 ${live?.serviceName || "Service"}` : "Last Sunday"}</PMon>
      <PTwo items={[
        { value: String(checked), label: "Checked in" },
        data.kidsAvailable ? { value: String(kids), label: live ? "Kids still in" : "Kids checked in" } : null,
      ].filter(Boolean)} />
      <PMon>Desks</PMon>
      <View style={{ gap: ui(8) }}>
        <PRow icon="ob-people" title="Door desk" meta="Members and visitors" onPress={() => navigation.navigate("AdminCheckIns", { mode: "members" })} />
        <PRow icon="ob-cert" title="Kids desk" meta="Check-in, labels and pickup" onPress={() => navigation.navigate("AdminCheckIns", { mode: "children" })} />
        <PRow icon="ob-qr" title="QR posters" meta="Service check-in links" onPress={() => navigation.navigate("AdminQr", { mode: "checkin", serviceId: live?.id || data.nextService?.id })} />
      </View>
      {data.devicesAvailable && data.devices.length ? (
        <>
          <PMon>Tablets</PMon>
          <View style={{ gap: ui(8) }}>
            {data.devices.map((device, index) => (
              <PRow
                key={device.id || index}
                icon="ob-church"
                title={device.fullName || device.username || "Church tablet"}
                meta={[device.deviceMode ? `${device.deviceMode.toLowerCase()} desk` : null, device.username].filter(Boolean).join(" \u00b7 ")}
                status={device.online ? "Online" : undefined}
                kind="ok"
              />
            ))}
          </View>
        </>
      ) : null}
    </>
  );
}

function SetupTab({ navigation, data }) {
  const { palette, fonts } = useTheme();
  const church = data.church || {};
  const location = [church.city, data.totalMembers ? `${data.totalMembers} members` : null].filter(Boolean).join(" \u00b7 ");
  const bankLast4 = data.paystack?.accountLast4;
  return (
    <>
      <PTtl title="Setup" />
      <Pressable accessibilityRole="button" onPress={() => navigation.navigate("AdminChurch")} style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: ui(10), backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(10), paddingHorizontal: ui(12), opacity: pressed ? 0.85 : 1 })}>
        <Illo id="ob-church" width={ui(52)} />
        <View style={{ flex: 1, minWidth: 0 }}>
          <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(16) }}>{church.name || "Your church"}</Text>
          {location ? <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{location}</Text> : null}
        </View>
        <Ionicons name="chevron-forward" size={ui(16)} color={palette.faint || palette.muted} />
      </Pressable>
      <PMon>Money</PMon>
      <View style={{ gap: ui(8) }}>
        <PRow icon="ob-coins" title="Get paid" meta={`Paystack${bankLast4 ? ` \u00b7 \u00b7\u00b7\u00b7\u00b7 ${bankLast4}` : ""}`} status={data.paystack?.connected ? "Connected" : "Not connected"} kind={data.paystack?.connected ? "ok" : "wait"} onPress={() => navigation.navigate("AdminChurch", { focus: "paystack" })} />
        <PRow icon="il-give" title="Funds" meta={`${data.activeFunds} active`} onPress={() => navigation.navigate("AdminFunds")} />
      </View>
      <PMon>Church</PMon>
      <View style={{ gap: ui(8) }}>
        <PRow icon="ob-cert" title="Profile & logo" meta="Name, join code and identity" onPress={() => navigation.navigate("AdminChurch", { focus: "profile" })} />
        <PRow icon="ob-people" title="Team & roles" meta="Staff access and permissions" onPress={() => navigation.navigate("AdminChurch", { focus: "team" })} />
        <PRow icon="ob-qr" title="Devices & access" meta="Kiosk logins and counter PINs" onPress={() => navigation.navigate("AdminChurch", { focus: "devices" })} />
      </View>
      <PMon>You</PMon>
      <PRow icon="ob-more" title="My profile" meta="Your details, sign-in and app settings" onPress={() => navigation.navigate("Profile")} />
    </>
  );
}

export function AdminWorkspaceScreen({ navigation }) {
  const { profile, booting } = useContext(AuthContext);
  const { palette } = useTheme();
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
    } catch (loadError) {
      setError(loadError?.message || "Could not load the admin workspace.");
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
        recorder: row?.recorderName || "Recorder",
        witness: row?.witnessName || "Witness",
        device: row?.deviceLabel || "",
      });
    });
    cashRows.filter((row) => row?.cashCountId && !["CONFIRMED", "REJECTED"].includes(String(row?.cashCountStatus || "").toUpperCase())).forEach((row) => {
      const current = cashMap.get(row.cashCountId) || { id: row.cashCountId, amount: 0, recorder: row.recordedByMemberName || "Recorder", witness: row.witnessedByMemberName || "Witness", device: row.cashCountDeviceLabel || "" };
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
    const payout = payoutAvailable ? { title: settlement && Number.isFinite(settlement.getTime()) ? `Payout on ${settlement.toLocaleDateString("en-ZA", { weekday: "long" })}` : "Next payout", meta: `${money(raw.payout.estimateZar)} ready${raw.paystack?.accountLast4 ? ` · bank ···· ${raw.paystack.accountLast4}` : ""}` } : null;
    const weekArrivals = followupRows.filter((row) => String(row?.followupType || "").toUpperCase() === "NEW_CONVERTS" && String(row?.createdAt || row?.decisionDate || row?.serviceDate || "").slice(0, 10) >= startOfWeekIso()).map((row) => ({ id: row.id, name: row.personName || row.fullName || row.title || "New convert", meta: `New convert · welcome follow-up ${CLOSED.has(String(row?.status || "").toUpperCase()) ? "done" : "open"}`, right: CLOSED.has(String(row?.status || "").toUpperCase()) ? "Done" : "Open", tone: "teal" })).slice(0, 5);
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
      bottomBar={<StaffPillBar tabs={TABS} active={tab} onChange={setTab} />}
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
