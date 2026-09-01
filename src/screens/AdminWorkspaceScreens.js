import React, { useCallback, useContext, useEffect, useMemo, useState } from "react";
import { ActivityIndicator, Pressable, RefreshControl, StyleSheet, Text, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { AuthContext } from "../context/AuthContext";
import { Screen } from "../components/ui/Screen";
import { TextField } from "../components/ui/TextField";
import { useTheme } from "../components/ui/theme";
import { LiquidGlassSurface } from "../components/ui/LiquidGlassSurface";
import { LastSundayTrio, WorkspaceMonthlyGivingChart } from "../components/workspace/WorkspaceMetrics";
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

const TEAL = "#09A895";
const AMBER = "#B77717";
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

function SectionLabel({ children }) {
  const { palette, fonts } = useTheme();
  return <Text style={{ color: palette.muted, fontFamily: fonts.bodyStrong || fonts.body, fontSize: 11.5, letterSpacing: 1.5 }}>{children}</Text>;
}

function Pill({ children, tone = "teal" }) {
  const { fonts } = useTheme();
  const warning = tone === "warning";
  return <View style={{ borderRadius: 999, paddingHorizontal: 9, paddingVertical: 5, backgroundColor: warning ? "rgba(183,119,23,0.12)" : "rgba(9,168,149,0.12)" }}><Text style={{ color: warning ? AMBER : TEAL, fontFamily: fonts.bodyStrong || fonts.body, fontSize: 10.5 }}>{children}</Text></View>;
}

function ListRow({ title, meta, right = "›", tone, onPress, last = false }) {
  const { palette, fonts } = useTheme();
  const content = <><View style={{ flex: 1, gap: 3 }}><Text style={{ color: palette.text, fontFamily: fonts.bodyStrong || fonts.body, fontSize: 15 }}>{title}</Text>{meta ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: 12.5, lineHeight: 17 }}>{meta}</Text> : null}</View>{right ? (tone ? <Pill tone={tone}>{right}</Pill> : <Text style={{ color: right === "›" ? palette.muted : TEAL, fontFamily: fonts.bodyStrong || fonts.body, fontSize: right === "›" ? 22 : 12.5 }}>{right}</Text>) : null}</>;
  const style = ({ pressed = false } = {}) => ({ minHeight: 64, paddingVertical: 12, flexDirection: "row", alignItems: "center", gap: 12, borderBottomWidth: last ? 0 : StyleSheet.hairlineWidth, borderBottomColor: palette.border, opacity: pressed ? 0.65 : 1 });
  return onPress ? <Pressable onPress={onPress} style={style}>{content}</Pressable> : <View style={style()}>{content}</View>;
}

function EmptyLine({ children }) {
  const { palette, fonts } = useTheme();
  return <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: 13, lineHeight: 19, paddingVertical: 15 }}>{children}</Text>;
}

function WorkspaceTitle({ children, profile }) {
  const { palette, fonts, scheme } = useTheme();
  return <View style={{ flexDirection: "row", alignItems: "flex-start", gap: 12 }}><Text style={{ flex: 1, color: palette.text, fontFamily: fonts.display, fontSize: 30, lineHeight: 33, letterSpacing: -0.7 }}>{children}</Text><LiquidGlassSurface fallbackColor="rgba(9,168,149,0.12)" tintColor={scheme === "dark" ? "rgba(9,168,149,0.24)" : "rgba(255,255,255,0.52)"} style={{ width: 42, height: 42, borderRadius: 21, alignItems: "center", justifyContent: "center", borderWidth: StyleSheet.hairlineWidth, borderColor: "rgba(255,255,255,0.7)" }}><Text style={{ color: TEAL, fontFamily: fonts.bodyStrong || fonts.body, fontSize: 13 }}>{initials(profile?.fullName || profile?.name)}</Text></LiquidGlassSurface></View>;
}

function DarkCard({ eyebrow, amount, meta, action, onPress }) {
  const { fonts } = useTheme();
  const body = <LiquidGlassSurface fallbackColor="rgba(8,12,13,0.88)" tintColor="rgba(5,18,17,0.78)" style={{ minHeight: 178, borderRadius: 22, padding: 20, justifyContent: "space-between", borderWidth: StyleSheet.hairlineWidth, borderColor: "rgba(255,255,255,0.16)" }}><View style={{ gap: 9 }}><Text style={{ color: "rgba(255,255,255,0.56)", fontFamily: fonts.bodyStrong || fonts.body, fontSize: 11.5, letterSpacing: 1.35 }}>{eyebrow}</Text><Text style={{ color: "#FFFFFF", fontFamily: fonts.display, fontSize: 36, letterSpacing: -1 }}>{amount}</Text><Text style={{ color: "rgba(255,255,255,0.58)", fontFamily: fonts.body, fontSize: 12.5 }}>{meta}</Text></View>{action ? <Text style={{ color: "#FFFFFF", fontFamily: fonts.bodyStrong || fonts.body, fontSize: 13 }}>{action}</Text> : null}</LiquidGlassSurface>;
  return onPress ? <Pressable onPress={onPress} style={({ pressed }) => ({ opacity: pressed ? 0.86 : 1 })}>{body}</Pressable> : body;
}

const TABS = [
  { key: "home", label: "Home", icon: "home-outline", active: "home" },
  { key: "money", label: "Money", icon: "wallet-outline", active: "wallet" },
  { key: "people", label: "People", icon: "people-outline", active: "people" },
  { key: "sunday", label: "Sunday", icon: "calendar-outline", active: "calendar" },
  { key: "setup", label: "Setup", icon: "options-outline", active: "options" },
];

function WorkspaceTabBar({ active, onChange }) {
  const { palette, fonts, scheme } = useTheme();
  return <LiquidGlassSurface fallbackColor={scheme === "dark" ? "rgba(24,25,29,0.9)" : "rgba(255,255,255,0.82)"} tintColor={scheme === "dark" ? "rgba(24,25,29,0.72)" : "rgba(255,255,255,0.58)"} style={{ height: 62, flexDirection: "row", borderRadius: 24, borderWidth: StyleSheet.hairlineWidth, borderColor: scheme === "dark" ? "rgba(255,255,255,0.14)" : "rgba(255,255,255,0.82)", shadowColor: "#000", shadowOffset: { width: 0, height: 8 }, shadowOpacity: 0.1, shadowRadius: 18, overflow: "hidden" }}>{TABS.map((tab) => { const selected = active === tab.key; return <Pressable key={tab.key} onPress={() => onChange(tab.key)} style={({ pressed }) => ({ flex: 1, alignItems: "center", justifyContent: "center", gap: 3, backgroundColor: selected ? "rgba(9,168,149,0.10)" : "transparent", opacity: pressed ? 0.6 : 1 })}><Ionicons name={selected ? tab.active : tab.icon} size={19} color={selected ? TEAL : palette.muted} /><Text style={{ color: selected ? TEAL : palette.muted, fontFamily: selected ? fonts.bodyStrong || fonts.body : fonts.body, fontSize: 10.5 }}>{tab.label}</Text></Pressable>; })}</LiquidGlassSurface>;
}

function HomeTab({ navigation, data, profile }) {
  const { palette, fonts } = useTheme();
  const { weekGiving, weekGiftCount, cashCounts, payout, lastSunday, monthGiving, monthChange, membersJoinedAvailable, membersJoined } = data;
  const waiting = [cashCounts[0] ? { key: "cash", title: "Approve Sunday’s cash count", meta: `${money(cashCounts[0].amount)} · ${cashCounts[0].recorder} + ${cashCounts[0].witness}`, right: "Review", tone: "warning", onPress: () => navigation.navigate("AdminTransactions", { focus: "cash", cashCountId: cashCounts[0].id }) } : null, payout ? { key: "payout", title: payout.title, meta: payout.meta, right: "On track", tone: "teal", onPress: () => navigation.navigate("AdminTransactions") } : null].filter(Boolean).slice(0, 2);
  return <View style={{ gap: 28 }}><WorkspaceTitle profile={profile}>{`Morning,\n${firstName(profile)}.`}</WorkspaceTitle><View style={{ gap: 10 }}><SectionLabel>THIS WEEK</SectionLabel><DarkCard eyebrow="GIVEN SO FAR" amount={money(weekGiving)} meta={`${weekGiftCount} gift${weekGiftCount === 1 ? "" : "s"} since Sunday`} action={cashCounts.length ? "Sunday’s cash count is waiting — approve →" : undefined} onPress={cashCounts.length ? () => navigation.navigate("AdminTransactions", { focus: "cash", cashCountId: cashCounts[0].id }) : undefined} />{waiting.length ? <View>{waiting.map((row, index) => <ListRow key={row.key} {...row} last={index === waiting.length - 1} />)}</View> : null}</View><View style={{ gap: 12 }}><SectionLabel>LAST SUNDAY</SectionLabel><LastSundayTrio {...lastSunday} onPressNewConverts={() => navigation.navigate("AdminCheckIns", { mode: "members" })} /></View><View style={{ gap: 12 }}><SectionLabel>THIS MONTH</SectionLabel><View style={{ flexDirection: "row", gap: 28 }}><View style={{ flex: 1, gap: 3 }}><Text style={{ color: palette.text, fontFamily: fonts.display, fontSize: 27 }}>{money(monthGiving)} <Text style={{ color: monthChange >= 0 ? TEAL : palette.danger, fontSize: 13 }}>{monthChange >= 0 ? "▲" : "▼"}{Math.abs(monthChange)}%</Text></Text><Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: 12.5 }}>Given this month</Text></View>{membersJoinedAvailable ? <View style={{ flex: 0.8, gap: 3 }}><Text style={{ color: palette.text, fontFamily: fonts.display, fontSize: 27 }}>{membersJoined}</Text><Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: 12.5 }}>New members</Text></View> : null}</View></View></View>;
}

function MoneyTab({ navigation, data, profile }) {
  const { palette, fonts } = useTheme();
  const waiting = [...data.cashCounts.map((count) => ({ key: count.id, title: "Sunday’s cash count", meta: `${money(count.amount)} · ${count.recorder} + ${count.witness}${count.device ? ` · ${count.device}` : ""}`, right: "Approve", tone: "warning", onPress: () => navigation.navigate("AdminTransactions", { focus: "cash", cashCountId: count.id }) })), ...(data.payout ? [{ key: "payout", title: data.payout.title, meta: data.payout.meta, right: "On track", tone: "teal", onPress: () => navigation.navigate("AdminTransactions") }] : [])].slice(0, 4);
  return <View style={{ gap: 28 }}><WorkspaceTitle profile={profile}>Money.</WorkspaceTitle><View style={{ gap: 10 }}><SectionLabel>THIS MONTH</SectionLabel><View style={{ gap: 3 }}><Text style={{ color: palette.text, fontFamily: fonts.display, fontSize: 40, lineHeight: 45, letterSpacing: -1 }}>{money(data.monthGiving)}</Text><Text style={{ color: data.monthChange >= 0 ? TEAL : palette.danger, fontFamily: fonts.bodyStrong || fonts.body, fontSize: 12.5 }}>{data.monthChange >= 0 ? "▲" : "▼"} {Math.abs(data.monthChange)}% vs last month · given so far</Text></View><WorkspaceMonthlyGivingChart data={data.monthlyGiving} /></View><View style={{ gap: 6 }}><SectionLabel>WAITING ON YOU</SectionLabel>{waiting.length ? <View>{waiting.map((row, index) => <ListRow key={row.key} {...row} last={index === waiting.length - 1} />)}</View> : <EmptyLine>You’re all caught up.</EmptyLine>}</View><View style={{ gap: 6 }}><SectionLabel>MORE</SectionLabel><View><ListRow title="All transactions" meta="Giving, cash and reconciliation" onPress={() => navigation.navigate("AdminTransactions")} /><ListRow title="Funds" meta={`${data.activeFunds} active`} onPress={() => navigation.navigate("AdminFunds")} last /></View></View></View>;
}

function PeopleTab({ navigation, data, profile }) {
  const { palette, fonts } = useTheme();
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
  return <View style={{ gap: 28 }}><WorkspaceTitle profile={profile}>People.</WorkspaceTitle><View style={{ gap: 12 }}><SectionLabel>THIS MONTH</SectionLabel><View style={{ flexDirection: "row", gap: 32 }}><View><Text style={{ color: palette.text, fontFamily: fonts.display, fontSize: 30 }}>{data.totalMembers}</Text><Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: 12.5 }}>Total members</Text></View>{data.membersJoinedAvailable ? <View><Text style={{ color: palette.text, fontFamily: fonts.display, fontSize: 30 }}>{data.membersJoined}</Text><Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: 12.5 }}>Joined this month</Text></View> : null}</View></View><View style={{ gap: 5 }}><TextField value={query} onChangeText={setQuery} placeholder="Search a member" autoCapitalize="words" returnKeyType="search" />{searching ? <ActivityIndicator color={TEAL} style={{ marginTop: 8 }} /> : null}{results.length ? <View>{results.map((row, index) => <ListRow key={row?.id || row?.memberPk || index} title={row?.fullName || row?.name || "Member"} meta={row?.phone || row?.email || "Church member"} onPress={() => navigation.navigate("AdminCheckIns", { mode: "members", memberId: row?.id || row?.memberPk, search: query })} last={index === results.length - 1} />)}</View> : null}</View><View style={{ gap: 6 }}><SectionLabel>THIS WEEK</SectionLabel>{data.arrivals.length ? <View>{data.arrivals.map((row, index) => <ListRow key={row.id || index} title={row.name} meta={row.meta} right={row.right} tone={row.tone} onPress={() => navigation.navigate("AdminCheckIns", { mode: "members" })} last={index === data.arrivals.length - 1} />)}</View> : <EmptyLine>No new arrivals need attention this week.</EmptyLine>}</View></View>;
}

function SundayTab({ navigation, data, profile }) {
  const { palette, fonts } = useTheme();
  const live = data.liveService;
  const checked = live ? data.liveCheckIns : data.lastSunday.attendance;
  const kids = live ? data.liveKids : data.lastSundayKids;
  return <View style={{ gap: 28 }}><WorkspaceTitle profile={profile}>Sunday.</WorkspaceTitle><View style={{ gap: 12 }}><SectionLabel>{live ? `LIVE NOW · ${String(live?.serviceName || "SERVICE").toUpperCase()}` : "LAST SUNDAY"}</SectionLabel><View style={{ flexDirection: "row", gap: 10 }}><View style={{ flex: 1, minHeight: 124, borderRadius: 19, padding: 16, justifyContent: "space-between", backgroundColor: "rgba(9,168,149,0.11)" }}><Text style={{ color: TEAL, fontFamily: fonts.display, fontSize: 32 }}>{checked}</Text><Text style={{ color: TEAL, fontFamily: fonts.bodyStrong || fonts.body, fontSize: 12.5 }}>Checked in</Text></View>{data.kidsAvailable ? <View style={{ flex: 1, minHeight: 124, borderRadius: 19, padding: 16, justifyContent: "space-between", backgroundColor: "#090909" }}><Text style={{ color: "#FFFFFF", fontFamily: fonts.display, fontSize: 32 }}>{kids}</Text><Text style={{ color: "rgba(255,255,255,0.68)", fontFamily: fonts.bodyStrong || fonts.body, fontSize: 12.5 }}>{live ? "Kids still in" : "Kids checked in"}</Text></View> : null}</View></View><View style={{ gap: 6 }}><SectionLabel>DESKS</SectionLabel><View><ListRow title="Door desk" meta="Members and visitors" onPress={() => navigation.navigate("AdminCheckIns", { mode: "members" })} /><ListRow title="Kids desk" meta="Check-in, labels and pickup" onPress={() => navigation.navigate("AdminCheckIns", { mode: "children" })} /><ListRow title="QR posters" meta="Service check-in links" onPress={() => navigation.navigate("AdminQr", { mode: "checkin", serviceId: live?.id || data.nextService?.id })} last /></View></View>{data.devicesAvailable && data.devices.length ? <View style={{ gap: 6 }}><SectionLabel>TABLETS</SectionLabel><View>{data.devices.map((device, index) => <ListRow key={device.id || index} title={device.fullName || device.username || "Church tablet"} meta={[device.deviceMode ? `${device.deviceMode.toLowerCase()} desk` : null, device.username].filter(Boolean).join(" · ")} right={device.online ? "Online" : null} tone={device.online ? "teal" : undefined} last={index === data.devices.length - 1} />)}</View></View> : null}</View>;
}

function SetupTab({ navigation, data, profile }) {
  const { palette, fonts } = useTheme();
  const church = data.church || {};
  const location = [church.city, data.totalMembers ? `${data.totalMembers} members` : null].filter(Boolean).join(" · ");
  const bankLast4 = data.paystack?.accountLast4;
  return <View style={{ gap: 28 }}><WorkspaceTitle profile={profile}>Setup.</WorkspaceTitle><Pressable onPress={() => navigation.navigate("AdminChurch")} style={({ pressed }) => ({ minHeight: 148, borderRadius: 22, padding: 20, flexDirection: "row", alignItems: "center", gap: 16, backgroundColor: "#090909", opacity: pressed ? 0.86 : 1 })}><View style={{ width: 58, height: 58, borderRadius: 18, alignItems: "center", justifyContent: "center", backgroundColor: TEAL }}><Text style={{ color: "#FFFFFF", fontFamily: fonts.display, fontSize: 18 }}>{initials(church.name)}</Text></View><View style={{ flex: 1, gap: 4 }}><Text style={{ color: "#FFFFFF", fontFamily: fonts.display, fontSize: 22 }}>{church.name || "Your church"}</Text>{location ? <Text style={{ color: "rgba(255,255,255,0.58)", fontFamily: fonts.body, fontSize: 12.5 }}>{location}</Text> : null}</View><Text style={{ color: "rgba(255,255,255,0.6)", fontSize: 22 }}>›</Text></Pressable><View style={{ gap: 6 }}><SectionLabel>MONEY</SectionLabel><View><ListRow title="Get paid" meta={`Paystack${bankLast4 ? ` · ···· ${bankLast4}` : ""}`} right={data.paystack?.connected ? "Connected" : "Not connected"} tone={data.paystack?.connected ? "teal" : "warning"} onPress={() => navigation.navigate("AdminChurch", { focus: "paystack" })} /><ListRow title="Funds" meta={`${data.activeFunds} active`} onPress={() => navigation.navigate("AdminFunds")} last /></View></View><View style={{ gap: 6 }}><SectionLabel>CHURCH</SectionLabel><View><ListRow title="Profile & logo" meta="Name, join code and identity" onPress={() => navigation.navigate("AdminChurch", { focus: "profile" })} /><ListRow title="Team & roles" meta="Staff access and permissions" onPress={() => navigation.navigate("AdminChurch", { focus: "team" })} /><ListRow title="Devices & access" meta="Kiosk logins and counter PINs" onPress={() => navigation.navigate("AdminChurch", { focus: "devices" })} last /></View></View></View>;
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
  const content = tab === "money" ? <MoneyTab navigation={navigation} data={data} profile={profile} /> : tab === "people" ? <PeopleTab navigation={navigation} data={data} profile={profile} /> : tab === "sunday" ? <SundayTab navigation={navigation} data={data} profile={profile} /> : tab === "setup" ? <SetupTab navigation={navigation} data={data} profile={profile} /> : <HomeTab navigation={navigation} data={data} profile={profile} />;

  return <Screen horizontalPadding={24} verticalPadding={22} bottomBar={<WorkspaceTabBar active={tab} onChange={setTab} />} refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={TEAL} />}>{booting || loading ? <View style={{ minHeight: 420, alignItems: "center", justifyContent: "center" }}><ActivityIndicator color={TEAL} /></View> : content}{error ? <Text style={{ color: palette.danger, fontSize: 12.5, marginTop: 18 }}>{error}</Text> : null}</Screen>;
}
