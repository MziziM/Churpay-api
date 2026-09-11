import React, { useEffect, useMemo, useRef, useState } from "react";
import { ActivityIndicator, Image, Modal, Pressable, ScrollView, StyleSheet, Text, TextInput, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import QRCode from "react-native-qrcode-svg";
import { Brand } from "../../brand";
import { LiquidGlassSurface } from "../components/ui/LiquidGlassSurface";
import { Illo, Bricks } from "../components/ui/sunset";
import {
  createChurchLifeCashCount,
  getAdminChurchLifeServiceCheckInLink,
  listChurchLifeCashCounters,
} from "../api";

const churpayLogo = require("../../assets/churpay-logo.png");

// Locked 2026-09-11: the kiosk speaks the member app's language (charcoal actions, teal state, sunset art).
const C = {
  paper: "#FFFFFF",
  bg: "#F7F8F8",
  ink: "#141B22",
  muted: "#5C6670",
  soft: "#626B74",
  line: "#E8EBEE",
  teal: "#09A895",
  tealDeep: "#087F73",
  tealSoft: "rgba(9,168,149,0.14)",
  tealWash: "rgba(9,168,149,0.08)",
  action: "#1B2430",
  onAction: "#FFFFFF",
  art: "#E07A5F",
  artDark: "#A84B34",
  artPale: "#F6DCC8",
  artPale2: "#FBF0E6",
  artSky: "#CFE5F2",
  danger: "#A84B34",
  allergy: "#FBF0E6",
  allergyText: "#A84B34",
};

const fonts = Brand.fonts;
const money = (cents) => `R ${(Number(cents || 0) / 100).toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
const firstName = (name) => String(name || "").trim().split(/\s+/)[0] || "person";
const initials = (name) => String(name || "?").trim().split(/\s+/).slice(0, 2).map((part) => part[0]).join("").toUpperCase();
const serviceName = (service) => String(service?.serviceName || service?.name || "Today’s service").trim();
const memberName = (member) => String(member?.fullName || member?.name || "Member").trim();
const childKey = (child) => String(child?.selectionKey || child?.id || "").trim();
const childName = (child) => String(child?.childName || child?.childMemberName || child?.name || "Child").trim();
const parentName = (child) => String(child?.parentMemberName || child?.parentName || "Parent").trim();
const roomName = (child, service) => String(child?.roomName || child?.ageGroup || child?.childAgeGroup || service?.roomName || "Kids room").trim();
const isYouth = (child) => {
  const text = [child?.ageGroup, child?.childAgeGroup, child?.ministryTags, child?.tags].flat().filter(Boolean).join(" ").toLowerCase();
  return /\byouth\b|teen|high school/.test(text);
};

function Kicker({ children, light = false }) {
  return <Text style={[s.kicker, light && { color: "rgba(255,255,255,0.72)" }]}>{children}</Text>;
}

function BigButton({ label, onPress, disabled, ghost = false, dark = false }) {
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={label}
      disabled={disabled}
      onPress={onPress}
      style={({ pressed }) => [
        s.bigButton,
        ghost && s.bigButtonGhost,
        dark && s.bigButtonDark,
        disabled && s.bigButtonDisabled,
        pressed && !disabled && { opacity: 0.78 },
      ]}
    >
      <LiquidGlassSurface
        pointerEvents="none"
        fallbackColor={disabled ? C.line : dark ? "rgba(8,12,13,0.88)" : ghost ? "rgba(255,255,255,0.34)" : "rgba(9,168,149,0.88)"}
        tintColor={dark ? "rgba(8,12,13,0.72)" : ghost ? "rgba(255,255,255,0.5)" : C.teal}
        interactive
        style={[StyleSheet.absoluteFillObject, { borderRadius: 18 }]}
      />
      <Text style={[s.bigButtonText, ghost && { color: C.ink }, disabled && { color: C.soft }]}>{label}</Text>
    </Pressable>
  );
}

function KioskInput({ value, onChangeText, placeholder, keyboardType, secureTextEntry, autoCapitalize = "sentences", maxLength, style }) {
  return (
    <LiquidGlassSurface fallbackColor={C.paper} tintColor="rgba(255,255,255,0.5)" style={[s.inputShell, style]}>
      <TextInput
        value={value}
        onChangeText={onChangeText}
        placeholder={placeholder}
        placeholderTextColor={C.soft}
        keyboardType={keyboardType}
        secureTextEntry={secureTextEntry}
        autoCapitalize={autoCapitalize}
        maxLength={maxLength}
        style={[s.input, style]}
      />
    </LiquidGlassSurface>
  );
}

function GlassPanel({ children, style }) {
  return (
    <LiquidGlassSurface
      fallbackColor="rgba(255,255,255,0.82)"
      tintColor="rgba(255,255,255,0.58)"
      style={[s.pinModal, style]}
    >
      {children}
    </LiquidGlassSurface>
  );
}

function Segments({ label, value, options, onChange }) {
  return (
    <View style={{ gap: 10 }}>
      {label ? <Text style={s.fieldLabel}>{label}</Text> : null}
      <View style={s.segments}>
        {options.map((option) => {
          const active = String(value) === String(option.value);
          return (
            <Pressable key={option.value} onPress={() => onChange(option.value)} style={[s.segment, active && s.segmentActive]}>
              <Text style={[s.segmentText, active && { color: C.tealDeep }]}>{option.label}</Text>
            </Pressable>
          );
        })}
      </View>
    </View>
  );
}

function PinPad({ value, onChange, disabled = false }) {
  const digits = String(value || "").replace(/\D/g, "").slice(0, 4);
  const appendDigit = (digit) => {
    if (disabled || digits.length >= 4) return;
    onChange(`${digits}${digit}`);
  };
  const removeDigit = () => {
    if (!disabled) onChange(digits.slice(0, -1));
  };
  const clear = () => {
    if (!disabled) onChange("");
  };
  return (
    <View style={s.pinPad}>
      <View accessibilityLabel={`${digits.length} of 4 PIN digits entered`} style={s.pinIndicators}>
        {[0, 1, 2, 3].map((index) => <View key={index} style={[s.pinIndicator, index < digits.length && s.pinIndicatorFilled]} />)}
      </View>
      <Text style={s.pinPadHelper}>Enter PIN using the keypad</Text>
      <View style={s.pinKeys}>
        {["1", "2", "3", "4", "5", "6", "7", "8", "9"].map((digit) => (
          <Pressable
            key={digit}
            accessibilityRole="button"
            accessibilityLabel={`PIN digit ${digit}`}
            disabled={disabled}
            onPress={() => appendDigit(digit)}
            style={({ pressed }) => [s.pinKey, pressed && !disabled && s.pinKeyPressed]}
          >
            <Text style={s.pinKeyText}>{digit}</Text>
          </Pressable>
        ))}
        <Pressable accessibilityRole="button" accessibilityLabel="Delete last PIN digit" disabled={disabled || !digits.length} onPress={removeDigit} style={({ pressed }) => [s.pinKey, s.pinKeyUtility, pressed && !disabled && s.pinKeyPressed]}>
          <Ionicons name="backspace-outline" size={28} color={C.ink} />
        </Pressable>
        <Pressable accessibilityRole="button" accessibilityLabel="PIN digit 0" disabled={disabled} onPress={() => appendDigit("0")} style={({ pressed }) => [s.pinKey, pressed && !disabled && s.pinKeyPressed]}>
          <Text style={s.pinKeyText}>0</Text>
        </Pressable>
        <Pressable accessibilityRole="button" accessibilityLabel="Clear PIN" disabled={disabled || !digits.length} onPress={clear} style={({ pressed }) => [s.pinKey, s.pinKeyUtility, pressed && !disabled && s.pinKeyPressed]}>
          <Text style={s.pinKeyUtilityText}>Clear</Text>
        </Pressable>
      </View>
    </View>
  );
}

function TopBar({ profile, service, count, menuOpen, onRefresh, onMenu }) {
  return (
    <LiquidGlassSurface fallbackColor="rgba(255,255,255,0.82)" tintColor="rgba(255,255,255,0.58)" style={s.topbar}>
      <Image source={churpayLogo} resizeMode="contain" style={s.brandLogo} accessibilityLabel="Churpay" />
      <Text numberOfLines={2} adjustsFontSizeToFit minimumFontScale={0.82} style={s.churchName}>{profile?.churchName || profile?.organizationName || "Church name unavailable"}</Text>
      <Text numberOfLines={1} style={s.serviceLabel}>{serviceName(service)}</Text>
      <View style={{ flex: 1 }} />
      <Pressable onPress={onRefresh} style={s.liveChip}><View style={s.liveDot} /><Text style={s.liveChipText}>{Number(count || 0)} live</Text></Pressable>
      <Pressable accessibilityRole="button" accessibilityLabel="Open kiosk menu" onPress={onMenu} style={[s.deviceChip, menuOpen && s.quickActionActive]}><Text style={s.deviceChipText}>Menu {menuOpen ? "↑" : "↓"}</Text></Pressable>
    </LiquidGlassSurface>
  );
}

function Split({ landscape, main, side }) {
  return <View style={[s.split, !landscape && { flexDirection: "column" }]}><View style={s.mainPane}>{main}</View><LiquidGlassSurface fallbackColor={C.bg} tintColor="rgba(255,255,255,0.42)" style={[s.sidePane, !landscape && { borderLeftWidth: 0, borderTopWidth: 1 }]}>{side}</LiquidGlassSurface></View>;
}

function PersonRow({ person, selected, onPress }) {
  const name = memberName(person);
  return (
    <Pressable onPress={onPress} style={[s.personRow, selected && s.selected]}>
      <View style={s.avatar}><Text style={s.avatarText}>{initials(name)}</Text></View>
      <View style={{ flex: 1 }}><Text style={s.personName}>{name}</Text><Text style={s.meta}>{person?.phone || person?.email || "Member profile"}</Text></View>
      <Text style={s.rowAction}>{selected ? "Selected" : "Tap to select"}</Text>
    </Pressable>
  );
}

function IdleScreen({ landscape, deviceMode, service, count, onBegin }) {
  const dayLabel = new Intl.DateTimeFormat("en-ZA", { weekday: "long", day: "numeric", month: "long" }).format(new Date());
  return (
    <Pressable accessibilityRole="button" accessibilityLabel="Tap anywhere to begin" onPress={onBegin} style={{ flex: 1 }}>
      <Split
        landscape={landscape}
        main={<View style={s.idleMain}><Kicker>{dayLabel} · {serviceName(service)}</Kicker><Text style={s.idleTitle}>Welcome home.</Text><Text style={s.idleCopy}>{deviceMode === "KIDS" ? "Check children in safely and keep pickup simple." : "A quick, private check-in for everyone arriving today."}</Text><View style={s.tapPill}><View style={s.tapDot} /><Text style={s.tapText}>Tap anywhere to begin</Text></View></View>}
        side={<View style={s.idleSide}><View style={s.idleArt}><Illo id="il-sunday" width={720} /></View><View style={s.idleStats}><Kicker>Checked in so far</Kicker><Text style={s.idleCount}>{Number(count || 0)}</Text><Kicker>Now serving</Kicker><Text style={s.idleService}>{serviceName(service)}</Text></View></View>}
      />
    </Pressable>
  );
}

function DoorScreen(props) {
  const { landscape, memberSearchQuery, runDoorMemberSearch, memberSearchLoading, memberSearchResults, selectedDoorMember, selectDoorMember, doorGivingMode, setDoorGivingMode, doorCashAmount, setDoorCashAmount, activeDoorCashFunds, selectedDoorCashFund, setDoorCashFundId, submitting, selectedService, onCheckIn, onRegister } = props;
  const [checkInQrOpen, setCheckInQrOpen] = useState(false);
  const [checkInQrValue, setCheckInQrValue] = useState("");
  const [checkInQrLoading, setCheckInQrLoading] = useState(false);
  const [checkInQrError, setCheckInQrError] = useState("");
  const envelopeOpen = doorGivingMode === "cash";
  const selectedName = memberName(selectedDoorMember);
  const openCheckInQr = async () => {
    try {
      setCheckInQrLoading(true);
      setCheckInQrError("");
      if (!selectedService?.id) throw new Error("No open service is selected. Refresh the tablet and try again.");
      const response = await getAdminChurchLifeServiceCheckInLink(selectedService.id);
      const value = String(response?.checkIn?.qrValue || response?.qr?.value || response?.checkIn?.link || "").trim();
      if (!value) throw new Error("The service check-in QR could not be generated.");
      setCheckInQrValue(value);
      setCheckInQrOpen(true);
    } catch (error) {
      setCheckInQrError(error?.message || "Could not load the check-in QR.");
    } finally {
      setCheckInQrLoading(false);
    }
  };
  return <><Split landscape={landscape} main={<View style={s.workspace}><Kicker>Door check-in</Kicker><Text style={s.title}>Who’s checking in?</Text><View style={s.searchBox}><Ionicons name="search-outline" size={28} color={C.ink} /><TextInput value={memberSearchQuery} onChangeText={runDoorMemberSearch} placeholder="Search name, phone, or email" placeholderTextColor={C.soft} autoCapitalize="none" style={s.searchInput} />{memberSearchLoading ? <ActivityIndicator color={C.teal} /> : null}</View><Pressable onPress={() => void openCheckInQr()} style={s.qrAction}><Ionicons name="qr-code-outline" size={22} color={C.tealDeep} /><Text style={s.qrActionText}>{checkInQrLoading ? "Loading check-in QR…" : "Show self check-in QR"}</Text></Pressable>{checkInQrError ? <Text style={[s.message, { color: C.danger }]}>{checkInQrError}</Text> : null}<ScrollView contentContainerStyle={{ gap: 10 }}>{memberSearchResults.slice(0, 5).map((person) => <PersonRow key={String(person?.id || person?.memberId)} person={person} selected={String(selectedDoorMember?.id || "") === String(person?.id || "")} onPress={() => selectDoorMember(person)} />)}{memberSearchQuery.length >= 2 && !memberSearchLoading && !memberSearchResults.length ? <Text style={s.emptyText}>No matching person yet.</Text> : null}</ScrollView><Pressable onPress={onRegister} style={s.textLink}><Text style={s.textLinkText}>Can’t find them? <Text style={{ color: C.tealDeep }}>Register a new person →</Text></Text></Pressable></View>} side={<View style={s.sideContent}><Kicker>Selected person</Kicker><Text style={s.sideName}>{selectedDoorMember ? selectedName : "Choose someone"}</Text><Text style={s.meta}>{serviceName(selectedService)}</Text><View style={s.auditRow}><Text style={s.meta}>Checked in by</Text><Text style={s.auditValue}>Usher</Text></View><Pressable onPress={() => setDoorGivingMode(envelopeOpen ? "none" : "cash")} style={s.disclosure}><Text style={s.disclosureText}>{envelopeOpen ? "−" : "+"} Note a giving envelope (optional)</Text></Pressable>{envelopeOpen ? <View style={{ gap: 12 }}><KioskInput value={doorCashAmount} onChangeText={setDoorCashAmount} placeholder="Envelope amount" keyboardType="decimal-pad" /><ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: 8 }}>{activeDoorCashFunds.map((fund) => <Pressable key={fund.id} onPress={() => setDoorCashFundId(String(fund.id))} style={[s.fundChip, String(selectedDoorCashFund?.id) === String(fund.id) && s.fundChipActive]}><Text style={s.fundChipText}>{fund.name || fund.code}</Text></Pressable>)}</ScrollView><Text style={s.helper}>This records expected cash only. Money is counted after the service.</Text></View> : null}<View style={{ flex: 1 }} /><BigButton label={submitting ? "Checking in…" : `Check in ${selectedDoorMember ? firstName(selectedName) : "person"}`} onPress={onCheckIn} disabled={submitting || !selectedService?.id || !selectedDoorMember || (envelopeOpen && (!selectedDoorCashFund || !(Number(doorCashAmount) > 0)))} /></View>} /><Modal transparent animationType="fade" visible={checkInQrOpen} onRequestClose={() => setCheckInQrOpen(false)}><View style={s.modalBackdrop}><GlassPanel style={{ alignItems: "center", maxWidth: 560 }}><Image source={churpayLogo} resizeMode="contain" style={{ width: 150, height: 48 }} /><Text style={[s.modalTitle, { textAlign: "center" }]}>{props.profile?.churchName || "Church check-in"}</Text><Text style={[s.meta, { textAlign: "center" }]}>{serviceName(selectedService)} · Scan with a phone to check in</Text><View style={{ padding: 18, borderRadius: 16, backgroundColor: "#fff" }}><QRCode value={checkInQrValue || "https://churpay.com"} size={260} /></View><BigButton label="Done" onPress={() => setCheckInQrOpen(false)} ghost /></GlassPanel></View></Modal></>;
}

function ConfirmationScreen({ confirmation, onDone }) {
  return <Pressable onPress={onDone} style={s.confirmation}><View style={s.confirmArt}><Illo id="il-give" width={180} /></View><View style={s.checkRing}><Ionicons name="checkmark" size={44} color="#fff" /></View><Text style={s.confirmationTitle}>Welcome, {firstName(confirmation?.name)}!</Text><Text style={s.confirmationMeta}>Checked in to {confirmation?.serviceName || "today’s service"}</Text><Kicker light>Ready for the next person in {confirmation?.countdown ?? 4}…</Kicker></Pressable>;
}

function Steps({ active = 1 }) {
  return <View style={s.steps}>{["Parent", "Children", "Done"].map((label, index) => { const number = index + 1; const done = number < active; const current = number === active; return <React.Fragment key={label}><View style={[s.step, (done || current) && { opacity: 1 }]}><View style={[s.stepCircle, current && { backgroundColor: C.ink, borderColor: C.ink }, done && { backgroundColor: C.teal, borderColor: C.teal }]}><Text style={[s.stepNumber, (done || current) && { color: "#fff" }]}>{done ? "✓" : number}</Text></View><Text style={[s.stepLabel, current && { color: C.ink }, done && { color: C.tealDeep }]}>{label}</Text></View>{index < 2 ? <View style={s.stepLine} /> : null}</React.Fragment>; })}</View>;
}

function KidsScreen(props) {
  const [walkInOpen, setWalkInOpen] = useState(false);
  const { landscape, selectedService, childrenParentRef, setChildrenParentRef, childrenRosterLoading, onFindChildrenHousehold, childrenHousehold, selectedKioskChildIds, toggleKioskChild, childrenMethod, setChildrenMethod, childrenSubmitting, onChildrenCheckIn, onOpenWalkIn, onPickup, resetKioskChildren, walkInChildName, setWalkInChildName, walkInGuardianName, setWalkInGuardianName, walkInGuardianPhone, setWalkInGuardianPhone, onWalkInChildrenCheckIn } = props;
  const parent = childrenHousehold[0] || null;
  const selected = childrenHousehold.filter((child) => selectedKioskChildIds.includes(childKey(child)) && !isYouth(child));
  return <><Split landscape={landscape} main={<View style={s.workspace}><Steps active={parent ? 2 : 1} /><Text style={s.title}>{parent ? "Who’s staying with us today?" : "Find the parent"}</Text>{parent ? <View style={[s.personRow, s.selected]}><View style={s.avatar}><Text style={s.avatarText}>{initials(parentName(parent))}</Text></View><View style={{ flex: 1 }}><Text style={s.personName}>{parentName(parent)}</Text><Text style={s.meta}>Household found</Text></View><Pressable onPress={resetKioskChildren}><Text style={s.rowAction}>Change parent</Text></Pressable></View> : <View style={{ flexDirection: "row", gap: 10 }}><KioskInput value={childrenParentRef} onChangeText={setChildrenParentRef} placeholder="Phone, email, member ID or name" style={{ flex: 1 }} /><BigButton label={childrenRosterLoading ? "Searching…" : "Search"} onPress={() => onFindChildrenHousehold("HOUSEHOLD")} disabled={childrenRosterLoading || !childrenParentRef.trim()} /></View>}<ScrollView contentContainerStyle={s.kidGrid}>{childrenHousehold.map((child) => { const key = childKey(child); const youth = isYouth(child); const active = selectedKioskChildIds.includes(key); const allergy = String(child?.allergyNotes || child?.allergies || child?.medicalNotes || "").trim(); return <Pressable key={key} disabled={youth} onPress={() => toggleKioskChild(key)} style={[s.kidCard, active && s.selected, youth && { opacity: 0.48 }]}><View style={s.avatar}><Text style={s.avatarText}>{initials(childName(child))}</Text></View><View style={{ flex: 1 }}><Text style={s.kidName}>{childName(child)}</Text><Text style={s.meta}>{youth ? "Checks in at Door" : roomName(child, selectedService)}</Text>{allergy ? <Text style={s.allergy}>Allergy · {allergy}</Text> : <Text style={s.meta}>{child?.allergyStatus === "NONE" ? "No known allergies reported" : "Allergy information not confirmed"}</Text>}</View><View style={[s.tick, active && { backgroundColor: C.teal, borderColor: C.teal }]}>{active ? <Ionicons name="checkmark" size={18} color="#fff" /> : null}</View></Pressable>; })}</ScrollView><Pressable onPress={() => { onOpenWalkIn(); setWalkInOpen(true); }} style={s.textLink}><Text style={[s.textLinkText, { color: C.tealDeep }]}>+ Add a child not on this list (walk-in)</Text></Pressable></View>} side={<View style={s.sideContent}><Kicker>Children selected</Kicker>{selected.map((child) => <View key={childKey(child)} style={s.roomRow}><Text style={s.roomName}>{childName(child)}</Text><Text style={s.meta}>{roomName(child, selectedService)}</Text></View>)}{!selected.length ? <Text style={s.emptyText}>Select each child staying today.</Text> : null}<Segments label="Checked in by" value={childrenMethod} onChange={setChildrenMethod} options={[{ value: "USHER", label: "Usher" }, { value: "TEACHER", label: "Teacher" }]} /><Pressable onPress={onPickup} style={s.textLink}><Text style={[s.textLinkText, { color: C.tealDeep }]}>Pickup / release →</Text></Pressable><View style={{ flex: 1 }} /><BigButton label={childrenSubmitting ? "Checking in…" : `Check in ${selected.length || ""} ${selected.length === 1 ? "child" : "children"}`} onPress={onChildrenCheckIn} disabled={childrenSubmitting || !selected.length} /></View>} /><Modal transparent animationType="slide" visible={walkInOpen} onRequestClose={() => setWalkInOpen(false)}><View style={s.modalBackdrop}><GlassPanel><Kicker>Walk-in child</Kicker><Text style={s.modalTitle}>Add a child not on the list</Text><KioskInput value={walkInChildName} onChangeText={setWalkInChildName} placeholder="Child’s full name" autoCapitalize="words" /><KioskInput value={walkInGuardianName} onChangeText={setWalkInGuardianName} placeholder="Guardian name" autoCapitalize="words" /><KioskInput value={walkInGuardianPhone} onChangeText={setWalkInGuardianPhone} placeholder="Guardian phone" keyboardType="phone-pad" /><BigButton label={childrenSubmitting ? "Checking in…" : "Check in walk-in child"} disabled={childrenSubmitting || !walkInChildName.trim()} onPress={() => { void onWalkInChildrenCheckIn(); setWalkInOpen(false); }} /><BigButton label="Cancel" ghost onPress={() => setWalkInOpen(false)} /></GlassPanel></View></Modal></>;
}

function KidsDoneScreen({ landscape, pickup, printerConfig, onNext, onReprint }) {
  return <View style={[s.done, !landscape && { flexDirection: "column" }]}><View style={s.doneLeft}><Kicker>Children checked in</Kicker><Text style={s.title}>Keep this code for pickup.</Text><View style={s.codeCard}><Kicker light>Pickup code · family</Kicker><Text adjustsFontSizeToFit numberOfLines={1} style={s.code}>{pickup?.token || "—"}</Text><Text style={s.codeHelper}>{pickup?.childName || "Your children"}</Text></View><Text style={s.printStatus}>{printerConfig ? `Printing on ${printerConfig.name || printerConfig.model || "Brother printer"}…` : "No printer selected — show the parent this code."}</Text></View><View style={s.doneRight}><Kicker>Label preview</Kicker><View style={s.labelPreview}><Text style={s.labelName}>{pickup?.childName || "Child"}</Text><Text style={s.meta}>Kids check-in</Text><Text style={s.labelCode}>{pickup?.token || "—"}</Text></View><Text style={s.helper}>The pickup code also appears in the parent app under Church Life → Children.</Text><View style={{ flex: 1 }} /><BigButton label="Next family" onPress={onNext} /><BigButton label="Reprint labels" onPress={onReprint} ghost /></View></View>;
}

function PickupScreen({ landscape, pickupManualCode, setPickupManualCode, pickupResult, childrenSubmitting, onVerify, onScan, onRelease }) {
  const inputRef = useRef(null);
  const code = String(pickupManualCode || "").replace(/\s/g, "").toUpperCase().slice(0, 5);
  const matches = Array.isArray(pickupResult?.siblings) && pickupResult.siblings.length ? pickupResult.siblings : pickupResult ? [pickupResult] : [];
  const releaseNames = matches.map((match) => match?.childName).filter(Boolean).join(" & ") || "child";
  useEffect(() => {
    const timer = setTimeout(() => inputRef.current?.focus(), 250);
    return () => clearTimeout(timer);
  }, []);
  const updateCode = (value) => setPickupManualCode(String(value || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 5));
  return (
    <View style={[s.pickup, !landscape && { flexDirection: "column" }]}>
      <View style={s.pickLeft}>
        <Kicker>Secure pickup</Kicker>
        <Text style={s.title}>Enter the pickup code</Text>
        <Pressable accessibilityRole="button" accessibilityLabel="Enter pickup code" onPress={() => inputRef.current?.focus()} style={s.codeInputTarget}>
          <View style={s.codeBoxes}>{Array.from({ length: 5 }, (_, index) => <View key={index} style={[s.codeBox, !code[index] && { borderColor: C.line }]}><Text style={s.codeBoxText}>{code[index] || ""}</Text></View>)}</View>
          <TextInput
            ref={inputRef}
            value={code}
            onChangeText={updateCode}
            autoCapitalize="characters"
            autoCorrect={false}
            maxLength={5}
            keyboardType="default"
            showSoftInputOnFocus
            caretHidden
            style={s.hiddenCodeInput}
          />
        </Pressable>
        <Text style={s.helper}>Tap the five boxes, then type the letters and numbers.</Text>
        <BigButton label={childrenSubmitting ? "Verifying…" : "Verify code"} onPress={() => onVerify(code)} disabled={childrenSubmitting || code.length < 5} />
        <BigButton label="Scan the label / parent app QR" onPress={onScan} ghost />
        <Text style={s.warning}><Text style={{ color: C.danger, fontFamily: fonts.bold }}>Wrong guardian?</Text> Call the kids lead. Never override the match.</Text>
      </View>
      <View style={s.pickRight}>
        {pickupResult ? <><Kicker>Verified guardian</Kicker><View style={[s.matchCard, s.selected]}>{matches.map((match, index) => <View key={match?.checkinId || `${match?.childName}-${index}`} style={index ? s.roomRow : null}><View><Text style={s.matchName}>{match?.childName || "Child"}</Text><Text style={s.meta}>{index ? "Same code — collect together" : `Checked in ${match?.checkedInAt || "today"}`}</Text></View></View>)}<View style={s.guardianRow}><View style={s.avatar}><Text style={s.avatarText}>{initials(pickupResult?.parentName || pickupResult?.pickedUpParentName)}</Text></View><View><Kicker>Registered guardian</Kicker><Text style={s.guardianName}>{pickupResult?.parentName || pickupResult?.pickedUpParentName || "Guardian on profile"}</Text></View></View></View><View style={{ flex: 1 }} /><BigButton label={`Release ${releaseNames} to ${pickupResult?.parentName || "guardian"}`} onPress={onRelease} /></> : <View style={s.centerEmpty}><Ionicons name="shield-checkmark-outline" size={52} color={C.soft} /><Text style={s.emptyText}>The child and registered guardian will appear here after verification.</Text></View>}
      </View>
    </View>
  );
}

function VisitorScreen(props) {
  const { landscape, selectedService, registerFullName, setRegisterFullName, registerPhone, setRegisterPhone, registerEmail, setRegisterEmail, registerDateOfBirth, setRegisterDateOfBirth, registerAddressLine1, setRegisterAddressLine1, registerCameWith, setRegisterCameWith, registerNewConvert, setRegisterNewConvert, registerSubmitting, onRegister } = props;
  const [submitMessage, setSubmitMessage] = useState("");
  const registrationMessage = String(props.error || props.feedback || "").trim();
  const registrationReady = !!String(registerFullName || "").trim();
  const submitRegistration = async () => {
    if (!String(registerFullName || "").trim()) {
      setSubmitMessage("Enter the visitor or new member’s full name.");
      return;
    }
    setSubmitMessage("Sending registration…");
    try {
      const result = await onRegister?.();
      setSubmitMessage(result?.ok === false ? String(result.error || "Registration failed.") : "Registration saved.");
    } catch (error) {
      setSubmitMessage(error?.message || "Registration failed. Please try again.");
    }
  };
  const visibleMessage = registrationMessage || submitMessage;
  const isErrorMessage = !!props.error || /required|enter |failed|cannot|could not/i.test(visibleMessage);
  return <Split landscape={landscape} main={<ScrollView contentContainerStyle={s.workspace}><Kicker>Visitor & new member registration</Kicker><Text style={s.title}>Welcome someone new</Text><Text style={s.helper}>Fields marked * are required to register and check in.</Text><Text style={s.fieldLabel}>Full name *</Text><KioskInput value={registerFullName} onChangeText={(value) => { setSubmitMessage(""); setRegisterFullName(value); }} placeholder="Thabo Mkhize" autoCapitalize="words" /><Text style={s.fieldLabel}>Date of birth · optional</Text><KioskInput value={registerDateOfBirth} onChangeText={(value) => { setSubmitMessage(""); setRegisterDateOfBirth(value); }} placeholder="DD-MM-YYYY" keyboardType="numbers-and-punctuation" /><Text style={s.fieldLabel}>Phone · optional</Text><KioskInput value={registerPhone} onChangeText={(value) => { setSubmitMessage(""); setRegisterPhone(value); }} placeholder="063 000 0000" keyboardType="phone-pad" /><Text style={s.fieldLabel}>Email · optional</Text><KioskInput value={registerEmail} onChangeText={(value) => { setSubmitMessage(""); setRegisterEmail(value); }} placeholder="visitor@example.com" keyboardType="email-address" autoCapitalize="none" /><Text style={s.fieldLabel}>Address · optional</Text><KioskInput value={registerAddressLine1} onChangeText={setRegisterAddressLine1} placeholder="Street address" autoCapitalize="words" /><Text style={s.fieldLabel}>Came with · optional</Text><KioskInput value={registerCameWith} onChangeText={setRegisterCameWith} placeholder="Member name" autoCapitalize="words" /><Pressable onPress={() => setRegisterNewConvert(!registerNewConvert)} style={[s.decision, registerNewConvert && s.selected]}><View style={s.cross}><Ionicons name="add" size={28} color={registerNewConvert ? "#fff" : C.tealDeep} /></View><View style={{ flex: 1 }}><Text style={s.decisionTitle}>Made a first-time decision today</Text><Text style={s.meta}>Adds them to the new-converts follow-up queue.</Text></View><View style={[s.tick, registerNewConvert && { backgroundColor: C.teal, borderColor: C.teal }]}>{registerNewConvert ? <Ionicons name="checkmark" size={18} color="#fff" /> : null}</View></Pressable></ScrollView>} side={<View style={s.sideContent}><Kicker>What happens next</Kicker><Text style={s.sideName}>{registerFullName || "New visitor or member"}</Text><Text style={s.meta}>{selectedService?.id ? serviceName(selectedService) : "No open service selected"}</Text>{["Checked in when saved", registerNewConvert ? "New-converts team receives a follow-up" : "Appears in First-time visitors (30d)", "Can finish their profile in the app"].map((line) => <View key={line} style={s.outcomeRow}><View style={s.liveDot} /><Text style={s.outcomeText}>{line}</Text></View>)}{visibleMessage ? <Text accessibilityLiveRegion="polite" style={[s.message, isErrorMessage && { color: C.danger }]}>{visibleMessage}</Text> : null}<View style={{ flex: 1 }} /><BigButton label={registerSubmitting ? "Saving…" : registrationReady ? `Register & check in ${firstName(registerFullName)}` : "Add a name to continue"} onPress={() => void submitRegistration()} disabled={registerSubmitting} /></View>} />;
}

function CashCountScreen({ landscape, service, funds, deviceLabel, onDone }) {
  const [counters, setCounters] = useState([]);
  const [recorder, setRecorder] = useState(null);
  const [witness, setWitness] = useState(null);
  const [amounts, setAmounts] = useState({});
  const [pinStage, setPinStage] = useState("");
  const [recorderPin, setRecorderPin] = useState("");
  const [witnessPin, setWitnessPin] = useState("");
  const [busy, setBusy] = useState(false);
  const [countersLoading, setCountersLoading] = useState(true);
  const [message, setMessage] = useState("");
  const [messageTone, setMessageTone] = useState("error");
  const [receipt, setReceipt] = useState(null);
  const loadCounters = async () => {
    try {
      setCountersLoading(true);
      setMessage("");
      const res = await listChurchLifeCashCounters({ limit: 200 });
      const rows = Array.isArray(res?.counters) ? res.counters : [];
      setCounters(rows);
      if (rows.length < 2) {
        setMessageTone("error");
        setMessage("Two approved offering counters are required. An admin can add them under Settings → Offering counters.");
      }
    } catch (err) {
      setCounters([]);
      setMessageTone("error");
      setMessage(err?.message || "Could not load counters.");
    } finally {
      setCountersLoading(false);
    }
  };
  useEffect(() => { void loadCounters(); }, []);
  const entries = useMemo(() => funds.map((fund) => ({ fundId: String(fund.id), amountCents: Math.round(Number(String(amounts[fund.id] || "0").replace(",", ".")) * 100) })).filter((entry) => entry.amountCents > 0), [amounts, funds]);
  const total = entries.reduce((sum, entry) => sum + entry.amountCents, 0);
  const selectCounter = (counter) => {
    if (recorder?.id === counter.id) {
      setRecorder(null);
      return;
    }
    if (witness?.id === counter.id) {
      setWitness(null);
      return;
    }
    if (!recorder) setRecorder(counter);
    else if (!witness) setWitness(counter);
  };
  const submit = async () => {
    try {
      setBusy(true);
      setMessage("");
      const response = await createChurchLifeCashCount({
        serviceId: service?.id,
        entries,
        recorderMemberId: recorder?.id,
        recorderPin,
        witnessMemberId: witness?.id,
        witnessPin,
        deviceLabel,
      });
      setReceipt(response?.cashCount || { totalAmountCents: total, serviceName: serviceName(service), recorder, witness });
    } catch (err) {
      setPinStage("");
      setMessageTone("error");
      setMessage(err?.message || "Could not submit cash count.");
    } finally {
      setBusy(false);
    }
  };
  const beginCashCountSubmit = () => {
    setMessageTone("error");
    if (counters.length < 2) return setMessage("Ask an admin to approve two offering counters before continuing.");
    if (!recorder || !witness || recorder.id === witness.id) return setMessage("Select two different people: one recorder and one witness.");
    if (!entries.length) return setMessage("Enter a cash amount against at least one fund.");
    setMessage("");
    setRecorderPin("");
    setWitnessPin("");
    setPinStage("recorder");
  };
  if (receipt) return <View style={s.countReceipt}><View style={s.checkRing}><Ionicons name="checkmark" size={70} color="#fff" /></View><Kicker light>Submitted for admin review</Kicker><Text style={s.confirmationTitle}>Count saved</Text><Text style={s.receiptTotal}>{money(receipt.totalAmountCents)}</Text><Text style={s.confirmationMeta}>{receipt.serviceName || serviceName(service)}</Text><View style={s.receiptAudit}><Text style={s.receiptMeta}>Recorded by {receipt.recorder?.fullName || recorder?.fullName}</Text><Text style={s.receiptMeta}>Witnessed by {receipt.witness?.fullName || witness?.fullName}</Text><Text style={s.receiptMeta}>Reference {String(receipt.id || "pending").slice(0, 8).toUpperCase()}</Text></View><BigButton label="Done — return to tablet" onPress={onDone} dark /></View>;
  return (
    <>
      <Split
        landscape={landscape}
        main={
          <ScrollView contentContainerStyle={s.workspace}>
            <Kicker>After-service cash count</Kicker>
            <Text style={s.title}>Count together. Submit once.</Text>
            <Text style={s.fieldLabel}>Recorder and witness</Text>
            <Text style={s.helper}>Select two approved offering counters. Access and PINs are managed in the Admin Portal.</Text>
            <View style={s.counterGrid}>
              {counters.map((counter) => {
                const isRecorder = recorder?.id === counter.id;
                const isWitness = witness?.id === counter.id;
                return (
                  <Pressable key={counter.id} onPress={() => selectCounter(counter)} style={[s.counterCard, (isRecorder || isWitness) && s.selected]}>
                    <View style={s.avatar}><Text style={s.avatarText}>{initials(counter.fullName)}</Text></View>
                    <View style={{ flex: 1 }}>
                      <Text style={s.personName}>{counter.fullName}</Text>
                      <Text style={s.meta}>{isRecorder ? "Recorder" : isWitness ? "Witness" : "Approved counter · tap to select"}</Text>
                    </View>
                  </Pressable>
                );
              })}
            </View>
            {!counters.length ? <Text style={s.emptyText}>{countersLoading ? "Loading approved counters…" : "No approved offering counters are available."}</Text> : null}
            <BigButton label={countersLoading ? "Loading counters…" : "Refresh approved counters"} onPress={() => void loadCounters()} disabled={countersLoading} ghost />
            <Text style={s.fieldLabel}>Amount per fund</Text>
            {funds.map((fund) => <View key={fund.id} style={s.fundRow}><Text style={s.fundName}>{fund.name || fund.code}</Text><KioskInput value={String(amounts[fund.id] || "")} onChangeText={(value) => setAmounts((current) => ({ ...current, [fund.id]: value }))} placeholder="R 0.00" keyboardType="decimal-pad" style={s.amountInput} /></View>)}
            <View style={s.totalRow}><Kicker>Total counted</Kicker><Text style={s.total}>{money(total)}</Text></View>
          </ScrollView>
        }
        side={
          <View style={s.sideContent}>
            <Kicker>Audit trail</Kicker>
            <View style={s.auditBox}>{[["Recorded by", recorder?.fullName || "Select recorder"], ["Witnessed by", witness?.fullName || "Select witness"], ["Device", deviceLabel], ["Service", serviceName(service)]].map(([label, value]) => <View key={label} style={s.auditRow}><Text style={s.meta}>{label}</Text><Text style={s.auditValue}>{value}</Text></View>)}</View>
            <Text style={s.helper}>Envelope notes remain separate and reconcile in the admin portal. This kiosk can submit but never confirm money.</Text>
            {message ? <Text accessibilityLiveRegion="polite" style={[s.message, { color: messageTone === "success" ? C.tealDeep : C.danger }]}>{message}</Text> : null}
            <View style={{ flex: 1 }} />
            <BigButton label={busy ? "Submitting…" : "Continue to both PINs"} onPress={beginCashCountSubmit} disabled={busy} />
          </View>
        }
      />
      <Modal transparent animationType="fade" visible={!!pinStage} onRequestClose={() => setPinStage("")}>
        <View style={s.modalBackdrop}>
          <GlassPanel>
            <Kicker>{pinStage === "recorder" ? "Recorder" : "Witness"} verification</Kicker>
            <Text style={s.modalTitle}>{pinStage === "recorder" ? recorder?.fullName : witness?.fullName}</Text>
            <PinPad
              value={pinStage === "recorder" ? recorderPin : witnessPin}
              onChange={pinStage === "recorder" ? setRecorderPin : setWitnessPin}
              disabled={busy}
            />
            <BigButton label={pinStage === "recorder" ? "Continue to witness →" : busy ? "Submitting…" : "Verify witness & submit"} onPress={() => { if (pinStage === "recorder") setPinStage("witness"); else void submit(); }} disabled={busy || (pinStage === "recorder" ? recorderPin : witnessPin).length !== 4} />
            <BigButton label="Cancel" onPress={() => setPinStage("")} ghost />
          </GlassPanel>
        </View>
      </Modal>
    </>
  );
}

export function ChurchLifeKioskRedesign(props) {
  const [idle, setIdle] = useState(!String(props.directMode || "").trim());
  const [quickTools, setQuickTools] = useState(false);
  const { kioskLandscape: landscape, kioskDeviceMode: deviceMode, activeMode, setActiveMode, selectedService, profile, effectiveAttendanceTotal, effectiveChildrenTotal, kioskDoorConfirmation, clearDoorConfirmation, pickupCodeModal, setPickupCodeModal, childrenDeskFlow, setChildrenDeskFlow } = props;
  const liveCount = deviceMode === "KIDS" ? effectiveChildrenTotal : effectiveAttendanceTotal;
  const goToMode = (mode, childrenFlow) => {
    setIdle(false);
    setQuickTools(false);
    if (childrenFlow) setChildrenDeskFlow(childrenFlow);
    setActiveMode(mode);
  };
  const begin = () => { setIdle(false); if (deviceMode === "KIDS") { setActiveMode("children"); setChildrenDeskFlow("PROFILED"); } else if (deviceMode === "VISITOR") setActiveMode("register"); else setActiveMode("members"); };
  const nextFamily = () => { setPickupCodeModal(null); props.resetKioskChildren?.(); setChildrenDeskFlow("PROFILED"); setActiveMode("children"); };
  let body = null;
  if (idle) body = <IdleScreen landscape={landscape} deviceMode={deviceMode} service={selectedService} count={liveCount} onBegin={begin} />;
  else if (kioskDoorConfirmation) body = <ConfirmationScreen confirmation={kioskDoorConfirmation} onDone={clearDoorConfirmation} />;
  else if (pickupCodeModal && activeMode === "children") body = <KidsDoneScreen landscape={landscape} pickup={pickupCodeModal} printerConfig={props.printerConfig} onNext={nextFamily} onReprint={props.onReprintPickupLabel} />;
  else if (activeMode === "members") body = <DoorScreen {...props} landscape={landscape} onRegister={() => goToMode("register")} />;
  else if (activeMode === "register") body = <VisitorScreen {...props} landscape={landscape} />;
  else if (activeMode === "children" && childrenDeskFlow === "PICKUP") body = <PickupScreen {...props} landscape={landscape} onRelease={props.onReleaseVerifiedPickup} />;
  else if (activeMode === "children") body = <KidsScreen {...props} landscape={landscape} onPickup={() => setChildrenDeskFlow("PICKUP")} />;
  else if (activeMode === "cashCount") body = <CashCountScreen landscape={landscape} service={selectedService} funds={props.activeDoorCashFunds} deviceLabel={props.kioskModeLabel} onDone={() => goToMode("members")} />;

  return (
    <LiquidGlassSurface fallbackColor="rgba(255,255,255,0.68)" tintColor="rgba(255,255,255,0.46)" style={s.shell}>
      <View pointerEvents="none" style={s.ambientOne} />
      <View pointerEvents="none" style={s.ambientTwo} />
      <TopBar
        profile={profile}
        service={selectedService}
        count={liveCount}
        menuOpen={quickTools}
        onRefresh={props.onRefresh}
        onMenu={() => setQuickTools((open) => !open)}
      />
      {quickTools ? (
        <ScrollView horizontal showsHorizontalScrollIndicator={false} style={{ flexGrow: 0 }} contentContainerStyle={s.quickTools}>
          <View style={s.menuContext}><Text style={s.menuContextText}>{props.kioskModeLabel}</Text></View>
          {deviceMode !== "KIDS" ? <Pressable onPress={() => goToMode("members")} style={[s.quickAction, activeMode === "members" && !idle && s.quickActionActive]}><Text style={s.quickActionText}>Door check-in</Text></Pressable> : null}
          {deviceMode !== "KIDS" ? <Pressable onPress={() => goToMode("register")} style={[s.quickAction, activeMode === "register" && !idle && s.quickActionActive]}><Text style={s.quickActionText}>Register visitor</Text></Pressable> : null}
          {deviceMode === "KIDS" ? <Pressable onPress={() => goToMode("children", "PROFILED")} style={[s.quickAction, activeMode === "children" && childrenDeskFlow !== "PICKUP" && !idle && s.quickActionActive]}><Text style={s.quickActionText}>Children check-in</Text></Pressable> : null}
          {deviceMode === "KIDS" ? <Pressable onPress={() => goToMode("children", "PICKUP")} style={[s.quickAction, activeMode === "children" && childrenDeskFlow === "PICKUP" && !idle && s.quickActionActive]}><Text style={s.quickActionText}>Pickup</Text></Pressable> : null}
          {deviceMode === "DOOR" ? <Pressable onPress={() => goToMode("cashCount")} style={[s.quickAction, activeMode === "cashCount" && !idle && s.quickActionActive]}><Text style={s.quickActionText}>Count offering</Text></Pressable> : null}
          <Pressable onPress={() => { setQuickTools(false); props.setPrinterSettingsOpen?.(true); }} style={s.quickAction}><Text style={s.quickActionText}>Printer</Text></Pressable>
          <Pressable onPress={props.signOutTablet} style={s.quickAction}><Text style={[s.quickActionText, { color: C.danger }]}>Sign out</Text></Pressable>
        </ScrollView>
      ) : null}
      <View style={{ flex: 1, minHeight: 580 }}>{body}</View>
    </LiquidGlassSurface>
  );
}

const s = StyleSheet.create({
  shell: { flex: 1, minHeight: 680, borderRadius: 28, overflow: "hidden", borderWidth: 1, borderColor: "rgba(255,255,255,0.78)", shadowColor: "#001d19", shadowOffset: { width: 0, height: 16 }, shadowOpacity: 0.12, shadowRadius: 34 },
  ambientOne: { position: "absolute", top: -180, right: -120, width: 440, height: 440, borderRadius: 220, backgroundColor: "rgba(9,168,149,0.09)" },
  ambientTwo: { position: "absolute", bottom: -200, left: -150, width: 480, height: 480, borderRadius: 240, backgroundColor: "rgba(9,168,149,0.055)" },
  topbar: { minHeight: 76, paddingHorizontal: 24, flexDirection: "row", alignItems: "center", gap: 12, borderBottomWidth: StyleSheet.hairlineWidth, borderBottomColor: "rgba(255,255,255,0.76)" },
  brandLogo: { width: 116, height: 38, flexShrink: 0 },
  churchName: { flexShrink: 1, minWidth: 150, maxWidth: 360, color: C.ink, fontFamily: fonts.extraBold, fontSize: 17, lineHeight: 20 }, serviceLabel: { flexShrink: 1, maxWidth: 240, paddingLeft: 12, borderLeftWidth: 1, borderLeftColor: C.line, color: C.muted, fontFamily: fonts.news, fontSize: 14 },
  liveChip: { minHeight: 40, flexDirection: "row", alignItems: "center", gap: 7, paddingHorizontal: 14, borderRadius: 999, backgroundColor: C.tealSoft }, liveDot: { width: 7, height: 7, borderRadius: 4, backgroundColor: C.teal }, liveChipText: { color: C.tealDeep, fontFamily: fonts.bold, fontSize: 13 },
  deviceChip: { minHeight: 40, justifyContent: "center", paddingHorizontal: 14, borderRadius: 999, borderWidth: 1, borderColor: C.line }, deviceChipText: { color: C.muted, fontFamily: fonts.news, fontSize: 13 },
  quickTools: { minHeight: 58, paddingHorizontal: 24, flexDirection: "row", alignItems: "center", gap: 8, backgroundColor: "rgba(240,247,245,0.58)", borderBottomWidth: StyleSheet.hairlineWidth, borderBottomColor: "rgba(255,255,255,0.72)" }, menuContext: { minHeight: 42, justifyContent: "center", paddingRight: 10 }, menuContextText: { color: C.muted, fontFamily: fonts.news, fontSize: 13 }, quickAction: { minHeight: 42, justifyContent: "center", paddingHorizontal: 14, borderRadius: 14, backgroundColor: "rgba(255,255,255,0.5)", borderWidth: 1, borderColor: "rgba(255,255,255,0.76)" }, quickActionActive: { borderColor: C.teal, backgroundColor: C.tealSoft }, quickActionText: { color: C.ink, fontFamily: fonts.bold, fontSize: 14 },
  split: { flex: 1, flexDirection: "row" }, mainPane: { flex: 1.5, minWidth: 0, backgroundColor: "transparent" }, sidePane: { flex: 1, minWidth: 0, borderLeftWidth: StyleSheet.hairlineWidth, borderColor: "rgba(255,255,255,0.74)" },
  workspace: { flexGrow: 1, padding: 44, gap: 18 }, sideContent: { flex: 1, padding: 40, gap: 16 },
  kicker: { color: C.muted, fontFamily: fonts.bodyMedium, fontSize: 14 }, title: { color: C.ink, fontFamily: fonts.extraBold, fontSize: 38, lineHeight: 42, letterSpacing: -0.8 },
  fieldLabel: { marginTop: 4, color: C.muted, fontFamily: fonts.bodyMedium, fontSize: 13 }, meta: { color: C.muted, fontFamily: fonts.news, fontSize: 15, lineHeight: 20 }, helper: { color: C.muted, fontFamily: fonts.news, fontSize: 14, lineHeight: 20 }, emptyText: { paddingVertical: 20, color: C.muted, fontFamily: fonts.news, fontSize: 16, lineHeight: 23 },
  inputShell: { minHeight: 58, borderRadius: 16, borderWidth: StyleSheet.hairlineWidth, borderColor: "rgba(255,255,255,0.82)", overflow: "hidden" }, input: { flex: 1, minHeight: 58, paddingHorizontal: 18, backgroundColor: "transparent", color: C.ink, fontFamily: fonts.news, fontSize: 19 },
  pinPad: { width: "100%", alignItems: "center", gap: 12 },
  pinIndicators: { minHeight: 34, flexDirection: "row", alignItems: "center", justifyContent: "center", gap: 18 },
  pinIndicator: { width: 18, height: 18, borderRadius: 9, borderWidth: 2, borderColor: C.soft, backgroundColor: C.paper },
  pinIndicatorFilled: { borderColor: C.teal, backgroundColor: C.teal },
  pinPadHelper: { color: C.muted, fontFamily: fonts.news, fontSize: 14 },
  pinKeys: { width: "100%", maxWidth: 340, flexDirection: "row", flexWrap: "wrap", justifyContent: "center", gap: 10 },
  pinKey: { flexBasis: "30%", minHeight: 58, alignItems: "center", justifyContent: "center", borderRadius: 14, borderWidth: 1.5, borderColor: C.line, backgroundColor: C.bg },
  pinKeyPressed: { borderColor: C.teal, backgroundColor: C.tealSoft },
  pinKeyText: { color: C.ink, fontFamily: fonts.extraBold, fontSize: 26 },
  pinKeyUtility: { backgroundColor: C.paper },
  pinKeyUtilityText: { color: C.muted, fontFamily: fonts.bold, fontSize: 14 },
  bigButton: { minHeight: 64, minWidth: 160, paddingHorizontal: 22, borderRadius: 18, alignItems: "center", justifyContent: "center", borderWidth: StyleSheet.hairlineWidth, borderColor: "rgba(255,255,255,0.3)", overflow: "hidden" }, bigButtonGhost: { borderColor: "rgba(255,255,255,0.82)" }, bigButtonDark: { borderColor: "rgba(255,255,255,0.16)" }, bigButtonDisabled: { opacity: 0.62 }, bigButtonText: { color: "#fff", fontFamily: fonts.extraBold, fontSize: 20, textAlign: "center" },
  qrAction: { minHeight: 52, paddingHorizontal: 14, alignSelf: "flex-start", flexDirection: "row", alignItems: "center", gap: 9, borderRadius: 12, backgroundColor: C.tealSoft }, qrActionText: { color: C.tealDeep, fontFamily: fonts.bold, fontSize: 15 },
  segments: { minHeight: 56, flexDirection: "row", gap: 8 }, segment: { flex: 1, minHeight: 56, borderRadius: 12, borderWidth: 1.5, borderColor: C.line, backgroundColor: C.paper, alignItems: "center", justifyContent: "center" }, segmentActive: { borderColor: C.teal, backgroundColor: C.tealSoft }, segmentText: { color: C.ink, fontFamily: fonts.bold, fontSize: 16 },
  idleMain: { flex: 1, padding: 64, justifyContent: "center", gap: 20 }, idleTitle: { color: C.ink, fontFamily: fonts.display, fontSize: 70, lineHeight: 74, letterSpacing: -2 }, idleCopy: { maxWidth: 500, color: C.muted, fontFamily: fonts.news, fontSize: 21, lineHeight: 30 }, tapPill: { marginTop: 40, minHeight: 84, alignSelf: "flex-start", paddingHorizontal: 32, flexDirection: "row", alignItems: "center", gap: 18, borderRadius: 20, backgroundColor: C.action }, tapDot: { width: 16, height: 16, borderRadius: 8, backgroundColor: C.teal }, tapText: { color: "#fff", fontFamily: fonts.extraBold, fontSize: 24 }, idleSide: { flex: 1, backgroundColor: C.artSky, justifyContent: "flex-end", overflow: "hidden" }, idleArt: { position: "absolute", left: 0, right: 0, top: 0, height: "62%", alignItems: "center", justifyContent: "flex-end" }, idleStats: { margin: 40, padding: 26, borderRadius: 24, backgroundColor: C.paper, gap: 4, shadowColor: "#000", shadowOpacity: 0.08, shadowRadius: 20, shadowOffset: { width: 0, height: 10 } }, idleCount: { color: C.ink, fontFamily: fonts.display, fontSize: 44, lineHeight: 48, marginBottom: 14 }, idleService: { color: C.ink, fontFamily: fonts.display, fontSize: 28, lineHeight: 32 },
  searchBox: { minHeight: 76, paddingHorizontal: 22, flexDirection: "row", alignItems: "center", gap: 14, borderRadius: 20, backgroundColor: C.paper, shadowColor: "#000", shadowOpacity: 0.06, shadowRadius: 14, shadowOffset: { width: 0, height: 3 } }, searchInput: { flex: 1, minHeight: 70, color: C.ink, fontFamily: fonts.news, fontSize: 25 },
  personRow: { minHeight: 84, padding: 15, flexDirection: "row", alignItems: "center", gap: 16, borderRadius: 16, borderWidth: 1.5, borderColor: C.line, backgroundColor: C.paper }, selected: { borderColor: C.tealDeep, backgroundColor: C.tealSoft }, avatar: { width: 54, height: 54, borderRadius: 27, alignItems: "center", justifyContent: "center", backgroundColor: C.tealSoft }, avatarText: { color: C.tealDeep, fontFamily: fonts.extraBold, fontSize: 18 }, personName: { color: C.ink, fontFamily: fonts.bold, fontSize: 20 }, rowAction: { color: C.tealDeep, fontFamily: fonts.bold, fontSize: 14 },
  sideName: { color: C.ink, fontFamily: fonts.extraBold, fontSize: 32, lineHeight: 36 }, disclosure: { minHeight: 56, justifyContent: "center", borderBottomWidth: 1, borderBottomColor: C.line }, disclosureText: { color: C.muted, fontFamily: fonts.bold, fontSize: 15 }, fundChip: { minHeight: 48, justifyContent: "center", paddingHorizontal: 14, borderRadius: 12, borderWidth: 1.5, borderColor: C.line, backgroundColor: C.paper }, fundChipActive: { borderColor: C.teal, backgroundColor: C.tealWash }, fundChipText: { color: C.ink, fontFamily: fonts.bold, fontSize: 14 }, textLink: { minHeight: 56, justifyContent: "center" }, textLinkText: { color: C.muted, fontFamily: fonts.bold, fontSize: 16 },
  confirmation: { flex: 1, minHeight: 650, alignItems: "center", justifyContent: "center", gap: 12, backgroundColor: C.action }, confirmArt: { width: 220, height: 200, borderRadius: 40, alignItems: "center", justifyContent: "center", backgroundColor: C.artPale2 }, checkRing: { width: 64, height: 64, borderRadius: 32, marginTop: -38, alignItems: "center", justifyContent: "center", backgroundColor: C.teal, borderWidth: 6, borderColor: C.action }, confirmationTitle: { color: "#fff", fontFamily: fonts.extraBold, fontSize: 56, textAlign: "center" }, confirmationMeta: { marginBottom: 30, color: "rgba(255,255,255,0.84)", fontFamily: fonts.news, fontSize: 21 },
  countReceipt: { flex: 1, minHeight: 650, padding: 48, alignItems: "center", justifyContent: "center", gap: 14, backgroundColor: C.action }, receiptTotal: { color: "#fff", fontFamily: fonts.extraBold, fontSize: 72, lineHeight: 78 }, receiptAudit: { width: "100%", maxWidth: 520, marginBottom: 20, padding: 18, gap: 8, borderRadius: 16, backgroundColor: "rgba(255,255,255,0.14)" }, receiptMeta: { color: "#fff", fontFamily: fonts.news, fontSize: 16, lineHeight: 22, textAlign: "center" },
  steps: { minHeight: 40, flexDirection: "row", alignItems: "center", gap: 10 }, step: { flexDirection: "row", alignItems: "center", gap: 8, opacity: 0.38 }, stepCircle: { width: 30, height: 30, borderRadius: 15, alignItems: "center", justifyContent: "center", borderWidth: 1.5, borderColor: C.line }, stepNumber: { color: C.soft, fontFamily: fonts.extraBold, fontSize: 14 }, stepLabel: { color: C.soft, fontFamily: fonts.bold, fontSize: 15 }, stepLine: { width: 26, height: 1, backgroundColor: C.line },
  kidGrid: { flexDirection: "row", flexWrap: "wrap", gap: 12 }, kidCard: { flexBasis: "48%", flexGrow: 1, minHeight: 104, padding: 16, flexDirection: "row", alignItems: "center", gap: 14, borderRadius: 16, borderWidth: 1.5, borderColor: C.line }, kidName: { color: C.ink, fontFamily: fonts.bold, fontSize: 19 }, tick: { width: 30, height: 30, borderRadius: 15, alignItems: "center", justifyContent: "center", borderWidth: 1.5, borderColor: C.line }, allergy: { alignSelf: "flex-start", marginTop: 6, paddingHorizontal: 9, paddingVertical: 3, borderRadius: 999, backgroundColor: C.allergy, color: C.allergyText, fontFamily: fonts.bold, fontSize: 12 }, roomRow: { minHeight: 58, flexDirection: "row", alignItems: "center", justifyContent: "space-between", borderBottomWidth: 1, borderBottomColor: C.line }, roomName: { color: C.ink, fontFamily: fonts.bold, fontSize: 16 },
  done: { flex: 1, flexDirection: "row" }, doneLeft: { flex: 1, padding: 56, gap: 20 }, doneRight: { flex: 1, padding: 52, gap: 18, borderLeftWidth: 1, borderLeftColor: C.line, backgroundColor: C.bg }, codeCard: { marginTop: 8, padding: 30, borderRadius: 26, backgroundColor: C.action }, code: { marginVertical: 16, color: "#fff", fontFamily: fonts.extraBold, fontSize: 80, letterSpacing: 8 }, codeHelper: { color: "rgba(255,255,255,0.72)", fontFamily: fonts.news, fontSize: 17 }, printStatus: { color: C.tealDeep, fontFamily: fonts.bold, fontSize: 16 }, labelPreview: { marginTop: 8, padding: 28, borderRadius: 12, borderWidth: 1, borderColor: C.line, backgroundColor: C.paper }, labelName: { color: C.ink, fontFamily: fonts.extraBold, fontSize: 29 }, labelCode: { marginTop: 16, color: C.ink, fontFamily: fonts.extraBold, fontSize: 40, letterSpacing: 5 },
  pickup: { flex: 1, flexDirection: "row" }, pickLeft: { flex: 1, padding: 48, gap: 18, borderRightWidth: 1, borderRightColor: C.line }, pickRight: { flex: 1.2, padding: 48, gap: 18, backgroundColor: C.bg }, codeInputTarget: { position: "relative", minHeight: 92 }, codeBoxes: { minHeight: 92, flexDirection: "row", gap: 10 }, codeBox: { width: 70, height: 88, alignItems: "center", justifyContent: "center", borderRadius: 12, borderWidth: 2, borderColor: C.ink }, codeBoxText: { color: C.ink, fontFamily: fonts.extraBold, fontSize: 42 }, hiddenCodeInput: { position: "absolute", top: 0, left: 0, right: 0, height: 92, opacity: 0.01, color: "transparent" }, warning: { color: C.muted, fontFamily: fonts.news, fontSize: 14, lineHeight: 21 }, matchCard: { padding: 28, gap: 8, borderRadius: 20, borderWidth: 1.5 }, matchName: { color: C.ink, fontFamily: fonts.extraBold, fontSize: 30 }, guardianRow: { marginTop: 14, paddingTop: 18, flexDirection: "row", alignItems: "center", gap: 14, borderTopWidth: 1, borderTopColor: C.line }, guardianName: { color: C.ink, fontFamily: fonts.bold, fontSize: 18 }, centerEmpty: { flex: 1, alignItems: "center", justifyContent: "center", gap: 16 },
  decision: { minHeight: 88, padding: 18, flexDirection: "row", alignItems: "center", gap: 14, borderRadius: 16, borderWidth: 1.5, borderColor: C.line }, cross: { width: 44, height: 44, borderRadius: 12, alignItems: "center", justifyContent: "center", backgroundColor: C.tealSoft }, decisionTitle: { color: C.ink, fontFamily: fonts.bold, fontSize: 18 }, outcomeRow: { minHeight: 56, flexDirection: "row", alignItems: "center", gap: 12, borderBottomWidth: 1, borderBottomColor: C.line }, outcomeText: { flex: 1, color: C.ink, fontFamily: fonts.news, fontSize: 16 },
  counterGrid: { flexDirection: "row", flexWrap: "wrap", gap: 10 }, counterCard: { flexBasis: "47%", minHeight: 84, padding: 14, flexDirection: "row", alignItems: "center", gap: 12, borderRadius: 16, borderWidth: 1.5, borderColor: C.line }, fundRow: { minHeight: 68, flexDirection: "row", alignItems: "center", gap: 16, borderBottomWidth: 1, borderBottomColor: C.line }, fundName: { flex: 1, color: C.ink, fontFamily: fonts.bold, fontSize: 18 }, amountInput: { width: 190, textAlign: "right", fontFamily: fonts.bold, fontSize: 20 }, totalRow: { marginTop: 10, flexDirection: "row", alignItems: "baseline", justifyContent: "space-between" }, total: { color: C.ink, fontFamily: fonts.extraBold, fontSize: 48 }, auditBox: { padding: 18, borderRadius: 16, borderWidth: 1, borderColor: C.line, backgroundColor: C.paper }, auditRow: { minHeight: 48, flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 12, borderBottomWidth: 1, borderBottomColor: C.line }, auditValue: { flex: 1, textAlign: "right", color: C.ink, fontFamily: fonts.bold, fontSize: 14 }, message: { color: C.tealDeep, fontFamily: fonts.bold, fontSize: 15 },
  modalBackdrop: { flex: 1, padding: 24, alignItems: "center", justifyContent: "center", backgroundColor: "rgba(0,0,0,0.52)" }, pinModal: { width: "100%", maxWidth: 480, padding: 28, gap: 18, borderRadius: 20, backgroundColor: C.paper }, modalTitle: { color: C.ink, fontFamily: fonts.extraBold, fontSize: 28 },
});
