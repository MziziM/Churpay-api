import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Alert, Pressable, RefreshControl, Text, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, StatusWord, SectionLabel as Mon, EmptyState, Field, SmallButton, WideButton, Illo } from "../components/ui/sunset";
import { getMyTestimonies, submitTestimony, withdrawTestimony, testimonyAudioUrl, sessionAuthHeaders } from "../api";
import { tr as t, useI18n } from "../lib/i18n";

// Voice testimonies (founder 2026-10-10): recording needs the phone's microphone module (expo-audio), which only an app
// build from 1.0.8 carries. Loaded on demand so an older build simply does not show the Record button.
let audioModules = null;
function loadAudio() {
  if (audioModules !== null) return audioModules;
  audioModules = false;
  try {
    // Ask the native side first (requireOptionalNativeModule returns null when the module is not in this build) and
    // only then evaluate expo-audio's JavaScript: on a build without it, touching the module throws at use, not at
    // require (crash reported 2026-10-10 on the 1.0.7 build: "Cannot find native module 'ExpoAudio'").
    const core = require("expo-modules-core");
    const probe = typeof core?.requireOptionalNativeModule === "function" ? core.requireOptionalNativeModule("ExpoAudio") : null;
    if (!probe) return audioModules;
    const ExpoAudio = require("expo-audio");
    const FileSystem = require("expo-file-system/legacy");
    const ready = !!(ExpoAudio && ExpoAudio.AudioModule && ExpoAudio.AudioModule.AudioRecorder && ExpoAudio.RecordingPresets && typeof ExpoAudio.createAudioPlayer === "function" && FileSystem && typeof FileSystem.readAsStringAsync === "function");
    audioModules = ready ? { ExpoAudio, FileSystem } : false;
  } catch (_err) {
    audioModules = false;
  }
  return audioModules;
}
const MAX_SECONDS = 300;
const mmss = (secs) => `${Math.floor((secs || 0) / 60)}:${String(Math.floor((secs || 0) % 60)).padStart(2, "0")}`;

// Church Life › Testimonies (founder 2026-09-29): tell the church what God has done and, if you would like to share it
// in a service, choose a date — a service that already has a testimony shows as taken, so you pick another. The church
// approves or declines; the answer comes back here and as a notification.
const dayWord = (iso) => {
  const d = new Date(`${String(iso || "").slice(0, 10)}T12:00:00`);
  return Number.isFinite(d.getTime()) ? d.toLocaleDateString("en-ZA", { weekday: "short", day: "numeric", month: "short" }).replace(/,/g, "") : "";
};
const timeWord = (v) => {
  const d = v ? new Date(v) : null;
  return d && Number.isFinite(d.getTime()) ? `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}` : "";
};

export function TestimoniesScreen({ navigation }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const [data, setData] = useState(null);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [refreshing, setRefreshing] = useState(false);
  const [busy, setBusy] = useState(false);
  const [title, setTitle] = useState("");
  const [story, setStory] = useState("");
  const share = true; // every testimony asks for a service (founder 2026-09-29)
  const [serviceId, setServiceId] = useState("");
  // the voice recording: idle → recording (seconds counting) → recorded (play it back, re-record, or send)
  const audio = loadAudio();
  const recorderRef = useRef(null);
  const playerRef = useRef(null);
  const tickRef = useRef(null);
  const [recState, setRecState] = useState("idle"); // idle | recording | recorded
  const [recSeconds, setRecSeconds] = useState(0);
  const [recUri, setRecUri] = useState("");
  const [playing, setPlaying] = useState("");
  useEffect(() => () => { // leaving the screen stops a recording or a playback
    if (tickRef.current) clearInterval(tickRef.current);
    try { recorderRef.current?.stop?.(); } catch (_e) {}
    try { playerRef.current?.remove?.(); } catch (_e) {}
  }, []);
  const startRecording = async () => {
    if (!audio) return;
    try {
      setError("");
      const { ExpoAudio } = audio;
      const perm = await ExpoAudio.requestRecordingPermissionsAsync();
      if (!perm?.granted) { setError(t("Allow the microphone in your phone's settings to record.")); return; }
      await ExpoAudio.setAudioModeAsync({ allowsRecording: true, playsInSilentMode: true });
      // the preset must go to prepareToRecordAsync (that is where expo-audio applies it); given only to the constructor,
      // Android recorded 3GP/AMR at 8 kHz, which no browser plays (founder 2026-10-10: "can't play testimony on admin portal")
      const rec = new ExpoAudio.AudioModule.AudioRecorder(ExpoAudio.RecordingPresets.HIGH_QUALITY);
      await rec.prepareToRecordAsync(ExpoAudio.RecordingPresets.HIGH_QUALITY);
      rec.record();
      recorderRef.current = rec;
      setRecUri(""); setRecSeconds(0); setRecState("recording");
      const startedAt = Date.now();
      tickRef.current = setInterval(() => {
        const secs = Math.floor((Date.now() - startedAt) / 1000);
        setRecSeconds(secs);
        if (secs >= MAX_SECONDS) stopRecording();
      }, 500);
    } catch (err) {
      setRecState("idle");
      setError(err?.message || t("Could not start recording."));
    }
  };
  const stopRecording = async () => {
    if (tickRef.current) { clearInterval(tickRef.current); tickRef.current = null; }
    const rec = recorderRef.current; if (!rec) { setRecState("idle"); return; }
    try {
      await rec.stop();
      const uri = rec.uri || "";
      recorderRef.current = null;
      try { await audio.ExpoAudio.setAudioModeAsync({ allowsRecording: false, playsInSilentMode: true }); } catch (_e) {}
      if (!uri) { setRecState("idle"); setError(t("Nothing was recorded. Try again.")); return; }
      setRecUri(uri); setRecState("recorded");
    } catch (err) {
      setRecState("idle"); setError(err?.message || t("Could not stop the recording."));
    }
  };
  const discardRecording = () => { try { playerRef.current?.remove?.(); } catch (_e) {} playerRef.current = null; setPlaying(""); setRecUri(""); setRecSeconds(0); setRecState("idle"); };
  const playUri = async (key, uri) => {
    if (!audio) return;
    try {
      if (playing === key) { try { playerRef.current?.pause?.(); } catch (_e) {} setPlaying(""); return; }
      try { playerRef.current?.remove?.(); } catch (_e) {}
      const player = audio.ExpoAudio.createAudioPlayer(uri);
      playerRef.current = player;
      player.addListener?.("playbackStatusUpdate", (st) => { if (st?.didJustFinish) setPlaying(""); });
      player.play();
      setPlaying(key);
    } catch (err) {
      setPlaying(""); setError(err?.message || t("Could not play it."));
    }
  };
  const downloads = useRef({});
  const playMine = async (x) => {
    if (!audio) return;
    if (playing === x.id) { playUri(x.id, downloads.current[x.id]); return; }
    try {
      if (!downloads.current[x.id]) {
        const { FileSystem } = audio;
        const target = `${FileSystem.cacheDirectory}testimony-${x.id}.m4a`;
        const res = await FileSystem.downloadAsync(testimonyAudioUrl(x.id), target, { headers: sessionAuthHeaders() });
        if (!res || (res.status && res.status >= 400)) throw new Error(t("Could not load the recording."));
        downloads.current[x.id] = res.uri || target;
      }
      await playUri(x.id, downloads.current[x.id]);
    } catch (err) {
      setError(err?.message || t("Could not load the recording."));
    }
  };

  const load = useCallback(async () => {
    try {
      setError("");
      setData(await getMyTestimonies());
    } catch (err) {
      setData((prev) => prev || { testimonies: [], services: [] });
      setError(err?.message || t("Could not load testimonies."));
    }
  }, []);
  useEffect(() => { load(); }, [load]);
  const onRefresh = useCallback(async () => { setRefreshing(true); await load(); setRefreshing(false); }, [load]);

  const services = useMemo(() => (Array.isArray(data?.services) ? data.services : []), [data]);
  const mine = Array.isArray(data?.testimonies) ? data.testimonies : [];

  const send = async () => {
    setError(""); setNotice("");
    if (!title.trim()) { setError(t("Give your testimony a short title.")); return; }
    // any length: "The Lord is so good" is a testimony (founder 2026-09-29, a 20-character minimum blocked it)
    if (!story.trim() && recState !== "recorded") { setError(t("Tell the church what happened, or record it.")); return; }
    if (recState === "recording") { setError(t("Stop the recording first.")); return; }
    if (share && !serviceId) { setError(t("Choose the service where you would like to share it.")); return; }
    setBusy(true);
    try {
      let audioBody = null;
      if (recState === "recorded" && recUri && audio) {
        const base64 = await audio.FileSystem.readAsStringAsync(recUri, { encoding: "base64" });
        const mime = /\.(m4a|mp4|aac)$/i.test(recUri) ? "audio/mp4" : /\.3gp$/i.test(recUri) ? "audio/3gpp" : /\.webm$/i.test(recUri) ? "audio/webm" : /\.caf$/i.test(recUri) ? "audio/x-caf" : /\.wav$/i.test(recUri) ? "audio/wav" : "audio/mp4";
        audioBody = { base64, mime, seconds: recSeconds };
      }
      await submitTestimony({ title: title.trim(), story: story.trim(), serviceId: share ? serviceId : null, audio: audioBody });
      setTitle(""); setStory(""); setServiceId(""); discardRecording();
      setNotice(t("Sent. The church will let you know."));
      await load();
    } catch (err) {
      setError(err?.message || t("Could not send your testimony."));
      await load();
    } finally {
      setBusy(false);
    }
  };
  const withdraw = async (id) => {
    setBusy(true);
    try { await withdrawTestimony(id); await load(); } catch (err) { setError(err?.message || t("Could not withdraw it.")); } finally { setBusy(false); }
  };

  const statusOf = (x) =>
    x.status === "APPROVED" ? { kind: "ok", word: t("Approved") }
    : x.status === "DECLINED" ? { kind: "late", word: t("Declined") }
    : { kind: "wait", word: t("Waiting for the church") };
  const card = { backgroundColor: palette.card, borderRadius: ui(18), padding: ui(12), gap: ui(10) };
  const chip = (on) => ({ paddingVertical: ui(7), paddingHorizontal: ui(12), borderRadius: 999, backgroundColor: on ? palette.action : palette.background });

  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background}
      refreshControl={<RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor={palette.primary} />}>
      <Ttl title={t("Testimonies")} left={<Circ icon="chevron-back" label={t("Back")} onPress={() => navigation.goBack()} />} />

      <View style={card}>
        <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
          <Illo id="ob-mic" width={ui(44)} />
          <Text style={{ flex: 1, color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{t("Tell your church what God has done, and choose the service where you would like to share it.")}</Text>
        </View>
        <Field label={t("Title")} value={title} onChangeText={setTitle} placeholder={t("Healed after surgery")} />
        <Field label={t("What happened")} value={story} onChangeText={setStory} placeholder={recState === "recorded" ? t("Optional: a few written words to go with your recording") : t("Tell it in your own words")} multiline minHeight={ui(110)} />
        {audio ? (
          <View style={{ gap: ui(6) }}>
            <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Or say it: record your testimony in your own voice (up to five minutes).")}</Text>
            <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10), padding: ui(10), borderRadius: ui(14), backgroundColor: palette.background }}>
              <Pressable accessibilityRole="button" disabled={busy} onPress={recState === "recording" ? stopRecording : recState === "recorded" ? () => playUri("new", recUri) : startRecording}
                style={({ pressed }) => ({ width: ui(44), height: ui(44), borderRadius: 999, alignItems: "center", justifyContent: "center", backgroundColor: recState === "recording" ? (palette.danger || "#B42318") : palette.action, opacity: pressed ? 0.8 : 1 })}>
                <Ionicons name={recState === "recording" ? "stop" : recState === "recorded" ? (playing === "new" ? "pause" : "play") : "mic"} size={ui(20)} color="#fff" />
              </Pressable>
              <View style={{ flex: 1, minWidth: 0 }}>
                <Text style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>
                  {recState === "recording" ? t("Recording…") + " " + mmss(recSeconds) : recState === "recorded" ? t("Your recording") + " · " + mmss(recSeconds) : t("Record your testimony")}
                </Text>
                <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>
                  {recState === "recording" ? t("Tap the square when you are done.") : recState === "recorded" ? t("Tap play to listen. Send it with the button below.") : t("Tap the microphone and speak.")}
                </Text>
              </View>
              {recState === "recorded" ? <SmallButton label={t("Record again")} tone="ghost" onPress={discardRecording} disabled={busy} /> : null}
            </View>
          </View>
        ) : null}
        {true ? (
          <View style={{ gap: ui(6) }}>
            <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>{t("Choose a date. A service that already has a testimony is taken; pick another one.")}</Text>
            {services.length ? services.map((s) => {
              const on = serviceId === s.id;
              return (
                <Pressable key={s.id} accessibilityRole="radio" accessibilityState={{ checked: on, disabled: !!s.taken }} disabled={!!s.taken}
                  onPress={() => setServiceId(on ? "" : s.id)}
                  style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: ui(10), padding: ui(10), borderRadius: ui(14), backgroundColor: palette.background, opacity: s.taken ? 0.5 : pressed ? 0.8 : 1, borderWidth: on ? 2 : 0, borderColor: palette.primary })}>
                  <View style={{ flex: 1, minWidth: 0 }}>
                    <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13) }}>{[dayWord(s.serviceDate), timeWord(s.startsAt)].filter(Boolean).join(" · ")}</Text>
                    <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(11.5) }}>{s.serviceName || t("Service")}</Text>
                  </View>
                  {s.taken ? <StatusWord kind="off" size={ui(11.5)}>{t("Taken")}</StatusWord> : on ? <Ionicons name="checkmark-circle" size={ui(20)} color={palette.primary} /> : <StatusWord kind="ok" size={ui(11.5)}>{t("Free")}</StatusWord>}
                </Pressable>
              );
            }) : <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{t("No services on the calendar yet. Come back when the church has added its services.")}</Text>}
          </View>
        ) : null}
        {error ? <Text style={{ color: palette.danger || palette.text, fontFamily: fonts.body, fontSize: ui(12.5) }}>{error}</Text> : null}
        {notice ? <Text style={{ color: palette.primary, fontFamily: fonts.bodyMedium, fontSize: ui(12.5) }}>{notice}</Text> : null}
        <WideButton label={busy ? t("Sending…") : t("Send to the church")} icon="send-outline" onPress={send} disabled={busy || !services.length} />
      </View>

      <Mon>{t("Yours")}</Mon>
      {data === null ? (
        <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{t("Loading…")}</Text>
      ) : mine.length ? mine.map((x) => {
        const st = statusOf(x);
        return (
          <View key={x.id} style={[card, { gap: ui(6) }]}>
            <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
              <View style={{ flex: 1, minWidth: 0 }}>
                <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(13.5) }}>{x.title}</Text>
                <Text numberOfLines={1} style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12) }}>
                  {x.serviceDate ? [dayWord(x.serviceDate), x.serviceName].filter(Boolean).join(" · ") : t("Not in a service")}
                </Text>
              </View>
              <StatusWord kind={st.kind} size={ui(11.5)}>{st.word}</StatusWord>
            </View>
            {x.hasAudio ? (
              <Pressable accessibilityRole="button" disabled={!audio} onPress={() => playMine(x)} style={({ pressed }) => ({ flexDirection: "row", alignItems: "center", gap: ui(8), opacity: pressed ? 0.8 : 1 })}>
                <Ionicons name={playing === x.id ? "pause-circle" : "play-circle"} size={ui(22)} color={palette.primary} />
                <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{t("Voice testimony") + (x.audioSeconds ? " · " + mmss(x.audioSeconds) : "")}</Text>
              </Pressable>
            ) : null}
            {x.status === "DECLINED" && x.declineReason ? <Text style={{ color: palette.muted, fontFamily: fonts.body, fontSize: ui(12.5) }}>{`“${x.declineReason}”`}</Text> : null}
            {x.status === "PENDING" ? <View style={{ flexDirection: "row" }}><SmallButton label={t("Withdraw")} tone="ghost" onPress={() => withdraw(x.id)} disabled={busy} /></View> : null}
          </View>
        );
      }) : (
        <EmptyState icon="ob-mic" title={t("No testimonies yet")} text={t("What you send appears here with the church's answer.")} />
      )}
    </Screen>
  );
}
