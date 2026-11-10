import React, { useCallback, useEffect, useState } from "react";
import { Text, View, Linking } from "react-native";
import { Screen } from "../components/ui/Screen";
import { useTheme } from "../components/ui/theme";
import { ui } from "../components/ui/scale";
import { Ttl, Circ, TxRow, SmallButton, WideButton, AltRow, Field, Avatar } from "../components/ui/sunset";
import {
  listGroupWorkspaces,
  getGroupWorkspace,
  joinGroupWorkspace,
  leaveGroupWorkspace,
  postGroupMessage,
  removeGroupMessage,
  reviewGroupJoin,
  setGroupDiscovery,
} from "../api";
// tr() reads the language in use; every component here calls useI18n() so it redraws when the language changes.
import { tr as t, useI18n } from "../lib/i18n";

// Current look (founder 2026-11-10 "fix all" after the old-screens audit): Ttl header with the round back button,
// group rows with their own pill, the message form as field cards, posts as cards. Same words and behaviour as before.
export function GroupWorkspaceScreen({ navigation }) {
  const { palette, fonts } = useTheme();
  useI18n();
  const [groups, setGroups] = useState([]),
    [current, setCurrent] = useState(null),
    [message, setMessage] = useState(""),
    [resource, setResource] = useState(""),
    [notice, setNotice] = useState(""),
    [busy, setBusy] = useState(false),
    [offset, setOffset] = useState(0);
  const load = useCallback(async () => setGroups((await listGroupWorkspaces()).groups || []), []);
  useEffect(() => {
    load().catch((e) => setNotice(e.message));
  }, [load]);
  const run = async (fn) => {
    if (busy) return;
    setBusy(true);
    setNotice("");
    try {
      await fn();
    } catch (e) {
      setNotice(e.message);
    } finally {
      setBusy(false);
    }
  };
  const open = async (id, nextOffset = 0) => {
    setCurrent(await getGroupWorkspace(id, nextOffset));
    setOffset(nextOffset);
  };
  const goBack = () => (current ? setCurrent(null) : navigation.goBack());
  const body = { color: palette.text, fontFamily: fonts.body, fontSize: ui(13), lineHeight: ui(19) };
  const muted = { color: palette.muted, fontFamily: fonts.body, fontSize: ui(12), lineHeight: ui(17) };
  const card = { backgroundColor: palette.card, borderRadius: ui(18), paddingVertical: ui(12), paddingHorizontal: ui(14), gap: ui(8) };
  return (
    <Screen horizontalPadding={16} verticalPadding={12} sectionGap={12} backgroundColor={palette.background}>
      <Ttl
        title={current?.group.name || t("Find your group")}
        left={<Circ icon="chevron-back" label={current ? t("Back to groups") : t("Back to Church Life")} onPress={goBack} />}
        right={!current ? <Circ icon="refresh" label={t("Refresh groups")} onPress={() => run(load)} /> : null}
      />
      {notice ? (
        <Text accessibilityLiveRegion="polite" style={[muted, { textAlign: "center" }]}>
          {notice}
        </Text>
      ) : null}
      {!current ? (
        groups.map((g) => (
          <TxRow
            key={g.id}
            icon="ob-people"
            title={g.name}
            meta={g.description || ""}
            trailing={
              g.joined || g.manages ? (
                <SmallButton label={t("Open group")} disabled={busy} onPress={() => run(() => open(g.id))} />
              ) : (
                <SmallButton
                  tone="ghost"
                  label={g.request_status === "PENDING" ? t("Join request pending") : t("Ask to join")}
                  disabled={busy || g.request_status === "PENDING"}
                  onPress={() =>
                    run(async () => {
                      await joinGroupWorkspace(g.id, {});
                      await load();
                      setNotice(t("Your request is with the group leader."));
                    })
                  }
                />
              )
            }
          />
        ))
      ) : (
        <>
          {current.group.description ? <Text style={[muted, { textAlign: "center" }]}>{current.group.description}</Text> : null}
          {current.group.manages ? (
            <>
              <AltRow
                actions={[
                  {
                    label: current.group.discoverable ? t("Hide from group discovery") : t("Show in group discovery"),
                    onPress: () =>
                      busy
                        ? null
                        : run(async () => {
                            await setGroupDiscovery(current.group.id, {
                              version: current.group.version,
                              discoverable: !current.group.discoverable,
                            });
                            await open(current.group.id);
                          }),
                  },
                ]}
              />
              {current.requests.map((r) => (
                <View key={r.id} style={[card, { flexDirection: "row", alignItems: "center", gap: ui(10) }]}>
                  <Avatar name={r.full_name} />
                  <Text style={[body, { flex: 1 }]}>
                    {r.full_name} wants to join. {r.message}
                  </Text>
                  <View style={{ gap: ui(6) }}>
                    <SmallButton
                      label={t("Approve join request")}
                      disabled={busy}
                      onPress={() =>
                        run(async () => {
                          await reviewGroupJoin(current.group.id, r.id, true);
                          await open(current.group.id);
                        })
                      }
                    />
                    <SmallButton
                      tone="ghost"
                      label={t("Decline join request")}
                      disabled={busy}
                      onPress={() =>
                        run(async () => {
                          await reviewGroupJoin(current.group.id, r.id, false);
                          await open(current.group.id);
                        })
                      }
                    />
                  </View>
                </View>
              ))}
            </>
          ) : null}
          <Field label={t("Message to your group")} value={message} onChangeText={setMessage} multiline minHeight={72} />
          <Field label={t("Resource link · optional HTTPS URL")} value={resource} onChangeText={setResource} autoCapitalize="none" />
          <WideButton
            icon="send"
            label={t("Post to group")}
            disabled={busy || !message.trim()}
            onPress={() =>
              run(async () => {
                await postGroupMessage(current.group.id, { message, resourceUrl: resource || undefined });
                setMessage("");
                setResource("");
                await open(current.group.id);
              })
            }
          />
          {current.posts.map((p) => (
            <View key={p.id} style={card}>
              <View style={{ flexDirection: "row", alignItems: "center", gap: ui(10) }}>
                <Avatar name={p.author || ""} size={ui(32)} />
                <View style={{ flex: 1, minWidth: ui(0) }}>
                  <Text numberOfLines={1} style={{ color: palette.text, fontFamily: fonts.bodyMedium, fontSize: ui(12.5) }}>{p.author || t("Former member")}</Text>
                  <Text numberOfLines={1} style={{ color: palette.faint, fontFamily: fonts.body, fontSize: ui(12) }}>{new Date(p.created_at).toLocaleString("en-ZA", { day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit" })}</Text>
                </View>
              </View>
              <Text style={body}>{p.message}</Text>
              {p.resource_url || p.canDelete ? (
                <AltRow
                  style={{ justifyContent: "flex-start" }}
                  actions={[
                    p.resource_url ? { label: t("Open shared resource"), onPress: () => Linking.openURL(p.resource_url) } : null,
                    p.canDelete
                      ? {
                          label: t("Remove message"),
                          danger: true,
                          onPress: () =>
                            busy
                              ? null
                              : run(async () => {
                                  await removeGroupMessage(current.group.id, p.id);
                                  await open(current.group.id, offset);
                                }),
                        }
                      : null,
                  ]}
                />
              ) : null}
            </View>
          ))}
          <AltRow
            actions={[
              current.posts.length >= 50 ? { label: t("Older messages"), onPress: () => (busy ? null : run(() => open(current.group.id, offset + 50))) } : null,
              offset > 0 ? { label: t("Latest messages"), onPress: () => (busy ? null : run(() => open(current.group.id))) } : null,
              !current.group.manages
                ? {
                    label: t("Leave group"),
                    danger: true,
                    onPress: () =>
                      busy
                        ? null
                        : run(async () => {
                            await leaveGroupWorkspace(current.group.id);
                            setCurrent(null);
                            await load();
                          }),
                  }
                : null,
            ]}
          />
        </>
      )}
    </Screen>
  );
}
