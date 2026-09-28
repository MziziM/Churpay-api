import React, { useCallback, useEffect, useState } from "react";
import { Text, View, Linking } from "react-native";
import { Screen } from "../components/ui/Screen";
import { TextField } from "../components/ui/TextField";
import { PrimaryButton } from "../components/ui/PrimaryButton";
import { useTheme } from "../components/ui/theme";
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
export function GroupWorkspaceScreen({ navigation }) {
  const { palette, spacing } = useTheme();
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
  return (
    <Screen>
      <PrimaryButton
        label={current ? t("Back to groups") : t("Back to Church Life")}
        variant="ghost"
        onPress={() => (current ? setCurrent(null) : navigation.goBack())}
      />
      <Text style={{ fontSize: 26, fontWeight: "700", color: palette.text }}>
        {current?.group.name || t("Find your group")}
      </Text>
      {notice ? (
        <Text accessibilityLiveRegion="polite" style={{ color: palette.text }}>
          {notice}
        </Text>
      ) : null}
      {!current ? (
        <>
          <PrimaryButton label={t("Refresh groups")} variant="ghost" disabled={busy} onPress={() => run(load)} />
          {groups.map((g) => (
            <View
              key={g.id}
              style={{ gap: spacing.sm, borderTopWidth: 1, borderColor: palette.border, paddingVertical: spacing.md }}
            >
              <Text style={{ color: palette.text, fontWeight: "700" }}>{g.name}</Text>
              <Text style={{ color: palette.muted }}>{g.description || ""}</Text>
              {g.joined || g.manages ? (
                <PrimaryButton label={t("Open group")} disabled={busy} onPress={() => run(() => open(g.id))} />
              ) : null}
              {!g.joined && !g.manages ? (
                <PrimaryButton
                  label={g.request_status === "PENDING" ? t("Join request pending") : t("Ask to join")}
                  variant="ghost"
                  disabled={busy || g.request_status === "PENDING"}
                  onPress={() =>
                    run(async () => {
                      await joinGroupWorkspace(g.id, {});
                      await load();
                      setNotice(t("Your request is with the group leader."));
                    })
                  }
                />
              ) : null}
            </View>
          ))}
        </>
      ) : (
        <>
          <Text style={{ color: palette.muted }}>{current.group.description}</Text>
          {current.group.manages ? (
            <>
              <PrimaryButton
                label={current.group.discoverable ? t("Hide from group discovery") : t("Show in group discovery")}
                variant="ghost"
                disabled={busy}
                onPress={() =>
                  run(async () => {
                    await setGroupDiscovery(current.group.id, {
                      version: current.group.version,
                      discoverable: !current.group.discoverable,
                    });
                    await open(current.group.id);
                  })
                }
              />
              {current.requests.map((r) => (
                <View key={r.id} style={{ gap: spacing.sm }}>
                  <Text style={{ color: palette.text }}>
                    {r.full_name} wants to join. {r.message}
                  </Text>
                  <PrimaryButton
                    label={t("Approve join request")}
                    disabled={busy}
                    onPress={() =>
                      run(async () => {
                        await reviewGroupJoin(current.group.id, r.id, true);
                        await open(current.group.id);
                      })
                    }
                  />
                  <PrimaryButton
                    label={t("Decline join request")}
                    variant="ghost"
                    disabled={busy}
                    onPress={() =>
                      run(async () => {
                        await reviewGroupJoin(current.group.id, r.id, false);
                        await open(current.group.id);
                      })
                    }
                  />
                </View>
              ))}
            </>
          ) : (
            <PrimaryButton
              label={t("Leave group")}
              variant="ghost"
              disabled={busy}
              onPress={() =>
                run(async () => {
                  await leaveGroupWorkspace(current.group.id);
                  setCurrent(null);
                  await load();
                })
              }
            />
          )}
          <TextField label={t("Message to your group")} value={message} onChangeText={setMessage} multiline />
          <TextField
            label={t("Resource link · optional HTTPS URL")}
            value={resource}
            onChangeText={setResource}
            autoCapitalize="none"
          />
          <PrimaryButton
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
            <View
              key={p.id}
              style={{ gap: spacing.sm, borderTopWidth: 1, borderColor: palette.border, paddingVertical: spacing.md }}
            >
              <Text style={{ color: palette.text, fontWeight: "700" }}>{p.author || t("Former member")}</Text>
              <Text style={{ color: palette.text }}>{p.message}</Text>
              <Text style={{ color: palette.muted }}>{new Date(p.created_at).toLocaleString()}</Text>
              {p.resource_url ? (
                <PrimaryButton
                  label={t("Open shared resource")}
                  variant="ghost"
                  onPress={() => Linking.openURL(p.resource_url)}
                />
              ) : null}
              {p.canDelete ? (
                <PrimaryButton
                  label={t("Remove message")}
                  variant="ghost"
                  disabled={busy}
                  onPress={() =>
                    run(async () => {
                      await removeGroupMessage(current.group.id, p.id);
                      await open(current.group.id, offset);
                    })
                  }
                />
              ) : null}
            </View>
          ))}
          <PrimaryButton
            label={t("Older messages")}
            variant="ghost"
            disabled={busy || current.posts.length < 50}
            onPress={() => run(() => open(current.group.id, offset + 50))}
          />
          {offset > 0 ? (
            <PrimaryButton
              label={t("Latest messages")}
              variant="ghost"
              disabled={busy}
              onPress={() => run(() => open(current.group.id))}
            />
          ) : null}
        </>
      )}
    </Screen>
  );
}
