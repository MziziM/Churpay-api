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
export function GroupWorkspaceScreen({ navigation }) {
  const { palette, spacing } = useTheme();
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
        label={current ? "Back to groups" : "Back to Church Life"}
        variant="ghost"
        onPress={() => (current ? setCurrent(null) : navigation.goBack())}
      />
      <Text style={{ fontSize: 26, fontWeight: "700", color: palette.text }}>
        {current?.group.name || "Find your group"}
      </Text>
      {notice ? (
        <Text accessibilityLiveRegion="polite" style={{ color: palette.text }}>
          {notice}
        </Text>
      ) : null}
      {!current ? (
        <>
          <PrimaryButton label="Refresh groups" variant="ghost" disabled={busy} onPress={() => run(load)} />
          {groups.map((g) => (
            <View
              key={g.id}
              style={{ gap: spacing.sm, borderTopWidth: 1, borderColor: palette.border, paddingVertical: spacing.md }}
            >
              <Text style={{ color: palette.text, fontWeight: "700" }}>{g.name}</Text>
              <Text style={{ color: palette.muted }}>{g.description || ""}</Text>
              {g.joined || g.manages ? (
                <PrimaryButton label="Open group" disabled={busy} onPress={() => run(() => open(g.id))} />
              ) : null}
              {!g.joined && !g.manages ? (
                <PrimaryButton
                  label={g.request_status === "PENDING" ? "Join request pending" : "Ask to join"}
                  variant="ghost"
                  disabled={busy || g.request_status === "PENDING"}
                  onPress={() =>
                    run(async () => {
                      await joinGroupWorkspace(g.id, {});
                      await load();
                      setNotice("Your request is with the group leader.");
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
                label={current.group.discoverable ? "Hide from group discovery" : "Show in group discovery"}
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
                    label="Approve join request"
                    disabled={busy}
                    onPress={() =>
                      run(async () => {
                        await reviewGroupJoin(current.group.id, r.id, true);
                        await open(current.group.id);
                      })
                    }
                  />
                  <PrimaryButton
                    label="Decline join request"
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
              label="Leave group"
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
          <TextField label="Message to your group" value={message} onChangeText={setMessage} multiline />
          <TextField
            label="Resource link · optional HTTPS URL"
            value={resource}
            onChangeText={setResource}
            autoCapitalize="none"
          />
          <PrimaryButton
            label="Post to group"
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
              <Text style={{ color: palette.text, fontWeight: "700" }}>{p.author || "Former member"}</Text>
              <Text style={{ color: palette.text }}>{p.message}</Text>
              <Text style={{ color: palette.muted }}>{new Date(p.created_at).toLocaleString()}</Text>
              {p.resource_url ? (
                <PrimaryButton
                  label="Open shared resource"
                  variant="ghost"
                  onPress={() => Linking.openURL(p.resource_url)}
                />
              ) : null}
              {p.canDelete ? (
                <PrimaryButton
                  label="Remove message"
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
            label="Older messages"
            variant="ghost"
            disabled={busy || current.posts.length < 50}
            onPress={() => run(() => open(current.group.id, offset + 50))}
          />
          {offset > 0 ? (
            <PrimaryButton
              label="Latest messages"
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
