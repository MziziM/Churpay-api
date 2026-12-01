// How long the API waits for a far-away server to pick up before it tries that server's next address.
//
// Node gives each address 250 ms. Huawei's push servers take about 550 ms to connect from Johannesburg, so every push
// to a Huawei phone failed with "fetch failed" (ETIMEDOUT) although the servers were up (found 2026-12-01: one
// notification retried four times; curl from the same server got through in half a second). Two seconds per address
// is enough for a server on another continent and still short when an address really is dead.
//
// This is a setting for the whole process, so it is set once, here, and never lowered.
import net from "node:net";

export const CONNECT_ATTEMPT_MS = 2000;

export function allowSlowConnections() {
  try {
    if (net.getDefaultAutoSelectFamilyAttemptTimeout() < CONNECT_ATTEMPT_MS) net.setDefaultAutoSelectFamilyAttemptTimeout(CONNECT_ATTEMPT_MS);
  } catch (_err) {
    // an older Node without this setting keeps its own behaviour
  }
  return net.getDefaultAutoSelectFamilyAttemptTimeout?.() ?? null;
}

allowSlowConnections();
