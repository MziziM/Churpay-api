// Resolve authority from the current account, never from a stale signed role.
export function isMemberSessionCurrent(payload, member) {
  if (!payload?.id || !member || String(payload.id) !== String(member.id) || member.deleted_at) return false;
  const revokedAt = member.sessions_revoked_at ? new Date(member.sessions_revoked_at).getTime() : 0;
  const issuedAt = Number(payload.sessionIssuedAtMs || Number(payload.iat || 0) * 1000);
  return !revokedAt || (Number.isFinite(issuedAt) && issuedAt > revokedAt);
}

export function currentMemberAuthority(payload, member, capabilities) {
  const churchId = member.church_id || member.organization_id || null;
  const organizationId = member.organization_id || member.church_id || null;
  return {
    ...payload,
    role: String(member.role || "member").toLowerCase(),
    church_id: churchId,
    churchId,
    organization_id: organizationId,
    organizationId,
    accountType: member.account_type || null,
    deviceMode: member.device_mode || null,
    capabilities,
  };
}
