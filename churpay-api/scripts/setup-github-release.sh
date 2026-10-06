#!/usr/bin/env bash
# One-time setup so production can be released from GitHub (Actions > "Release to production") without this Mac.
# Run it on the founder's Mac, where the server logins already work:
#   bash churpay-api/scripts/setup-github-release.sh
# It makes a key used only by GitHub, lets that key log in to the main server and the standby, and stores the key,
# the server addresses and their fingerprints as GitHub secrets. The key never leaves this Mac except into GitHub.
# Run it again after the servers swap roles (deploy/standby/RUNBOOK.md) so GitHub follows the new addresses.
# To take GitHub's access away: delete the "churpay-github-release" line from ~/.ssh/authorized_keys on both servers.
set -euo pipefail

REPO="${REPO:-MziziM/Churpay-api}"
KEY="${HOME}/.ssh/churpay_github_release"
HOSTS=(churpay-jnb churpay-jnb-standby)

command -v gh >/dev/null || { echo "Install the GitHub CLI first: brew install gh" >&2; exit 1; }
gh auth status >/dev/null 2>&1 || { echo "Sign in to GitHub first: gh auth login" >&2; exit 1; }

if [[ ! -f "${KEY}" ]]; then
  ssh-keygen -t ed25519 -N "" -C "churpay-github-release" -f "${KEY}" >/dev/null
  echo "made a new key for GitHub: ${KEY}"
fi
PUB="$(cat "${KEY}.pub")"

CONFIG=""
KNOWN=""
for host in "${HOSTS[@]}"; do
  addr="$(ssh -G "${host}" | awk '/^hostname /{print $2}')"
  user="$(ssh -G "${host}" | awk '/^user /{print $2}')"
  echo "${host}: ${user}@${addr}"
  # let the GitHub key log in (once)
  ssh -o BatchMode=yes "${host}" "mkdir -p ~/.ssh && chmod 700 ~/.ssh && touch ~/.ssh/authorized_keys && chmod 600 ~/.ssh/authorized_keys && (grep -qF '${PUB}' ~/.ssh/authorized_keys || echo '${PUB}' >> ~/.ssh/authorized_keys)"
  # prove the new key works before GitHub depends on it
  ssh -o BatchMode=yes -o IdentitiesOnly=yes -i "${KEY}" "${user}@${addr}" true
  CONFIG+="Host ${host}"$'\n'"  HostName ${addr}"$'\n'"  User ${user}"$'\n'"  IdentityFile ~/.ssh/churpay_deploy"$'\n'"  IdentitiesOnly yes"$'\n'"  StrictHostKeyChecking yes"$'\n\n'
  KNOWN+="$(ssh-keyscan -t ed25519,ecdsa,rsa "${addr}" 2>/dev/null)"$'\n'
done

gh secret set DEPLOY_SSH_KEY --repo "${REPO}" < "${KEY}"
printf '%s' "${CONFIG}" | gh secret set DEPLOY_SSH_CONFIG --repo "${REPO}"
printf '%s' "${KNOWN}" | gh secret set DEPLOY_KNOWN_HOSTS --repo "${REPO}"
echo "GitHub can now release to production."

if ! gh secret list --repo "${REPO}" | grep -q '^EXPO_TOKEN'; then
  echo ""
  echo "For app updates from GitHub, make a token at expo.dev > Account settings > Access tokens, then run:"
  echo "  gh secret set EXPO_TOKEN --repo ${REPO}"
  echo "and paste the token when it asks."
fi
