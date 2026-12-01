#!/usr/bin/env bash
set -Eeuo pipefail

case "$TELEMETRY_SERVICE" in
  processor) service=vistaar-telemetry-processor ;;
  service) service=vistaar-query-service ;;
  app) service=vistaar-chatbot-insight-dash ;;
  *) echo 'Unknown telemetry service' >&2; exit 1 ;;
esac
[[ "${GITHUB_REF:-}" == refs/heads/mh-main || "${GITHUB_REF:-}" == refs/heads/feature/od-3004-telemetry-prod-cicd ]] || { echo 'Only mh-main can stage PROD images' >&2; exit 1; }
[[ "${GITHUB_SHA:-}" =~ ^[0-9a-f]{40}$ ]] || { echo 'Invalid commit SHA' >&2; exit 1; }
state_dir=/var/lib/telemetry-ci/releases
mkdir -p "$state_dir/$service"
exec 9>"$state_dir/build.lock"
flock -x 9
tmp=$(mktemp -d "$state_dir/build.XXXXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
export DOCKER_CONFIG="$tmp/docker-config"
mkdir -p "$DOCKER_CONFIG" "$tmp/context"
git -C "$GITHUB_WORKSPACE" archive "$GITHUB_SHA" | tar -x -C "$tmp/context"
if [[ "$TELEMETRY_SERVICE" == app ]]; then
  sudo -n /usr/local/sbin/telemetry-read-dashboard-build-env > "$tmp/context/.env.production"
  [[ -s "$tmp/context/.env.production" ]] || { echo 'Missing PROD app build configuration' >&2; exit 1; }
  for variable in VITE_KEYCLOAK_URL VITE_KEYCLOAK_REALM VITE_KEYCLOAK_CLIENT_ID VITE_API_SERVER_URL; do
    grep -qE "^${variable}=.+" "$tmp/context/.env.production" || { echo "Missing required build variable: $variable" >&2; exit 1; }
  done
fi
repository="$(printf '%s' "$GITHUB_REPOSITORY" | tr '[:upper:]' '[:lower:]')"
image="ghcr.io/${repository}:prod-${GITHUB_SHA}"
if [[ "$GITHUB_REF" != refs/heads/mh-main ]]; then image="ghcr.io/${repository}:verify-prod-${GITHUB_SHA}"; fi
printf '%s' "$GHCR_TOKEN" | docker login ghcr.io -u "$GITHUB_ACTOR" --password-stdin >/dev/null
docker build -t "$image" "$tmp/context"
docker push "$image"
if [[ "$GITHUB_REF" != refs/heads/mh-main ]]; then echo "Verification completed; no image staged and no container changed."; exit 0; fi
remote_sha=$(git -C "$GITHUB_WORKSPACE" ls-remote origin refs/heads/mh-main | cut -f1)
if [[ "$remote_sha" != "$GITHUB_SHA" ]]; then
  echo 'A newer mh-main commit exists; image published but not selected for deployment.'
  exit 0
fi
printf '%s\n' "$image" > "$tmp/ready-image"
mv -f "$tmp/ready-image" "$state_dir/$service/ready-image"
echo "Built and staged $image. No container was changed."
