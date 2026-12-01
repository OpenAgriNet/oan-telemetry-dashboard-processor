#!/usr/bin/env bash
set -Eeuo pipefail

# The runner executes this only for a push to mh-dev. All services share the
# same Compose project, so serialize builds and deployments across repositories.
case "$TELEMETRY_SERVICE" in
  processor) service=vistaar-telemetry-processor; port=3333; path=/health ;;
  service) service=vistaar-query-service; port=3332; path=/health ;;
  app) service=vistaar-chatbot-insight-dash; port=8882; path=/ ;;
  *) echo 'Unknown telemetry service' >&2; exit 1 ;;
esac
[[ "${GITHUB_REF:-}" == refs/heads/mh-dev ]] || { echo 'Only mh-dev may deploy' >&2; exit 1; }
[[ "${GITHUB_SHA:-}" =~ ^[0-9a-f]{40}$ ]] || { echo 'Invalid commit SHA' >&2; exit 1; }

compose_dir=/home/rajan/Devops/deploy-dashboard
state_dir="$HOME/.telemetry-cicd"
mkdir -p "$state_dir"
exec 9>"$state_dir/deploy.lock"
flock -x 9

compose=(docker compose --project-directory "$compose_dir" -f "$compose_dir/docker-compose.yml")
state="$state_dir/$service.yml"
container="deploy-dashboard-$service-1"
check() { curl --fail --silent --show-error --max-time 5 "http://127.0.0.1:$port$path" >/dev/null; }
[[ "$(docker inspect -f '{{.State.Running}}' "$container")" == true ]] || { echo 'Existing container is not running' >&2; exit 1; }
check || { echo 'Existing health check failed; deployment skipped' >&2; exit 1; }

old_image="$(docker inspect -f '{{.Image}}' "$container")"
docker image inspect "$old_image" >/dev/null
rollback_tag="telemetry-rollback/$service:${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
docker image tag "$old_image" "$rollback_tag"

repository="$(printf '%s' "$GITHUB_REPOSITORY" | tr '[:upper:]' '[:lower:]')"
image="ghcr.io/${repository}:dev-${GITHUB_SHA}"
tmp="$(mktemp -d "$state_dir/run.XXXXXXXX")"
export DOCKER_CONFIG="$tmp/docker-config"
mkdir -p "$DOCKER_CONFIG"
cleanup() { rm -rf -- "$tmp"; }
trap cleanup EXIT

# Never copy server .env files into the image. Build and publish before stopping
# anything. The token is piped to Docker and isolated in a temporary config.
printf '%s' "$GHCR_TOKEN" | docker login ghcr.io -u "$GITHUB_ACTOR" --password-stdin >/dev/null
docker build --tag "$image" "$GITHUB_WORKSPACE"
docker push "$image"

cat >"$tmp/new.yml" <<EOF
services:
  $service:
    image: $image
EOF
if [[ "$TELEMETRY_SERVICE" == processor ]]; then
  # The original source bind mount masks the image. Keep the log directory,
  # while loading application code from the image.
  cat >>"$tmp/new.yml" <<'EOF'
    volumes: !override
      - /home/rajan/Devops/telemetry-processor-service/logs:/usr/src/app/logs
EOF
fi

rollback_compose=("${compose[@]}")
[[ ! -f "$state" ]] || rollback_compose+=(-f "$state")
cat >"$tmp/rollback.yml" <<EOF
services:
  $service:
    image: $rollback_tag
EOF
rollback_compose+=(-f "$tmp/rollback.yml")

recover() {
  echo 'Deployment failed; attempting to restore the previous image and configuration.' >&2
  if "${rollback_compose[@]}" up -d --no-deps --no-build "$service"; then
    for _ in {1..30}; do
      if check; then echo 'Previous service restored.' >&2; return 0; fi
      sleep 2
    done
  fi
  echo 'Rollback did not pass its health check. Manual intervention is required.' >&2
  return 1
}

replacement_started=false
interrupted() {
  trap - INT TERM
  if [[ "$replacement_started" == true ]]; then recover || true; fi
  exit 1
}
trap interrupted INT TERM
replacement_started=true
if ! "${compose[@]}" -f "$tmp/new.yml" up -d --no-deps --no-build "$service"; then
  recover || true
  replacement_started=false
  exit 1
fi
healthy=false
for _ in {1..30}; do
  if check && [[ "$(docker inspect -f '{{.State.Running}}' "$container")" == true ]]; then healthy=true; break; fi
  sleep 2
done
if [[ "$healthy" != true ]]; then recover || true; replacement_started=false; exit 1; fi

# Retain the override and all rollback images; no image cleanup is performed.
if ! cp "$tmp/new.yml" "$state.tmp" || ! mv -f "$state.tmp" "$state"; then
  recover || true
  replacement_started=false
  exit 1
fi
replacement_started=false
echo "Deployed $image to $service. Previous image retained as $rollback_tag."
