#!/usr/bin/env bash
# Local end-to-end check: build -> start Kafka + Connect -> validate config -> run connector -> read records.
# Usage: ./scripts/local-e2e.sh [--keep] [--plugin-zip <zip>] [--fabric-source <json>] [--expect-records <n>]
#   --keep            leave the containers running for manual testing, with the Kafka UI on http://localhost:8080
#   --plugin-zip      test a prebuilt connector package (open-source or third-party) instead of this project, in any
#                     format Fabric accepts: .zip, .tar.gz, .tgz, .tar, .jar, or .jar.gz. This project's code is not
#                     built or tested; only the Fabric settings emulation and the package checks run, then the same
#                     local test.
#   --fabric-source   the Fabric settings to test (default local/fabric-source.json). Use your own file with
#                     --plugin-zip so that the kit's sample is not overwritten. The connector class is its className.
#   --expect-records  records that must arrive on the eventstream topic (default 1 with --plugin-zip, 10 otherwise)
#   --data-wait-minutes  when fewer records arrive within a minute while the connector is RUNNING (a real source with
#                     no new data), ask the user to create data in the source and wait up to this many minutes.
#                     Default 15 in an interactive terminal, 0 (fail at once) otherwise, as in CI and agent runs.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# MSYS2_ARG_CONV_EXCL: under Git Bash on Windows, keep container paths (/opt/...) from being rewritten. No-op elsewhere.
COMPOSE=(env MSYS2_ARG_CONV_EXCL=/opt docker compose -f "$ROOT/local/docker-compose.yml")
CONNECT=http://localhost:${CONNECT_PORT:-8083}
NAME=custom-connector-local
TOPIC=eventstream-target
KEEP=
PLUGIN_ZIP=
FABRIC_SOURCE=
EXPECT_RECORDS=
DATA_WAIT_MINUTES=
PLUGIN_TMP=

step() { printf '\n==> %s\n' "$*"; }
fail() { printf '\nFAILED: %s\n' "$*" >&2; exit 1; }
abspath() { [[ -f "$1" ]] || fail "$2 not found: $1"; echo "$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --keep) KEEP=--keep; shift ;;
    --plugin-zip) PLUGIN_ZIP=$(abspath "${2:-}" --plugin-zip); shift 2 ;;
    --fabric-source) FABRIC_SOURCE=$(abspath "${2:-}" --fabric-source); shift 2 ;;
    --expect-records) EXPECT_RECORDS=$2; shift 2 ;;
    --data-wait-minutes) DATA_WAIT_MINUTES=$2; shift 2 ;;
    *) fail "unknown argument: $1" ;;
  esac
done
if [[ -z "$DATA_WAIT_MINUTES" ]]; then
  if [[ -t 0 && -t 1 ]]; then DATA_WAIT_MINUTES=15; else DATA_WAIT_MINUTES=0; fi
fi
MVN_ARGS=(-q -B verify)
if [[ -n "$PLUGIN_ZIP" ]]; then
  MVN_ARGS+=("-Dpackage.zip=$PLUGIN_ZIP")
  EXPECT_RECORDS=${EXPECT_RECORDS:-1}
else
  EXPECT_RECORDS=${EXPECT_RECORDS:-10}
fi
[[ -n "$FABRIC_SOURCE" ]] && MVN_ARGS+=("-Dfabric.source=$FABRIC_SOURCE")
# The plugin directory mounted by the worker: this project's target/plugin unless --plugin-zip sets it.
unset PLUGIN_DIR

cleanup() {
  local rc=$?
  # On failure, show the worker log before the containers are removed (in CI there is no other chance to read it).
  if [[ $rc -ne 0 && -n "$("${COMPOSE[@]}" ps -aq connect 2>/dev/null)" ]]; then
    printf '\n==> Kafka Connect logs (last 300 lines)\n' >&2
    "${COMPOSE[@]}" logs connect --no-color --tail 300 >&2 || true
  fi
  if [[ "$KEEP" == "--keep" ]]; then return; fi
  "${COMPOSE[@]}" down -v >/dev/null 2>&1 || true
  [[ -z "$PLUGIN_TMP" ]] || rm -rf "$PLUGIN_TMP"
}
trap cleanup EXIT


if [[ -n "$PLUGIN_ZIP" ]]; then step "Fabric settings emulation and package checks for $PLUGIN_ZIP (this project is not built)"
else step "Build, unit/contract tests, Fabric emulation and package checks"; fi
(cd "$ROOT" && mvn "${MVN_ARGS[@]}") || fail "mvn verify (see the errors above: package checks or Fabric settings)"
# The exact package checked (mvn writes its path; never an older zip left in target/).
ZIP=$(tr -d '\r\n' < "$ROOT/target/fabric/package-path.txt")
# On Windows (Git Bash), Maven writes a Windows path (C:\...), which GNU tar reads as a remote host:path archive.
if command -v cygpath >/dev/null 2>&1; then ZIP=$(cygpath -u "$ZIP"); fi
[[ -f "$ZIP" ]] || fail "package not found: $ZIP"
echo "$ZIP"
if [[ -f "$ROOT/target/fabric/package-warnings.txt" ]]; then
  echo "Package warnings (Fabric accepts the package; review these):"
  cat "$ROOT/target/fabric/package-warnings.txt"
fi
# Connector config as Fabric + the service would create it from the Fabric settings (written by mvn verify).
CONFIG=$(cat "$ROOT/target/fabric/connector.local.json")
CLASS=$(sed -n 's/.*"connector.class" *: *"\([^"]*\)".*/\1/p' "$ROOT/target/fabric/connector.local.json")


if [[ -n "$PLUGIN_ZIP" ]]; then
  step "Extract the package for the local worker"
  # A temporary folder with a fixed path inside target/ (git-ignored), recreated on every run. A fixed path matters
  # with Docker Desktop's per-folder file sharing (Hyper-V backend): it asks to share a new folder once, and a
  # random folder name would ask (and block) on every run.
  PLUGIN_TMP="$ROOT/target/plugin-zip"
  rm -rf "$PLUGIN_TMP" && mkdir -p "$PLUGIN_TMP"
  # Like the runtime: extract by file extension (the package checks above already rejected other formats).
  ZIP_NAME=$(basename "$ZIP")
  case "$(printf '%s' "$ZIP_NAME" | tr '[:upper:]' '[:lower:]')" in
    *.jar) cp "$ZIP" "$PLUGIN_TMP/" ;;
    *.zip) (cd "$PLUGIN_TMP" && jar xf "$ZIP") ;;
    *.tar.gz|*.tgz) tar -xzf "$ZIP" -C "$PLUGIN_TMP" ;;
    *.tar) tar -xf "$ZIP" -C "$PLUGIN_TMP" ;;
    *.gz) gunzip -c "$ZIP" > "$PLUGIN_TMP/${ZIP_NAME%.*}" ;;
    *) fail "unsupported package format: $ZIP_NAME" ;;
  esac
  PLUGIN_DIR=$PLUGIN_TMP
  # Docker on Windows (Git Bash) needs a Windows path for the bind mount.
  if command -v cygpath >/dev/null 2>&1; then PLUGIN_DIR=$(cygpath -m "$PLUGIN_TMP"); fi
  export PLUGIN_DIR
  echo "PLUGIN_DIR=$PLUGIN_DIR"
fi

step "Start Kafka + Kafka Connect"
"${COMPOSE[@]}" down -v >/dev/null 2>&1 || true
SERVICES=(connect)
[[ "$KEEP" == "--keep" ]] && SERVICES+=(kafka-ui)
"${COMPOSE[@]}" up -d --build --wait --quiet-pull "${SERVICES[@]}"

step "Plugin is loaded"
PLUGINS=
for _ in $(seq 1 60); do PLUGINS=$(curl -sf "$CONNECT/connector-plugins" || true); [[ -n "$PLUGINS" ]] && break; sleep 2; done
[[ -n "$PLUGINS" ]] || fail "Kafka Connect REST API did not become ready"
echo "$PLUGINS" | grep -q "\"$CLASS\"" || fail "$CLASS not found in /connector-plugins (check className and the plugin directory)"

step "Validate config (what the service does before creating the connector)"
VALIDATION=$(curl -sf -X PUT -H 'Content-Type: application/json' \
  --data "{\"name\": \"$NAME\",${CONFIG#*\{}" \
  "$CONNECT/connector-plugins/$CLASS/config/validate")
ERRORS=$(echo "$VALIDATION" | sed -n 's/.*"error_count":\([0-9]*\).*/\1/p')
[[ "$ERRORS" == "0" ]] || { echo "$VALIDATION"; fail "config validation reported $ERRORS error(s)"; }

step "Create connector"
curl -sf -X PUT -H 'Content-Type: application/json' --data "$CONFIG" "$CONNECT/connectors/$NAME/config" >/dev/null

wait_running() {
  local ok=
  for _ in $(seq 1 60); do
    STATUS=$(curl -sf "$CONNECT/connectors/$NAME/status" || true)
    if echo "$STATUS" | grep -q '"state":"FAILED"'; then echo "$STATUS"; fail "connector or task FAILED"; fi
    if echo "$STATUS" | grep -q '"tasks":\[{' && ! echo "$STATUS" | grep -o '"state":"[A-Z]*"' | grep -qv RUNNING; then
      ok=1; break
    fi
    sleep 2
  done
  echo "$STATUS"
  [[ -n "$ok" ]] || fail "connector did not reach RUNNING"
}

assert_not_failed() {
  local status
  status=$(curl -sf "$CONNECT/connectors/$NAME/status" || true)
  if echo "$status" | grep -q '"state":"FAILED"'; then echo "$status"; fail "connector or task FAILED"; fi
}

# Records on the topic, from its end offsets (reads nothing).
topic_record_count() {
  { "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic "$TOPIC" 2>/dev/null || true; } \
    | tr -d '\r' | awk -F: '$NF ~ /^[0-9]+$/ { s += $NF } END { print s + 0 }'
}

# Sum of the committed source positions over all partitions (the demo source uses numeric positions).
# Never fails (prints 0 when nothing is committed yet), so it is safe under set -euo pipefail.
committed_positions() {
  local json
  json=$(curl -sf "$CONNECT/connectors/$NAME/offsets" || true)
  printf '%s' "$json" | { grep -o '"position":"[0-9]*"' || true; } | { grep -o '[0-9][0-9]*' || true; } \
    | awk '{ s += $1 } END { print s + 0 }'
}

# True when the connector has committed source offsets. Never fails.
has_offsets() {
  curl -sf "$CONNECT/connectors/$NAME/offsets" 2>/dev/null | grep -q '"partition"'
}

step "Wait for connector and tasks to be RUNNING"
wait_running

step "Read $EXPECT_RECORDS record(s) from '$TOPIC'"
COUNT=0
if [[ "$DATA_WAIT_MINUTES" -gt 0 ]]; then
  COUNT=$(topic_record_count)
  for _ in $(seq 1 30); do [[ "$COUNT" -ge "$EXPECT_RECORDS" ]] && break; sleep 2; COUNT=$(topic_record_count); done
fi
if [[ "$DATA_WAIT_MINUTES" -gt 0 && "$COUNT" -lt "$EXPECT_RECORDS" ]]; then
  # A real source may simply have no data yet. While the connector is healthy, ask the user to create some.
  printf '\nOnly %s of %s record(s) so far and the connector is RUNNING: the source probably has no new data.\n' "$COUNT" "$EXPECT_RECORDS"
  echo "Create or change data in the source now (for example insert or update rows, or send messages)."
  echo "Waiting up to $DATA_WAIT_MINUTES minute(s). Press Ctrl+C to stop."
  DEADLINE=$(( $(date +%s) + DATA_WAIT_MINUTES * 60 ))
  LAST=$COUNT
  while [[ "$COUNT" -lt "$EXPECT_RECORDS" && $(date +%s) -lt $DEADLINE ]]; do
    sleep 5
    assert_not_failed
    COUNT=$(topic_record_count)
    if [[ "$COUNT" != "$LAST" ]]; then echo "  $COUNT of $EXPECT_RECORDS record(s) received"; LAST=$COUNT; fi
  done
fi
RECORDS=$("${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic "$TOPIC" --from-beginning --max-messages "$EXPECT_RECORDS" --timeout-ms 60000 --property print.key=true 2>/dev/null || true)
printf '%s\n' "$RECORDS" | head -n 10 || true
COUNT=$(printf '%s\n' "$RECORDS" | grep -c . || true)
[[ "$COUNT" -ge "$EXPECT_RECORDS" ]] || fail "expected $EXPECT_RECORDS record(s) on $TOPIC, got $COUNT. Is the source reachable, and does it have data?"

step "Only the eventstream topic was written to"
TOPICS=$("${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list \
  | grep -v -E "^(__consumer_offsets|_connect-.*|$TOPIC)$" || true)
[[ -z "$TOPICS" ]] || fail "unexpected topics: $TOPICS"

OPAQUE_POSITIONS=
if [[ -z "$PLUGIN_ZIP" ]]; then
  # The demo source uses numeric positions, which can be checked to advance. Sources with opaque positions (such as
  # tokens, cursors or replay IDs) may produce nothing new after the restart, so they get the offsets-kept check.
  for _ in $(seq 1 30); do if has_offsets; then break; fi; sleep 2; done
  has_offsets || fail "no committed offsets before restart"
  # Opaque unless every partition's committed position is a string of digits (as in the demo source).
  OFFSETS_JSON=$(curl -sf "$CONNECT/connectors/$NAME/offsets" || true)
  N_PARTITIONS=$(printf '%s' "$OFFSETS_JSON" | { grep -o '"partition":{' || true; } | wc -l)
  N_NUMERIC=$(printf '%s' "$OFFSETS_JSON" | { grep -o '"position":"[0-9][0-9]*"' || true; } | wc -l)
  if [[ "$N_NUMERIC" -eq 0 || "$N_NUMERIC" -ne "$N_PARTITIONS" ]]; then
    OPAQUE_POSITIONS=1
  fi
fi

if [[ -n "$PLUGIN_ZIP" || -n "$OPAQUE_POSITIONS" ]]; then
  step "Restart the connector: it returns to RUNNING and keeps its committed source offsets"
  PARTITIONS_BEFORE=$(curl -sf "$CONNECT/connectors/$NAME/offsets" | grep -o '"partition":{[^}]*}' | sort || true)
  curl -sf -X POST -H 'Content-Type: application/json' "$CONNECT/connectors/$NAME/restart?includeTasks=true" >/dev/null
  sleep 5
  wait_running
  OK=
  for _ in $(seq 1 30); do if has_offsets; then OK=1; break; fi; sleep 2; done
  [[ -n "$OK" ]] || fail "no committed source offsets after restart: the connector would re-read everything after every restart or update"
  PARTITIONS_AFTER=$(curl -sf "$CONNECT/connectors/$NAME/offsets" | grep -o '"partition":{[^}]*}' | sort || true)
  LOST=$(comm -23 <(printf '%s\n' "$PARTITIONS_BEFORE") <(printf '%s\n' "$PARTITIONS_AFTER") | grep -v '^$' || true)
  [[ -z "$LOST" ]] || fail "committed offsets disappeared after restart for: $LOST"
  curl -sf "$CONNECT/connectors/$NAME/offsets" | head -c 500; echo
else
  step "Restart the connector and check it resumes from its committed offsets and keeps producing"
  BEFORE=0
  for _ in $(seq 1 30); do BEFORE=$(committed_positions); [[ "$BEFORE" -gt 0 ]] && break; sleep 2; done
  [[ "$BEFORE" -gt 0 ]] || fail "no committed offsets before restart"
  curl -sf -X POST -H 'Content-Type: application/json' "$CONNECT/connectors/$NAME/restart?includeTasks=true" >/dev/null
  sleep 5
  wait_running
  AFTER=$BEFORE
  for _ in $(seq 1 45); do AFTER=$(committed_positions); [[ "$AFTER" -gt "$BEFORE" ]] && break; sleep 2; done
  [[ "$AFTER" -gt "$BEFORE" ]] || fail "offsets did not advance after restart ($BEFORE -> $AFTER)"
  echo "committed positions advanced after restart: $BEFORE -> $AFTER"
fi

printf '\nPASSED. Inspect more with: docker compose -f local/docker-compose.yml logs connect\n'
printf '\nSettings to enter in Fabric (target/fabric/fabric-settings.md):\n\n'
cat "$ROOT/target/fabric/fabric-settings.md"
if [[ "$KEEP" == "--keep" ]]; then
  echo "Containers left running (--keep). Kafka UI: http://localhost:${KAFKA_UI_PORT:-8080}"
  if [[ -n "$PLUGIN_TMP" ]]; then
    echo "The worker loads the package from $PLUGIN_TMP. Stop with:"
    echo "  PLUGIN_DIR='$PLUGIN_DIR' docker compose -f local/docker-compose.yml down -v && rm -rf '$PLUGIN_TMP'"
  else
    echo "Stop with: docker compose -f local/docker-compose.yml down -v"
  fi
fi
