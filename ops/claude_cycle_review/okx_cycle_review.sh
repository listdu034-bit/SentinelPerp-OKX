#!/usr/bin/env bash
# Host-side worker loop for OKX v3 AI cycle review (okxlib schema) using the
# host's Claude Code subscription. Credentials stay on the host (/root/.claude);
# the API container only exports prompts and applies validated JSON verdicts.
set -euo pipefail

API_CONTAINER="${API_CONTAINER:-sentinelperp-api-1}"
EXPORT_BATCH="${EXPORT_BATCH:-3}"
PARALLEL="${PARALLEL:-2}"
CALL_TIMEOUT="${CALL_TIMEOUT:-600}"
IDLE_SLEEP="${IDLE_SLEEP:-600}"
LIMIT_SLEEP="${LIMIT_SLEEP:-1800}"
ERROR_SLEEP="${ERROR_SLEEP:-60}"
LOG_DIR="${LOG_DIR:-/root/ops-tools/logs}"
LOG_FILE="${LOG_FILE:-$LOG_DIR/okx_cycle_review.log}"
HELPER="${HELPER:-/root/ops-tools/okx_cycle_review_helper.py}"
export PATH="/root/.nvm/versions/node/v26.13.0/bin:/root/.local/bin:${PATH:-/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin}"
CLAUDE_MODEL="${CLAUDE_MODEL:-claude-opus-5-5}"
CLAUDE_BIN="${CLAUDE_BIN:-$(command -v claude || echo /root/.nvm/versions/node/v26.13.0/bin/claude)}"

mkdir -p "$LOG_DIR"

STOP=0
SLEEP_PID=""
EXPORT_TMP=""
RESP_TMP=""

log() {
  printf '%s [okx_cycle_review] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >> "$LOG_FILE"
}

cleanup() {
  for f in "$EXPORT_TMP" "$RESP_TMP"; do
    [[ -n "$f" && -f "$f" ]] && rm -f "$f"
  done
}

on_signal() {
  STOP=1
  log "received shutdown signal; exiting"
  if [[ -n "$SLEEP_PID" ]]; then
    kill "$SLEEP_PID" 2>/dev/null || true
  fi
}

sleep_interruptible() {
  local secs=$1
  sleep "$secs" &
  SLEEP_PID=$!
  wait "$SLEEP_PID" 2>/dev/null || true
  SLEEP_PID=""
}

trap cleanup EXIT
trap on_signal SIGTERM SIGINT

log "started container=$API_CONTAINER batch=$EXPORT_BATCH parallel=$PARALLEL model=$CLAUDE_MODEL"

while (( STOP == 0 )); do
  EXPORT_TMP=$(mktemp /tmp/okx_review_export.XXXXXX.json)
  RESP_TMP=$(mktemp /tmp/okx_review_resp.XXXXXX.json)

  if ! docker exec -i "$API_CONTAINER" \
    python -m backend.library.okx_review --export "$EXPORT_BATCH" \
    > "$EXPORT_TMP" 2>> "$LOG_FILE"; then
    log "export failed; sleeping ${ERROR_SLEEP}s"
    rm -f "$EXPORT_TMP" "$RESP_TMP"
    EXPORT_TMP=""
    RESP_TMP=""
    sleep_interruptible "$ERROR_SLEEP"
    continue
  fi

  TASK_COUNT=$(python3 -c '
import json, sys
raw = open(sys.argv[1], encoding="utf-8").read().strip()
data = json.loads(raw) if raw else []
print(len(data) if isinstance(data, list) else 0)
' "$EXPORT_TMP" 2>> "$LOG_FILE" || echo 0)

  if (( TASK_COUNT == 0 )); then
    rm -f "$EXPORT_TMP" "$RESP_TMP"
    EXPORT_TMP=""
    RESP_TMP=""
    sleep_interruptible "$IDLE_SLEEP"
    continue
  fi

  log "exported $TASK_COUNT task(s)"

  HELPER_RC=0
  set +e
  python3 "$HELPER" \
    --parallel "$PARALLEL" \
    --timeout "$CALL_TIMEOUT" \
    --model "$CLAUDE_MODEL" \
    --claude-bin "$CLAUDE_BIN" \
    < "$EXPORT_TMP" > "$RESP_TMP" 2>> "$LOG_FILE"
  HELPER_RC=$?
  set -e

  if [[ -s "$RESP_TMP" ]]; then
    if ! APPLY_OUT=$(docker exec -i "$API_CONTAINER" \
      python -m backend.library.okx_review \
      --apply-responses - \
      --model "${CLAUDE_MODEL} (claude-code)" \
      < "$RESP_TMP" 2>> "$LOG_FILE"); then
      log "apply-responses failed (helper_rc=$HELPER_RC)"
    else
      log "applied batch (helper_rc=$HELPER_RC): $APPLY_OUT"
    fi
  else
    log "helper returned empty output (helper_rc=$HELPER_RC)"
  fi

  rm -f "$EXPORT_TMP" "$RESP_TMP"
  EXPORT_TMP=""
  RESP_TMP=""

  if (( STOP == 1 )); then
    break
  fi

  if (( HELPER_RC == 75 )); then
    log "subscription limit hit (rc=75); backing off ${LIMIT_SLEEP}s"
    sleep_interruptible "$LIMIT_SLEEP"
  elif (( HELPER_RC != 0 )); then
    log "helper exited rc=$HELPER_RC; sleeping ${ERROR_SLEEP}s"
    sleep_interruptible "$ERROR_SLEEP"
  fi
done

log "stopped cleanly"
