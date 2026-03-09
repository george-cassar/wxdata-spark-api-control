#!/usr/bin/env bash
###############################################################################
# watsonx.data Spark application submit + monitor (REST API)
#
# What this script does
# ---------------------
# 1) Submits a Spark application to a watsonx.data Spark engine using the
#    REST API endpoint:
#      POST /lakehouse/api/v3/spark_engines/<engine_id>/applications
#
# 2) Extracts the returned "id" from the response (this is the watsonx.data
#    application id).
#
# 3) Polls (checks repeatedly) the application details endpoint:
#      GET /lakehouse/api/v3/spark_engines/<engine_id>/applications/<id>
#
# 4) Prints the current application state periodically with timestamps.
#
# 5) Exits with:
#    - 0  if the application finishes successfully (state=FINISHED AND return_code=0)
#    - 10 if state=FINISHED but return_code is non-zero
#    - 11 if the application ends in a failure state (FAILED/KILLED/etc.)
#    - 124 if the script times out waiting for completion
#    - other codes for missing inputs / missing tools
#
# Requirements
# ------------
# - bash
# - curl
# - jq (optional but recommended). If jq is not installed, python3 is used.
# - A valid TOKEN (bearer token)
# - A valid submit payload JSON file (default: submit.json)
#
# Security note
# -------------
# Do NOT run with `set -x` (debug trace) while TOKEN is set, because it will
# print the token in logs/terminal history.
###############################################################################

# "Strict mode":
# -e: exit immediately if a command fails
# -u: treat unset variables as errors
# -o pipefail: pipeline fails if any command in pipeline fails
set -euo pipefail

###############################################################################
# Configuration
#
# You can either edit the defaults below, OR override them by exporting
# environment variables before running the script.
#
# Example override:
#   export CPD_HOST="cpd-...."
#   export SPARK_ENGINE_ID="spark499"
#   export LH_INSTANCE_ID="1770581..."
#   export TOKEN="..."
#   export PAYLOAD_FILE="./submit.json"
#   export POLL_INTERVAL_SEC=5
#   export POLL_TIMEOUT_SEC=1800
###############################################################################

# CPD / watsonx.data base host (no protocol here, we add https:// later)
CPD_HOST="${CPD_HOST:-cpd-cpd.apps.itz-me1g6c.infra01-lb.lon04.techzone.ibm.com}"

# API version used by watsonx.data lakehouse service
API_VER="${API_VER:-v3}"

# Spark engine identifier (the engine you submit to)
SPARK_ENGINE_ID="${SPARK_ENGINE_ID:-spark499}"

# LhInstanceId header value (your lakehouse instance id)
LH_INSTANCE_ID="${LH_INSTANCE_ID:-1770581033315305}"

# How often to poll job status (seconds)
POLL_INTERVAL_SEC="${POLL_INTERVAL_SEC:-5}"

# Maximum time to wait for completion (seconds). 1800 = 30 minutes.
POLL_TIMEOUT_SEC="${POLL_TIMEOUT_SEC:-1800}"

# The JSON file containing the submission payload
# (This file includes application path, spark_version, conf, volumes, etc.)
PAYLOAD_FILE="${PAYLOAD_FILE:-submit.json}"

###############################################################################
# Input validation
###############################################################################

# TOKEN must be provided as an environment variable. We avoid embedding it
# in the script so it won't end up in source control.
if [[ -z "${TOKEN:-}" ]]; then
  echo "[$(date +'%Y-%m-%d %H:%M:%S%z')] [ERROR] TOKEN is required." >&2
  echo "[$(date +'%Y-%m-%d %H:%M:%S%z')] [ERROR] Export TOKEN='...' and retry." >&2
  exit 2
fi

###############################################################################
# Logging helpers
#
# log_info: normal progress messages
# log_error: error messages (go to stderr)
###############################################################################
ts() { date +"%Y-%m-%d %H:%M:%S%z"; }
log_info() { echo "[$(ts)] [INFO] $*"; }
log_error() { echo "[$(ts)] [ERROR] $*" >&2; }

###############################################################################
# Command availability checks
###############################################################################
need_cmd() {
  # Check if a command exists on PATH
  command -v "$1" >/dev/null 2>&1 || {
    log_error "Missing required command: $1"
    exit 127
  }
}

# We need curl always. jq is optional; if jq not installed we require python3.
need_cmd curl
if ! command -v jq >/dev/null 2>&1; then
  need_cmd python3
fi

# Validate payload file exists before attempting submission
if [[ ! -f "$PAYLOAD_FILE" ]]; then
  log_error "Payload file not found: $PAYLOAD_FILE"
  log_error "Create submit.json or set PAYLOAD_FILE=/path/to/payload.json"
  exit 3
fi

###############################################################################
# JSON parsing helper
#
# The REST endpoints return JSON, like:
#   {"id":"...","spark_version":"3.5","state":"ACCEPTED",...}
#
# We need to extract fields such as:
#   id, state, return_code
#
# If jq exists, we use jq (best).
# If not, we use python3 to read JSON and extract a top-level key.
###############################################################################
json_get() {
  # Args:
  #   $1 = full JSON string
  #   $2 = key name to extract (top-level) e.g. "id", "state", "return_code"
  local json="$1"
  local key="$2"

  if command -v jq >/dev/null 2>&1; then
    # jq: read .[key] and return empty string if missing
    jq -r --arg k "$key" '.[$k] // empty' <<<"$json"
  else
    # python3: parse JSON from stdin and print obj[key] if present
    python3 - <<PY "$key" <<<"$json"
import json, sys
obj = json.loads(sys.stdin.read())
print(obj.get(sys.argv[1], ""))
PY
  fi
}

###############################################################################
# Build common curl options and REST endpoints
###############################################################################

# curl_common contains flags and headers used for ALL requests:
# -sS : silent but still show errors
# -k  : allow insecure TLS (self-signed/internal certs). Remove if not needed.
# Authorization: Bearer <TOKEN>  -> authenticates the request
# LhInstanceId: <id>             -> selects the lakehouse instance
curl_common=(
  -sS -k
  -H "Authorization: Bearer ${TOKEN}"
  -H "LhInstanceId: ${LH_INSTANCE_ID}"
)

# Submit endpoint:
# POST https://<host>/lakehouse/api/v3/spark_engines/<engine>/applications
submit_url="https://${CPD_HOST}/lakehouse/api/${API_VER}/spark_engines/${SPARK_ENGINE_ID}/applications"

###############################################################################
# STEP 1: Submit the Spark application
###############################################################################
log_info "Submitting Spark application (engine=${SPARK_ENGINE_ID}) payload=${PAYLOAD_FILE} ..."

# We send:
# - Content-Type: application/json
# - POST request
# - payload from file: --data @"submit.json"
#
# The response typically includes:
# - id: watsonx.data application id (used for follow-up calls)
# - state: ACCEPTED/STARTING/...
submit_resp="$(
  curl "${curl_common[@]}" \
    -H "Content-Type: application/json" \
    -X POST \
    --url "$submit_url" \
    --data @"$PAYLOAD_FILE"
)"

# Extract the application id and initial state from the response
app_id="$(json_get "$submit_resp" "id")"
initial_state="$(json_get "$submit_resp" "state")"

# If no id, submission failed or response is unexpected
if [[ -z "$app_id" ]]; then
  log_error "Submit did not return an id. Raw response follows:"
  echo "$submit_resp" >&2
  exit 4
fi

log_info "Submitted id=${app_id} initial_state=${initial_state:-UNKNOWN}"

###############################################################################
# STEP 2: Poll application details until completion
###############################################################################

# Details endpoint:
# GET https://<host>/lakehouse/api/v3/spark_engines/<engine>/applications/<id>
details_url="https://${CPD_HOST}/lakehouse/api/${API_VER}/spark_engines/${SPARK_ENGINE_ID}/applications/${app_id}"

# Record start time so we can enforce a timeout
start_epoch="$(date +%s)"

# Poll forever until a terminal state is reached or timeout occurs
while true; do
  now_epoch="$(date +%s)"
  elapsed="$((now_epoch - start_epoch))"

  # Timeout check: if we've waited too long, exit with 124
  if (( elapsed > POLL_TIMEOUT_SEC )); then
    log_error "Timeout after ${POLL_TIMEOUT_SEC}s (id=${app_id})."
    exit 124
  fi

  # Fetch latest job details
  details_resp="$(curl "${curl_common[@]}" -X GET --url "$details_url")"

  # Extract state and return_code from the response JSON
  # state examples: ACCEPTED, STARTING, RUNNING, FINISHED, FAILED, ...
  # return_code present when FINISHED (0 = success)
  state="$(json_get "$details_resp" "state")"
  return_code="$(json_get "$details_resp" "return_code")"

  # Print current status as INFO log with timestamp (as requested)
  log_info "id=${app_id} state=${state:-UNKNOWN} elapsed=${elapsed}s"

  # Decide what to do based on state
  case "$state" in
    # Terminal success state (per your observed outputs)
    FINISHED)
      # return_code "0" => success
      if [[ "${return_code:-}" == "0" ]]; then
        log_info "id=${app_id} completed successfully (return_code=0)."
        exit 0
      else
        # Finished but non-zero return code => treat as failure
        log_error "id=${app_id} finished with return_code=${return_code:-UNKNOWN}."
        exit 10
      fi
      ;;

    # Terminal failure states (names can vary; we cover common ones)
    FAILED|KILLED|CANCELED|CANCELLED|ERROR)
      log_error "id=${app_id} ended in failure state=${state:-UNKNOWN} return_code=${return_code:-UNKNOWN}."
      exit 11
      ;;

    # Non-terminal states => keep polling
    *)
      sleep "$POLL_INTERVAL_SEC"
      ;;
  esac
done
