#!/usr/bin/env bash
###############################################################################
# Common Utilities Module
#
# Provides shared functions for validation, error handling, JSON parsing,
# and API interactions for the watsonx.data Spark orchestration system.
#
# Usage:
#   source lib/common.sh
###############################################################################

# Prevent multiple sourcing
[[ -n "${_COMMON_SH_LOADED:-}" ]] && return 0
_COMMON_SH_LOADED=1

# Source logging module if not already loaded
if [[ -z "${_LOGGING_SH_LOADED:-}" ]]; then
  SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  source "${SCRIPT_DIR}/logging.sh"
fi

###############################################################################
# Exit Codes (Control-M compatible)
###############################################################################
readonly EXIT_SUCCESS=0
readonly EXIT_VALIDATION_ERROR=2
readonly EXIT_MISSING_DEPENDENCY=3
readonly EXIT_SUBMISSION_FAILED=4
readonly EXIT_JOB_FAILED=10
readonly EXIT_JOB_KILLED=11
readonly EXIT_TIMEOUT=124
readonly EXIT_API_ERROR=20
readonly EXIT_AUTH_ERROR=21
readonly EXIT_NETWORK_ERROR=22

###############################################################################
# Check if a command exists
#
# Args:
#   $1 - Command name
# Returns:
#   0 if command exists, 1 otherwise
###############################################################################
command_exists() {
  command -v "$1" >/dev/null 2>&1
}

###############################################################################
# Require a command to be available
#
# Args:
#   $1 - Command name
# Exits with EXIT_MISSING_DEPENDENCY if command not found
###############################################################################
require_command() {
  local cmd=$1
  if ! command_exists "$cmd"; then
    log_error "Required command not found: ${cmd}"
    log_error "Please install ${cmd} and try again"
    exit ${EXIT_MISSING_DEPENDENCY}
  fi
}

###############################################################################
# Validate required environment variable
#
# Args:
#   $1 - Variable name
#   $2 - Optional: Description for error message
# Exits with EXIT_VALIDATION_ERROR if variable is not set
###############################################################################
require_env_var() {
  local var_name=$1
  local description=${2:-$var_name}
  
  if [[ -z "${!var_name:-}" ]]; then
    log_error "Required environment variable not set: ${var_name}"
    log_error "Description: ${description}"
    log_error "Please set ${var_name} in .env file or export it"
    exit ${EXIT_VALIDATION_ERROR}
  fi
}

###############################################################################
# Validate file exists
#
# Args:
#   $1 - File path
#   $2 - Optional: Description for error message
# Exits with EXIT_VALIDATION_ERROR if file doesn't exist
###############################################################################
require_file() {
  local file_path=$1
  local description=${2:-$file_path}
  
  if [[ ! -f "$file_path" ]]; then
    log_error "Required file not found: ${file_path}"
    log_error "Description: ${description}"
    exit ${EXIT_VALIDATION_ERROR}
  fi
}

###############################################################################
# Validate directory exists (create if needed)
#
# Args:
#   $1 - Directory path
#   $2 - Optional: Create if missing (true/false, default: true)
###############################################################################
ensure_directory() {
  local dir_path=$1
  local create=${2:-true}
  
  if [[ ! -d "$dir_path" ]]; then
    if [[ "$create" == "true" ]]; then
      log_debug "Creating directory: ${dir_path}"
      mkdir -p "$dir_path" || {
        log_error "Failed to create directory: ${dir_path}"
        exit ${EXIT_VALIDATION_ERROR}
      }
    else
      log_error "Required directory not found: ${dir_path}"
      exit ${EXIT_VALIDATION_ERROR}
    fi
  fi
}

###############################################################################
# JSON parsing helper
#
# Extracts a value from JSON using jq (preferred) or python3 (fallback)
#
# Args:
#   $1 - JSON string
#   $2 - Key path (e.g., "id", "state", "application_details.conf")
# Returns:
#   Extracted value or empty string
###############################################################################
json_get() {
  local json="$1"
  local key_path="$2"
  
  if command_exists jq; then
    # Use jq for robust JSON parsing
    jq -r "${key_path} // empty" <<<"$json" 2>/dev/null || echo ""
  elif command_exists python3; then
    # Fallback to python3
    python3 -c "
import json, sys
try:
    obj = json.loads('''${json}''')
    keys = '${key_path}'.strip('.').split('.')
    result = obj
    for key in keys:
        if isinstance(result, dict):
            result = result.get(key)
        else:
            result = None
            break
    print(result if result is not None else '')
except:
    pass
" 2>/dev/null || echo ""
  else
    log_error "Neither jq nor python3 available for JSON parsing"
    exit ${EXIT_MISSING_DEPENDENCY}
  fi
}

###############################################################################
# Pretty print JSON
#
# Args:
#   $1 - JSON string
###############################################################################
json_pretty() {
  local json="$1"
  
  if command_exists jq; then
    jq '.' <<<"$json" 2>/dev/null || echo "$json"
  elif command_exists python3; then
    python3 -m json.tool <<<"$json" 2>/dev/null || echo "$json"
  else
    echo "$json"
  fi
}

###############################################################################
# Make HTTP request with retry logic
#
# Args:
#   $1 - HTTP method (GET, POST, DELETE, etc.)
#   $2 - URL
#   $3 - Optional: Request body
#   $4 - Optional: Additional curl options (as array name)
# Returns:
#   HTTP response body
# Sets global variable: HTTP_STATUS_CODE
###############################################################################
HTTP_STATUS_CODE=""

http_request() {
  local method=$1
  local url=$2
  local body=${3:-}
  # Bash 3.2 doesn't support nameref, use eval instead
  local extra_opts_name=${4:-_dummy_array}
  
  local max_retries="${MAX_API_RETRIES:-3}"
  local retry_delay="${API_RETRY_DELAY_SEC:-2}"
  local timeout="${HTTP_TIMEOUT_SEC:-30}"
  local allow_insecure="${ALLOW_INSECURE_TLS:-true}"
  
  # Build curl options
  local curl_opts=(
    -sS
    --max-time "$timeout"
    -w "\n%{http_code}"
  )
  
  # Add insecure flag if needed
  if [[ "$allow_insecure" == "true" ]]; then
    curl_opts+=(-k)
  fi
  
  # Add authentication header
  if [[ -n "${TOKEN:-}" ]]; then
    curl_opts+=(-H "Authorization: Bearer ${TOKEN}")
  fi
  
  # Add lakehouse instance header
  if [[ -n "${LH_INSTANCE_ID:-}" ]]; then
    curl_opts+=(-H "LhInstanceId: ${LH_INSTANCE_ID}")
  fi
  
  # Add method-specific options
  curl_opts+=(-X "$method")
  
  if [[ -n "$body" ]]; then
    curl_opts+=(-H "Content-Type: application/json")
    curl_opts+=(--data "$body")
  fi
  
  # Add any extra options (bash 3.2 compatible - extra_opts not used currently)
  # This parameter is reserved for future use
  
  # Log API call
  log_api_call "$method" "$url" "$body"
  
  # Retry loop
  local attempt=1
  local response=""
  local http_code=""
  
  while (( attempt <= max_retries )); do
    log_debug "API request attempt ${attempt}/${max_retries}"
    
    # Make request and capture response + status code
    local full_response
    full_response=$(curl "${curl_opts[@]}" "$url" 2>&1) || true
    
    # Extract status code (last line) and body (everything else)
    http_code=$(echo "$full_response" | tail -n1)
    response=$(echo "$full_response" | sed '$d')
    
    # Log response
    log_api_response "$http_code" "$response"
    
    # Check if request was successful
    if [[ "$http_code" =~ ^2[0-9][0-9]$ ]]; then
      HTTP_STATUS_CODE="$http_code"
      echo "$response"
      return 0
    fi
    
    # Handle specific error codes
    case "$http_code" in
      401|403)
        log_error "Authentication failed (HTTP ${http_code})"
        HTTP_STATUS_CODE="$http_code"
        exit ${EXIT_AUTH_ERROR}
        ;;
      404)
        log_error "Resource not found (HTTP ${http_code}): ${url}"
        HTTP_STATUS_CODE="$http_code"
        exit ${EXIT_API_ERROR}
        ;;
      5*)
        log_warn "Server error (HTTP ${http_code}), attempt ${attempt}/${max_retries}"
        ;;
      000)
        log_warn "Network error, attempt ${attempt}/${max_retries}"
        ;;
      *)
        log_warn "HTTP error ${http_code}, attempt ${attempt}/${max_retries}"
        ;;
    esac
    
    # Wait before retry (except on last attempt)
    if (( attempt < max_retries )); then
      log_debug "Waiting ${retry_delay}s before retry..."
      sleep "$retry_delay"
    fi
    
    ((attempt++))
  done
  
  # All retries failed
  log_error "API request failed after ${max_retries} attempts"
  log_error "Last HTTP code: ${http_code}"
  log_error "Last response: ${response}"
  HTTP_STATUS_CODE="$http_code"
  exit ${EXIT_API_ERROR}
}

###############################################################################
# Generate unique job ID
#
# Returns:
#   Unique job identifier (timestamp + random)
###############################################################################
generate_job_id() {
  local timestamp
  timestamp=$(date +"%Y%m%d_%H%M%S")
  local random_suffix
  random_suffix=$(head -c 4 /dev/urandom | xxd -p)
  echo "${JOB_NAME_PREFIX:-WXD_SPARK}_${timestamp}_${random_suffix}"
}

###############################################################################
# Save job metadata to file
#
# Args:
#   $1 - Job ID
#   $2 - Application ID
#   $3 - State
#   $4 - Optional: Additional metadata (JSON string)
###############################################################################
save_job_metadata() {
  local job_id=$1
  local app_id=$2
  local state=$3
  local extra_metadata=${4:-{}}
  
  local metadata_file="${JOB_METADATA_FILE:-./job_metadata.json}"
  
  local metadata
  metadata=$(cat <<EOF
{
  "job_id": "${job_id}",
  "application_id": "${app_id}",
  "state": "${state}",
  "timestamp": "$(date -u +"%Y-%m-%dT%H:%M:%SZ")",
  "host": "${CPD_HOST:-}",
  "engine": "${SPARK_ENGINE_ID:-}",
  "extra": ${extra_metadata}
}
EOF
)
  
  echo "$metadata" > "$metadata_file" 2>/dev/null || {
    log_warn "Failed to save job metadata to ${metadata_file}"
  }
  
  log_debug "Job metadata saved to ${metadata_file}"
}

###############################################################################
# Load environment from .env file
#
# Args:
#   $1 - Optional: Path to .env file (default: .env)
###############################################################################
load_env_file() {
  local env_file="${1:-.env}"
  
  if [[ -f "$env_file" ]]; then
    log_debug "Loading environment from ${env_file}"
    # Export variables from .env file (skip comments and empty lines)
    # Bash 3.2 compatible version
    set -a
    while IFS= read -r line || [[ -n "$line" ]]; do
      # Skip comments and empty lines
      [[ "$line" =~ ^[[:space:]]*# ]] && continue
      [[ -z "${line// }" ]] && continue
      # Remove carriage returns and evaluate
      line="${line%$'\r'}"
      eval "$line" 2>/dev/null || true
    done < "$env_file"
    set +a
    log_debug "Environment loaded successfully"
  else
    log_warn "Environment file not found: ${env_file}"
  fi
}

###############################################################################
# Validate all required environment variables
###############################################################################
validate_environment() {
  log_debug "Validating environment configuration..."
  
  require_env_var "CPD_HOST" "watsonx.data hostname"
  require_env_var "LH_INSTANCE_ID" "Lakehouse instance ID"
  require_env_var "SPARK_ENGINE_ID" "Spark engine ID"
  require_env_var "TOKEN" "Authentication token"
  
  log_debug "Environment validation passed"
}

###############################################################################
# Setup trap for cleanup on exit
#
# Args:
#   $1 - Cleanup function name
###############################################################################
setup_cleanup_trap() {
  local cleanup_func=$1
  trap "$cleanup_func" EXIT INT TERM
}

# Export functions
export -f command_exists require_command require_env_var require_file
export -f ensure_directory json_get json_pretty http_request
export -f generate_job_id save_job_metadata load_env_file
export -f validate_environment setup_cleanup_trap

# Made with Bob
