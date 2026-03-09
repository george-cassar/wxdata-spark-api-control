#!/usr/bin/env bash
###############################################################################
# Logging Utility Module
#
# Provides standardized logging functions with levels, timestamps, and
# file output capabilities for the watsonx.data Spark orchestration system.
#
# Usage:
#   source lib/logging.sh
#   log_init
#   log_info "Starting job"
#   log_error "Job failed"
###############################################################################

# Prevent multiple sourcing
[[ -n "${_LOGGING_SH_LOADED:-}" ]] && return 0
_LOGGING_SH_LOADED=1

###############################################################################
# Log Level Constants
###############################################################################
readonly LOG_LEVEL_DEBUG=0
readonly LOG_LEVEL_INFO=1
readonly LOG_LEVEL_WARN=2
readonly LOG_LEVEL_ERROR=3

###############################################################################
# Global Variables
###############################################################################
_LOG_FILE=""
_LOG_LEVEL=${LOG_LEVEL_INFO}
_LOG_TO_FILE=false

###############################################################################
# Initialize logging system
#
# Sets up log directory and file based on environment variables
# Call this once at the start of your script
###############################################################################
log_init() {
  local log_dir="${LOG_DIR:-./logs}"
  local log_level_name="${LOG_LEVEL:-INFO}"
  
  # Convert log level name to numeric value (bash 3.2 compatible)
  local log_level_upper
  log_level_upper=$(echo "${log_level_name}" | tr '[:lower:]' '[:upper:]')
  case "${log_level_upper}" in
    DEBUG) _LOG_LEVEL=${LOG_LEVEL_DEBUG} ;;
    INFO)  _LOG_LEVEL=${LOG_LEVEL_INFO} ;;
    WARN)  _LOG_LEVEL=${LOG_LEVEL_WARN} ;;
    ERROR) _LOG_LEVEL=${LOG_LEVEL_ERROR} ;;
    *) _LOG_LEVEL=${LOG_LEVEL_INFO} ;;
  esac
  
  # Create log directory if it doesn't exist
  if [[ -n "$log_dir" ]]; then
    mkdir -p "$log_dir" 2>/dev/null || true
    
    # Set log file with timestamp
    local timestamp
    timestamp=$(date +"%Y%m%d_%H%M%S")
    local script_name
    script_name=$(basename "${0}" .sh)
    _LOG_FILE="${log_dir}/${script_name}_${timestamp}.log"
    _LOG_TO_FILE=true
    
    # Write header to log file
    {
      echo "================================================================================"
      echo "Log started: $(date +'%Y-%m-%d %H:%M:%S %Z')"
      echo "Script: ${0}"
      echo "PID: $$"
      echo "User: ${USER:-unknown}"
      echo "Host: ${HOSTNAME:-unknown}"
      echo "Log Level: ${log_level_name}"
      echo "================================================================================"
    } >> "$_LOG_FILE" 2>/dev/null || _LOG_TO_FILE=false
  fi
}

###############################################################################
# Get current timestamp in ISO 8601 format with timezone
###############################################################################
_log_timestamp() {
  date +'%Y-%m-%d %H:%M:%S%z'
}

###############################################################################
# Internal logging function
#
# Args:
#   $1 - Log level (numeric)
#   $2 - Log level name (string)
#   $3 - Message
#   $4 - Output stream (stdout/stderr)
###############################################################################
_log() {
  local level=$1
  local level_name=$2
  local message=$3
  local stream=$4
  
  # Check if this message should be logged based on level
  if (( level < _LOG_LEVEL )); then
    return 0
  fi
  
  local timestamp
  timestamp=$(_log_timestamp)
  local formatted_msg="[${timestamp}] [${level_name}] ${message}"
  
  # Output to console
  if [[ "$stream" == "stderr" ]]; then
    echo "$formatted_msg" >&2
  else
    echo "$formatted_msg"
  fi
  
  # Output to file if enabled
  if [[ "$_LOG_TO_FILE" == "true" && -n "$_LOG_FILE" ]]; then
    echo "$formatted_msg" >> "$_LOG_FILE" 2>/dev/null || true
  fi
}

###############################################################################
# Public logging functions
###############################################################################

log_debug() {
  _log ${LOG_LEVEL_DEBUG} "DEBUG" "$*" "stderr"
}

log_info() {
  _log ${LOG_LEVEL_INFO} "INFO" "$*" "stderr"
}

log_warn() {
  _log ${LOG_LEVEL_WARN} "WARN" "$*" "stderr"
}

log_error() {
  _log ${LOG_LEVEL_ERROR} "ERROR" "$*" "stderr"
}

###############################################################################
# Log a separator line (useful for visual separation in logs)
###############################################################################
log_separator() {
  local char="${1:--}"
  local length="${2:-80}"
  local line
  line=$(printf '%*s' "$length" | tr ' ' "$char")
  log_info "$line"
}

###############################################################################
# Log command execution (useful for debugging)
#
# Args:
#   $@ - Command to log
###############################################################################
log_command() {
  if (( LOG_LEVEL_DEBUG >= _LOG_LEVEL )); then
    log_debug "Executing: $*"
  fi
}

###############################################################################
# Log API call details (respects DEBUG_API_CALLS setting)
#
# Args:
#   $1 - HTTP method
#   $2 - URL
#   $3 - Optional: Request body (will be truncated if too long)
###############################################################################
log_api_call() {
  local method=$1
  local url=$2
  local body=${3:-}
  
  if [[ "${DEBUG_API_CALLS:-false}" == "true" ]]; then
    log_debug "API Call: ${method} ${url}"
    if [[ -n "$body" ]]; then
      # Truncate body if too long
      if (( ${#body} > 500 )); then
        log_debug "Request Body: ${body:0:500}... (truncated)"
      else
        log_debug "Request Body: ${body}"
      fi
    fi
  fi
}

###############################################################################
# Log API response (respects DEBUG_API_CALLS setting)
#
# Args:
#   $1 - HTTP status code
#   $2 - Response body (will be truncated if too long)
###############################################################################
log_api_response() {
  local status=$1
  local body=${2:-}
  
  if [[ "${DEBUG_API_CALLS:-false}" == "true" ]]; then
    log_debug "API Response: HTTP ${status}"
    if [[ -n "$body" ]]; then
      # Truncate body if too long
      if (( ${#body} > 500 )); then
        log_debug "Response Body: ${body:0:500}... (truncated)"
      else
        log_debug "Response Body: ${body}"
      fi
    fi
  fi
}

###############################################################################
# Get the current log file path
###############################################################################
log_get_file() {
  echo "$_LOG_FILE"
}

###############################################################################
# Clean up old log files based on retention policy
#
# Args:
#   $1 - Optional: retention days (defaults to LOG_RETENTION_DAYS)
###############################################################################
log_cleanup_old_files() {
  local retention_days="${1:-${LOG_RETENTION_DAYS:-30}}"
  local log_dir="${LOG_DIR:-./logs}"
  
  if [[ ! -d "$log_dir" ]]; then
    return 0
  fi
  
  log_info "Cleaning up log files older than ${retention_days} days in ${log_dir}"
  
  # Find and delete old log files
  local deleted_count=0
  while IFS= read -r -d '' file; do
    rm -f "$file" && ((deleted_count++))
  done < <(find "$log_dir" -name "*.log" -type f -mtime "+${retention_days}" -print0 2>/dev/null)
  
  if (( deleted_count > 0 )); then
    log_info "Deleted ${deleted_count} old log file(s)"
  else
    log_debug "No old log files to clean up"
  fi
}

###############################################################################
# Finalize logging (call at script exit)
###############################################################################
log_finalize() {
  if [[ "$_LOG_TO_FILE" == "true" && -n "$_LOG_FILE" ]]; then
    {
      echo "================================================================================"
      echo "Log ended: $(date +'%Y-%m-%d %H:%M:%S %Z')"
      echo "================================================================================"
    } >> "$_LOG_FILE" 2>/dev/null || true
  fi
}

# Export functions for use in subshells
export -f log_init log_debug log_info log_warn log_error log_separator
export -f log_command log_api_call log_api_response log_get_file
export -f log_cleanup_old_files log_finalize

# Made with Bob
