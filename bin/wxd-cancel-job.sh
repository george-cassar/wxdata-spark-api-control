#!/usr/bin/env bash
###############################################################################
# watsonx.data Spark Job Cancellation Script
#
# Cancels a running Spark application on watsonx.data.
# This script is designed for integration with orchestration tools like
# Control-M, LSAM, or other job schedulers.
#
# Usage:
#   wxd-cancel-job.sh [OPTIONS]
#
# Options:
#   -i, --app-id ID          Application ID (required)
#   -e, --env FILE           Path to .env file (default: .env)
#   -f, --force              Force cancellation without confirmation
#   -h, --help               Show this help message
#
# Exit Codes:
#   0   - Job canceled successfully
#   2   - Validation error
#   4   - Cancellation failed
#   20  - API error
#   21  - Authentication error
#
# Example:
#   wxd-cancel-job.sh --app-id abc123 --force
###############################################################################

set -euo pipefail

# Get script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

# Source utility libraries
source "${PROJECT_ROOT}/lib/logging.sh"
source "${PROJECT_ROOT}/lib/common.sh"

###############################################################################
# Global Variables
###############################################################################
APP_ID=""
ENV_FILE="${PROJECT_ROOT}/.env"
FORCE=false
VERBOSE=false

###############################################################################
# Show usage information
###############################################################################
show_usage() {
  cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Cancel a running Spark application on watsonx.data.

Options:
  -i, --app-id ID          Application ID (required)
  -e, --env FILE           Path to .env file (default: .env)
  -f, --force              Force cancellation without confirmation
  -v, --verbose            Enable verbose/debug output
  -h, --help               Show this help message

Exit Codes:
  0   - Job canceled successfully
  2   - Validation error
  4   - Cancellation failed
  20  - API error
  21  - Authentication error

Example:
  $(basename "$0") --app-id abc123 --force

Environment Variables:
  All configuration should be set in .env file. See .env.template for details.

EOF
}

###############################################################################
# Parse command line arguments
###############################################################################
parse_arguments() {
  while [[ $# -gt 0 ]]; do
    case $1 in
      -i|--app-id)
        APP_ID="$2"
        shift 2
        ;;
      -e|--env)
        ENV_FILE="$2"
        shift 2
        ;;
      -f|--force)
        FORCE=true
        shift
        ;;
      -v|--verbose)
        VERBOSE=true
        shift
        ;;
      -h|--help)
        show_usage
        exit 0
        ;;
      *)
        log_error "Unknown option: $1"
        show_usage
        exit ${EXIT_VALIDATION_ERROR}
        ;;
    esac
  done
  
  # Validate required arguments
  if [[ -z "$APP_ID" ]]; then
    log_error "Application ID is required. Use -i or --app-id option."
    show_usage
    exit ${EXIT_VALIDATION_ERROR}
  fi
}

###############################################################################
# Get current job status
#
# Args:
#   $1 - Application ID
# Returns:
#   Job state
###############################################################################
get_current_state() {
  local app_id=$1
  
  log_debug "Fetching current state for application: ${app_id}"
  
  local details_url="https://${CPD_HOST}/lakehouse/api/${API_VER:-v3}/spark_engines/${SPARK_ENGINE_ID}/applications/${app_id}"
  
  local response
  response=$(http_request "GET" "$details_url")
  
  local state
  state=$(json_get "$response" ".state")
  
  echo "$state"
}

###############################################################################
# Cancel job on watsonx.data
#
# Args:
#   $1 - Application ID
###############################################################################
cancel_job() {
  local app_id=$1
  
  log_info "Canceling Spark application: ${app_id}"
  
  # Build cancellation URL
  local cancel_url="https://${CPD_HOST}/lakehouse/api/${API_VER:-v3}/spark_engines/${SPARK_ENGINE_ID}/applications/${app_id}"
  
  log_debug "Cancellation URL: ${cancel_url}"
  
  # Send DELETE request
  local response
  response=$(http_request "DELETE" "$cancel_url")
  
  log_info "Cancellation request sent successfully"
  
  # Verify cancellation by checking state
  log_debug "Verifying cancellation..."
  sleep 2
  
  local new_state
  new_state=$(get_current_state "$app_id") || true
  
  if [[ "$new_state" == "KILLED" || "$new_state" == "CANCELED" || "$new_state" == "CANCELLED" ]]; then
    log_info "Job successfully canceled (state: ${new_state})"
  else
    log_warn "Job state after cancellation: ${new_state}"
    log_warn "Cancellation may still be in progress"
  fi
}

###############################################################################
# Confirm cancellation with user
#
# Args:
#   $1 - Application ID
#   $2 - Current state
# Returns:
#   0 if confirmed, 1 if canceled
###############################################################################
confirm_cancellation() {
  local app_id=$1
  local state=$2
  
  echo ""
  echo "WARNING: You are about to cancel the following job:"
  echo "  Application ID: ${app_id}"
  echo "  Current State: ${state}"
  echo ""
  read -p "Are you sure you want to cancel this job? (yes/no): " -r
  echo ""
  
  if [[ $REPLY =~ ^[Yy][Ee][Ss]$ ]]; then
    return 0
  else
    log_info "Cancellation aborted by user"
    return 1
  fi
}

###############################################################################
# Cleanup function
###############################################################################
cleanup() {
  log_finalize
}

###############################################################################
# Main execution
###############################################################################
main() {
  # Setup cleanup trap
  setup_cleanup_trap cleanup
  
  # Parse arguments
  parse_arguments "$@"
  
  # Enable debug logging if verbose flag is set (before log_init)
  if [[ "$VERBOSE" == "true" ]]; then
    export LOG_LEVEL=DEBUG
    export DEBUG_API_CALLS=true
  fi
  
  # Initialize logging
  log_init
  
  if [[ "$VERBOSE" == "true" ]]; then
    log_debug "Verbose mode enabled - DEBUG logging active"
  fi
  
  log_separator "=" 80
  log_info "watsonx.data Spark Job Cancellation"
  log_separator "=" 80
  
  # Load environment
  load_env_file "$ENV_FILE"
  
  # Validate environment
  validate_environment
  
  # Check dependencies
  require_command curl
  if ! command_exists jq && ! command_exists python3; then
    log_error "Either jq or python3 is required for JSON parsing"
    exit ${EXIT_MISSING_DEPENDENCY}
  fi
  
  # Get current job state
  log_info "Checking current job state..."
  local current_state
  current_state=$(get_current_state "$APP_ID")
  
  log_info "Current state: ${current_state}"
  
  # Check if job is already in a terminal state
  case "$current_state" in
    FINISHED|FAILED|KILLED|CANCELED|CANCELLED)
      log_warn "Job is already in terminal state: ${current_state}"
      log_warn "No cancellation needed"
      exit ${EXIT_SUCCESS}
      ;;
  esac
  
  # Confirm cancellation unless force flag is set
  if [[ "$FORCE" != "true" ]]; then
    if ! confirm_cancellation "$APP_ID" "$current_state"; then
      exit ${EXIT_SUCCESS}
    fi
  fi
  
  # Cancel the job
  cancel_job "$APP_ID"
  
  log_separator "=" 80
  log_info "Job cancellation completed"
  log_info "Application ID: ${APP_ID}"
  log_separator "=" 80
  
  exit ${EXIT_SUCCESS}
}

# Run main function
main "$@"

# Made with Bob
