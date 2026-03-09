#!/usr/bin/env bash

###############################################################################
# watsonx.data Spark Job Orchestration - Main Script
#
# Complete end-to-end job lifecycle management: submit, monitor, and report.
# This is the primary script for Control-M/LSAM integration.
#
# Usage:
#   wxd-run-job.sh [OPTIONS]
#
# Options:
#   -p, --payload FILE       Path to job payload JSON file (required)
#   -n, --name NAME          Job name (optional, auto-generated if not provided)
#   -e, --env FILE           Path to .env file (default: .env)
#   -t, --timeout SECONDS    Maximum wait time (default: from .env)
#   -i, --interval SECONDS   Poll interval (default: from .env)
#   -w, --no-wait            Submit job and exit without waiting
#   -h, --help               Show this help message
#
# Exit Codes:
#   0   - Job completed successfully
#   2   - Validation error
#   3   - Missing dependency
#   4   - Submission failed
#   10  - Job finished with non-zero return code
#   11  - Job failed/killed/canceled
#   20  - API error
#   21  - Authentication error
#   124 - Timeout waiting for job completion
#
# Example:
#   wxd-run-job.sh --payload payloads/my-job.json --name MY_JOB_001
#
# Control-M Integration:
#   This script is designed to be called directly from Control-M job definitions.
#   Set environment variables in Control-M or source .env file in job script.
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
PAYLOAD_FILE=""
JOB_NAME=""
ENV_FILE="${PROJECT_ROOT}/.env"
TIMEOUT_SEC=""
POLL_INTERVAL=""
WAIT_FOR_COMPLETION=true
APP_ID=""
VERBOSE=false

###############################################################################
# Show usage information
###############################################################################
show_usage() {
  cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Submit and monitor a Spark application on watsonx.data.

Options:
  -p, --payload FILE       Path to job payload JSON file (required)
  -n, --name NAME          Job name (optional, auto-generated if not provided)
  -e, --env FILE           Path to .env file (default: .env)
  -t, --timeout SECONDS    Maximum wait time (default: from .env)
  -i, --interval SECONDS   Poll interval (default: from .env)
  -w, --no-wait            Submit job and exit without waiting
  -v, --verbose            Enable verbose/debug output
  -h, --help               Show this help message

Exit Codes:
  0   - Job completed successfully
  2   - Validation error
  3   - Missing dependency
  4   - Submission failed
  10  - Job finished with non-zero return code
  11  - Job failed/killed/canceled
  20  - API error
  21  - Authentication error
  124 - Timeout waiting for job completion

Example:
  $(basename "$0") --payload payloads/my-job.json --name MY_JOB_001

Control-M Integration:
  This script is designed to be called directly from Control-M job definitions.
  Set environment variables in Control-M or source .env file in job script.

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
      -p|--payload)
        PAYLOAD_FILE="$2"
        shift 2
        ;;
      -n|--name)
        JOB_NAME="$2"
        shift 2
        ;;
      -e|--env)
        ENV_FILE="$2"
        shift 2
        ;;
      -t|--timeout)
        TIMEOUT_SEC="$2"
        shift 2
        ;;
      -i|--interval)
        POLL_INTERVAL="$2"
        shift 2
        ;;
      -w|--no-wait)
        WAIT_FOR_COMPLETION=false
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
  if [[ -z "$PAYLOAD_FILE" ]]; then
    log_error "Payload file is required. Use -p or --payload option."
    show_usage
    exit ${EXIT_VALIDATION_ERROR}
  fi
}

###############################################################################
# Submit job and return application ID
#
# Returns:
#   Application ID
###############################################################################
submit_job() {
  log_info "Submitting Spark job..."
  
  # Use wxd-submit-job.sh script
  local submit_script="${SCRIPT_DIR}/wxd-submit-job.sh"
  
  if [[ ! -x "$submit_script" ]]; then
    chmod +x "$submit_script"
  fi
  
  local app_id
  local submit_args=(
    --payload "$PAYLOAD_FILE"
    --name "$JOB_NAME"
    --env "$ENV_FILE"
  )
  
  # Pass verbose flag if enabled
  if [[ "$VERBOSE" == "true" ]]; then
    submit_args+=(--verbose)
  fi
  
  # Capture only stdout (the app ID)
  # All log messages go to stderr, so stdout only contains the app_id
  app_id=$("$submit_script" "${submit_args[@]}")
  
  if [[ -z "$app_id" ]]; then
    log_error "Failed to extract application ID from submission"
    exit ${EXIT_SUBMISSION_FAILED}
  fi
  
  echo "$app_id"
}

###############################################################################
# Monitor job until completion or timeout
#
# Args:
#   $1 - Application ID
#   $2 - Timeout in seconds
#   $3 - Poll interval in seconds
# Returns:
#   Exit code based on job outcome
###############################################################################
monitor_job() {
  local app_id=$1
  local timeout=$2
  local interval=$3
  
  log_info "Monitoring job: ${app_id}"
  log_info "Timeout: ${timeout}s, Poll interval: ${interval}s"
  
  local start_time
  start_time=$(date +%s)
  
  local details_url="https://${CPD_HOST}/lakehouse/api/${API_VER:-v3}/spark_engines/${SPARK_ENGINE_ID}/applications/${app_id}"
  
  while true; do
    local current_time
    current_time=$(date +%s)
    local elapsed=$((current_time - start_time))
    
    # Check timeout
    if (( elapsed > timeout )); then
      log_error "Timeout after ${timeout}s waiting for job completion"
      log_error "Application ID: ${app_id}"
      log_error "Last known state: checking..."
      
      # Try to get final state
      local final_response
      final_response=$(http_request "GET" "$details_url" 2>&1) || true
      local final_state
      final_state=$(json_get "$final_response" ".state" 2>&1) || final_state="UNKNOWN"
      log_error "Final state: ${final_state}"
      
      exit ${EXIT_TIMEOUT}
    fi
    
    # Get current job status
    local response
    response=$(http_request "GET" "$details_url")
    
    local state return_code
    state=$(json_get "$response" ".state")
    return_code=$(json_get "$response" ".return_code")
    
    log_info "Application ${app_id}: state=${state} elapsed=${elapsed}s"
    
    # Check for terminal states
    case "$state" in
      FINISHED)
        if [[ "${return_code}" == "0" ]]; then
          log_info "Job completed successfully (return_code=0)"
          return ${EXIT_SUCCESS}
        else
          log_error "Job finished with non-zero return code: ${return_code}"
          return ${EXIT_JOB_FAILED}
        fi
        ;;
      FAILED|KILLED|CANCELED|CANCELLED|ERROR)
        log_error "Job ended in failure state: ${state}"
        if [[ -n "$return_code" ]]; then
          log_error "Return code: ${return_code}"
        fi
        return ${EXIT_JOB_KILLED}
        ;;
      ACCEPTED|STARTING|RUNNING|SUBMITTED)
        # Job still in progress, continue monitoring
        sleep "$interval"
        ;;
      *)
        log_warn "Unknown job state: ${state}, continuing to monitor..."
        sleep "$interval"
        ;;
    esac
  done
}

###############################################################################
# Cleanup function - called on exit
###############################################################################
cleanup() {
  local exit_code=$?
  
  log_debug "Cleanup: exit_code=${exit_code}"
  
  # If job was submitted and failed, log the application ID for reference
  if [[ -n "$APP_ID" ]] && (( exit_code != 0 )); then
    log_error "Job failed. Application ID for reference: ${APP_ID}"
    log_error "Use 'wxd-check-job.sh --app-id ${APP_ID}' to check status"
    log_error "Use 'wxd-cancel-job.sh --app-id ${APP_ID}' to cancel if needed"
  fi
  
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
  log_info "watsonx.data Spark Job Orchestration"
  log_separator "=" 80
  
  # Load environment
  load_env_file "$ENV_FILE"
  
  # Set defaults from environment if not provided
  TIMEOUT_SEC="${TIMEOUT_SEC:-${POLL_TIMEOUT_SEC:-1800}}"
  POLL_INTERVAL="${POLL_INTERVAL:-${POLL_INTERVAL_SEC:-5}}"
  
  # Validate environment
  validate_environment
  
  # Check dependencies
  require_command curl
  if ! command_exists jq && ! command_exists python3; then
    log_error "Either jq or python3 is required for JSON parsing"
    exit ${EXIT_MISSING_DEPENDENCY}
  fi
  
  # Validate payload file
  require_file "$PAYLOAD_FILE" "Job payload file"
  
  # Generate job name if not provided
  if [[ -z "$JOB_NAME" ]]; then
    JOB_NAME=$(generate_job_id)
    log_debug "Generated job name: ${JOB_NAME}"
  fi
  
  # Ensure required directories exist
  ensure_directory "$(dirname "${JOB_METADATA_FILE:-./job_metadata.json}")"
  
  # Make scripts executable
  chmod +x "${SCRIPT_DIR}/wxd-submit-job.sh" 2>/dev/null || true
  chmod +x "${SCRIPT_DIR}/wxd-check-job.sh" 2>/dev/null || true
  chmod +x "${SCRIPT_DIR}/wxd-cancel-job.sh" 2>/dev/null || true
  
  # Submit job
  log_separator "-" 80
  APP_ID=$(submit_job)
  log_info "Job submitted successfully"
  log_info "Application ID: ${APP_ID}"
  log_separator "-" 80
  
  # If no-wait flag is set, exit after submission
  if [[ "$WAIT_FOR_COMPLETION" == "false" ]]; then
    log_info "No-wait mode: exiting without monitoring"
    log_info "Use 'wxd-check-job.sh --app-id ${APP_ID}' to check status"
    echo "${APP_ID}"
    exit ${EXIT_SUCCESS}
  fi
  
  # Monitor job until completion
  log_separator "-" 80
  monitor_job "$APP_ID" "$TIMEOUT_SEC" "$POLL_INTERVAL"
  local job_exit_code=$?
  log_separator "-" 80
  
  # Final status
  if (( job_exit_code == 0 )); then
    log_separator "=" 80
    log_info "JOB COMPLETED SUCCESSFULLY"
    log_info "Application ID: ${APP_ID}"
    log_info "Job Name: ${JOB_NAME}"
    log_separator "=" 80
  else
    log_separator "=" 80
    log_error "JOB FAILED"
    log_error "Application ID: ${APP_ID}"
    log_error "Job Name: ${JOB_NAME}"
    log_error "Exit Code: ${job_exit_code}"
    log_separator "=" 80
  fi
  
  exit $job_exit_code
}

# Run main function
main "$@"

# Made with Bob
