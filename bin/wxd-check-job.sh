#!/usr/bin/env bash
###############################################################################
# watsonx.data Spark Job Status Checker
#
# Checks the status of a Spark application running on watsonx.data.
# This script is designed for integration with orchestration tools like
# Control-M, LSAM, or other job schedulers.
#
# Usage:
#   wxd-check-job.sh [OPTIONS]
#
# Options:
#   -i, --app-id ID          Application ID (required)
#   -e, --env FILE           Path to .env file (default: .env)
#   -f, --format FORMAT      Output format: text|json (default: text)
#   -v, --verbose            Show detailed information
#   -h, --help               Show this help message
#
# Exit Codes:
#   0   - Job is running or completed successfully
#   10  - Job finished with non-zero return code
#   11  - Job failed/killed/canceled
#   20  - API error
#   21  - Authentication error
#
# Example:
#   wxd-check-job.sh --app-id abc123 --format json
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
OUTPUT_FORMAT="text"
VERBOSE=false

###############################################################################
# Show usage information
###############################################################################
show_usage() {
  cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Check the status of a Spark application on watsonx.data.

Options:
  -i, --app-id ID          Application ID (required)
  -e, --env FILE           Path to .env file (default: .env)
  -f, --format FORMAT      Output format: text|json (default: text)
  -v, --verbose            Show detailed information
  -h, --help               Show this help message

Exit Codes:
  0   - Job is running or completed successfully
  10  - Job finished with non-zero return code
  11  - Job failed/killed/canceled
  20  - API error
  21  - Authentication error

Example:
  $(basename "$0") --app-id abc123 --format json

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
      -f|--format)
        OUTPUT_FORMAT="$2"
        shift 2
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
  
  # Validate output format
  if [[ "$OUTPUT_FORMAT" != "text" && "$OUTPUT_FORMAT" != "json" ]]; then
    log_error "Invalid output format: ${OUTPUT_FORMAT}. Use 'text' or 'json'."
    exit ${EXIT_VALIDATION_ERROR}
  fi
}

###############################################################################
# Get job status from watsonx.data
#
# Args:
#   $1 - Application ID
# Returns:
#   Job details JSON
###############################################################################
get_job_status() {
  local app_id=$1
  
  log_debug "Fetching status for application: ${app_id}"
  
  # Build details URL
  local details_url="https://${CPD_HOST}/lakehouse/api/${API_VER:-v3}/spark_engines/${SPARK_ENGINE_ID}/applications/${app_id}"
  
  # Get job details
  local response
  response=$(http_request "GET" "$details_url")
  
  echo "$response"
}

###############################################################################
# Format output as text
#
# Args:
#   $1 - Job details JSON
###############################################################################
format_text_output() {
  local details=$1
  
  local app_id state return_code spark_version
  app_id=$(json_get "$details" ".id")
  state=$(json_get "$details" ".state")
  return_code=$(json_get "$details" ".return_code")
  spark_version=$(json_get "$details" ".spark_version")
  
  echo "Application ID: ${app_id}"
  echo "State: ${state}"
  echo "Spark Version: ${spark_version}"
  
  if [[ -n "$return_code" ]]; then
    echo "Return Code: ${return_code}"
  fi
  
  if [[ "$VERBOSE" == "true" ]]; then
    local submission_time start_time end_time
    submission_time=$(json_get "$details" ".submission_time")
    start_time=$(json_get "$details" ".start_time")
    end_time=$(json_get "$details" ".end_time")
    
    if [[ -n "$submission_time" ]]; then
      echo "Submission Time: ${submission_time}"
    fi
    if [[ -n "$start_time" ]]; then
      echo "Start Time: ${start_time}"
    fi
    if [[ -n "$end_time" ]]; then
      echo "End Time: ${end_time}"
    fi
    
    # Show application details if available
    local app_name driver_cores driver_memory
    app_name=$(json_get "$details" ".application_details.conf.\"spark.app.name\"")
    driver_cores=$(json_get "$details" ".application_details.conf.\"spark.driver.cores\"")
    driver_memory=$(json_get "$details" ".application_details.conf.\"spark.driver.memory\"")
    
    if [[ -n "$app_name" ]]; then
      echo "Application Name: ${app_name}"
    fi
    if [[ -n "$driver_cores" ]]; then
      echo "Driver Cores: ${driver_cores}"
    fi
    if [[ -n "$driver_memory" ]]; then
      echo "Driver Memory: ${driver_memory}"
    fi
  fi
}

###############################################################################
# Format output as JSON
#
# Args:
#   $1 - Job details JSON
###############################################################################
format_json_output() {
  local details=$1
  
  if [[ "$VERBOSE" == "true" ]]; then
    # Pretty print full JSON
    json_pretty "$details"
  else
    # Extract key fields only
    local app_id state return_code spark_version
    app_id=$(json_get "$details" ".id")
    state=$(json_get "$details" ".state")
    return_code=$(json_get "$details" ".return_code")
    spark_version=$(json_get "$details" ".spark_version")
    
    cat <<EOF
{
  "application_id": "${app_id}",
  "state": "${state}",
  "return_code": "${return_code}",
  "spark_version": "${spark_version}"
}
EOF
  fi
}

###############################################################################
# Determine exit code based on job state
#
# Args:
#   $1 - Job state
#   $2 - Return code (if available)
# Returns:
#   Appropriate exit code
###############################################################################
determine_exit_code() {
  local state=$1
  local return_code=${2:-}
  
  case "$state" in
    FINISHED)
      if [[ "${return_code}" == "0" ]]; then
        return ${EXIT_SUCCESS}
      else
        log_warn "Job finished with non-zero return code: ${return_code}"
        return ${EXIT_JOB_FAILED}
      fi
      ;;
    FAILED|KILLED|CANCELED|CANCELLED|ERROR)
      log_warn "Job ended in failure state: ${state}"
      return ${EXIT_JOB_KILLED}
      ;;
    ACCEPTED|STARTING|RUNNING|SUBMITTED)
      # Job is still in progress
      return ${EXIT_SUCCESS}
      ;;
    *)
      log_warn "Unknown job state: ${state}"
      return ${EXIT_SUCCESS}
      ;;
  esac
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
  
  log_debug "Checking job status for application: ${APP_ID}"
  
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
  
  # Get job status
  local job_details
  job_details=$(get_job_status "$APP_ID")
  
  # Extract state and return code
  local state return_code
  state=$(json_get "$job_details" ".state")
  return_code=$(json_get "$job_details" ".return_code")
  
  log_info "Application ${APP_ID} state: ${state}"
  
  # Format and output results
  case "$OUTPUT_FORMAT" in
    text)
      format_text_output "$job_details"
      ;;
    json)
      format_json_output "$job_details"
      ;;
  esac
  
  # Determine exit code
  determine_exit_code "$state" "$return_code"
  local exit_code=$?
  
  log_debug "Exiting with code: ${exit_code}"
  exit $exit_code
}

# Run main function
main "$@"

# Made with Bob
