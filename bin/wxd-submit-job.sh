#!/usr/bin/env bash
###############################################################################
# watsonx.data Spark Job Submission Script
#
# Submits a Spark application to watsonx.data and returns the application ID.
# This script is designed for integration with orchestration tools like
# Control-M, LSAM, or other job schedulers.
#
# Usage:
#   wxd-submit-job.sh [OPTIONS]
#
# Options:
#   -p, --payload FILE       Path to job payload JSON file (required)
#   -n, --name NAME          Job name (optional, auto-generated if not provided)
#   -e, --env FILE           Path to .env file (default: .env)
#   -o, --output FILE        Output file for application ID (default: stdout)
#   -h, --help               Show this help message
#
# Exit Codes:
#   0   - Success (job submitted)
#   2   - Validation error
#   3   - Missing dependency
#   4   - Submission failed
#   20  - API error
#   21  - Authentication error
#
# Example:
#   wxd-submit-job.sh --payload payloads/my-job.json --name MY_JOB_001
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
OUTPUT_FILE=""
VERBOSE=false

###############################################################################
# Show usage information
###############################################################################
show_usage() {
  cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Submit a Spark application to watsonx.data.

Options:
  -p, --payload FILE       Path to job payload JSON file (required)
  -n, --name NAME          Job name (optional, auto-generated if not provided)
  -e, --env FILE           Path to .env file (default: .env)
  -o, --output FILE        Output file for application ID (default: stdout)
  -v, --verbose            Enable verbose/debug output
  -h, --help               Show this help message

Exit Codes:
  0   - Success (job submitted)
  2   - Validation error
  3   - Missing dependency
  4   - Submission failed
  20  - API error
  21  - Authentication error

Example:
  $(basename "$0") --payload payloads/my-job.json --name MY_JOB_001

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
      -o|--output)
        OUTPUT_FILE="$2"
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
  if [[ -z "$PAYLOAD_FILE" ]]; then
    log_error "Payload file is required. Use -p or --payload option."
    show_usage
    exit ${EXIT_VALIDATION_ERROR}
  fi
}

###############################################################################
# Submit Spark job to watsonx.data
#
# Returns:
#   Application ID on success
###############################################################################
submit_job() {
  local payload_file=$1
  local job_name=$2
  
  log_info "Submitting Spark job to watsonx.data"
  log_info "Engine: ${SPARK_ENGINE_ID}"
  log_info "Payload: ${payload_file}"
  if [[ -n "$job_name" ]]; then
    log_info "Job Name: ${job_name}"
  fi
  
  # Read payload file
  local payload
  payload=$(cat "$payload_file") || {
    log_error "Failed to read payload file: ${payload_file}"
    exit ${EXIT_VALIDATION_ERROR}
  }
  
  # Validate JSON
  if ! json_get "$payload" ".application_details" >/dev/null 2>&1; then
    log_error "Invalid JSON in payload file: ${payload_file}"
    exit ${EXIT_VALIDATION_ERROR}
  fi
  
  # Build submission URL
  local submit_url="https://${CPD_HOST}/lakehouse/api/${API_VER:-v3}/spark_engines/${SPARK_ENGINE_ID}/applications"
  
  log_debug "Submission URL: ${submit_url}"
  
  # Submit job
  local response
  response=$(http_request "POST" "$submit_url" "$payload")
  
  # Extract application ID
  local app_id
  app_id=$(json_get "$response" ".id")
  
  if [[ -z "$app_id" ]]; then
    log_error "Failed to extract application ID from response"
    log_error "Response: ${response}"
    exit ${EXIT_SUBMISSION_FAILED}
  fi
  
  # Extract initial state
  local initial_state
  initial_state=$(json_get "$response" ".state")
  
  log_info "Job submitted successfully"
  log_info "Application ID: ${app_id}"
  log_info "Initial State: ${initial_state}"
  
  # Save metadata
  local metadata
  metadata=$(cat <<EOF
{
  "job_name": "${job_name}",
  "payload_file": "${payload_file}",
  "submission_time": "$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
}
EOF
)
  save_job_metadata "${job_name}" "${app_id}" "${initial_state}" "${metadata}"
  
  echo "$app_id"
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
  log_info "watsonx.data Spark Job Submission"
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
  
  # Validate payload file
  require_file "$PAYLOAD_FILE" "Job payload file"
  
  # Generate job name if not provided
  if [[ -z "$JOB_NAME" ]]; then
    JOB_NAME=$(generate_job_id)
    log_debug "Generated job name: ${JOB_NAME}"
  fi
  
  # Ensure required directories exist
  ensure_directory "$(dirname "${JOB_METADATA_FILE:-./job_metadata.json}")"
  
  # Submit job
  local app_id
  app_id=$(submit_job "$PAYLOAD_FILE" "$JOB_NAME")
  
  # Output application ID
  if [[ -n "$OUTPUT_FILE" ]]; then
    echo "$app_id" > "$OUTPUT_FILE"
    log_info "Application ID written to: ${OUTPUT_FILE}"
  else
    echo "$app_id"
  fi
  
  log_separator "=" 80
  log_info "Job submission completed successfully"
  log_info "Application ID: ${app_id}"
  log_separator "=" 80
  
  exit ${EXIT_SUCCESS}
}

# Run main function
main "$@"

# Made with Bob
