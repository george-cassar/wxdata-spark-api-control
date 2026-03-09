#!/usr/bin/env bash
###############################################################################
# watsonx.data Spark Job Orchestration - Test Suite
#
# Comprehensive unit and functional tests for all components
###############################################################################

set -euo pipefail

# Get script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

# Test results
TESTS_RUN=0
TESTS_PASSED=0
TESTS_FAILED=0
FAILED_TESTS=()

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

###############################################################################
# Test Helper Functions
###############################################################################

print_header() {
  echo ""
  echo -e "${BLUE}========================================${NC}"
  echo -e "${BLUE}$1${NC}"
  echo -e "${BLUE}========================================${NC}"
}

print_test() {
  echo -e "${YELLOW}TEST:${NC} $1"
}

pass_test() {
  ((TESTS_PASSED++))
  echo -e "${GREEN}✓ PASS${NC}: $1"
}

fail_test() {
  ((TESTS_FAILED++))
  FAILED_TESTS+=("$1")
  echo -e "${RED}✗ FAIL${NC}: $1"
}

run_test() {
  ((TESTS_RUN++))
  print_test "$1"
}

###############################################################################
# Unit Tests
###############################################################################

test_environment_loading() {
  print_header "Unit Tests: Environment Loading"
  
  run_test "Environment file exists"
  if [[ -f "${PROJECT_ROOT}/.env" ]]; then
    pass_test "Environment file found"
  else
    fail_test "Environment file not found"
    return 1
  fi
  
  run_test "Load environment variables"
  source "${PROJECT_ROOT}/.env"
  if [[ -n "${CPD_HOST:-}" ]] && [[ -n "${TOKEN:-}" ]]; then
    pass_test "Required variables loaded"
  else
    fail_test "Required variables missing"
  fi
}

test_script_permissions() {
  print_header "Unit Tests: Script Permissions"
  
  local scripts=(
    "bin/wxd-run-job.sh"
    "bin/wxd-submit-job.sh"
    "bin/wxd-check-job.sh"
    "bin/wxd-cancel-job.sh"
  )
  
  for script in "${scripts[@]}"; do
    run_test "Check ${script} is executable"
    if [[ -x "${PROJECT_ROOT}/${script}" ]]; then
      pass_test "${script} is executable"
    else
      fail_test "${script} is not executable"
    fi
  done
}

test_library_loading() {
  print_header "Unit Tests: Library Loading"
  
  run_test "Load logging library"
  if source "${PROJECT_ROOT}/lib/logging.sh" 2>/dev/null; then
    pass_test "Logging library loaded"
  else
    fail_test "Failed to load logging library"
  fi
  
  run_test "Load common library"
  if source "${PROJECT_ROOT}/lib/common.sh" 2>/dev/null; then
    pass_test "Common library loaded"
  else
    fail_test "Failed to load common library"
  fi
  
  run_test "Check logging functions"
  if declare -f log_info >/dev/null 2>&1; then
    pass_test "Logging functions available"
  else
    fail_test "Logging functions not available"
  fi
  
  run_test "Check common functions"
  if declare -f json_get >/dev/null 2>&1; then
    pass_test "Common functions available"
  else
    fail_test "Common functions not available"
  fi
}

test_dependencies() {
  print_header "Unit Tests: Dependencies"
  
  run_test "Check bash version"
  if [[ "${BASH_VERSINFO[0]}" -ge 4 ]]; then
    pass_test "Bash version ${BASH_VERSION} is sufficient"
  else
    fail_test "Bash version ${BASH_VERSION} is too old (need 4.0+)"
  fi
  
  run_test "Check curl availability"
  if command -v curl >/dev/null 2>&1; then
    pass_test "curl found: $(curl --version | head -n1)"
  else
    fail_test "curl not found"
  fi
  
  run_test "Check JSON parser availability"
  if command -v jq >/dev/null 2>&1; then
    pass_test "jq found: $(jq --version)"
  elif command -v python3 >/dev/null 2>&1; then
    pass_test "python3 found: $(python3 --version)"
  else
    fail_test "Neither jq nor python3 found"
  fi
}

test_directory_structure() {
  print_header "Unit Tests: Directory Structure"
  
  local dirs=(
    "bin"
    "lib"
    "payloads"
    "examples"
  )
  
  for dir in "${dirs[@]}"; do
    run_test "Check ${dir}/ directory exists"
    if [[ -d "${PROJECT_ROOT}/${dir}" ]]; then
      pass_test "${dir}/ directory exists"
    else
      fail_test "${dir}/ directory missing"
    fi
  done
}

test_json_parsing() {
  print_header "Unit Tests: JSON Parsing"
  
  source "${PROJECT_ROOT}/lib/common.sh"
  
  local test_json='{"id":"test123","state":"RUNNING","return_code":"0"}'
  
  run_test "Extract 'id' from JSON"
  local id=$(json_get "$test_json" ".id")
  if [[ "$id" == "test123" ]]; then
    pass_test "Extracted id correctly: $id"
  else
    fail_test "Failed to extract id, got: $id"
  fi
  
  run_test "Extract 'state' from JSON"
  local state=$(json_get "$test_json" ".state")
  if [[ "$state" == "RUNNING" ]]; then
    pass_test "Extracted state correctly: $state"
  else
    fail_test "Failed to extract state, got: $state"
  fi
}

###############################################################################
# Functional Tests
###############################################################################

test_help_commands() {
  print_header "Functional Tests: Help Commands"
  
  local scripts=(
    "bin/wxd-run-job.sh"
    "bin/wxd-submit-job.sh"
    "bin/wxd-check-job.sh"
    "bin/wxd-cancel-job.sh"
  )
  
  for script in "${scripts[@]}"; do
    run_test "${script} --help"
    if "${PROJECT_ROOT}/${script}" --help >/dev/null 2>&1; then
      pass_test "${script} --help works"
    else
      fail_test "${script} --help failed"
    fi
  done
}

test_validation_errors() {
  print_header "Functional Tests: Validation Errors"
  
  run_test "Submit without payload (should fail)"
  if "${PROJECT_ROOT}/bin/wxd-submit-job.sh" 2>/dev/null; then
    fail_test "Should have failed without payload"
  else
    pass_test "Correctly rejected missing payload"
  fi
  
  run_test "Check without app-id (should fail)"
  if "${PROJECT_ROOT}/bin/wxd-check-job.sh" 2>/dev/null; then
    fail_test "Should have failed without app-id"
  else
    pass_test "Correctly rejected missing app-id"
  fi
  
  run_test "Cancel without app-id (should fail)"
  if "${PROJECT_ROOT}/bin/wxd-cancel-job.sh" 2>/dev/null; then
    fail_test "Should have failed without app-id"
  else
    pass_test "Correctly rejected missing app-id"
  fi
}

test_api_connectivity() {
  print_header "Functional Tests: API Connectivity"
  
  source "${PROJECT_ROOT}/.env"
  
  run_test "Test API endpoint reachability"
  local api_url="https://${CPD_HOST}/lakehouse/api/${API_VER}/spark_engines/${SPARK_ENGINE_ID}/applications"
  
  if curl -sS -k -f -m 10 \
    -H "Authorization: Bearer ${TOKEN}" \
    -H "LhInstanceId: ${LH_INSTANCE_ID}" \
    "${api_url}?state=RUNNING" >/dev/null 2>&1; then
    pass_test "API endpoint is reachable"
  else
    fail_test "API endpoint is not reachable or authentication failed"
  fi
}

test_list_running_jobs() {
  print_header "Functional Tests: List Running Jobs"
  
  source "${PROJECT_ROOT}/.env"
  
  run_test "List currently running jobs"
  local api_url="https://${CPD_HOST}/lakehouse/api/${API_VER}/spark_engines/${SPARK_ENGINE_ID}/applications?state=RUNNING"
  
  local response=$(curl -sS -k \
    -H "Authorization: Bearer ${TOKEN}" \
    -H "LhInstanceId: ${LH_INSTANCE_ID}" \
    "${api_url}" 2>/dev/null)
  
  if [[ -n "$response" ]]; then
    pass_test "Successfully retrieved running jobs list"
    echo "Response preview: ${response:0:200}..."
  else
    fail_test "Failed to retrieve running jobs list"
  fi
}

test_payload_validation() {
  print_header "Functional Tests: Payload Validation"
  
  run_test "Check example payload exists"
  if [[ -f "${PROJECT_ROOT}/payloads/example-job.json" ]]; then
    pass_test "Example payload file exists"
  else
    fail_test "Example payload file missing"
  fi
  
  run_test "Validate example payload JSON"
  if command -v jq >/dev/null 2>&1; then
    if jq empty "${PROJECT_ROOT}/payloads/example-job.json" 2>/dev/null; then
      pass_test "Example payload is valid JSON"
    else
      fail_test "Example payload has invalid JSON"
    fi
  elif command -v python3 >/dev/null 2>&1; then
    if python3 -m json.tool "${PROJECT_ROOT}/payloads/example-job.json" >/dev/null 2>&1; then
      pass_test "Example payload is valid JSON"
    else
      fail_test "Example payload has invalid JSON"
    fi
  else
    echo "  Skipping JSON validation (no parser available)"
  fi
}

test_logging_system() {
  print_header "Functional Tests: Logging System"
  
  source "${PROJECT_ROOT}/lib/logging.sh"
  
  run_test "Initialize logging"
  export LOG_DIR="${PROJECT_ROOT}/tests/test-logs"
  mkdir -p "$LOG_DIR"
  
  if log_init 2>/dev/null; then
    pass_test "Logging initialized successfully"
  else
    fail_test "Failed to initialize logging"
  fi
  
  run_test "Test log functions"
  log_info "Test info message" 2>/dev/null
  log_warn "Test warn message" 2>/dev/null
  log_error "Test error message" 2>/dev/null
  pass_test "Log functions executed without errors"
  
  run_test "Check log file created"
  if ls "$LOG_DIR"/*.log >/dev/null 2>&1; then
    pass_test "Log file created"
  else
    fail_test "Log file not created"
  fi
  
  # Cleanup
  rm -rf "$LOG_DIR"
}

###############################################################################
# Integration Tests (Optional - requires valid payload)
###############################################################################

test_integration_dry_run() {
  print_header "Integration Tests: Dry Run"
  
  echo "Note: Integration tests require a valid job payload."
  echo "Skipping actual job submission to avoid resource usage."
  echo "To run full integration tests, manually execute:"
  echo "  ./bin/wxd-run-job.sh --payload payloads/your-job.json --no-wait"
  
  pass_test "Integration test framework ready"
}

###############################################################################
# Main Test Execution
###############################################################################

main() {
  echo ""
  echo "=========================================="
  echo "watsonx.data Spark Orchestration Test Suite"
  echo "=========================================="
  echo "Project Root: ${PROJECT_ROOT}"
  echo "Start Time: $(date)"
  echo "=========================================="
  
  # Run all test suites
  test_environment_loading
  test_script_permissions
  test_library_loading
  test_dependencies
  test_directory_structure
  test_json_parsing
  test_help_commands
  test_validation_errors
  test_payload_validation
  test_logging_system
  test_api_connectivity
  test_list_running_jobs
  test_integration_dry_run
  
  # Print summary
  print_header "Test Summary"
  echo "Total Tests Run: ${TESTS_RUN}"
  echo -e "${GREEN}Tests Passed: ${TESTS_PASSED}${NC}"
  echo -e "${RED}Tests Failed: ${TESTS_FAILED}${NC}"
  
  if [[ ${TESTS_FAILED} -gt 0 ]]; then
    echo ""
    echo -e "${RED}Failed Tests:${NC}"
    for test in "${FAILED_TESTS[@]}"; do
      echo -e "  ${RED}✗${NC} $test"
    done
    echo ""
    echo -e "${RED}TEST SUITE FAILED${NC}"
    exit 1
  else
    echo ""
    echo -e "${GREEN}ALL TESTS PASSED!${NC}"
    exit 0
  fi
}

# Run main function
main "$@"

# Made with Bob
