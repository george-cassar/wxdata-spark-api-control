# watsonx.data Spark API Control - Architecture Documentation

## Overview

The watsonx.data Spark API Control is a production-ready orchestration system designed to manage the complete lifecycle of Apache Spark jobs on IBM watsonx.data platform. The system provides a robust, enterprise-grade solution for job submission, monitoring, and control with seamless integration capabilities for job schedulers like Control-M and LSAM.

## System Architecture

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    Job Scheduler Layer                          │
│              (Control-M, LSAM, Cron, Manual)                    │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                  Orchestration Scripts Layer                    │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐           │
│  │ wxd-run-job  │  │ wxd-submit   │  │ wxd-check    │           │
│  │    .sh       │  │   -job.sh    │  │  -job.sh     │           │
│  └──────┬───────┘  └────── ┬──────┘  └──────┬───────┘           │
│         │                  │                │                   │
│         └──────────────────┴────────────────┘                   │
│                            │                                    │
└────────────────────────────┼────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Utility Libraries Layer                      │
│  ┌──────────────────────┐    ┌──────────────────────┐           │
│  │   logging.sh         │    │   common.sh          │           │
│  │  - Log management    │    │  - HTTP requests     │           │
│  │  - Level filtering   │    │  - JSON parsing      │           │
│  │  - File output       │    │  - Validation        │           │
│  │  - API call logging  │    │  - Error handling    │           │
│  └──────────────────────┘    └──────────────────────┘           │
└────────────────────────────┼────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│                  watsonx.data REST API Layer                    │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │  Lakehouse API (v3)                                      │   │
│  │  - POST /spark_engines/{id}/applications (submit)        │   │
│  │  - GET  /spark_engines/{id}/applications/{app_id} (check)│   │
│  │  - DELETE /spark_engines/{id}/applications/{app_id}      │   │
│  └──────────────────────────────────────────────────────────┘   │
└────────────────────────────┼────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Spark Engine Layer                           │
│                  (IBM watsonx.data Platform)                    │
└─────────────────────────────────────────────────────────────────┘
```

## Component Architecture

### 1. Orchestration Scripts Layer

#### wxd-run-job.sh (Main Orchestrator)
**Purpose:** Complete end-to-end job lifecycle management

**Responsibilities:**
- Parse command-line arguments
- Load and validate environment configuration
- Submit Spark jobs via wxd-submit-job.sh
- Monitor job execution with configurable polling
- Handle timeouts and error conditions
- Report final job status
- Manage cleanup operations

**Key Features:**
- Fire-and-forget mode (--no-wait)
- Configurable timeout and polling intervals
- Verbose/debug mode support
- Control-M compatible exit codes
- Automatic job ID generation

**Exit Codes:**
- 0: Success
- 2: Validation error
- 3: Missing dependency
- 4: Submission failed
- 10: Job finished with non-zero return code
- 11: Job failed/killed/canceled
- 20: API error
- 21: Authentication error
- 124: Timeout

#### wxd-submit-job.sh
**Purpose:** Job submission only

**Responsibilities:**
- Validate payload JSON file
- Construct API request
- Submit job to watsonx.data
- Extract and return application ID
- Handle submission errors

**Output:** Application ID (stdout)

#### wxd-check-job.sh
**Purpose:** Job status checking

**Responsibilities:**
- Query job status via API
- Parse and format job state information
- Support multiple output formats (text/JSON)
- Provide verbose details when requested

**Output Formats:**
- Text: Human-readable status
- JSON: Machine-parseable status

#### wxd-cancel-job.sh
**Purpose:** Job cancellation

**Responsibilities:**
- Cancel running jobs
- Confirm cancellation (unless --force)
- Verify cancellation success
- Handle cancellation errors

### 2. Utility Libraries Layer

#### logging.sh
**Purpose:** Centralized logging infrastructure

**Components:**

**Log Levels:**
- DEBUG (0): Detailed diagnostic information
- INFO (1): General informational messages
- WARN (2): Warning messages
- ERROR (3): Error messages

**Features:**
- Timestamped log entries (ISO 8601 format)
- Dual output (console + file)
- Log level filtering
- Automatic log file creation with timestamps
- Log rotation and cleanup
- API call/response logging (when DEBUG_API_CALLS=true)
- Structured log headers with metadata

**Log File Format:**
```
[YYYY-MM-DD HH:MM:SS+ZZZZ] [LEVEL] Message
```

**Functions:**
- `log_init()`: Initialize logging system
- `log_debug()`, `log_info()`, `log_warn()`, `log_error()`: Level-specific logging
- `log_separator()`: Visual separators
- `log_api_call()`, `log_api_response()`: API debugging
- `log_cleanup_old_files()`: Log retention management
- `log_finalize()`: Cleanup on exit

#### common.sh
**Purpose:** Shared utility functions

**Components:**

**Validation Functions:**
- `command_exists()`: Check command availability
- `require_command()`: Enforce command presence
- `require_env_var()`: Validate environment variables
- `require_file()`: Validate file existence
- `ensure_directory()`: Create directories as needed
- `validate_environment()`: Complete environment validation

**JSON Processing:**
- `json_get()`: Extract values from JSON (jq or python3)
- `json_pretty()`: Pretty-print JSON

**HTTP/API Functions:**
- `http_request()`: Make HTTP requests with retry logic
  - Automatic retry on transient failures
  - Configurable retry count and delay
  - HTTP status code handling
  - Authentication header injection
  - Request/response logging

**Utility Functions:**
- `generate_job_id()`: Create unique job identifiers
- `save_job_metadata()`: Persist job information
- `load_env_file()`: Load environment configuration
- `setup_cleanup_trap()`: Register cleanup handlers

**Exit Code Constants:**
All exit codes are defined as readonly constants for consistency across scripts.

### 3. Configuration Layer

#### .env File Structure

**Required Configuration:**
- `CPD_HOST`: watsonx.data hostname
- `LH_INSTANCE_ID`: Lakehouse instance identifier
- `SPARK_ENGINE_ID`: Target Spark engine
- `TOKEN`: Bearer authentication token

**Job Configuration:**
- Spark version defaults
- Driver resource allocation
- Executor resource allocation
- Executor count

**Polling & Timeout:**
- `POLL_INTERVAL_SEC`: Status check frequency
- `POLL_TIMEOUT_SEC`: Maximum wait time
- `MAX_API_RETRIES`: API retry attempts
- `API_RETRY_DELAY_SEC`: Retry delay

**Logging:**
- `LOG_DIR`: Log file location
- `LOG_LEVEL`: Minimum log level
- `DEBUG_API_CALLS`: API debugging flag
- `LOG_RETENTION_DAYS`: Log cleanup threshold

**Integration:**
- `CONTROLM_MODE`: Control-M compatibility
- `JOB_NAME_PREFIX`: Job naming convention
- `JOB_METADATA_FILE`: Metadata output location

### 4. Data Flow Architecture

#### Job Submission Flow

```
1. User/Scheduler invokes wxd-run-job.sh
   ├─ Parse arguments
   ├─ Load .env configuration
   └─ Validate environment

2. Initialize logging system
   ├─ Create log directory
   ├─ Generate timestamped log file
   └─ Write log header

3. Submit job via wxd-submit-job.sh
   ├─ Read payload JSON file
   ├─ Construct API request
   ├─ POST to /spark_engines/{id}/applications
   ├─ Extract application_id from response
   └─ Return application_id

4. Monitor job (if --wait mode)
   ├─ Poll GET /spark_engines/{id}/applications/{app_id}
   ├─ Check job state (ACCEPTED → RUNNING → FINISHED)
   ├─ Respect timeout and interval settings
   └─ Handle terminal states

5. Report final status
   ├─ Log completion/failure
   ├─ Save job metadata
   ├─ Return appropriate exit code
   └─ Finalize logs
```

#### Error Handling Flow

```
Error Detection
    │
    ├─ Validation Error (Exit 2)
    │   └─ Missing arguments, invalid files
    │
    ├─ Dependency Error (Exit 3)
    │   └─ Missing curl, jq, python3
    │
    ├─ Submission Error (Exit 4)
    │   └─ API submission failed
    │
    ├─ Authentication Error (Exit 21)
    │   └─ Invalid/expired token
    │
    ├─ API Error (Exit 20)
    │   ├─ Retry logic (up to MAX_API_RETRIES)
    │   └─ Exponential backoff
    │
    ├─ Job Failure (Exit 10/11)
    │   └─ Job ended in error state
    │
    └─ Timeout (Exit 124)
        └─ Exceeded POLL_TIMEOUT_SEC
```

## Integration Patterns

### Control-M Integration

**Architecture:**
```
Control-M Job Definition
    │
    ├─ Environment Variables
    │   ├─ CPD_HOST
    │   ├─ TOKEN
    │   └─ Other config
    │
    ├─ Job Script
    │   ├─ cd /path/to/wxdata-spark-api-control
    │   ├─ source .env
    │   └─ ./bin/wxd-run-job.sh --payload ... --name %%JOBNAME
    │
    └─ Exit Code Handlers
        ├─ ON CODE="0" → OK
        ├─ ON CODE="10" → NOTOK (job error)
        ├─ ON CODE="11" → NOTOK (job killed)
        └─ ON CODE="124" → NOTOK (timeout)
```

### LSAM Integration

**Architecture:**
```
LSAM Scheduler
    │
    ├─ Job Parameters
    │   ├─ $LSAM_JOB_NAME
    │   ├─ $LSAM_SCHEDULE_DATE
    │   └─ $LSAM_JOB_TYPE
    │
    ├─ Wrapper Script
    │   ├─ Load environment
    │   ├─ Submit job (--no-wait)
    │   ├─ Custom monitoring loop
    │   └─ Status reporting
    │
    └─ Exit Code Mapping
        └─ LSAM-specific codes
```

## Security Architecture

### Authentication Flow

```
1. Token Generation
   └─ User generates bearer token from watsonx.data UI

2. Token Storage
   ├─ Stored in .env file (not committed to git)
   └─ Loaded at runtime

3. Token Usage
   ├─ Injected into Authorization header
   └─ Sent with every API request

4. Token Validation
   ├─ API validates token
   └─ Returns 401/403 on failure
```

### Security Best Practices

1. **Token Management:**
   - Never commit .env file
   - Rotate tokens regularly
   - Use least privilege tokens

2. **TLS/SSL:**
   - HTTPS for all API calls
   - Configurable insecure mode (dev only)

3. **Logging:**
   - Sensitive data not logged
   - API calls logged only in debug mode
   - Log files have restricted permissions

4. **File Permissions:**
   - Scripts executable by owner only
   - Log directory restricted access
   - Payload files read-only

## Scalability & Performance

### Concurrent Job Handling

The system supports multiple concurrent jobs through:
- Stateless script design
- Unique job ID generation
- Independent log files per execution
- No shared state between jobs

### Performance Optimizations

1. **API Efficiency:**
   - Configurable polling intervals
   - Retry logic with exponential backoff
   - Connection reuse via curl

2. **Resource Management:**
   - Automatic log cleanup
   - Configurable retention policies
   - Minimal memory footprint

3. **Monitoring Efficiency:**
   - Adaptive polling (can be tuned per job)
   - Early exit on terminal states
   - Timeout protection

## Extensibility

### Adding New Scripts

1. Source utility libraries:
   ```bash
   source "${PROJECT_ROOT}/lib/logging.sh"
   source "${PROJECT_ROOT}/lib/common.sh"
   ```

2. Use standard patterns:
   - Initialize logging with `log_init()`
   - Load environment with `load_env_file()`
   - Validate with `validate_environment()`
   - Use standard exit codes

3. Follow naming convention:
   - `wxd-<action>-<resource>.sh`

### Adding New Features

**Logging Enhancements:**
- Extend `logging.sh` with new functions
- Maintain backward compatibility
- Export new functions

**API Integrations:**
- Add new endpoints to `common.sh`
- Use `http_request()` wrapper
- Follow retry pattern

**Configuration Options:**
- Add to `.env.template`
- Document in README.md
- Provide sensible defaults

## Monitoring & Observability

### Log Structure

**Log Locations:**
- `${LOG_DIR}/<script-name>_<timestamp>.log`

**Log Contents:**
- Execution metadata (PID, user, host)
- Configuration summary
- API interactions (if DEBUG_API_CALLS=true)
- Job state transitions
- Error details with context
- Performance metrics (elapsed time)

### Metrics Available

- Job submission success/failure rate
- Job execution duration
- API response times
- Retry counts
- Timeout occurrences

### Troubleshooting Support

**Debug Mode:**
```bash
export LOG_LEVEL=DEBUG
export DEBUG_API_CALLS=true
./bin/wxd-run-job.sh --verbose ...
```

**Log Analysis:**
- Timestamped entries for correlation
- Structured format for parsing
- Error context included
- Application IDs for tracking

## Deployment Architecture

### Directory Structure

```
wxdata-spark-api-control/
├── bin/                    # Executable scripts
│   ├── wxd-run-job.sh     # Main orchestrator
│   ├── wxd-submit-job.sh  # Job submission
│   ├── wxd-check-job.sh   # Status checker
│   └── wxd-cancel-job.sh  # Job cancellation
├── lib/                    # Shared libraries
│   ├── logging.sh         # Logging utilities
│   └── common.sh          # Common functions
├── payloads/              # Job definitions
│   └── *.json            # Spark job payloads
├── logs/                  # Log files (auto-created)
├── state/                 # State files (optional)
├── .env                   # Configuration (not in git)
├── .env.template          # Configuration template
├── README.md              # User documentation
├── QUICKSTART.md          # Quick start guide
├── ARCHITECTURE.md        # This file
└── examples/
    └── EXAMPLES.md        # Usage examples
```

### Deployment Considerations

1. **Installation:**
   - Clone repository
   - Copy .env.template to .env
   - Configure environment variables
   - Verify dependencies

2. **Permissions:**
   - Scripts: 755 (rwxr-xr-x)
   - .env: 600 (rw-------)
   - Logs: 755 (directory), 644 (files)

3. **Dependencies:**
   - bash 4.0+
   - curl
   - jq OR python3

4. **Network:**
   - Outbound HTTPS to watsonx.data
   - No inbound connections required

## Technology Stack

### Core Technologies

- **Shell:** Bash 4.0+ (POSIX compatible where possible)
- **HTTP Client:** curl
- **JSON Parser:** jq (preferred) or python3 (fallback)
- **API:** watsonx.data REST API v3

### Compatibility

- **Operating Systems:** Linux, macOS, Unix-like systems
- **Bash Versions:** 3.2+ (macOS compatible)
- **Schedulers:** Control-M, LSAM, Cron, manual execution

## Design Principles

1. **Simplicity:** Shell scripts for maximum portability
2. **Modularity:** Reusable libraries and functions
3. **Robustness:** Comprehensive error handling
4. **Observability:** Detailed logging at all levels
5. **Configurability:** Externalized configuration
6. **Integration:** Scheduler-friendly design
7. **Security:** Token-based auth, no hardcoded credentials
8. **Maintainability:** Clear structure, documented code

## Future Enhancements

### Potential Improvements

1. **Advanced Monitoring:**
   - Prometheus metrics export
   - Grafana dashboard integration
   - Real-time alerting

2. **Enhanced Orchestration:**
   - Job dependency management
   - Parallel job execution
   - Job chaining with data passing

3. **Additional Integrations:**
   - Jenkins plugin
   - Kubernetes CronJob support
   - Airflow operator

4. **Performance:**
   - Connection pooling
   - Batch status checks
   - Async job submission

5. **Features:**
   - Job templates
   - Parameter substitution
   - Dynamic payload generation
   - Job history tracking

---

**Version:** 1.0.0  
**Last Updated:** 2026-03-09  
**License:** Open Source