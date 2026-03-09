# watsonx.data Spark API Control

A production-ready, enterprise-grade orchestration system for managing Apache Spark jobs on IBM watsonx.data. Designed for seamless integration with Control-M, LSAM, and other job scheduling platforms.

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Scripts Reference](#scripts-reference)
- [Control-M Integration](#control-m-integration)
- [Exit Codes](#exit-codes)
- [Logging](#logging)
- [Troubleshooting](#troubleshooting)
- [Best Practices](#best-practices)

## Overview

This system provides a complete solution for Spark job lifecycle management on watsonx.data:

- **Submit** jobs to watsonx.data Spark engines
- **Monitor** job execution with real-time status updates
- **Cancel** running jobs when needed
- **Orchestrate** end-to-end workflows with automatic retry and error handling
- **Integrate** seamlessly with enterprise job schedulers

## Features

### Core Capabilities
- ✅ **Complete Job Lifecycle Management** - Submit, monitor, and control Spark jobs
- ✅ **Enterprise-Ready** - Production-grade error handling and logging
- ✅ **Orchestration Tool Integration** - Native support for Control-M, LSAM, and similar platforms
- ✅ **Configurable** - All settings externalized in `.env` file
- ✅ **Robust Error Handling** - Comprehensive exit codes and error messages
- ✅ **Retry Logic** - Automatic retry for transient API failures
- ✅ **Detailed Logging** - Timestamped logs with multiple verbosity levels
- ✅ **Security** - Token-based authentication, no credentials in code

### Advanced Features
- 🔄 Automatic job state polling with configurable intervals
- ⏱️ Timeout protection with configurable limits
- 📊 JSON and text output formats
- 🔍 Verbose mode for detailed debugging
- 📝 Job metadata persistence
- 🧹 Automatic log cleanup based on retention policy

## Architecture

```
wxdata-spark-api-control/
├── bin/                          # Executable scripts
│   ├── wxd-run-job.sh           # Main orchestration script (use this for Control-M)
│   ├── wxd-submit-job.sh        # Job submission only
│   ├── wxd-check-job.sh         # Job status checker
│   └── wxd-cancel-job.sh        # Job cancellation
├── lib/                          # Shared libraries
│   ├── logging.sh               # Logging utilities
│   └── common.sh                # Common functions and error handling
├── payloads/                     # Job payload JSON files
│   └── *.json                   # Spark job configurations
├── logs/                         # Log files (auto-created)
├── state/                        # Job state files (auto-created)
├── .env                          # Environment configuration (create from template)
├── .env.template                 # Environment configuration template
└── README.md                     # This file
```

## Prerequisites

### Required
- **bash** 4.0 or higher
- **curl** (for API calls)
- **jq** OR **python3** (for JSON parsing, jq preferred)

### Optional
- **Control-M** or other job scheduler (for orchestration)
- **Git** (for version control)

### System Requirements
- Linux, macOS, or Unix-like environment
- Network access to watsonx.data instance
- Valid watsonx.data authentication token

## Installation

### 1. Clone or Download

```bash
# Clone the repository
git clone <repository-url>
cd wxdata-spark-api-control

# Or download and extract the archive
```

### 2. Set Up Environment

```bash
# Copy the environment template
cp .env.template .env

# Edit .env with your configuration
vi .env  # or use your preferred editor
```

### 3. Configure Environment Variables

Edit `.env` and set the following **required** variables:

```bash
# watsonx.data connection
CPD_HOST=your-cpd-host.example.com
LH_INSTANCE_ID=your-lakehouse-instance-id
SPARK_ENGINE_ID=your-spark-engine-id

# Authentication
TOKEN=your-bearer-token
```

See [Configuration](#configuration) section for all available options.

### 4. Verify Installation

```bash
# Check script permissions
ls -l bin/*.sh

# Test environment loading
source .env
echo "CPD_HOST: $CPD_HOST"

# Verify dependencies
command -v curl && echo "✓ curl found"
command -v jq && echo "✓ jq found" || command -v python3 && echo "✓ python3 found"
```

## Configuration

### Environment Variables

All configuration is managed through the `.env` file. Key settings:

#### Connection Settings (Required)
```bash
CPD_HOST=cpd-cpd.apps.example.com          # watsonx.data hostname
LH_INSTANCE_ID=1770581033315305            # Lakehouse instance ID
SPARK_ENGINE_ID=spark499                    # Spark engine ID
TOKEN=eyJhbGc...                            # Bearer token
```

#### Job Configuration
```bash
DEFAULT_SPARK_VERSION=3.5                   # Spark version
DEFAULT_DRIVER_CORES=1                      # Driver CPU cores
DEFAULT_DRIVER_MEMORY=4G                    # Driver memory
DEFAULT_EXECUTOR_CORES=1                    # Executor CPU cores
DEFAULT_EXECUTOR_MEMORY=4G                  # Executor memory
DEFAULT_EXECUTOR_COUNT=1                    # Number of executors
```

#### Polling and Timeout
```bash
POLL_INTERVAL_SEC=5                         # Status check interval
POLL_TIMEOUT_SEC=1800                       # Max wait time (30 min)
MAX_API_RETRIES=3                           # API retry attempts
API_RETRY_DELAY_SEC=2                       # Delay between retries
```

#### Logging
```bash
LOG_DIR=./logs                              # Log directory
LOG_LEVEL=INFO                              # DEBUG|INFO|WARN|ERROR
DEBUG_API_CALLS=false                       # Log API requests/responses
LOG_RETENTION_DAYS=30                       # Log cleanup threshold
```

#### Control-M Integration
```bash
CONTROLM_MODE=true                          # Enable Control-M compatible exit codes
JOB_NAME_PREFIX=WXD_SPARK                   # Job name prefix
JOB_METADATA_FILE=./job_metadata.json       # Metadata output file
```

### Job Payload Files

Create JSON payload files in the `payloads/` directory:

```json
{
  "application_details": {
    "application": "/mnts/scripts/my-spark-job.py",
    "spark_version": "3.5",
    "conf": {
      "spark.app.name": "my-spark-job",
      "spark.driver.cores": "1",
      "spark.driver.memory": "4G",
      "spark.executor.cores": "1",
      "spark.executor.memory": "4G",
      "ae.spark.executor.count": "1",
      "spark.hadoop.wxd.apikey": "ZenApiKey <base64-encoded-credentials>"
    }
  },
  "volumes": [
    {
      "name": "cpd::my-volume",
      "mount_path": "/mnts/scripts"
    }
  ]
}
```

## Usage

### Quick Start

```bash
# 1. Source environment
source .env

# 2. Run a job (submit + monitor)
./bin/wxd-run-job.sh --payload payloads/my-job.json --name MY_JOB_001

# 3. Check job status
./bin/wxd-check-job.sh --app-id <application-id>

# 4. Cancel a job if needed
./bin/wxd-cancel-job.sh --app-id <application-id> --force
```

### Main Orchestration Script

**`wxd-run-job.sh`** - Complete job lifecycle (recommended for Control-M)

```bash
# Submit and wait for completion
./bin/wxd-run-job.sh --payload payloads/my-job.json

# Submit with custom name
./bin/wxd-run-job.sh --payload payloads/my-job.json --name DAILY_ETL_001

# Submit with custom timeout
./bin/wxd-run-job.sh --payload payloads/my-job.json --timeout 3600

# Submit without waiting (fire and forget)
./bin/wxd-run-job.sh --payload payloads/my-job.json --no-wait
```

### Individual Scripts

**Submit Job Only**
```bash
./bin/wxd-submit-job.sh --payload payloads/my-job.json --name MY_JOB
# Returns: application-id
```

**Check Job Status**
```bash
# Text output
./bin/wxd-check-job.sh --app-id abc123

# JSON output
./bin/wxd-check-job.sh --app-id abc123 --format json

# Verbose output
./bin/wxd-check-job.sh --app-id abc123 --verbose
```

**Cancel Job**
```bash
# Interactive cancellation
./bin/wxd-cancel-job.sh --app-id abc123

# Force cancellation (no confirmation)
./bin/wxd-cancel-job.sh --app-id abc123 --force
```

## Scripts Reference

### wxd-run-job.sh

**Purpose:** Main orchestration script for complete job lifecycle management.

**Options:**
- `-p, --payload FILE` - Job payload JSON file (required)
- `-n, --name NAME` - Job name (optional, auto-generated if not provided)
- `-e, --env FILE` - Environment file path (default: .env)
- `-t, --timeout SECONDS` - Maximum wait time
- `-i, --interval SECONDS` - Poll interval
- `-w, --no-wait` - Submit and exit without monitoring
- `-h, --help` - Show help

**Exit Codes:** See [Exit Codes](#exit-codes) section

### wxd-submit-job.sh

**Purpose:** Submit a Spark job and return application ID.

**Options:**
- `-p, --payload FILE` - Job payload JSON file (required)
- `-n, --name NAME` - Job name (optional)
- `-e, --env FILE` - Environment file path
- `-o, --output FILE` - Output file for application ID
- `-h, --help` - Show help

### wxd-check-job.sh

**Purpose:** Check status of a running or completed job.

**Options:**
- `-i, --app-id ID` - Application ID (required)
- `-e, --env FILE` - Environment file path
- `-f, --format FORMAT` - Output format: text|json
- `-v, --verbose` - Show detailed information
- `-h, --help` - Show help

### wxd-cancel-job.sh

**Purpose:** Cancel a running Spark job.

**Options:**
- `-i, --app-id ID` - Application ID (required)
- `-e, --env FILE` - Environment file path
- `-f, --force` - Force cancellation without confirmation
- `-h, --help` - Show help

## Control-M Integration

### Job Definition Example

```xml
<JOB NAME="WXD_SPARK_DAILY_ETL" APPLICATION="DATA_PIPELINE">
  <SCRIPT>
    #!/bin/bash
    cd /path/to/wxdata-spark-api-control
    source .env
    ./bin/wxd-run-job.sh \
      --payload payloads/daily-etl.json \
      --name "%%JOBNAME" \
      --timeout 3600
  </SCRIPT>
  
  <ON CODE="0">
    <DO ACTION="OK"/>
  </ON>
  
  <ON CODE="10">
    <DO ACTION="NOTOK" MESSAGE="Job finished with errors"/>
  </ON>
  
  <ON CODE="11">
    <DO ACTION="NOTOK" MESSAGE="Job failed or killed"/>
  </ON>
  
  <ON CODE="124">
    <DO ACTION="NOTOK" MESSAGE="Job timeout"/>
  </ON>
</JOB>
```

### Environment Variables in Control-M

Set these in your Control-M job definition:

```bash
CPD_HOST=your-host.example.com
LH_INSTANCE_ID=your-instance-id
SPARK_ENGINE_ID=your-engine-id
TOKEN=your-token
CONTROLM_MODE=true
```

### Best Practices for Control-M

1. **Use `wxd-run-job.sh`** as the main entry point
2. **Set `CONTROLM_MODE=true`** for compatible exit codes
3. **Configure timeouts** appropriate for your jobs
4. **Monitor logs** in the `LOG_DIR` directory
5. **Use job metadata** file for downstream processing
6. **Implement retry logic** in Control-M for transient failures

## Exit Codes

All scripts use standardized exit codes:

| Code | Meaning | Action |
|------|---------|--------|
| 0 | Success | Job completed successfully |
| 2 | Validation Error | Check input parameters and configuration |
| 3 | Missing Dependency | Install required tools (curl, jq, python3) |
| 4 | Submission Failed | Check payload file and API connectivity |
| 10 | Job Failed (Non-zero) | Job finished but returned non-zero code |
| 11 | Job Killed/Failed | Job was killed, canceled, or failed |
| 20 | API Error | Check API connectivity and configuration |
| 21 | Authentication Error | Verify TOKEN is valid and not expired |
| 22 | Network Error | Check network connectivity to watsonx.data |
| 124 | Timeout | Job exceeded maximum wait time |
| 127 | Command Not Found | Install missing dependencies |

## Logging

### Log Levels

- **DEBUG** - Detailed diagnostic information
- **INFO** - General informational messages (default)
- **WARN** - Warning messages for potential issues
- **ERROR** - Error messages for failures

### Log Files

Logs are automatically created in `LOG_DIR` with format:
```
logs/wxd-run-job_20260303_143022.log
```

### Log Configuration

```bash
# Set log level
export LOG_LEVEL=DEBUG

# Enable API call logging
export DEBUG_API_CALLS=true

# Set log retention
export LOG_RETENTION_DAYS=30
```

### Viewing Logs

```bash
# View latest log
tail -f logs/wxd-run-job_*.log | tail -1

# Search logs
grep ERROR logs/*.log

# Clean old logs
find logs/ -name "*.log" -mtime +30 -delete
```

## Troubleshooting

### Common Issues

#### 1. Authentication Errors (Exit Code 21)

**Symptom:** `Authentication failed (HTTP 401)`

**Solution:**
```bash
# Regenerate token from watsonx.data UI
# Update .env file with new token
export TOKEN="new-token-here"
```

#### 2. Job Submission Fails (Exit Code 4)

**Symptom:** `Failed to extract application ID`

**Solution:**
- Verify payload JSON is valid
- Check `CPD_HOST`, `SPARK_ENGINE_ID`, `LH_INSTANCE_ID`
- Ensure Spark engine is running
- Check network connectivity

#### 3. Timeout (Exit Code 124)

**Symptom:** `Timeout after XXXs waiting for job completion`

**Solution:**
```bash
# Increase timeout
./bin/wxd-run-job.sh --payload job.json --timeout 7200

# Or update .env
export POLL_TIMEOUT_SEC=7200
```

#### 4. Missing Dependencies (Exit Code 3)

**Symptom:** `Required command not found: jq`

**Solution:**
```bash
# Install jq (recommended)
# macOS
brew install jq

# Linux (Ubuntu/Debian)
sudo apt-get install jq

# Or use python3 (fallback)
command -v python3
```

### Debug Mode

Enable detailed logging:

```bash
# Set debug level
export LOG_LEVEL=DEBUG
export DEBUG_API_CALLS=true

# Run with verbose output
./bin/wxd-check-job.sh --app-id abc123 --verbose
```

### Getting Help

```bash
# Show help for any script
./bin/wxd-run-job.sh --help
./bin/wxd-submit-job.sh --help
./bin/wxd-check-job.sh --help
./bin/wxd-cancel-job.sh --help
```

## Best Practices

### Security

1. **Never commit `.env` file** - It contains sensitive tokens
2. **Rotate tokens regularly** - Generate new tokens periodically
3. **Use least privilege** - Grant minimum required permissions
4. **Secure log files** - Restrict access to log directory
5. **Use HTTPS** - Always use secure connections (default)

### Performance

1. **Adjust poll intervals** - Balance between responsiveness and API load
2. **Set appropriate timeouts** - Based on expected job duration
3. **Use `--no-wait` mode** - For fire-and-forget scenarios
4. **Monitor API rate limits** - Avoid excessive polling

### Reliability

1. **Enable retry logic** - Configure `MAX_API_RETRIES`
2. **Implement monitoring** - Track job success/failure rates
3. **Set up alerting** - Notify on failures
4. **Regular log cleanup** - Prevent disk space issues
5. **Test in non-production** - Validate changes before production

### Maintenance

1. **Review logs regularly** - Identify patterns and issues
2. **Update tokens** - Before expiration
3. **Clean old logs** - Based on retention policy
4. **Version control** - Track configuration changes
5. **Document customizations** - Maintain internal documentation

## License

This application is provided under open source license. You are free to use, modify, and distribute this software in accordance with open source principles.

## Contributing

Contributions are welcome! Please feel free to submit issues, feature requests, or pull requests to improve this project.

## Support

For issues and questions:
- Check [Troubleshooting](#troubleshooting) section
- Review log files in `LOG_DIR`
- Contact your watsonx.data administrator

## Additional Resources

- [watsonx.data Documentation](https://www.ibm.com/docs/en/watsonxdata)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Control-M Documentation](https://documents.bmc.com/supportu/controlm/)

---

**Version:** 1.0.0
**Last Updated:** 2026-03-09