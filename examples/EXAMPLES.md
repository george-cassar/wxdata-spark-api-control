# Usage Examples and Integration Guide

This document provides practical examples and integration patterns for the watsonx.data Spark API Control.

## Table of Contents

- [Basic Examples](#basic-examples)
- [Advanced Usage](#advanced-usage)
- [Control-M Integration](#control-m-integration)
- [LSAM Integration](#lsam-integration)
- [Shell Script Integration](#shell-script-integration)
- [Error Handling Patterns](#error-handling-patterns)
- [Real-World Scenarios](#real-world-scenarios)

## Basic Examples

### Example 1: Simple Job Submission

```bash
#!/bin/bash
# Submit a simple Spark job and wait for completion

cd /path/to/wxdata-spark-api-control
source .env

./bin/wxd-run-job.sh \
  --payload payloads/simple-job.json \
  --name "SIMPLE_JOB_$(date +%Y%m%d_%H%M%S)"
```

### Example 2: Submit Without Waiting

```bash
#!/bin/bash
# Submit job and continue without waiting

cd /path/to/wxdata-spark-api-control
source .env

# Submit and capture application ID
APP_ID=$(./bin/wxd-run-job.sh \
  --payload payloads/background-job.json \
  --no-wait)

echo "Job submitted: $APP_ID"
echo "$APP_ID" > /tmp/current_job_id.txt

# Continue with other tasks...
```

### Example 3: Check Job Status

```bash
#!/bin/bash
# Check status of a previously submitted job

cd /path/to/wxdata-spark-api-control
source .env

APP_ID=$(cat /tmp/current_job_id.txt)

# Check status in JSON format
./bin/wxd-check-job.sh \
  --app-id "$APP_ID" \
  --format json \
  --verbose
```

### Example 4: Cancel Running Job

```bash
#!/bin/bash
# Cancel a job that's taking too long

cd /path/to/wxdata-spark-api-control
source .env

APP_ID="your-application-id"

# Force cancel without confirmation
./bin/wxd-cancel-job.sh \
  --app-id "$APP_ID" \
  --force
```

## Advanced Usage

### Example 5: Job with Custom Timeout

```bash
#!/bin/bash
# Run job with 2-hour timeout and 10-second poll interval

cd /path/to/wxdata-spark-api-control
source .env

./bin/wxd-run-job.sh \
  --payload payloads/long-running-job.json \
  --name "LONG_JOB_001" \
  --timeout 7200 \
  --interval 10
```

### Example 6: Parallel Job Submission

```bash
#!/bin/bash
# Submit multiple jobs in parallel

cd /path/to/wxdata-spark-api-control
source .env

# Array of job payloads
JOBS=(
  "payloads/job1.json"
  "payloads/job2.json"
  "payloads/job3.json"
)

# Submit all jobs without waiting
declare -a APP_IDS
for job in "${JOBS[@]}"; do
  app_id=$(./bin/wxd-run-job.sh --payload "$job" --no-wait)
  APP_IDS+=("$app_id")
  echo "Submitted: $app_id from $job"
done

# Wait for all jobs to complete
echo "Monitoring ${#APP_IDS[@]} jobs..."
for app_id in "${APP_IDS[@]}"; do
  echo "Checking $app_id..."
  ./bin/wxd-check-job.sh --app-id "$app_id"
done
```

### Example 7: Job Chain with Dependencies

```bash
#!/bin/bash
# Run jobs in sequence with dependency checking

cd /path/to/wxdata-spark-api-control
source .env

# Job 1: Data extraction
echo "Running extraction job..."
./bin/wxd-run-job.sh \
  --payload payloads/extract.json \
  --name "EXTRACT_$(date +%Y%m%d)"

if [ $? -ne 0 ]; then
  echo "Extraction failed, aborting pipeline"
  exit 1
fi

# Job 2: Data transformation
echo "Running transformation job..."
./bin/wxd-run-job.sh \
  --payload payloads/transform.json \
  --name "TRANSFORM_$(date +%Y%m%d)"

if [ $? -ne 0 ]; then
  echo "Transformation failed, aborting pipeline"
  exit 1
fi

# Job 3: Data loading
echo "Running load job..."
./bin/wxd-run-job.sh \
  --payload payloads/load.json \
  --name "LOAD_$(date +%Y%m%d)"

echo "Pipeline completed successfully"
```

### Example 8: Retry Logic

```bash
#!/bin/bash
# Implement retry logic for transient failures

cd /path/to/wxdata-spark-api-control
source .env

MAX_RETRIES=3
RETRY_DELAY=60
ATTEMPT=1

while [ $ATTEMPT -le $MAX_RETRIES ]; do
  echo "Attempt $ATTEMPT of $MAX_RETRIES"
  
  ./bin/wxd-run-job.sh \
    --payload payloads/retry-job.json \
    --name "RETRY_JOB_ATTEMPT_${ATTEMPT}"
  
  EXIT_CODE=$?
  
  if [ $EXIT_CODE -eq 0 ]; then
    echo "Job succeeded on attempt $ATTEMPT"
    exit 0
  elif [ $EXIT_CODE -eq 11 ]; then
    echo "Job failed permanently, not retrying"
    exit $EXIT_CODE
  else
    echo "Job failed with code $EXIT_CODE"
    if [ $ATTEMPT -lt $MAX_RETRIES ]; then
      echo "Waiting ${RETRY_DELAY}s before retry..."
      sleep $RETRY_DELAY
    fi
  fi
  
  ((ATTEMPT++))
done

echo "Job failed after $MAX_RETRIES attempts"
exit 1
```

## Control-M Integration

### Example 9: Basic Control-M Job

```xml
<JOB NAME="WXD_DAILY_ETL" APPLICATION="DATA_PIPELINE">
  <SCRIPT>
    #!/bin/bash
    set -e
    
    cd /opt/wxdata-spark-api-control
    source .env
    
    # Set Control-M specific variables
    export CONTROLM_MODE=true
    export JOB_NAME_PREFIX="CONTROLM"
    
    # Run the job
    ./bin/wxd-run-job.sh \
      --payload payloads/daily-etl.json \
      --name "%%JOBNAME" \
      --timeout 3600
  </SCRIPT>
  
  <INCOND NAME="DATA_READY" ODATE="ODAT"/>
  <OUTCOND NAME="ETL_COMPLETE" ODATE="ODAT" SIGN="+"/>
  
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
    <DO ACTION="NOTOK" MESSAGE="Job timeout exceeded"/>
  </ON>
</JOB>
```

### Example 10: Control-M with Email Notification

```xml
<JOB NAME="WXD_CRITICAL_JOB" APPLICATION="CRITICAL_PIPELINE">
  <SCRIPT>
    #!/bin/bash
    set -e
    
    cd /opt/wxdata-spark-api-control
    source .env
    
    # Enable email notifications
    export ENABLE_EMAIL_NOTIFICATIONS=true
    export EMAIL_RECIPIENTS="team@example.com"
    
    # Run job with extended timeout
    ./bin/wxd-run-job.sh \
      --payload payloads/critical-job.json \
      --name "%%JOBNAME" \
      --timeout 7200
    
    EXIT_CODE=$?
    
    # Send custom notification
    if [ $EXIT_CODE -ne 0 ]; then
      echo "Job failed with exit code: $EXIT_CODE" | \
        mail -s "CRITICAL: WXD Job Failed" team@example.com
    fi
    
    exit $EXIT_CODE
  </SCRIPT>
  
  <ON CODE="0">
    <DO ACTION="OK"/>
    <DO ACTION="MAIL" DEST="team@example.com" 
        MESSAGE="Job completed successfully"/>
  </ON>
  
  <ON CODE="*">
    <DO ACTION="NOTOK"/>
    <DO ACTION="MAIL" DEST="team@example.com,manager@example.com" 
        MESSAGE="Job failed - immediate attention required" URGENCY="R"/>
  </ON>
</JOB>
```

### Example 11: Control-M Job Flow

```xml
<FOLDER NAME="WXD_PIPELINE" APPLICATION="DATA_PIPELINE">
  
  <!-- Job 1: Extract -->
  <JOB NAME="WXD_EXTRACT">
    <SCRIPT>
      cd /opt/wxdata-spark-api-control && source .env
      ./bin/wxd-run-job.sh --payload payloads/extract.json --name "%%JOBNAME"
    </SCRIPT>
    <OUTCOND NAME="EXTRACT_DONE" ODATE="ODAT" SIGN="+"/>
  </JOB>
  
  <!-- Job 2: Transform -->
  <JOB NAME="WXD_TRANSFORM">
    <SCRIPT>
      cd /opt/wxdata-spark-api-control && source .env
      ./bin/wxd-run-job.sh --payload payloads/transform.json --name "%%JOBNAME"
    </SCRIPT>
    <INCOND NAME="EXTRACT_DONE" ODATE="ODAT"/>
    <OUTCOND NAME="TRANSFORM_DONE" ODATE="ODAT" SIGN="+"/>
  </JOB>
  
  <!-- Job 3: Load -->
  <JOB NAME="WXD_LOAD">
    <SCRIPT>
      cd /opt/wxdata-spark-api-control && source .env
      ./bin/wxd-run-job.sh --payload payloads/load.json --name "%%JOBNAME"
    </SCRIPT>
    <INCOND NAME="TRANSFORM_DONE" ODATE="ODAT"/>
    <OUTCOND NAME="PIPELINE_COMPLETE" ODATE="ODAT" SIGN="+"/>
  </JOB>
  
</FOLDER>
```

## LSAM Integration

### Example 12: LSAM Job Script

```bash
#!/bin/bash
# LSAM job script for watsonx.data Spark job

# LSAM provides these variables
# $LSAM_JOB_NAME, $LSAM_SCHEDULE_DATE, etc.

cd /opt/wxdata-spark-api-control
source .env

# Set job name from LSAM
JOB_NAME="${LSAM_JOB_NAME}_${LSAM_SCHEDULE_DATE}"

# Run the job
./bin/wxd-run-job.sh \
  --payload "payloads/${LSAM_JOB_TYPE}.json" \
  --name "$JOB_NAME" \
  --timeout 3600

EXIT_CODE=$?

# Log to LSAM
echo "Job completed with exit code: $EXIT_CODE"

exit $EXIT_CODE
```

### Example 13: LSAM with Status Tracking

```bash
#!/bin/bash
# LSAM job with detailed status tracking

cd /opt/wxdata-spark-api-control
source .env

# Submit job
APP_ID=$(./bin/wxd-run-job.sh \
  --payload payloads/lsam-job.json \
  --name "${LSAM_JOB_NAME}" \
  --no-wait)

echo "Application ID: $APP_ID"

# Track status and report to LSAM
while true; do
  STATUS=$(./bin/wxd-check-job.sh --app-id "$APP_ID" --format json)
  STATE=$(echo "$STATUS" | jq -r '.state')
  
  echo "Current state: $STATE"
  
  case "$STATE" in
    FINISHED)
      RETURN_CODE=$(echo "$STATUS" | jq -r '.return_code')
      if [ "$RETURN_CODE" = "0" ]; then
        exit 0
      else
        exit 10
      fi
      ;;
    FAILED|KILLED|CANCELED)
      exit 11
      ;;
    *)
      sleep 10
      ;;
  esac
done
```

## Shell Script Integration

### Example 14: Cron Job Integration

```bash
#!/bin/bash
# Cron job for scheduled Spark job execution
# Add to crontab: 0 2 * * * /path/to/this/script.sh

cd /opt/wxdata-spark-api-control
source .env

# Set log file
LOG_FILE="/var/log/wxd-cron-$(date +%Y%m%d).log"

{
  echo "=== Job started at $(date) ==="
  
  ./bin/wxd-run-job.sh \
    --payload payloads/nightly-job.json \
    --name "CRON_NIGHTLY_$(date +%Y%m%d)" \
    --timeout 7200
  
  EXIT_CODE=$?
  
  echo "=== Job finished at $(date) with exit code $EXIT_CODE ==="
  
  exit $EXIT_CODE
} >> "$LOG_FILE" 2>&1
```

### Example 15: Wrapper Script with Monitoring

```bash
#!/bin/bash
# Wrapper script with enhanced monitoring and alerting

cd /opt/wxdata-spark-api-control
source .env

PAYLOAD="$1"
JOB_NAME="$2"

if [ -z "$PAYLOAD" ] || [ -z "$JOB_NAME" ]; then
  echo "Usage: $0 <payload-file> <job-name>"
  exit 2
fi

# Start time
START_TIME=$(date +%s)

# Submit job
echo "Submitting job: $JOB_NAME"
APP_ID=$(./bin/wxd-submit-job.sh --payload "$PAYLOAD" --name "$JOB_NAME")

if [ -z "$APP_ID" ]; then
  echo "Failed to submit job"
  exit 4
fi

echo "Application ID: $APP_ID"

# Monitor with custom logic
TIMEOUT=3600
INTERVAL=10
ELAPSED=0

while [ $ELAPSED -lt $TIMEOUT ]; do
  STATUS=$(./bin/wxd-check-job.sh --app-id "$APP_ID" --format json)
  STATE=$(echo "$STATUS" | jq -r '.state')
  
  echo "[$(date)] State: $STATE, Elapsed: ${ELAPSED}s"
  
  case "$STATE" in
    FINISHED)
      END_TIME=$(date +%s)
      DURATION=$((END_TIME - START_TIME))
      echo "Job completed in ${DURATION}s"
      
      RETURN_CODE=$(echo "$STATUS" | jq -r '.return_code')
      exit $RETURN_CODE
      ;;
    FAILED|KILLED|CANCELED)
      echo "Job failed with state: $STATE"
      exit 11
      ;;
  esac
  
  sleep $INTERVAL
  ELAPSED=$((ELAPSED + INTERVAL))
done

echo "Job timeout after ${TIMEOUT}s"
exit 124
```

## Error Handling Patterns

### Example 16: Comprehensive Error Handling

```bash
#!/bin/bash
# Script with comprehensive error handling

set -euo pipefail

cd /opt/wxdata-spark-api-control
source .env

# Error handler function
handle_error() {
  local exit_code=$1
  local line_number=$2
  
  echo "Error occurred at line $line_number with exit code $exit_code"
  
  # Cleanup actions
  if [ -n "${APP_ID:-}" ]; then
    echo "Canceling job: $APP_ID"
    ./bin/wxd-cancel-job.sh --app-id "$APP_ID" --force || true
  fi
  
  # Send alert
  echo "Job failed" | mail -s "WXD Job Failure" admin@example.com
  
  exit $exit_code
}

trap 'handle_error $? $LINENO' ERR

# Main logic
echo "Starting job execution..."

APP_ID=$(./bin/wxd-run-job.sh \
  --payload payloads/important-job.json \
  --name "IMPORTANT_JOB_$(date +%Y%m%d)")

echo "Job completed successfully"
```

### Example 17: Graceful Degradation

```bash
#!/bin/bash
# Script with graceful degradation

cd /opt/wxdata-spark-api-control
source .env

# Try primary job
echo "Attempting primary job..."
./bin/wxd-run-job.sh \
  --payload payloads/primary-job.json \
  --name "PRIMARY_JOB" \
  --timeout 1800

if [ $? -ne 0 ]; then
  echo "Primary job failed, trying fallback..."
  
  # Try fallback job with reduced resources
  ./bin/wxd-run-job.sh \
    --payload payloads/fallback-job.json \
    --name "FALLBACK_JOB" \
    --timeout 3600
  
  if [ $? -ne 0 ]; then
    echo "Both primary and fallback jobs failed"
    exit 1
  fi
  
  echo "Fallback job succeeded"
  exit 0
fi

echo "Primary job succeeded"
exit 0
```

## Real-World Scenarios

### Example 18: Daily ETL Pipeline

```bash
#!/bin/bash
# Daily ETL pipeline with validation and notifications

cd /opt/wxdata-spark-api-control
source .env

DATE=$(date +%Y%m%d)
PIPELINE_NAME="DAILY_ETL_${DATE}"

echo "Starting daily ETL pipeline: $PIPELINE_NAME"

# Stage 1: Validate source data
echo "Stage 1: Validating source data..."
./bin/wxd-run-job.sh \
  --payload payloads/validate-source.json \
  --name "${PIPELINE_NAME}_VALIDATE" \
  --timeout 600

if [ $? -ne 0 ]; then
  echo "Source validation failed"
  exit 1
fi

# Stage 2: Extract data
echo "Stage 2: Extracting data..."
./bin/wxd-run-job.sh \
  --payload payloads/extract-data.json \
  --name "${PIPELINE_NAME}_EXTRACT" \
  --timeout 1800

if [ $? -ne 0 ]; then
  echo "Data extraction failed"
  exit 1
fi

# Stage 3: Transform data
echo "Stage 3: Transforming data..."
./bin/wxd-run-job.sh \
  --payload payloads/transform-data.json \
  --name "${PIPELINE_NAME}_TRANSFORM" \
  --timeout 3600

if [ $? -ne 0 ]; then
  echo "Data transformation failed"
  exit 1
fi

# Stage 4: Load data
echo "Stage 4: Loading data..."
./bin/wxd-run-job.sh \
  --payload payloads/load-data.json \
  --name "${PIPELINE_NAME}_LOAD" \
  --timeout 1800

if [ $? -ne 0 ]; then
  echo "Data loading failed"
  exit 1
fi

# Stage 5: Validate results
echo "Stage 5: Validating results..."
./bin/wxd-run-job.sh \
  --payload payloads/validate-results.json \
  --name "${PIPELINE_NAME}_VALIDATE_RESULTS" \
  --timeout 600

if [ $? -ne 0 ]; then
  echo "Result validation failed"
  exit 1
fi

echo "Daily ETL pipeline completed successfully"
exit 0
```

### Example 19: On-Demand Report Generation

```bash
#!/bin/bash
# On-demand report generation with parameter passing

cd /opt/wxdata-spark-api-control
source .env

REPORT_TYPE="$1"
START_DATE="$2"
END_DATE="$3"

if [ -z "$REPORT_TYPE" ] || [ -z "$START_DATE" ] || [ -z "$END_DATE" ]; then
  echo "Usage: $0 <report-type> <start-date> <end-date>"
  echo "Example: $0 sales 2026-01-01 2026-01-31"
  exit 2
fi

# Create dynamic payload
PAYLOAD_FILE="/tmp/report_${REPORT_TYPE}_$(date +%s).json"

cat > "$PAYLOAD_FILE" <<EOF
{
  "application_details": {
    "application": "/mnts/scripts/generate-report.py",
    "spark_version": "3.5",
    "conf": {
      "spark.app.name": "report-${REPORT_TYPE}",
      "spark.driver.cores": "2",
      "spark.driver.memory": "8G",
      "spark.executor.cores": "2",
      "spark.executor.memory": "8G",
      "ae.spark.executor.count": "2",
      "spark.hadoop.report.type": "${REPORT_TYPE}",
      "spark.hadoop.report.start_date": "${START_DATE}",
      "spark.hadoop.report.end_date": "${END_DATE}"
    }
  },
  "volumes": [
    {
      "name": "cpd::reports",
      "mount_path": "/mnts/scripts"
    }
  ]
}
EOF

# Run report generation
./bin/wxd-run-job.sh \
  --payload "$PAYLOAD_FILE" \
  --name "REPORT_${REPORT_TYPE}_$(date +%Y%m%d_%H%M%S)" \
  --timeout 7200

EXIT_CODE=$?

# Cleanup
rm -f "$PAYLOAD_FILE"

exit $EXIT_CODE
```

### Example 20: Disaster Recovery Scenario

```bash
#!/bin/bash
# Disaster recovery: Cancel all running jobs and restart critical ones

cd /opt/wxdata-spark-api-control
source .env

echo "=== DISASTER RECOVERY MODE ==="

# Get all running jobs
RUNNING_JOBS=$(curl -sS -k \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "LhInstanceId: ${LH_INSTANCE_ID}" \
  "https://${CPD_HOST}/lakehouse/api/v3/spark_engines/${SPARK_ENGINE_ID}/applications?state=RUNNING" \
  | jq -r '.applications[].id')

# Cancel all running jobs
echo "Canceling all running jobs..."
for app_id in $RUNNING_JOBS; do
  echo "Canceling: $app_id"
  ./bin/wxd-cancel-job.sh --app-id "$app_id" --force || true
done

# Wait for cancellations to complete
sleep 10

# Restart critical jobs
echo "Restarting critical jobs..."

CRITICAL_JOBS=(
  "payloads/critical-job-1.json"
  "payloads/critical-job-2.json"
)

for job in "${CRITICAL_JOBS[@]}"; do
  echo "Starting: $job"
  ./bin/wxd-run-job.sh \
    --payload "$job" \
    --name "DR_$(basename $job .json)_$(date +%Y%m%d_%H%M%S)" \
    --no-wait
done

echo "=== DISASTER RECOVERY COMPLETE ==="
```

---

## Additional Resources

- See [README.md](../README.md) for complete documentation
- Check [.env.template](../.env.template) for all configuration options
- Review individual script help: `./bin/wxd-run-job.sh --help`

## Support

For questions or issues with these examples, please refer to the main documentation or contact your system administrator.