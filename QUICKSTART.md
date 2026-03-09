# Quick Start Guide

Get up and running with the watsonx.data Spark API Control in 5 minutes.

## Prerequisites Check

```bash
# Check required tools
command -v bash && echo "✓ bash found"
command -v curl && echo "✓ curl found"
command -v jq && echo "✓ jq found" || command -v python3 && echo "✓ python3 found"
```

## Step 1: Configure Environment (2 minutes)

```bash
# 1. Copy environment template
cp .env.template .env

# 2. Edit .env with your credentials
vi .env  # or nano .env, or your preferred editor

# Required settings:
# - CPD_HOST: Your watsonx.data hostname
# - LH_INSTANCE_ID: Your lakehouse instance ID
# - SPARK_ENGINE_ID: Your Spark engine ID
# - TOKEN: Your authentication token
```

## Step 2: Create Job Payload (1 minute)

```bash
# Copy example payload
cp payloads/example-job.json payloads/my-first-job.json

# Edit with your job details
vi payloads/my-first-job.json

# Update:
# - application: Path to your Spark script
# - spark.hadoop.wxd.apikey: Your API key
# - volumes: Your volume name and mount path
```

## Step 3: Run Your First Job (1 minute)

```bash
# Load environment
source .env

# Run the job
./bin/wxd-run-job.sh --payload payloads/my-first-job.json
```

That's it! Your job is now running on watsonx.data.

## What Happens Next?

The script will:
1. ✅ Submit your job to watsonx.data
2. 📊 Monitor job progress every 5 seconds
3. 📝 Log all activity to `logs/` directory
4. ✅ Exit with code 0 on success, or error code on failure

## Common Commands

```bash
# Check job status
./bin/wxd-check-job.sh --app-id <application-id>

# Cancel a job
./bin/wxd-cancel-job.sh --app-id <application-id> --force

# Submit without waiting
./bin/wxd-run-job.sh --payload payloads/my-job.json --no-wait

# View logs
tail -f logs/wxd-run-job_*.log
```

## Next Steps

- Read the [full documentation](README.md)
- Explore [usage examples](examples/EXAMPLES.md)
- Set up [Control-M integration](README.md#control-m-integration)
- Configure [logging and monitoring](README.md#logging)

## Troubleshooting

### "Authentication failed"
- Check your TOKEN in `.env`
- Verify token hasn't expired
- Regenerate token from watsonx.data UI

### "Required command not found: jq"
```bash
# Install jq (recommended)
# macOS: brew install jq
# Linux: sudo apt-get install jq
# Or use python3 (already installed on most systems)
```

### "Payload file not found"
```bash
# Verify file exists
ls -l payloads/my-first-job.json

# Check file path is correct
./bin/wxd-run-job.sh --payload payloads/my-first-job.json
```

## Getting Help

```bash
# Show help for any script
./bin/wxd-run-job.sh --help
./bin/wxd-submit-job.sh --help
./bin/wxd-check-job.sh --help
./bin/wxd-cancel-job.sh --help
```

## Support

For detailed documentation, see [README.md](README.md)

For usage examples, see [examples/EXAMPLES.md](examples/EXAMPLES.md)