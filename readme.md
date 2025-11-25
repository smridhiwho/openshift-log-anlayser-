# OpenShift Log Analysis & Alerting Service

A production-ready FastAPI service that ingests OpenShift logs, detects errors and anomalies, generates AI-powered summaries using Gemini, and sends alerts to Microsoft Teams.

## Features

✅ **Log Ingestion** - REST API endpoint for posting logs from multiple clusters  
✅ **SQLite Storage** - Persistent log storage with indexed queries  
✅ **Error Detection** - Monitors error rates and detects spikes  
✅ **Keyword Matching** - Tracks critical keywords (OOM, crash, timeout, etc.)  
✅ **Spike Detection** - Compares current error rates against 24h baseline  
✅ **Gemini Summarization** - AI-powered log analysis with actionable insights  
✅ **Teams Alerts** - Rich adaptive cards with error summaries  
✅ **Multi-cluster Support** - Track logs across multiple OpenShift clusters  

## Quick Start

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Set Environment Variables

```bash
export GEMINI_API_KEY="your-gemini-api-key"
export TEAMS_WEBHOOK_URL="your-teams-webhook-url"
```

**Get a Gemini API Key:**
- Visit https://aistudio.google.com/app/apikey
- Create a new API key

**Get a Teams Webhook URL:**
- In Teams, go to your channel → Connectors → Incoming Webhook
- Configure and copy the webhook URL

### 3. Run the Service

```bash
python main.py
```

Or with uvicorn directly:

```bash
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

The service will be available at `http://localhost:8000`

### 4. View API Documentation

Open `http://localhost:8000/docs` for interactive Swagger UI

## API Endpoints

### POST /ingest
Ingest a batch of logs from OpenShift clusters.

**Request:**
```json
{
  "logs": [
    {
      "timestamp": "2025-11-25T10:30:00Z",
      "cluster_name": "prod-us-east",
      "service_name": "payment-api",
      "level": "ERROR",
      "message": "Connection timeout to database",
      "pod_name": "payment-api-7d6f8c9b-xk2m",
      "namespace": "production"
    }
  ]
}
```

**Response:**
```json
{
  "status": "accepted",
  "logs_received": 1,
  "message": "Logs stored and queued for analysis"
}
```

### GET /analyze
Analyze recent logs and get AI summary.

**Query Parameters:**
- `cluster` (optional) - Filter by cluster name
- `service` (optional) - Filter by service name
- `minutes` (default: 5) - Time window

**Response:**
```json
{
  "error_count": 15,
  "total_count": 100,
  "error_rate": 0.15,
  "keyword_matches": {"timeout": 5, "oom": 2},
  "spike_detected": false,
  "summary": "• Database connection timeouts affecting payment-api..."
}
```

### GET /logs/recent
Retrieve recent logs.

**Query Parameters:**
- `cluster`, `service`, `minutes`, `limit`

### GET /alerts/recent
Get recent alerts sent to Teams.

**Query Parameters:**
- `hours` (default: 24)

### POST /demo/generate
Generate demo logs for testing.

**Query Parameters:**
- `count` (default: 50) - Number of logs to generate

### POST /test-alert
Send a test alert to Teams.

### GET /health
Health check endpoint.

## Alert Configuration

Modify these constants in `main.py`:

```python
# Alert thresholds
ERROR_RATE_THRESHOLD = 0.3  # 30% error rate triggers alert
SPIKE_WINDOW_MINUTES = 5    # Time window for spike detection
SPIKE_MULTIPLIER = 3.0      # 3x baseline = spike

# Keywords to monitor
ALERT_KEYWORDS = [
    "crash", "panic", "fatal", "oom", "timeout", 
    "connection refused", "disk full", "memory leak"
]
```

## Integration Examples

### Python Client

```python
import httpx
from datetime import datetime

async def send_logs(logs):
    async with httpx.AsyncClient() as client:
        response = await client.post(
            "http://localhost:8000/ingest",
            json={"logs": logs}
        )
        return response.json()

# Example log
log = {
    "timestamp": datetime.utcnow().isoformat(),
    "cluster_name": "prod-us-east",
    "service_name": "auth-service",
    "level": "ERROR",
    "message": "Failed to authenticate user",
    "pod_name": "auth-7d6f8c9b-xk2m",
    "namespace": "production"
}

await send_logs([log])
```

### curl

```bash
curl -X POST http://localhost:8000/ingest \
  -H "Content-Type: application/json" \
  -d '{
    "logs": [{
      "cluster_name": "prod-eu-west",
      "service_name": "order-processor",
      "level": "FATAL",
      "message": "OOM killer terminated process"
    }]
  }'
```

### OpenShift Fluentd/Fluent Bit

Configure your log forwarder to POST to the `/ingest` endpoint:

```yaml
<match **>
  @type http
  endpoint http://log-analyzer-service:8000/ingest
  json_array true
  <format>
    @type json
  </format>
</match>
```

## Testing the Service

### 1. Generate Demo Logs

```bash
curl -X POST "http://localhost:8000/demo/generate?count=100"
```

### 2. Analyze Logs

```bash
curl "http://localhost:8000/analyze?minutes=10"
```

### 3. Test Teams Alert

```bash
curl -X POST http://localhost:8000/test-alert
```

### 4. View Recent Logs

```bash
curl "http://localhost:8000/logs/recent?limit=20"
```

## Database Schema

### logs table
- `id` - Primary key
- `timestamp` - Log timestamp
- `cluster_name` - OpenShift cluster
- `service_name` - Service/application name
- `level` - Log level (INFO, WARN, ERROR, FATAL)
- `message` - Log message
- `pod_name` - Kubernetes pod name
- `namespace` - Kubernetes namespace
- `raw_log` - Original log entry
- `created_at` - Ingestion timestamp

### alerts table
- `id` - Primary key
- `alert_type` - Type of alert
- `cluster_name` - Affected cluster
- `service_name` - Affected service
- `summary` - Gemini-generated summary
- `log_count` - Number of logs analyzed
- `sent_at` - Alert timestamp

## Production Deployment

### Docker

```dockerfile
FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .

ENV GEMINI_API_KEY=""
ENV TEAMS_WEBHOOK_URL=""

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
```

Build and run:
```bash
docker build -t openshift-log-analyzer .
docker run -p 8000:8000 \
  -e GEMINI_API_KEY="your-key" \
  -e TEAMS_WEBHOOK_URL="your-webhook" \
  openshift-log-analyzer
```

### Kubernetes Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: log-analyzer
spec:
  replicas: 2
  selector:
    matchLabels:
      app: log-analyzer
  template:
    metadata:
      labels:
        app: log-analyzer
    spec:
      containers:
      - name: analyzer
        image: openshift-log-analyzer:latest
        ports:
        - containerPort: 8000
        env:
        - name: GEMINI_API_KEY
          valueFrom:
            secretKeyRef:
              name: log-analyzer-secrets
              key: gemini-api-key
        - name: TEAMS_WEBHOOK_URL
          valueFrom:
            secretKeyRef:
              name: log-analyzer-secrets
              key: teams-webhook-url
        volumeMounts:
        - name: logs-db
          mountPath: /app
      volumes:
      - name: logs-db
        persistentVolumeClaim:
          claimName: logs-db-pvc
---
apiVersion: v1
kind: Service
metadata:
  name: log-analyzer
spec:
  selector:
    app: log-analyzer
  ports:
  - port: 80
    targetPort: 8000
```

## Troubleshooting

**Logs not triggering alerts:**
- Check error rate threshold (default 30%)
- Verify spike detection window (default 5 minutes)
- Ensure enough baseline data (24h history)

**Teams alerts not sending:**
- Verify `TEAMS_WEBHOOK_URL` is set
- Test with `/test-alert` endpoint
- Check webhook URL is still active in Teams

**Gemini summaries failing:**
- Verify `GEMINI_API_KEY` is valid
- Check API quota/limits at https://aistudio.google.com
- Review API errors in service logs

**Database locked errors:**
- SQLite doesn't handle high concurrency well
- Consider switching to PostgreSQL for production
- Reduce parallel ingest requests

## Advanced Configuration

### Custom Alert Logic

Modify the `process_and_alert()` function to add custom alerting rules:

```python
# Alert on specific services
if service in ["payment-api", "auth-service"] and analysis.error_rate > 0.1:
    await send_teams_alert(...)

# Alert on cluster health
if analysis.error_count > 50:
    await send_teams_alert(...)
```

### Multiple Teams Channels

```python
TEAMS_WEBHOOKS = {
    "critical": "webhook-url-1",
    "warnings": "webhook-url-2",
    "info": "webhook-url-3"
}
```

### PostgreSQL Backend

Replace SQLite with PostgreSQL for production scale:

```python
import asyncpg

DATABASE_URL = "postgresql://user:pass@localhost/logs"
```

## License

MIT License - feel free to use in your projects!

## Support

For issues or questions, please check:
- API docs: http://localhost:8000/docs
- Health endpoint: http://localhost:8000/health