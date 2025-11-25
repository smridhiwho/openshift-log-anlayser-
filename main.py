"""
OpenShift Log Analysis and Alerting Service
Ingests logs, detects errors/keywords, analyzes spikes, and sends Teams alerts with Gemini summaries
"""

from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel, Field
from typing import List, Optional, Dict, Any
from datetime import datetime, timedelta
import sqlite3
import json
import asyncio
import httpx
from collections import Counter, defaultdict
import os
from dotenv import load_dotenv
import google.generativeai as genai
from google.generativeai.types import HarmCategory, HarmBlockThreshold

# Load environment variables
load_dotenv()

# ============================================================================
# Configuration
# ============================================================================

DATABASE_PATH = "openshift_logs.db"
TEAMS_WEBHOOK_URL = os.getenv("TEAMS_WEBHOOK_URL", "")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")

# Alert thresholds
ERROR_RATE_THRESHOLD = 0.3  # 30% error rate
SPIKE_WINDOW_MINUTES = 5
SPIKE_MULTIPLIER = 3.0  # 3x baseline error rate

# Keywords to monitor (case-insensitive)
ALERT_KEYWORDS = [
    "crash", "panic", "fatal", "oom", "timeout", 
    "connection refused", "disk full", "memory leak",
    "segmentation fault", "deadlock", "circuit breaker"
]

# ============================================================================
# Fixed Sample Logs
# ============================================================================

FIXED_SAMPLE_LOGS = [
    {
        "timestamp": "2025-11-25T10:15:23Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "payment-api",
        "level": "ERROR",
        "message": "Connection timeout to PostgreSQL database after 30s",
        "pod_name": "payment-api-7d8f9b-xk2m",
        "namespace": "production"
    },
    {
        "timestamp": "2025-11-25T10:15:25Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "payment-api",
        "level": "ERROR",
        "message": "Failed to process payment transaction: database connection refused",
        "pod_name": "payment-api-7d8f9b-xk2m",
        "namespace": "production"
    },
    {
        "timestamp": "2025-11-25T10:15:28Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "order-processor",
        "level": "FATAL",
        "message": "OOM killer terminated process due to memory leak in worker thread",
        "pod_name": "order-processor-5c4d2-p9nh",
        "namespace": "production"
    },
    {
        "timestamp": "2025-11-25T10:15:30Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "order-processor",
        "level": "ERROR",
        "message": "Panic: runtime error - nil pointer dereference in handleOrder()",
        "pod_name": "order-processor-5c4d2-p9nh",
        "namespace": "production"
    },
    {
        "timestamp": "2025-11-25T10:15:35Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "auth-service",
        "level": "WARN",
        "message": "Redis connection pool exhausted, retrying connection",
        "pod_name": "auth-service-9f2b1-kl3x",
        "namespace": "production"
    },
    {
        "timestamp": "2025-11-25T10:15:40Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "payment-api",
        "level": "ERROR",
        "message": "Circuit breaker opened for downstream service - too many failures",
        "pod_name": "payment-api-7d8f9b-zt5k",
        "namespace": "production"
    },
    {
        "timestamp": "2025-11-25T10:15:45Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "user-service",
        "level": "INFO",
        "message": "User authentication successful for user_id: 12345",
        "pod_name": "user-service-3a7c4-mp2q",
        "namespace": "production"
    },
    {
        "timestamp": "2025-11-25T10:15:50Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "order-processor",
        "level": "ERROR",
        "message": "Disk full on /var/log partition - unable to write logs",
        "pod_name": "order-processor-5c4d2-p9nh",
        "namespace": "production"
    },
    {
        "timestamp": "2025-11-25T10:15:55Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "notification-service",
        "level": "ERROR",
        "message": "SMTP connection timeout when sending email notification",
        "pod_name": "notification-service-6e8d3-hj4t",
        "namespace": "production"
    },
    {
        "timestamp": "2025-11-25T10:16:00Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "payment-api",
        "level": "INFO",
        "message": "Payment processed successfully for order_id: ORD-98765",
        "pod_name": "payment-api-7d8f9b-xk2m",
        "namespace": "production"
    },
    {
        "timestamp": "2025-11-25T10:16:05Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "inventory-service",
        "level": "WARN",
        "message": "Low stock detected for product SKU: PROD-5521",
        "pod_name": "inventory-service-2f9a7-vx8w",
        "namespace": "production"
    },
    {
        "timestamp": "2025-11-25T10:16:10Z",
        "cluster_name": "prod-us-east-1",
        "service_name": "order-processor",
        "level": "ERROR",
        "message": "Deadlock detected in transaction processing - rolling back",
        "pod_name": "order-processor-5c4d2-p9nh",
        "namespace": "production"
    },
]

# ============================================================================
# Database Setup
# ============================================================================

def init_db():
    """Initialize SQLite database with required tables"""
    conn = sqlite3.connect(DATABASE_PATH)
    cursor = conn.cursor()
    
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp DATETIME NOT NULL,
            cluster_name TEXT NOT NULL,
            service_name TEXT NOT NULL,
            level TEXT NOT NULL,
            message TEXT NOT NULL,
            pod_name TEXT,
            namespace TEXT,
            raw_log TEXT,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            alert_type TEXT NOT NULL,
            cluster_name TEXT,
            service_name TEXT,
            summary TEXT NOT NULL,
            log_count INTEGER,
            sent_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_timestamp ON logs(timestamp)")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_level ON logs(level)")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_cluster ON logs(cluster_name)")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_service ON logs(service_name)")
    
    conn.commit()
    conn.close()

# ============================================================================
# Models
# ============================================================================

class LogEntry(BaseModel):
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    cluster_name: str
    service_name: str
    level: str  # INFO, WARN, ERROR, FATAL
    message: str
    pod_name: Optional[str] = None
    namespace: Optional[str] = None
    raw_log: Optional[str] = None

class LogBatch(BaseModel):
    logs: List[LogEntry]

class AnalysisResult(BaseModel):
    error_count: int
    total_count: int
    error_rate: float
    keyword_matches: Dict[str, List[str]]  # Changed to include actual log messages
    spike_detected: bool
    summary: Optional[str] = None
    affected_services: List[str] = []

# ============================================================================
# FastAPI App
# ============================================================================

app = FastAPI(title="OpenShift Log Analysis Service", version="1.0.0")

@app.on_event("startup")
async def startup_event():
    """Initialize database and Gemini on startup"""
    init_db()
    if GEMINI_API_KEY:
        genai.configure(api_key=GEMINI_API_KEY)
    print("✓ Service initialized")
    
    # Load fixed sample logs on startup
    load_fixed_logs()

# ============================================================================
# Fixed Logs Loader
# ============================================================================

def load_fixed_logs():
    """Load fixed sample logs into database"""
    conn = sqlite3.connect(DATABASE_PATH)
    cursor = conn.cursor()
    
    # Clear existing logs (optional - remove if you want to keep historical data)
    # cursor.execute("DELETE FROM logs")
    
    # Insert fixed logs
    for log_data in FIXED_SAMPLE_LOGS:
        cursor.execute("""
            INSERT INTO logs (timestamp, cluster_name, service_name, level, 
                            message, pod_name, namespace)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            log_data['timestamp'],
            log_data['cluster_name'],
            log_data['service_name'],
            log_data['level'],
            log_data['message'],
            log_data['pod_name'],
            log_data['namespace']
        ))
    
    conn.commit()
    conn.close()
    print(f"✓ Loaded {len(FIXED_SAMPLE_LOGS)} fixed sample logs")

# ============================================================================
# Database Operations
# ============================================================================

def store_logs(logs: List[LogEntry]):
    """Store logs in SQLite database"""
    conn = sqlite3.connect(DATABASE_PATH)
    cursor = conn.cursor()
    
    for log in logs:
        cursor.execute("""
            INSERT INTO logs (timestamp, cluster_name, service_name, level, 
                            message, pod_name, namespace, raw_log)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            log.timestamp.isoformat(),
            log.cluster_name,
            log.service_name,
            log.level.upper(),
            log.message,
            log.pod_name,
            log.namespace,
            log.raw_log
        ))
    
    conn.commit()
    conn.close()

def get_recent_logs(minutes: int = 5, cluster: str = None, service: str = None) -> List[Dict]:
    """Retrieve recent logs from database"""
    conn = sqlite3.connect(DATABASE_PATH)
    cursor = conn.cursor()
    
    cutoff = (datetime.utcnow() - timedelta(minutes=minutes)).isoformat()
    query = "SELECT * FROM logs WHERE timestamp >= ?"
    params = [cutoff]
    
    if cluster:
        query += " AND cluster_name = ?"
        params.append(cluster)
    if service:
        query += " AND service_name = ?"
        params.append(service)
    
    query += " ORDER BY timestamp DESC"
    
    cursor.execute(query, params)
    columns = [desc[0] for desc in cursor.description]
    results = [dict(zip(columns, row)) for row in cursor.fetchall()]
    
    conn.close()
    return results

def get_error_baseline(cluster: str, service: str, hours: int = 24) -> float:
    """Calculate baseline error rate for spike detection"""
    conn = sqlite3.connect(DATABASE_PATH)
    cursor = conn.cursor()
    
    cutoff = (datetime.utcnow() - timedelta(hours=hours)).isoformat()
    cursor.execute("""
        SELECT 
            COUNT(CASE WHEN level IN ('ERROR', 'FATAL') THEN 1 END) as errors,
            COUNT(*) as total
        FROM logs 
        WHERE timestamp >= ? AND cluster_name = ? AND service_name = ?
    """, (cutoff, cluster, service))
    
    result = cursor.fetchone()
    conn.close()
    
    if result and result[1] > 0:
        return result[0] / result[1]
    return 0.0

# ============================================================================
# Log Analysis (Enhanced)
# ============================================================================

def analyze_logs(logs: List[Dict]) -> AnalysisResult:
    """Analyze logs for errors, keywords, and spikes"""
    if not logs:
        return AnalysisResult(
            error_count=0,
            total_count=0,
            error_rate=0.0,
            keyword_matches={},
            spike_detected=False,
            affected_services=[]
        )
    
    total = len(logs)
    errors = sum(1 for log in logs if log['level'] in ('ERROR', 'FATAL'))
    error_rate = errors / total if total > 0 else 0.0
    
    # Keyword matching with actual log messages
    keyword_logs = defaultdict(list)
    for log in logs:
        message_lower = log['message'].lower()
        for keyword in ALERT_KEYWORDS:
            if keyword in message_lower:
                log_entry = f"[{log['timestamp']}] {log['service_name']} | {log['pod_name']}: {log['message']}"
                keyword_logs[keyword].append(log_entry)
    
    # Get affected services
    affected_services = list(set(log['service_name'] for log in logs if log['level'] in ('ERROR', 'FATAL', 'WARN')))
    
    # Spike detection
    spike_detected = False
    if logs:
        cluster = logs[0]['cluster_name']
        service = logs[0]['service_name']
        baseline = get_error_baseline(cluster, service)
        
        if baseline > 0 and error_rate > baseline * SPIKE_MULTIPLIER:
            spike_detected = True
    
    return AnalysisResult(
        error_count=errors,
        total_count=total,
        error_rate=error_rate,
        keyword_matches=dict(keyword_logs),
        spike_detected=spike_detected,
        affected_services=affected_services
    )

# ============================================================================
# Gemini Summarization (Fixed)
# ============================================================================

async def summarize_with_gemini(logs: List[Dict], analysis: AnalysisResult) -> str:
    """Generate summary using Gemini"""
    if not GEMINI_API_KEY:
        return "⚠️ Gemini API key not configured"
    
    try:
        # Prepare log context
        error_logs = [log for log in logs if log['level'] in ('ERROR', 'FATAL', 'WARN')]
        sample_errors = error_logs[:20]  # Increased sample size
        
        log_context = "\n".join([
            f"[{log['timestamp']}] {log['cluster_name']}/{log['service_name']} ({log['level']}): {log['message']}"
            for log in sample_errors
        ])
        
        # Prepare keyword context
        keyword_context = ""
        if analysis.keyword_matches:
            keyword_context = "\n\n**Critical Keywords Found:**\n"
            for keyword, log_entries in analysis.keyword_matches.items():
                keyword_context += f"\n• {keyword.upper()} ({len(log_entries)} occurrences):\n"
                for entry in log_entries[:3]:  # Show first 3 occurrences
                    keyword_context += f"  - {entry}\n"
        
        prompt = f"""Analyze these OpenShift production logs and provide a concise incident summary:

**Cluster & Services:**
- Cluster: {logs[0]['cluster_name'] if logs else 'Unknown'}
- Affected Services: {', '.join(analysis.affected_services)}
- Spike Detected: {'YES - Abnormal error rate' if analysis.spike_detected else 'No'}

**Recent Error/Warning Logs:**
{log_context}
{keyword_context}

Provide a brief analysis (max 250 words) covering:
1. **Root Cause**: What's likely causing these errors?
2. **Impact**: Which services/components are affected?
3. **Severity**: Critical/High/Medium/Low and why
4. **Recommended Actions**: Immediate steps to resolve

Be specific and actionable. Focus on the most critical issues first."""

        model = genai.GenerativeModel('gemini-2.0-flash-exp')
        
        safety_settings = {
            HarmCategory.HARM_CATEGORY_HARASSMENT: HarmBlockThreshold.BLOCK_NONE,
            HarmCategory.HARM_CATEGORY_HATE_SPEECH: HarmBlockThreshold.BLOCK_NONE,
            HarmCategory.HARM_CATEGORY_SEXUALLY_EXPLICIT: HarmBlockThreshold.BLOCK_NONE,
            HarmCategory.HARM_CATEGORY_DANGEROUS_CONTENT: HarmBlockThreshold.BLOCK_NONE,
        }

        response = await asyncio.to_thread(
            model.generate_content,
            prompt,
            generation_config={"max_output_tokens": 500, "temperature": 0.3},
            safety_settings=safety_settings
        )
        
        if not response.candidates:
            print(f"DEBUG: Prompt Feedback: {response.prompt_feedback}")
            return f"⚠️ Response blocked. Reason: {response.prompt_feedback}"

        if response.candidates and len(response.candidates) > 0:
            candidate = response.candidates[0]
            if candidate.content and candidate.content.parts:
                text_parts = []
                for part in candidate.content.parts:
                    if hasattr(part, 'text') and part.text:
                        text_parts.append(part.text)
                return ''.join(text_parts)
        
        return "⚠️ No valid response from Gemini"
    
    except Exception as e:
        print(f"Gemini error: {str(e)}")
        return f"⚠️ Summarization failed: {str(e)}"

# ============================================================================
# Teams Alerting (Enhanced)
# ============================================================================

async def send_teams_alert(
    alert_type: str,
    cluster: str,
    analysis: AnalysisResult,
    summary: str
):
    """Send formatted alert to Microsoft Teams with keyword details"""
    if not TEAMS_WEBHOOK_URL:
        print("⚠️ Teams webhook URL not configured")
        return
    
    # Determine color based on severity
    if analysis.spike_detected or analysis.error_rate > 0.5:
        color = "FF0000"  # Red
    elif analysis.error_rate > 0.3 or len(analysis.keyword_matches) > 2:
        color = "FFA500"  # Orange
    else:
        color = "FFFF00"  # Yellow
    
    # Build adaptive card
    card = {
        "@type": "MessageCard",
        "@context": "https://schema.org/extensions",
        "summary": f"Alert: {alert_type}",
        "themeColor": color,
        "title": f"🚨 {alert_type}",
        "sections": [
            {
                "activityTitle": f"Cluster: **{cluster}**",
                "activitySubtitle": f"🕐 {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')} UTC",
                "facts": [
                    {"name": "Affected Services", "value": ", ".join(analysis.affected_services) if analysis.affected_services else "None"},
                    {"name": "Spike Detected", "value": "🔴 YES" if analysis.spike_detected else "✅ No"}
                ],
                "markdown": True
            }
        ]
    }
    
    # Add Gemini summary section
    if summary and not summary.startswith("⚠️"):
        card["sections"].append({
            "title": "📊 AI Analysis",
            "text": summary,
            "markdown": True
        })
    
    # Add keyword matches with actual logs
    if analysis.keyword_matches:
        keyword_text = ""
        for keyword, log_entries in analysis.keyword_matches.items():
            keyword_text += f"\n\n**🔍 {keyword.upper()}** ({len(log_entries)} occurrences):\n"
            for entry in log_entries[:3]:  # Show first 3
                keyword_text += f"```\n{entry}\n```\n"
        
        card["sections"].append({
            "title": "⚠️ Critical Keywords Detected",
            "text": keyword_text,
            "markdown": True
        })
    
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.post(TEAMS_WEBHOOK_URL, json=card)
            response.raise_for_status()
            print(f"✓ Teams alert sent: {alert_type}")
    except Exception as e:
        print(f"✗ Failed to send Teams alert: {e}")
    
    # Store alert in database
    conn = sqlite3.connect(DATABASE_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO alerts (alert_type, cluster_name, service_name, summary, log_count)
        VALUES (?, ?, ?, ?, ?)
    """, (alert_type, cluster, ", ".join(analysis.affected_services), summary, analysis.total_count))
    conn.commit()
    conn.close()

# ============================================================================
# Background Processing
# ============================================================================

async def process_and_alert(logs: List[LogEntry]):
    """Background task to analyze logs and send alerts"""
    if not logs:
        return
    
    # Group by cluster
    groups = defaultdict(list)
    for log in logs:
        key = log.cluster_name
        groups[key].append(log.dict())
    
    for cluster, log_group in groups.items():
        # Get recent logs from DB
        recent_logs = get_recent_logs(minutes=SPIKE_WINDOW_MINUTES, cluster=cluster)
        
        analysis = analyze_logs(recent_logs)
        
        # Determine if alert should be sent
        should_alert = (
            analysis.error_rate > ERROR_RATE_THRESHOLD or
            analysis.spike_detected or
            len(analysis.keyword_matches) > 0
        )
        
        if should_alert:
            summary = await summarize_with_gemini(recent_logs, analysis)
            
            if analysis.keyword_matches:
                alert_type = f"Critical Keywords: {', '.join(list(analysis.keyword_matches.keys())[:3])}"
            elif analysis.spike_detected:
                alert_type = "Error Rate Spike Detected"
            else:
                alert_type = "High Error Rate"
            
            await send_teams_alert(alert_type, cluster, analysis, summary)

# ============================================================================
# API Endpoints
# ============================================================================

@app.get("/")
async def root():
    """Root endpoint"""
    return {
        "service": "OpenShift Log Analysis Service",
        "version": "1.0.0",
        "status": "running",
        "docs": "/docs",
        "health": "/health"
    }

@app.post("/ingest", status_code=202)
async def ingest_logs(log_batch: LogBatch, background_tasks: BackgroundTasks):
    """Ingest a batch of OpenShift logs"""
    if not log_batch.logs:
        raise HTTPException(400, "No logs provided")
    
    store_logs(log_batch.logs)
    background_tasks.add_task(process_and_alert, log_batch.logs)
    
    return {
        "status": "accepted",
        "logs_received": len(log_batch.logs),
        "message": "Logs stored and queued for analysis"
    }

@app.get("/analyze")
async def analyze_recent(
    cluster: Optional[str] = None,
    service: Optional[str] = None,
    minutes: int = 5
):
    """
    Analyze recent logs and return detailed summary
    Usage: curl "http://localhost:8000/analyze?minutes=10"
    """
    logs = get_recent_logs(minutes=minutes, cluster=cluster, service=service)
    analysis = analyze_logs(logs)
    
    if analysis.total_count > 0:
        summary = await summarize_with_gemini(logs, analysis)
        analysis.summary = summary
    
    return analysis

@app.get("/logs/recent")
async def get_logs(
    cluster: Optional[str] = None,
    service: Optional[str] = None,
    minutes: int = 5,
    limit: int = 100
):
    """Retrieve recent logs"""
    logs = get_recent_logs(minutes=minutes, cluster=cluster, service=service)
    return {"logs": logs[:limit], "total": len(logs)}

@app.get("/alerts/recent")
async def get_recent_alerts(hours: int = 24):
    """Retrieve recent alerts"""
    conn = sqlite3.connect(DATABASE_PATH)
    cursor = conn.cursor()
    
    cutoff = (datetime.utcnow() - timedelta(hours=hours)).isoformat()
    cursor.execute("""
        SELECT * FROM alerts 
        WHERE sent_at >= ? 
        ORDER BY sent_at DESC
    """, (cutoff,))
    
    columns = [desc[0] for desc in cursor.description]
    alerts = [dict(zip(columns, row)) for row in cursor.fetchall()]
    
    conn.close()
    return {"alerts": alerts}

@app.post("/test-alert")
async def test_teams_alert():
    """
    Send test alert to Teams using actual log analysis
    Usage: curl -X POST http://localhost:8000/test-alert
    """
    # Get recent logs
    logs = get_recent_logs(minutes=10)
    
    if not logs:
        return {"error": "No logs available for testing. Load fixed logs first."}
    
    # Analyze logs
    analysis = analyze_logs(logs)
    
    # Generate summary
    summary = await summarize_with_gemini(logs, analysis)
    
    # Determine alert type
    if analysis.keyword_matches:
        alert_type = f"Test Alert - Keywords: {', '.join(list(analysis.keyword_matches.keys())[:3])}"
    else:
        alert_type = "Test Alert - Log Analysis"
    
    # Send to Teams
    await send_teams_alert(
        alert_type,
        logs[0]['cluster_name'],
        analysis,
        summary
    )
    
    return {
        "status": "Test alert sent",
        "analysis": analysis,
        "logs_analyzed": len(logs)
    }

@app.post("/reload-fixed-logs")
async def reload_fixed_logs():
    """Reload fixed sample logs"""
    load_fixed_logs()
    return {"status": "Fixed logs reloaded", "count": len(FIXED_SAMPLE_LOGS)}

@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {
        "status": "healthy",
        "database": DATABASE_PATH,
        "teams_configured": bool(TEAMS_WEBHOOK_URL),
        "gemini_configured": bool(GEMINI_API_KEY)
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)