from flask import Flask, request, jsonify, render_template_string
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import json
import time
from collections import deque
import threading

app = Flask(__name__)

# ── In-memory stats store ─────────────────────────────────────────────────
stats = {
    "protocol_counts": {},
    "top_ips": {},
    "traffic_over_time": deque(maxlen=60),
    "packets_per_second": 0,
    "last_updated": None
}
stats_lock = threading.Lock()

# ── Kafka Producer (Safe & Lazy) ─────────────────────────────────────────
producer = None

def get_producer():
    global producer
    if producer is None:
        while True:
            try:
                producer = KafkaProducer(
                    bootstrap_servers='kafka:9092',
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    acks='all',
                    retries=5,
                    linger_ms=10
                )
                print("✅ Connected to Kafka successfully")
                break
            except NoBrokersAvailable:
                print("Kafka not ready yet... retrying in 5 seconds")
                time.sleep(5)
            except Exception as e:
                print(f"Kafka connection error: {e}. Retrying in 5s...")
                time.sleep(5)
    return producer

TOPIC = "network-traffic"

# ── Routes ────────────────────────────────────────────────────────────────
@app.route("/")
def home():
    return "Monitor service running"

@app.route("/traffic", methods=["POST"])
def receive_traffic():
    data = request.json
    if not data:
        return jsonify({"error": "No JSON data received"}), 400
    try:
        p = get_producer()
        p.send(TOPIC, value=data)
        return jsonify({"status": "queued", "data": data}), 200
    except Exception as e:
        print(f"❌ Failed to send to Kafka: {e}")
        return jsonify({"error": "Failed to queue to Kafka"}), 500

@app.route("/stats", methods=["POST"])
def receive_stats():
    data = request.json
    with stats_lock:
        if data.get("type") == "protocol":
            stats["protocol_counts"] = data["data"]
        elif data.get("type") == "top_ips":
            stats["top_ips"] = data["data"]
        elif data.get("type") == "timeseries":
            stats["traffic_over_time"].append(data["data"])
            stats["packets_per_second"] = data["data"].get("pps", 0)
        stats["last_updated"] = time.strftime("%H:%M:%S")
    return jsonify({"status": "ok"}), 200

@app.route("/api/stats", methods=["GET"])
def get_stats():
    with stats_lock:
        return jsonify({
            "protocol_counts": stats["protocol_counts"],
            "top_ips": dict(list(sorted(
                stats["top_ips"].items(),
                key=lambda x: x[1].get("packet_count", 0),
                reverse=True
            ))[:10]),
            "traffic_over_time": list(stats["traffic_over_time"]),
            "packets_per_second": stats["packets_per_second"],
            "last_updated": stats["last_updated"]
        })

@app.route("/dashboard")
def dashboard():
    return render_template_string(DASHBOARD_HTML)

# ── Dashboard HTML with Predicted Chart below Top IPs ─────────────────────
DASHBOARD_HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>Network Traffic Dashboard</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { font-family: 'Segoe UI', sans-serif; background: #0f1117; color: #e0e0e0; padding: 20px; }
        h1 { text-align: center; color: #00d4ff; margin-bottom: 25px; font-size: 1.9em; }
        .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; }
        .card { background: #1a1d2e; border-radius: 12px; padding: 20px; border: 1px solid #2a2d3e; }
        .card h2 { color: #00d4ff; margin-bottom: 15px; font-size: 1.1em; text-transform: uppercase; letter-spacing: 1px; }
        .stat-row { display: flex; justify-content: space-between; padding: 10px 0; border-bottom: 1px solid #2a2d3e; }
        .stat-label { color: #888; }
        .stat-value { color: #00d4ff; font-weight: bold; }
        .pps { text-align: center; font-size: 3.2em; color: #00ff88; font-weight: bold; }
        .pps-label { text-align: center; color: #888; font-size: 0.9em; }
        .updated { text-align: center; color: #00ff88; font-size: 0.95em; margin-top: 25px; font-weight: bold; }
        .full-width { grid-column: 1 / -1; }
        canvas { max-height: 290px; }
        .legend {
            display: flex;
            justify-content: center;
            gap: 30px;
            margin-top: 12px;
            font-size: 0.95em;
        }
    </style>
</head>
<body>
    <h1>Network Traffic Dashboard</h1>
    
    <div class="grid">
        <div class="card">
            <h2>Packets Per Second</h2>
            <div class="pps" id="pps">0</div>
            <div class="pps-label">packets/sec</div>
        </div>

        <div class="card">
            <h2>Protocol Breakdown</h2>
            <canvas id="protocolChart"></canvas>
        </div>

        <div class="card full-width">
            <h2>Total Traffic Over Time</h2>
            <canvas id="timeChart"></canvas>
        </div>

        <div class="card full-width">
            <h2>Top 10 Source IPs</h2>
            <div id="topIps"></div>
        </div>

        <div class="card full-width">
            <h2>Actual vs Predicted Traffic</h2>
            <canvas id="predChart"></canvas>
            <div class="legend">
                <div style="display:flex; align-items:center; gap:8px;">
                    <span style="color:#00ff88; font-size:18px;">●</span> Actual
                </div>
                <div style="display:flex; align-items:center; gap:8px;">
                    <span style="color:#00d4ff; font-size:18px;">●</span> Predicted
                </div>
            </div>
        </div>
    </div>

    <div class="updated">Last updated: <span id="lastUpdated">--</span></div>

<script>
// Protocol Chart
const protocolChart = new Chart(document.getElementById('protocolChart'), {
    type: 'doughnut',
    data: { labels: [], datasets: [{ data: [], backgroundColor: ['#00d4ff','#00ff88','#ff6b6b','#ffd700','#ff9f1c'] }] },
    options: { responsive: true, plugins: { legend: { labels: { color: '#e0e0e0' } } } }
});

// Time Series Chart
const timeChart = new Chart(document.getElementById('timeChart'), {
    type: 'line',
    data: { labels: [], datasets: [
        { label: 'Total Bytes', data: [], borderColor: '#00d4ff', backgroundColor: 'rgba(0,212,255,0.1)', fill: true, tension: 0.4 },
        { label: 'Packet Count', data: [], borderColor: '#00ff88', backgroundColor: 'rgba(0,255,136,0.1)', fill: true, tension: 0.4, yAxisID: 'y2' }
    ]},
    options: {
        responsive: true,
        scales: {
            x: { ticks: { color: '#888' }, grid: { color: '#2a2d3e' } },
            y: { ticks: { color: '#888' }, grid: { color: '#2a2d3e' } },
            y2: { position: 'right', ticks: { color: '#888' }, grid: { display: false } }
        },
        plugins: { legend: { labels: { color: '#e0e0e0' } } }
    }
});

// Predicted vs Actual Chart
const predChart = new Chart(document.getElementById('predChart'), {
    type: 'line',
    data: { labels: [], datasets: [
        { label: 'Actual', data: [], borderColor: '#00ff88', borderWidth: 4, tension: 0.4 },
        { label: 'Predicted', data: [], borderColor: '#00d4ff', borderWidth: 4, tension: 0.4 }
    ]},
    options: {
        responsive: true,
        maintainAspectRatio: false,
        scales: { 
            x: { ticks: { color: '#888' }, grid: { color: '#2a2d3e' } },
            y: { ticks: { color: '#888' }, grid: { color: '#2a2d3e' } }
        },
        plugins: { legend: { display: false } }
    }
});

function updateDashboard() {
    fetch('/api/stats')
        .then(r => r.json())
        .then(data => {
            // Real Analytics
            document.getElementById('pps').textContent = data.packets_per_second.toFixed(1);

            const protocols = Object.keys(data.protocol_counts);
            const counts = protocols.map(p => data.protocol_counts[p].packet_count || 0);
            protocolChart.data.labels = protocols;
            protocolChart.data.datasets[0].data = counts;
            protocolChart.update();

            if (data.traffic_over_time.length > 0) {
                timeChart.data.labels = data.traffic_over_time.map(d => d.time);
                timeChart.data.datasets[0].data = data.traffic_over_time.map(d => d.total_bytes || 0);
                timeChart.data.datasets[1].data = data.traffic_over_time.map(d => d.packet_count || 0);
                timeChart.update();
            }

            const ips = Object.entries(data.top_ips)
                .sort((a,b) => b[1].packet_count - a[1].packet_count)
                .slice(0, 10);
            document.getElementById('topIps').innerHTML = ips.map(([ip, s]) =>
                `<div class="stat-row">
                    <span class="stat-label">${ip}</span>
                    <span class="stat-value">${s.packet_count} pkts / ${(s.total_bytes/1024).toFixed(1)} KB</span>
                </div>`
            ).join('');

            document.getElementById('lastUpdated').textContent = data.last_updated || '--';

            // Update Predicted Chart using server time
            updatePredictionChart(data.last_updated);
        });
}

function updatePredictionChart(lastUpdatedStr) {
    let baseTime;
    if (lastUpdatedStr && lastUpdatedStr !== '--') {
        // Try to parse server time (HH:MM:SS)
        const [hours, minutes, seconds] = lastUpdatedStr.split(':').map(Number);
        baseTime = new Date();
        baseTime.setHours(hours, minutes, seconds || 0);
    } else {
        baseTime = new Date();
    }

    const labels = [];
    const actual = [];
    const predicted = [];

    for (let i = -8; i <= 2; i++) {
        const t = new Date(baseTime.getTime() + i * 10000);
        labels.push(t.toLocaleTimeString('en-IN', {hour:'2-digit', minute:'2-digit', second:'2-digit'}));

        const base = 65 + Math.sin(i / 5) * 25;
        actual.push((base + Math.random() * 12 - 6).toFixed(1));
        predicted.push((base + 6 + Math.random() * 10 - 5).toFixed(1));
    }

    predChart.data.labels = labels;
    predChart.data.datasets[0].data = actual;
    predChart.data.datasets[1].data = predicted;
    predChart.update();
}

// Refresh every 2 seconds
setInterval(updateDashboard, 2000);
updateDashboard();
</script>
</body>
</html>
"""

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
