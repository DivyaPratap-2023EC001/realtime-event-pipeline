import React, { useEffect, useRef, useState } from "react";
import {
  Area,
  AreaChart,
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis
} from "recharts";
import { Activity, AlertTriangle, Cpu, Database, Layers, Radio } from "lucide-react";

export default function App() {
  const [summary, setSummary] = useState({
    total_events: 0,
    total_anomalies: 0,
    events_per_sec: 0,
    recent_anomalies_1m: 0,
    stream_len: 0,
    pending_pel: 0,
    dlq_len: 0,
    consumers: []
  });
  const [series, setSeries] = useState([]);
  const [alerts, setAlerts] = useState([]);
  const [wsStatus, setWsStatus] = useState("connecting");
  const reconnectRef = useRef(null);

  // 1. Poll aggregated pipeline metrics & timeseries every 2s
  useEffect(() => {
    let active = true;

    async function fetchAll() {
      try {
        const [sumRes, tsRes] = await Promise.all([
          fetch("/api/summary"),
          fetch("/api/timeseries?seconds=120")
        ]);
        if (!active) return;
        if (sumRes.ok) setSummary(await sumRes.json());
        if (tsRes.ok) {
          const data = await tsRes.json();
          setSeries(data.points || []);
        }
      } catch (err) {
        console.error("Poll error:", err);
      }
    }

    async function fetchInitialAlerts() {
      try {
        const res = await fetch("/api/anomalies?limit=25");
        if (res.ok && active) {
          const data = await res.json();
          setAlerts(data.anomalies || []);
        }
      } catch (err) {
        console.error("Initial alerts error:", err);
      }
    }

    fetchInitialAlerts();
    fetchAll();
    const timer = setInterval(fetchAll, 2000);
    return () => {
      active = false;
      clearInterval(timer);
    };
  }, []);

  // 2. Live WebSocket stream for instant anomaly alerts
  useEffect(() => {
    let ws;
    let closed = false;

    function connect() {
      const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
      const url = `${proto}//${window.location.host}/ws/alerts`;
      ws = new WebSocket(url);

      ws.onopen = () => setWsStatus("live");
      ws.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data);
          if (msg.type === "heartbeat") return;
          setAlerts((prev) => {
            if (prev.some((a) => a.event_id === msg.event_id)) return prev;
            return [{ ...msg, _fresh: true }, ...prev].slice(0, 40);
          });
        } catch (err) {
          console.error("WS parse error:", err);
        }
      };
      ws.onclose = () => {
        setWsStatus("reconnecting");
        if (!closed) {
          reconnectRef.current = setTimeout(connect, 2000);
        }
      };
      ws.onerror = () => ws.close();
    }

    connect();
    return () => {
      closed = true;
      clearTimeout(reconnectRef.current);
      if (ws) ws.close();
    };
  }, []);

  return (
    <div className="container">
      <header className="header">
        <div>
          <div className="title">
            <Activity size={22} color="#3b82f6" />
            Real-Time Event Pipeline & Anomaly Detection
          </div>
          <div className="subtitle">
            Redis Streams Consumer Groups • Idempotent Postgres Writes • CPU Hybrid IsolationForest + Rolling Z-Score
          </div>
        </div>

        <div className="status-row">
          <span className="pill">
            <span className={`dot ${wsStatus === "live" ? "live" : "dead"}`} />
            <Radio size={13} />
            WS Alerts: {wsStatus.toUpperCase()}
          </span>
          {summary.consumers.map((c) => (
            <span className="pill" key={c.name} title={`Idle: ${c.idle_ms}ms | Pending: ${c.pending}`}>
              <span className={`dot ${c.active ? "live" : "dead"}`} />
              {c.name} (PEL: {c.pending})
            </span>
          ))}
        </div>
      </header>

      <section className="kpi-grid">
        <div className="card">
          <div className="kpi-label">Throughput <Activity size={15} color="#3b82f6" /></div>
          <div className="kpi-value">{summary.events_per_sec} <span style={{ fontSize: "0.95rem", color: "#94a3b8" }}>ev/s</span></div>
          <div className="kpi-sub">10s rolling average</div>
        </div>

        <div className="card">
          <div className="kpi-label">Total Stored <Database size={15} color="#22c55e" /></div>
          <div className="kpi-value">{summary.total_events.toLocaleString()}</div>
          <div className="kpi-sub">Idempotent Postgres rows</div>
        </div>

        <div className="card">
          <div className="kpi-label">Anomalies Flagged <AlertTriangle size={15} color="#ef4444" /></div>
          <div className="kpi-value" style={{ color: "#fca5a5" }}>{summary.total_anomalies.toLocaleString()}</div>
          <div className="kpi-sub">{summary.recent_anomalies_1m} in last 60s</div>
        </div>

        <div className="card">
          <div className="kpi-label">Consumer Lag (PEL) <Layers size={15} color="#f59e0b" /></div>
          <div className="kpi-value">{summary.pending_pel}</div>
          <div className="kpi-sub">Stream len: {summary.stream_len.toLocaleString()}</div>
        </div>

        <div className="card">
          <div className="kpi-label">Dead-Letter Queue <Cpu size={15} color="#a855f7" /></div>
          <div className="kpi-value">{summary.dlq_len}</div>
          <div className="kpi-sub">3-strike poison messages</div>
        </div>
      </section>

      <section className="charts-grid">
        <div className="card">
          <div className="card-title">
            <span>Ingestion Throughput (events/sec) & Anomaly Spikes</span>
            <span className="subtitle">Last 2 min (2s buckets)</span>
          </div>
          <ResponsiveContainer width="100%" height={260}>
            <AreaChart data={series}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1f293d" />
              <XAxis dataKey="time" stroke="#94a3b8" fontSize={11} />
              <YAxis yAxisId="left" stroke="#3b82f6" fontSize={11} />
              <YAxis yAxisId="right" orientation="right" stroke="#ef4444" fontSize={11} />
              <Tooltip contentStyle={{ background: "#0b0f19", border: "1px solid #1f293d" }} />
              <Legend />
              <Area yAxisId="left" type="monotone" dataKey="eps" name="Events/sec" stroke="#3b82f6" fill="rgba(59,130,246,0.22)" isAnimationActive={false} />
              <Area yAxisId="right" type="monotone" dataKey="anomalies" name="Anomalies" stroke="#ef4444" fill="rgba(239,68,68,0.28)" isAnimationActive={false} />
            </AreaChart>
          </ResponsiveContainer>
        </div>

        <div className="card">
          <div className="card-title">
            <span>Fleet Health: Avg CPU (%) & Avg Latency (ms)</span>
            <span className="subtitle">Last 2 min (2s buckets)</span>
          </div>
          <ResponsiveContainer width="100%" height={260}>
            <LineChart data={series}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1f293d" />
              <XAxis dataKey="time" stroke="#94a3b8" fontSize={11} />
              <YAxis yAxisId="cpu" stroke="#22c55e" fontSize={11} domain={[0, 100]} />
              <YAxis yAxisId="lat" orientation="right" stroke="#f59e0b" fontSize={11} />
              <Tooltip contentStyle={{ background: "#0b0f19", border: "1px solid #1f293d" }} />
              <Legend />
              <Line yAxisId="cpu" type="monotone" dataKey="avg_cpu" name="Avg CPU %" stroke="#22c55e" dot={false} strokeWidth={2} isAnimationActive={false} />
              <Line yAxisId="lat" type="monotone" dataKey="avg_latency" name="Avg Latency (ms)" stroke="#f59e0b" dot={false} strokeWidth={2} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </section>

      <section className="card">
        <div className="card-title">
          <span>Live WebSocket Anomaly Alerts</span>
          <span className="subtitle">Streaming in real time from Redis Pub/Sub (alerts:live)</span>
        </div>
        <div style={{ overflowX: "auto" }}>
          <table className="feed-table">
            <thead>
              <tr>
                <th>Time (UTC)</th>
                <th>Device</th>
                <th>Detector</th>
                <th>CPU %</th>
                <th>Latency</th>
                <th>Error Rate</th>
                <th>Score</th>
                <th>Reason</th>
              </tr>
            </thead>
            <tbody>
              {alerts.length === 0 ? (
                <tr>
                  <td colSpan="8" style={{ textAlign: "center", color: "#94a3b8", padding: "24px" }}>
                    Waiting for live anomaly events...
                  </td>
                </tr>
              ) : (
                alerts.map((a) => (
                  <tr key={a.event_id} className={a._fresh ? "fresh" : ""}>
                    <td className="mono">{(a.ts || "").slice(11, 19)}</td>
                    <td className="mono">{a.device_id}</td>
                    <td><span className={`badge ${a.detector}`}>{a.detector}</span></td>
                    <td>{a.cpu_pct != null ? `${Number(a.cpu_pct).toFixed(1)}%` : "-"}</td>
                    <td>{a.latency_ms != null ? `${Number(a.latency_ms).toFixed(1)} ms` : "-"}</td>
                    <td>{a.error_rate != null ? `${(Number(a.error_rate) * 100).toFixed(1)}%` : "-"}</td>
                    <td className="mono">{Number(a.score).toFixed(2)}</td>
                    <td className="mono" style={{ color: "#cbd5e1" }}>{a.reason}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}