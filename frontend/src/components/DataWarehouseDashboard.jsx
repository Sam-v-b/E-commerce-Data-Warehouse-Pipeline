/**
 * DataWarehouseDashboard.jsx
 *
 * Main dashboard component.  Fetches data from the FastAPI backend and renders:
 *   - KPI summary tiles (total orders, revenue, users)
 *   - Revenue trend SVG line chart (last 30 days)
 *   - Cohort retention heatmap table
 *   - Pipeline status indicator (last Airflow run)
 */

import { useEffect, useState, useCallback } from "react";

const API_BASE = import.meta.env.VITE_API_BASE_URL || "http://localhost:8000";

// ─────────────────────────────────────────────────────────────────────────────
// Utilities
// ─────────────────────────────────────────────────────────────────────────────

const fmt = {
  currency: (v) =>
    v == null
      ? "—"
      : new Intl.NumberFormat("en-US", {
          style: "currency",
          currency: "USD",
          maximumFractionDigits: 0,
        }).format(v),
  number: (v) =>
    v == null ? "—" : new Intl.NumberFormat("en-US").format(v),
  pct: (v) => (v == null ? "—" : `${Number(v).toFixed(1)}%`),
  date: (d) =>
    d
      ? new Date(d).toLocaleDateString("en-US", {
          month: "short",
          day: "numeric",
        })
      : "—",
  datetime: (d) =>
    d
      ? new Date(d).toLocaleString("en-US", {
          month: "short",
          day: "numeric",
          hour: "2-digit",
          minute: "2-digit",
        })
      : "—",
  monthYear: (d) =>
    d
      ? new Date(d).toLocaleDateString("en-US", {
          month: "short",
          year: "numeric",
        })
      : "—",
};

// Retention % → background colour for the heatmap cells
function retentionColor(pct) {
  if (pct == null) return "#f0f0f0";
  if (pct >= 60) return "#22c55e"; // green-500
  if (pct >= 40) return "#86efac"; // green-300
  if (pct >= 25) return "#fde68a"; // amber-200
  if (pct >= 10) return "#fca5a5"; // red-300
  return "#f87171";                // red-400
}

// Pipeline state → badge colour
function stateColor(state) {
  switch (state) {
    case "success":    return { bg: "#dcfce7", text: "#15803d", label: "Success" };
    case "running":    return { bg: "#dbeafe", text: "#1d4ed8", label: "Running" };
    case "failed":     return { bg: "#fee2e2", text: "#b91c1c", label: "Failed" };
    case "queued":     return { bg: "#fef9c3", text: "#a16207", label: "Queued" };
    case "unreachable":return { bg: "#f3f4f6", text: "#6b7280", label: "Offline" };
    default:           return { bg: "#f3f4f6", text: "#374151", label: state };
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// SVG Line Chart
// ─────────────────────────────────────────────────────────────────────────────

function LineChart({ data, width = 700, height = 200 }) {
  if (!data || data.length === 0)
    return <p style={{ color: "#9ca3af", textAlign: "center" }}>No data</p>;

  const padding = { top: 20, right: 20, bottom: 40, left: 70 };
  const W = width - padding.left - padding.right;
  const H = height - padding.top - padding.bottom;

  const values = data.map((d) => d.total_net_revenue);
  const minVal = Math.min(...values);
  const maxVal = Math.max(...values);
  const range = maxVal - minVal || 1;

  const scaleX = (i) => (i / (data.length - 1)) * W;
  const scaleY = (v) => H - ((v - minVal) / range) * H;

  const points = data
    .map((d, i) => `${scaleX(i)},${scaleY(d.total_net_revenue)}`)
    .join(" ");

  // Y-axis ticks
  const yTicks = 5;
  const yTickValues = Array.from({ length: yTicks }, (_, i) =>
    minVal + (range / (yTicks - 1)) * i
  );

  // X-axis: show every 5th label
  const xLabels = data.filter((_, i) => i % 5 === 0 || i === data.length - 1);

  return (
    <svg
      viewBox={`0 0 ${width} ${height}`}
      style={{ width: "100%", height: "auto", display: "block" }}
    >
      <g transform={`translate(${padding.left},${padding.top})`}>
        {/* Grid lines */}
        {yTickValues.map((v) => (
          <line
            key={v}
            x1={0}
            y1={scaleY(v)}
            x2={W}
            y2={scaleY(v)}
            stroke="#e5e7eb"
            strokeDasharray="4"
          />
        ))}

        {/* Y-axis labels */}
        {yTickValues.map((v) => (
          <text
            key={v}
            x={-8}
            y={scaleY(v) + 4}
            textAnchor="end"
            fontSize={10}
            fill="#6b7280"
          >
            {fmt.currency(v)}
          </text>
        ))}

        {/* X-axis labels */}
        {xLabels.map((d) => {
          const i = data.indexOf(d);
          return (
            <text
              key={d.order_date}
              x={scaleX(i)}
              y={H + 20}
              textAnchor="middle"
              fontSize={10}
              fill="#6b7280"
            >
              {fmt.date(d.order_date)}
            </text>
          );
        })}

        {/* Area fill */}
        <polyline
          points={[
            `0,${H}`,
            ...data.map(
              (d, i) => `${scaleX(i)},${scaleY(d.total_net_revenue)}`
            ),
            `${W},${H}`,
          ].join(" ")}
          fill="#dbeafe"
          opacity={0.5}
        />

        {/* Line */}
        <polyline
          points={points}
          fill="none"
          stroke="#2563eb"
          strokeWidth={2}
          strokeLinejoin="round"
          strokeLinecap="round"
        />

        {/* Data points */}
        {data.map((d, i) => (
          <circle
            key={d.order_date}
            cx={scaleX(i)}
            cy={scaleY(d.total_net_revenue)}
            r={3}
            fill="#2563eb"
          />
        ))}
      </g>
    </svg>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// KPI Tile
// ─────────────────────────────────────────────────────────────────────────────

function KpiTile({ label, value, sub }) {
  return (
    <div
      style={{
        background: "#fff",
        border: "1px solid #e5e7eb",
        borderRadius: 12,
        padding: "20px 24px",
        minWidth: 160,
        flex: 1,
      }}
    >
      <p style={{ margin: 0, fontSize: 13, color: "#6b7280", fontWeight: 500 }}>
        {label}
      </p>
      <p
        style={{
          margin: "6px 0 2px",
          fontSize: 28,
          fontWeight: 700,
          color: "#111827",
        }}
      >
        {value}
      </p>
      {sub && (
        <p style={{ margin: 0, fontSize: 12, color: "#9ca3af" }}>{sub}</p>
      )}
    </div>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Cohort Heatmap Table
// ─────────────────────────────────────────────────────────────────────────────

function CohortTable({ cohorts }) {
  if (!cohorts || cohorts.length === 0)
    return <p style={{ color: "#9ca3af" }}>No cohort data</p>;

  const cellStyle = (pct) => ({
    background: retentionColor(pct),
    padding: "8px 12px",
    textAlign: "center",
    fontWeight: 600,
    fontSize: 13,
    borderRadius: 6,
  });

  const thStyle = {
    padding: "8px 12px",
    textAlign: "left",
    fontSize: 12,
    color: "#6b7280",
    fontWeight: 600,
    whiteSpace: "nowrap",
  };

  return (
    <div style={{ overflowX: "auto" }}>
      <table style={{ width: "100%", borderCollapse: "separate", borderSpacing: 4 }}>
        <thead>
          <tr>
            <th style={thStyle}>Cohort</th>
            <th style={{ ...thStyle, textAlign: "center" }}>Size</th>
            <th style={{ ...thStyle, textAlign: "center" }}>Day-7 %</th>
            <th style={{ ...thStyle, textAlign: "center" }}>Day-30 %</th>
            <th style={{ ...thStyle, textAlign: "center" }}>Day-90 %</th>
            <th style={{ ...thStyle, textAlign: "center" }}>LTV 30d</th>
            <th style={{ ...thStyle, textAlign: "center" }}>Avg LTV</th>
          </tr>
        </thead>
        <tbody>
          {cohorts.map((c) => (
            <tr key={c.signup_month}>
              <td style={{ padding: "6px 12px", fontSize: 13, color: "#374151" }}>
                {fmt.monthYear(c.signup_month)}
              </td>
              <td style={{ ...cellStyle(null), background: "#f9fafb", color: "#374151" }}>
                {fmt.number(c.cohort_size)}
              </td>
              <td style={cellStyle(c.retention_pct_7)}>
                {fmt.pct(c.retention_pct_7)}
              </td>
              <td style={cellStyle(c.retention_pct_30)}>
                {fmt.pct(c.retention_pct_30)}
              </td>
              <td style={cellStyle(c.retention_pct_90)}>
                {fmt.pct(c.retention_pct_90)}
              </td>
              <td style={{ ...cellStyle(null), background: "#f0fdf4", color: "#15803d" }}>
                {fmt.currency(c.revenue_ltv_30)}
              </td>
              <td style={{ ...cellStyle(null), background: "#f0fdf4", color: "#15803d" }}>
                {fmt.currency(c.avg_ltv_30_per_user)}
              </td>
            </tr>
          ))}
        </tbody>
      </table>

      {/* Legend */}
      <div style={{ display: "flex", gap: 12, marginTop: 12, flexWrap: "wrap" }}>
        {[
          { color: "#22c55e", label: "≥60% retained" },
          { color: "#86efac", label: "40–59%" },
          { color: "#fde68a", label: "25–39%" },
          { color: "#fca5a5", label: "10–24%" },
          { color: "#f87171", label: "<10%" },
        ].map((l) => (
          <span
            key={l.label}
            style={{ display: "flex", alignItems: "center", gap: 6, fontSize: 12, color: "#6b7280" }}
          >
            <span
              style={{
                display: "inline-block",
                width: 14,
                height: 14,
                borderRadius: 3,
                background: l.color,
              }}
            />
            {l.label}
          </span>
        ))}
      </div>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Pipeline Status Badge
// ─────────────────────────────────────────────────────────────────────────────

function PipelineStatus({ run }) {
  if (!run) return null;
  const { bg, text, label } = stateColor(run.state);

  return (
    <div
      style={{
        background: "#fff",
        border: "1px solid #e5e7eb",
        borderRadius: 12,
        padding: "16px 20px",
        display: "flex",
        alignItems: "flex-start",
        gap: 16,
      }}
    >
      <span
        style={{
          background: bg,
          color: text,
          borderRadius: 999,
          padding: "4px 12px",
          fontWeight: 700,
          fontSize: 13,
          whiteSpace: "nowrap",
        }}
      >
        {label}
      </span>
      <div style={{ fontSize: 13, color: "#6b7280", lineHeight: 1.6 }}>
        <div>
          <strong style={{ color: "#374151" }}>DAG:</strong> {run.dag_id}
        </div>
        <div>
          <strong style={{ color: "#374151" }}>Run ID:</strong> {run.dag_run_id}
        </div>
        <div>
          <strong style={{ color: "#374151" }}>Started:</strong>{" "}
          {fmt.datetime(run.start_date)}
        </div>
        <div>
          <strong style={{ color: "#374151" }}>Finished:</strong>{" "}
          {fmt.datetime(run.end_date)}
        </div>
        {run.note && (
          <div style={{ marginTop: 4, color: "#9ca3af", fontStyle: "italic" }}>
            {run.note}
          </div>
        )}
      </div>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Section wrapper
// ─────────────────────────────────────────────────────────────────────────────

function Section({ title, children }) {
  return (
    <section style={{ marginBottom: 36 }}>
      <h2
        style={{
          fontSize: 16,
          fontWeight: 700,
          color: "#111827",
          marginBottom: 16,
          paddingBottom: 8,
          borderBottom: "2px solid #e5e7eb",
        }}
      >
        {title}
      </h2>
      {children}
    </section>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Main Dashboard
// ─────────────────────────────────────────────────────────────────────────────

export default function DataWarehouseDashboard() {
  const [summary, setSummary]       = useState(null);
  const [revenue, setRevenue]       = useState([]);
  const [cohorts, setCohorts]       = useState([]);
  const [pipelineRun, setPipelineRun] = useState(null);
  const [loading, setLoading]       = useState(true);
  const [error, setError]           = useState(null);
  const [days, setDays]             = useState(30);

  const fetchAll = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [sumRes, revRes, cohRes, pipeRes] = await Promise.allSettled([
        fetch(`${API_BASE}/api/analytics/summary`).then((r) => r.json()),
        fetch(`${API_BASE}/api/analytics/daily-revenue?days=${days}`).then((r) => r.json()),
        fetch(`${API_BASE}/api/analytics/cohorts`).then((r) => r.json()),
        fetch(`${API_BASE}/api/pipeline/last-run`).then((r) => r.json()),
      ]);

      if (sumRes.status === "fulfilled") setSummary(sumRes.value);
      if (revRes.status === "fulfilled") setRevenue(revRes.value);
      if (cohRes.status === "fulfilled") setCohorts(cohRes.value);
      if (pipeRes.status === "fulfilled") setPipelineRun(pipeRes.value);
    } catch (e) {
      setError("Failed to load dashboard data. Is the backend running?");
    } finally {
      setLoading(false);
    }
  }, [days]);

  useEffect(() => {
    fetchAll();
    // Auto-refresh every 5 minutes
    const id = setInterval(fetchAll, 5 * 60 * 1000);
    return () => clearInterval(id);
  }, [fetchAll]);

  return (
    <div
      style={{
        fontFamily: "'Inter', 'Segoe UI', system-ui, sans-serif",
        background: "#f9fafb",
        minHeight: "100vh",
        padding: 0,
      }}
    >
      {/* Header */}
      <header
        style={{
          background: "#1e293b",
          color: "#fff",
          padding: "20px 40px",
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
        }}
      >
        <div>
          <h1 style={{ margin: 0, fontSize: 22, fontWeight: 700 }}>
            E-commerce Data Warehouse
          </h1>
          <p style={{ margin: "4px 0 0", fontSize: 13, color: "#94a3b8" }}>
            dbt + Airflow + FastAPI
          </p>
        </div>
        <button
          onClick={fetchAll}
          style={{
            background: "#3b82f6",
            color: "#fff",
            border: "none",
            borderRadius: 8,
            padding: "8px 18px",
            fontWeight: 600,
            cursor: "pointer",
            fontSize: 14,
          }}
        >
          Refresh
        </button>
      </header>

      <main style={{ padding: "32px 40px", maxWidth: 1100, margin: "0 auto" }}>
        {loading && (
          <p style={{ color: "#6b7280", textAlign: "center" }}>Loading…</p>
        )}
        {error && (
          <p style={{ color: "#dc2626", background: "#fee2e2", padding: 16, borderRadius: 8 }}>
            {error}
          </p>
        )}

        {!loading && (
          <>
            {/* KPI Tiles */}
            <Section title="Summary">
              <div style={{ display: "flex", gap: 16, flexWrap: "wrap" }}>
                <KpiTile
                  label="Total Orders"
                  value={fmt.number(summary?.total_orders)}
                />
                <KpiTile
                  label="Net Revenue"
                  value={fmt.currency(summary?.total_net_revenue)}
                  sub={`Gross ${fmt.currency(summary?.total_gross_revenue)}`}
                />
                <KpiTile
                  label="Avg Order Value"
                  value={fmt.currency(summary?.avg_order_value)}
                  sub="Completed orders only"
                />
                <KpiTile
                  label="Unique Customers"
                  value={fmt.number(summary?.unique_customers)}
                />
                <KpiTile
                  label="Registered Users"
                  value={fmt.number(summary?.total_users)}
                />
              </div>
            </Section>

            {/* Revenue Trend */}
            <Section
              title={
                <span style={{ display: "flex", alignItems: "center", gap: 16 }}>
                  Revenue Trend
                  <select
                    value={days}
                    onChange={(e) => setDays(Number(e.target.value))}
                    style={{
                      fontSize: 13,
                      border: "1px solid #d1d5db",
                      borderRadius: 6,
                      padding: "3px 8px",
                    }}
                  >
                    {[7, 14, 30, 60, 90].map((d) => (
                      <option key={d} value={d}>
                        Last {d} days
                      </option>
                    ))}
                  </select>
                </span>
              }
            >
              <div
                style={{
                  background: "#fff",
                  border: "1px solid #e5e7eb",
                  borderRadius: 12,
                  padding: "20px 16px 8px",
                }}
              >
                <LineChart data={revenue} />
              </div>
            </Section>

            {/* Cohort Table */}
            <Section title="Cohort Retention Heatmap">
              <div
                style={{
                  background: "#fff",
                  border: "1px solid #e5e7eb",
                  borderRadius: 12,
                  padding: 20,
                }}
              >
                <CohortTable cohorts={cohorts} />
              </div>
            </Section>

            {/* Pipeline Status */}
            <Section title="Pipeline — Last Run">
              <PipelineStatus run={pipelineRun} />
            </Section>
          </>
        )}
      </main>
    </div>
  );
}
