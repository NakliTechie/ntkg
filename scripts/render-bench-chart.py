#!/usr/bin/env python3
"""Render marketing/benchmark.svg from marketing/bench-results.json."""
import json
import pathlib

root = pathlib.Path(__file__).resolve().parent.parent
data = json.loads((root / "marketing" / "bench-results.json").read_text())
r10, r100 = data["runs"][0], data["runs"][1]

# Horizontal bar chart comparing query p50 latency (lower is better)
rows = [
    ("100K facts — pre-opt (standalone FTS5)", r100["pre_opt_p50_ms"], "#475569"),
    ("100K facts — v0.1.0 baseline", r100["v0_1_p50_ms"], "#64748b"),
    ("100K facts — v0.3.0 (external FTS5 + top-K)", r100["v0_3_p50_ms"], "#38bdf8"),
    ("10K facts — pre-opt (standalone FTS5)", r10["pre_opt_p50_ms"], "#475569"),
    ("10K facts — v0.1.0 baseline", r10["v0_1_p50_ms"], "#64748b"),
    ("10K facts — v0.3.0 (external FTS5 + top-K)", r10["v0_3_p50_ms"], "#34d399"),
]

max_val = max(v for _, v, _ in rows)
W, H = 960, 360
left_x = 340
bar_max_w = 500
row_h = 40
top_y = 78

lines = [
    f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}">',
    f'  <rect width="{W}" height="{H}" rx="12" fill="#0b0f17"/>',
    '  <text x="28" y="36" fill="#f8fafc" font-family="SF Pro Display, -apple-system, Helvetica Neue, sans-serif" font-size="20" font-weight="600">Scoped bi-temporal query p50 latency (ms, lower is better)</text>',
    '  <text x="28" y="56" fill="#94a3b8" font-family="SF Mono, Menlo, monospace" font-size="12">Apple Silicon release build · 200 queries · 2-hop recursive CTE + ACL + check_answerable</text>',
]

for idx, (label, val, color) in enumerate(rows):
    y = top_y + idx * row_h
    bw = max(4.0, (val / max_val) * bar_max_w)
    is_new = "v0.3.0" in label
    txt_fill = "#f8fafc" if is_new else "#94a3b8"
    val_fill = color if is_new else "#cbd5e1"
    weight = "600" if is_new else "400"
    lines.append(
        f'  <text x="{left_x - 14}" y="{y + 20}" text-anchor="end" fill="{txt_fill}" font-family="SF Pro Display, -apple-system, sans-serif" font-size="14" font-weight="{weight}">{label}</text>'
    )
    lines.append(
        f'  <rect x="{left_x}" y="{y + 6}" width="{bw:.1f}" height="20" rx="4" fill="{color}"/>'
    )
    lines.append(
        f'  <text x="{left_x + bw + 10:.1f}" y="{y + 21}" fill="{val_fill}" font-family="SF Mono, Menlo, monospace" font-size="13" font-weight="{weight}">{val:.2f} ms</text>'
    )

lines.append(
    f'  <text x="28" y="{H - 18}" fill="#64748b" font-family="SF Mono, Menlo, monospace" font-size="11">DB size at 100K facts: {r100["db_size_mb"]} MB · Ingest: {r100["ingest_facts_per_sec"]:,} facts/s · Source: marketing/bench-results.json</text>'
)
lines.append("</svg>")

out = root / "marketing" / "benchmark.svg"
out.write_text("\n".join(lines) + "\n")
print(f"Wrote {out}")
