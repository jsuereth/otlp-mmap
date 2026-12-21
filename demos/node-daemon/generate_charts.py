#!/usr/bin/env python3
"""Generate clean, zero-overlap SVG comparison charts for the Per-Node Collector Flood Demo.

Emits 4 SVGs into `demos/node-daemon/charts/`:
  1. throughput-comparison.svg : Stacked per-language RPS (Go, Java, Node.js, Python)
                                 with per-language breakdown cards & loss status
  2. delivery-comparison.svg   : Horizontal 3-signal (Traces, Logs, Metrics) delivery & loss bars
  3. cpu-comparison.svg        : Stacked per-pod + collector CPU% (Go, Java, Node.js, Python, Collector)
                                 with total CPU% + CPU ms/1k req + per-pod breakdown cards
  4. memory-comparison.svg     : Stacked per-pod + collector Memory (MiB) with Anon RSS breakdown cards
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path
from xml.sax.saxutils import escape

COLORS = {
    "pure": "#64748b",
    "sidecar-4x": "#f59e0b",
    "node-daemon": "#2563eb",
    "node-daemon-otap": "#10b981",
}
LABELS = {
    "pure": "Pure OTel SDKs",
    "sidecar-4x": "4x Sidecar (OTLP+gzip)",
    "node-daemon": "1x Node Daemon (OTLP+gzip)",
    "node-daemon-otap": "1x Node Daemon (OTAP+zstd)",
}
SHORT_LABELS = {
    "pure": "Pure OTel",
    "sidecar-4x": "4x Sidecar",
    "node-daemon": "Node OTLP",
    "node-daemon-otap": "Node OTAP",
}
COMPACT_BAR_LABELS = {
    "pure": "Pure",
    "sidecar-4x": "4x Side",
    "node-daemon": "OTLP",
    "node-daemon-otap": "OTAP",
}
SCENARIO_TITLES = {
    "sustained": "Sustained (10.8k RPS)",
    "flood": "4-Pod Max Flood",
    "fairness": "Fairness (Py 200 + 3-Pod Flood)",
}
TOPOS = ["pure", "sidecar-4x", "node-daemon", "node-daemon-otap"]

# 5-segment stacked bar palette (bottom -> top: Go, Java, Node.js, Python, Collector)
STACK_SEGMENTS = [
    ("go", "Go Pod", "#0284c7"),
    ("java", "Java Pod", "#ea580c"),
    ("nodejs", "Node.js Pod", "#16a34a"),
    ("python", "Python Pod", "#9333ea"),
    ("collector", "Collector(s)", "#334155"),
]

# 4-segment stacked bar palette for per-language throughput (bottom -> top)
LANG_SEGMENTS = [
    ("go", "Go Pod", "#0284c7"),
    ("java", "Java Pod", "#ea580c"),
    ("nodejs", "Node.js Pod", "#16a34a"),
    ("python", "Python Pod", "#9333ea"),
]

FONT = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"
MONO = "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace"


def nice_max(val: float) -> float:
    if val <= 0:
        return 1.0
    exp = math.floor(math.log10(val))
    base = 10 ** exp
    frac = val / base
    for m in (1.0, 1.2, 1.5, 2.0, 2.5, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0):
        if frac <= m:
            return m * base
    return 10.0 * base


def fmt_bar_val(val: float, unit: str) -> str:
    if unit == "req/s":
        return f"{val / 1000.0:.1f}k" if val >= 1000.0 else f"{val:.0f}"
    if unit == "%":
        return f"{val:.0f}%"
    if unit == "MiB":
        return f"{val:.0f}"
    return f"{val:,.1f}"


def fmt_drop_short(d: float) -> str:
    if d <= 0.05:
        return "0%"
    if d < 1.0:
        return f"-{d:.1f}%"
    return f"-{d:.0f}%"


def fmt_rps_cell(val: float) -> str:
    if val >= 10000.0:
        return f"{val / 1000.0:.1f}k"
    if val >= 1000.0:
        return f"{val / 1000.0:.1f}k"
    return f"{val:.0f}"


def render_stacked_throughput_svg(
    title: str,
    subtitle: str,
    scenarios: list[str],
    trials_by_key: dict[tuple[str, str], dict],
    out_path: Path,
):
    """Stacked vertical throughput bar chart breaking down each 4-pod topology into:
    Go + Java + Node.js + Python RPS, using the exact same color palette and card layout
    as the stacked CPU and memory charts. Guaranteed zero text collisions.
    """
    width = 1240
    height = 610
    margin_l, margin_r = 82, 26
    plot_t = 114
    plot_b = 376
    plot_w = width - margin_l - margin_r
    plot_h = plot_b - plot_t

    def get_lang_rps(rec: dict) -> dict[str, float]:
        pl = rec.get("per_lang", {})
        return {
            k: float(pl.get(k, {}).get("throughput_rps", 0.0))
            for k, _, _ in LANG_SEGMENTS
        }

    raw_max = max(
        (sum(get_lang_rps(trials_by_key[(sc, tp)]).values())
         for sc in scenarios for tp in TOPOS if (sc, tp) in trials_by_key),
        default=1.0,
    )
    max_val = nice_max(raw_max * 1.24)

    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img">',
        f'<style>'
        f'text{{font-family:{FONT};fill:#0f172a;}}'
        f'.sub{{fill:#475569;font-size:12px;}}'
        f'.lbl{{font-size:11px;fill:#334155;}}'
        f'.barlbl{{font-size:10.5px;font-weight:600;fill:#334155;}}'
        f'.val{{font-size:11px;font-weight:700;fill:#0f172a;}}'
        f'.oksub{{font-size:9.5px;font-weight:700;fill:#15803d;}}'
        f'.badsub{{font-size:9.5px;font-weight:700;fill:#b91c1c;}}'
        f'.segtxt{{font-size:9.5px;font-weight:700;fill:#ffffff;}}'
        f'.tbl{{font-family:{MONO};font-size:9.8px;fill:#334155;}}'
        f'.tbl-bold{{font-family:{MONO};font-size:9.8px;font-weight:700;fill:#0f172a;}}'
        f'.tbl-hi{{font-family:{MONO};font-size:9.8px;font-weight:700;fill:#047857;}}'
        f'.tbl-bad{{font-family:{MONO};font-size:9.8px;font-weight:700;fill:#b91c1c;}}'
        f'</style>',
        f'<rect x="0.5" y="0.5" width="{width - 1}" height="{height - 1}" rx="10" fill="#ffffff" stroke="#d0d7de"/>',
        f'<text x="{margin_l}" y="32" font-size="18" font-weight="700">{escape(title)}</text>',
        f'<text x="{margin_l}" y="51" class="sub">{escape(subtitle)}</text>',
    ]

    # Top stacked-segment legend (4 languages)
    lx = margin_l
    lines.append(f'<text x="{lx}" y="74" font-size="11" font-weight="700" fill="#475569">Stack (bottom → top):</text>')
    lx += 136
    for _, seg_lbl, seg_col in LANG_SEGMENTS:
        lines.append(f'<rect x="{lx}" y="64" width="12" height="12" rx="2.5" fill="{seg_col}"/>')
        lines.append(f'<text x="{lx + 17}" y="74" class="lbl" font-weight="600">{escape(seg_lbl)}</text>')
        lx += 132

    # Horizontal gridlines
    for i in range(5):
        frac = i / 4.0
        y = plot_t + plot_h * (1.0 - frac)
        v = max_val * frac
        stroke = "#94a3b8" if i == 0 else "#e2e8f0"
        lines.append(f'<line x1="{margin_l}" y1="{y:.1f}" x2="{width - margin_r}" y2="{y:.1f}" stroke="{stroke}"/>')
        ylbl = f"{v / 1000:.0f}k" if v >= 1000 else "0"
        lines.append(f'<text x="{margin_l - 10}" y="{y + 4:.1f}" text-anchor="end" class="lbl">{escape(ylbl)}</text>')

    group_w = plot_w / max(len(scenarios), 1)
    bar_w = 60.0
    bar_gap = 20.0
    bars_total_w = len(TOPOS) * bar_w + (len(TOPOS) - 1) * bar_gap

    for gi, sc in enumerate(scenarios):
        gx_left = margin_l + gi * group_w
        cx = gx_left + group_w / 2.0
        start_x = cx - bars_total_w / 2.0

        if gi > 0:
            lines.append(
                f'<line x1="{gx_left:.1f}" y1="{plot_t - 6:.1f}" x2="{gx_left:.1f}" y2="{plot_b + 38:.1f}" stroke="#e2e8f0" stroke-dasharray="4,3"/>'
            )

        for ti, tp in enumerate(TOPOS):
            rec = trials_by_key.get((sc, tp))
            if not rec:
                continue
            segs = get_lang_rps(rec)
            tot = sum(segs.values())
            x = start_x + ti * (bar_w + bar_gap)
            bx_c = x + bar_w / 2.0

            agg = rec["otelcol_counts"]["aggregate"]
            worst = max(
                float(agg.get("span_drop_pct", 0.0)),
                float(agg.get("log_drop_pct", 0.0)),
                float(agg.get("metric_drop_pct", 0.0)),
            )
            has_drop = bool(rec.get("has_drops")) or worst > 0.1

            cur_y = plot_b
            for seg_key, _, seg_col in LANG_SEGMENTS:
                sv = segs.get(seg_key, 0.0)
                if sv <= 0.01:
                    continue
                sh = (sv / max_val) * plot_h
                y_top = cur_y - sh
                lines.append(
                    f'<rect x="{x:.1f}" y="{y_top:.1f}" width="{bar_w:.1f}" height="{sh:.1f}" fill="{seg_col}" stroke="#ffffff" stroke-width="0.8"/>'
                )
                if sh >= 18.0:
                    lines.append(
                        f'<text x="{bx_c:.1f}" y="{y_top + sh / 2.0 + 3.5:.1f}" text-anchor="middle" class="segtxt">{escape(fmt_rps_cell(sv))}</text>'
                    )
                cur_y = y_top

            if has_drop:
                lines.append(
                    f'<rect x="{x:.1f}" y="{cur_y:.1f}" width="{bar_w:.1f}" height="{plot_b - cur_y:.1f}" fill="none" stroke="#dc2626" stroke-width="2"/>'
                )

            # Total RPS + loss badge above each bar
            lines.append(
                f'<text x="{bx_c:.1f}" y="{cur_y - 17:.1f}" text-anchor="middle" class="val">{escape(fmt_bar_val(tot, "req/s"))}</text>'
            )
            loss_sub = fmt_drop_short(worst) if has_drop else "0% loss"
            loss_cls = "badsub" if has_drop else "oksub"
            lines.append(
                f'<text x="{bx_c:.1f}" y="{cur_y - 5:.1f}" text-anchor="middle" class="{loss_cls}">{escape(loss_sub)}</text>'
            )

            lines.append(
                f'<text x="{bx_c:.1f}" y="{plot_b + 16:.1f}" text-anchor="middle" class="barlbl">{escape(COMPACT_BAR_LABELS[tp])}</text>'
            )

        sc_title = SCENARIO_TITLES.get(sc, sc)
        lines.append(
            f'<text x="{cx:.1f}" y="{plot_b + 38:.1f}" text-anchor="middle" font-size="13" font-weight="700">{escape(sc_title)}</text>'
        )

        # Structured Per-Language Throughput Breakdown Card below each scenario
        card_w = group_w - 16.0
        card_x = cx - card_w / 2.0
        card_y = plot_b + 48.0
        card_h = 162.0
        lines.append(
            f'<rect x="{card_x:.1f}" y="{card_y:.1f}" width="{card_w:.1f}" height="{card_h:.1f}" rx="6" fill="#f8fafc" stroke="#cbd5e1"/>'
        )

        col_x = {
            "lbl": card_x + 10.0,
            "go": card_x + card_w * 0.32,
            "java": card_x + card_w * 0.45,
            "nodejs": card_x + card_w * 0.58,
            "python": card_x + card_w * 0.70,
            "total": card_x + card_w * 0.83,
            "loss": card_x + card_w * 0.945,
        }
        headers = [
            ("go", "Go", "#0284c7"),
            ("java", "Java", "#ea580c"),
            ("nodejs", "Node", "#16a34a"),
            ("python", "Py", "#9333ea"),
            ("total", "Total", "#0f172a"),
            ("loss", "Loss", "#475569"),
        ]
        lines.append(f'<text x="{col_x["lbl"]:.1f}" y="{card_y + 18:.1f}" font-size="9.5" font-weight="700" fill="#475569">Topology</text>')
        for hk, htxt, hcol in headers:
            lines.append(
                f'<text x="{col_x[hk]:.1f}" y="{card_y + 18:.1f}" text-anchor="middle" font-size="9.5" font-weight="700" fill="{hcol}">{escape(htxt)}</text>'
            )
        lines.append(f'<line x1="{card_x + 6:.1f}" y1="{card_y + 25:.1f}" x2="{card_x + card_w - 6:.1f}" y2="{card_y + 25:.1f}" stroke="#e2e8f0"/>')

        best_tot = max(
            (sum(get_lang_rps(trials_by_key[(sc, tp)]).values())
             for tp in TOPOS if (sc, tp) in trials_by_key),
            default=0.0,
        )

        for ri, tp in enumerate(TOPOS):
            rec = trials_by_key.get((sc, tp))
            if not rec:
                continue
            ry = card_y + 46.0 + ri * 30.0
            segs = get_lang_rps(rec)
            tot = sum(segs.values())
            agg = rec["otelcol_counts"]["aggregate"]
            worst = max(
                float(agg.get("span_drop_pct", 0.0)),
                float(agg.get("log_drop_pct", 0.0)),
                float(agg.get("metric_drop_pct", 0.0)),
            )
            has_drop = bool(rec.get("has_drops")) or worst > 0.1

            if ri > 0:
                lines.append(f'<line x1="{card_x + 8:.1f}" y1="{ry - 18:.1f}" x2="{card_x + card_w - 8:.1f}" y2="{ry - 18:.1f}" stroke="#f1f5f9"/>')
            lines.append(f'<rect x="{card_x + 8:.1f}" y="{ry - 8.5:.1f}" width="7" height="7" rx="1.5" fill="{COLORS[tp]}"/>')
            lines.append(f'<text x="{card_x + 19:.1f}" y="{ry:.1f}" font-size="9.8" font-weight="600" fill="#0f172a">{escape(SHORT_LABELS[tp])}</text>')

            for sk in ("go", "java", "nodejs", "python"):
                lines.append(f'<text x="{col_x[sk]:.1f}" y="{ry:.1f}" text-anchor="middle" class="tbl">{escape(fmt_rps_cell(segs[sk]))}</text>')

            tcls = "tbl-hi" if (sc != "sustained" and abs(tot - best_tot) < 1e-3) else "tbl-bold"
            lines.append(f'<text x="{col_x["total"]:.1f}" y="{ry:.1f}" text-anchor="middle" class="{tcls}">{escape(fmt_rps_cell(tot))}</text>')
            lcls = "tbl-bad" if has_drop else "tbl-hi"
            lines.append(f'<text x="{col_x["loss"]:.1f}" y="{ry:.1f}" text-anchor="middle" class="{lcls}">{escape(fmt_drop_short(worst))}</text>')

    lines.append("</svg>")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(lines), encoding="utf-8")


def render_grouped_bar_svg(
    title: str,
    subtitle: str,
    scenarios: list[str],
    trials_by_key: dict[tuple[str, str], dict],
    value_fn,
    unit: str,
    out_path: Path,
):
    """Spacious grouped vertical bars with non-overlapping top worst-loss pills
    and a structured 3-signal (Traces / Logs / Metrics) loss card under each scenario."""
    width = 1140
    height = 560
    margin_l, margin_r = 86, 30
    plot_t = 104
    plot_b = 360
    plot_w = width - margin_l - margin_r
    plot_h = plot_b - plot_t

    raw_max = max(
        (value_fn(trials_by_key[(sc, tp)]) for sc in scenarios for tp in TOPOS if (sc, tp) in trials_by_key),
        default=1.0,
    )
    max_val = nice_max(raw_max * 1.22)

    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img">',
        f'<style>'
        f'text{{font-family:{FONT};fill:#0f172a;}}'
        f'.sub{{fill:#475569;font-size:12px;}}'
        f'.lbl{{font-size:11px;fill:#334155;}}'
        f'.val{{font-size:11px;font-weight:700;fill:#0f172a;}}'
        f'.pilltxt{{font-size:9.5px;font-weight:700;fill:#b91c1c;}}'
        f'.tbl{{font-family:{MONO};font-size:10.5px;fill:#334155;}}'
        f'.tbl-bad{{font-family:{MONO};font-size:10.5px;font-weight:700;fill:#b91c1c;}}'
        f'.tbl-ok{{font-family:{MONO};font-size:10.5px;font-weight:600;fill:#15803d;}}'
        f'</style>',
        f'<rect x="0.5" y="0.5" width="{width - 1}" height="{height - 1}" rx="10" fill="#ffffff" stroke="#d0d7de"/>',
        f'<text x="{margin_l}" y="32" font-size="18" font-weight="700">{escape(title)}</text>',
        f'<text x="{margin_l}" y="51" class="sub">{escape(subtitle)}</text>',
    ]

    # Top legend
    lx = margin_l
    for tp in TOPOS:
        lines.append(f'<rect x="{lx}" y="64" width="12" height="12" rx="2.5" fill="{COLORS[tp]}"/>')
        lines.append(f'<text x="{lx + 17}" y="74" class="lbl" font-weight="500">{escape(LABELS[tp])}</text>')
        lx += 225
    lines.append(f'<rect x="{lx}" y="62" width="118" height="16" rx="4" fill="#fef2f2" stroke="#f87171"/>')
    lines.append(f'<text x="{lx + 59}" y="73.5" text-anchor="middle" class="pilltxt">Red = Max Loss %</text>')

    # Horizontal grid
    for i in range(5):
        frac = i / 4.0
        y = plot_t + plot_h * (1.0 - frac)
        v = max_val * frac
        stroke = "#94a3b8" if i == 0 else "#e2e8f0"
        lines.append(f'<line x1="{margin_l}" y1="{y:.1f}" x2="{width - margin_r}" y2="{y:.1f}" stroke="{stroke}"/>')
        if unit == "req/s":
            ylbl = f"{v / 1000:.0f}k" if v >= 1000 else "0"
        elif unit == "%":
            ylbl = f"{v:.0f}%"
        else:
            ylbl = f"{v:.0f} {unit}"
        lines.append(f'<text x="{margin_l - 10}" y="{y + 4:.1f}" text-anchor="end" class="lbl">{escape(ylbl)}</text>')

    group_w = plot_w / max(len(scenarios), 1)
    bar_w = 54.0
    bar_gap = 18.0
    bars_total_w = len(TOPOS) * bar_w + (len(TOPOS) - 1) * bar_gap

    for gi, sc in enumerate(scenarios):
        gx_left = margin_l + gi * group_w
        cx = gx_left + group_w / 2.0
        start_x = cx - bars_total_w / 2.0

        for ti, tp in enumerate(TOPOS):
            rec = trials_by_key.get((sc, tp))
            if not rec:
                continue
            val = float(value_fn(rec))
            bh = (min(val, max_val) / max_val) * plot_h
            x = start_x + ti * (bar_w + bar_gap)
            y = plot_b - bh

            agg = rec["otelcol_counts"]["aggregate"]
            sd = float(agg.get("span_drop_pct", 0.0))
            ld = float(agg.get("log_drop_pct", 0.0))
            md = float(agg.get("metric_drop_pct", 0.0))
            worst = max(sd, ld, md)
            has_drop = bool(rec.get("has_drops")) or worst > 0.1

            stroke_attr = ' stroke="#dc2626" stroke-width="2.2"' if has_drop else ""
            lines.append(
                f'<rect x="{x:.1f}" y="{y:.1f}" width="{bar_w:.1f}" height="{bh:.1f}" rx="3" fill="{COLORS[tp]}"{stroke_attr}/>'
            )
            bx_c = x + bar_w / 2.0
            lines.append(
                f'<text x="{bx_c:.1f}" y="{y - 6:.1f}" text-anchor="middle" class="val">{escape(fmt_bar_val(val, unit))}</text>'
            )
            if has_drop:
                pill_txt = f"-{worst:.0f}%" if worst >= 1.0 else (f"-{worst:.1f}%" if worst > 0.05 else "DROP")
                pw = 46.0
                py = max(plot_t - 18.0, y - 34.0)
                lines.append(
                    f'<rect x="{bx_c - pw / 2:.1f}" y="{py:.1f}" width="{pw:.1f}" height="15" rx="3.5" fill="#fef2f2" stroke="#f87171"/>'
                )
                lines.append(
                    f'<text x="{bx_c:.1f}" y="{py + 11:.1f}" text-anchor="middle" class="pilltxt">{escape(pill_txt)}</text>'
                )

        sc_title = SCENARIO_TITLES.get(sc, sc)
        lines.append(
            f'<text x="{cx:.1f}" y="{plot_b + 24}" text-anchor="middle" font-size="13" font-weight="700">{escape(sc_title)}</text>'
        )

        # Structured 3-Signal Loss Breakdown Card directly below each scenario
        card_w = group_w - 22.0
        card_x = cx - card_w / 2.0
        card_y = plot_b + 36.0
        card_h = 148.0
        lines.append(
            f'<rect x="{card_x:.1f}" y="{card_y:.1f}" width="{card_w:.1f}" height="{card_h:.1f}" rx="6" fill="#f8fafc" stroke="#cbd5e1"/>'
        )
        c_lbl = card_x + 22.0
        c_t = card_x + card_w * 0.48
        c_l = card_x + card_w * 0.68
        c_m = card_x + card_w * 0.88
        lines.append(f'<text x="{card_x + 12:.1f}" y="{card_y + 18:.1f}" font-size="10" font-weight="700" fill="#475569">Telemetry Loss %</text>')
        lines.append(f'<text x="{c_t:.1f}" y="{card_y + 18:.1f}" text-anchor="middle" font-size="10" font-weight="700" fill="#475569">Traces</text>')
        lines.append(f'<text x="{c_l:.1f}" y="{card_y + 18:.1f}" text-anchor="middle" font-size="10" font-weight="700" fill="#475569">Logs</text>')
        lines.append(f'<text x="{c_m:.1f}" y="{card_y + 18:.1f}" text-anchor="middle" font-size="10" font-weight="700" fill="#475569">Metrics</text>')
        lines.append(f'<line x1="{card_x + 8:.1f}" y1="{card_y + 25:.1f}" x2="{card_x + card_w - 8:.1f}" y2="{card_y + 25:.1f}" stroke="#e2e8f0"/>')

        for ri, tp in enumerate(TOPOS):
            rec = trials_by_key.get((sc, tp))
            if not rec:
                continue
            ry = card_y + 45.0 + ri * 28.0
            agg = rec["otelcol_counts"]["aggregate"]
            sd = float(agg.get("span_drop_pct", 0.0))
            ld = float(agg.get("log_drop_pct", 0.0))
            md = float(agg.get("metric_drop_pct", 0.0))

            if ri > 0:
                lines.append(f'<line x1="{card_x + 10:.1f}" y1="{ry - 17:.1f}" x2="{card_x + card_w - 10:.1f}" y2="{ry - 17:.1f}" stroke="#f1f5f9"/>')
            lines.append(f'<rect x="{card_x + 10:.1f}" y="{ry - 9:.1f}" width="9" height="9" rx="2" fill="{COLORS[tp]}"/>')
            lines.append(f'<text x="{c_lbl:.1f}" y="{ry:.1f}" font-size="10.5" font-weight="600" fill="#0f172a">{escape(SHORT_LABELS[tp])}</text>')

            for cx_col, dval in ((c_t, sd), (c_l, ld), (c_m, md)):
                cls = "tbl-bad" if dval > 0.1 else "tbl-ok"
                lines.append(
                    f'<text x="{cx_col:.1f}" y="{ry:.1f}" text-anchor="middle" class="{cls}">{escape(fmt_drop_short(dval))}</text>'
                )

    lines.append("</svg>")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(lines), encoding="utf-8")


def render_stacked_pod_svg(
    title: str,
    subtitle: str,
    scenarios: list[str],
    trials_by_key: dict[tuple[str, str], dict],
    per_pod_key: str,
    total_key: str,
    unit: str,
    extra_col_title: str,
    extra_col_fn,
    top_sub_fn,
    out_path: Path,
):
    """Stacked vertical bar chart breaking down each 4-pod topology into:
    Go + Java + Node.js + Python + Collector(s), with a clean per-pod numerical
    breakdown card under each scenario. Guaranteed zero text collisions.
    """
    width = 1240
    height = 610
    margin_l, margin_r = 82, 26
    plot_t = 114
    plot_b = 376
    plot_w = width - margin_l - margin_r
    plot_h = plot_b - plot_t

    def get_segments(rec: dict) -> dict[str, float]:
        pp = rec.get(per_pod_key)
        if isinstance(pp, dict) and any(pp.get(k, 0) > 0 for k, _, _ in STACK_SEGMENTS):
            return {k: float(pp.get(k, 0.0)) for k, _, _ in STACK_SEGMENTS}
        # Graceful fallback if results.json predates per-pod capture
        tot = float(rec.get(total_key, 0.0))
        col_key = "collector_cpu_pct" if unit == "%" else "collector_ram_avg_mib"
        col_v = float(rec.get(col_key, 0.0))
        app_each = max(0.0, tot - col_v) / 4.0
        return {
            "go": app_each,
            "java": app_each,
            "nodejs": app_each,
            "python": app_each,
            "collector": col_v,
        }

    raw_max = max(
        (sum(get_segments(trials_by_key[(sc, tp)]).values())
         for sc in scenarios for tp in TOPOS if (sc, tp) in trials_by_key),
        default=1.0,
    )
    max_val = nice_max(raw_max * 1.24)

    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img">',
        f'<style>'
        f'text{{font-family:{FONT};fill:#0f172a;}}'
        f'.sub{{fill:#475569;font-size:12px;}}'
        f'.lbl{{font-size:11px;fill:#334155;}}'
        f'.barlbl{{font-size:10.5px;font-weight:600;fill:#334155;}}'
        f'.val{{font-size:11px;font-weight:700;fill:#0f172a;}}'
        f'.valsub{{font-size:9.5px;font-weight:600;fill:#475569;}}'
        f'.segtxt{{font-size:9.5px;font-weight:700;fill:#ffffff;}}'
        f'.tbl{{font-family:{MONO};font-size:9.8px;fill:#334155;}}'
        f'.tbl-bold{{font-family:{MONO};font-size:9.8px;font-weight:700;fill:#0f172a;}}'
        f'.tbl-hi{{font-family:{MONO};font-size:9.8px;font-weight:700;fill:#047857;}}'
        f'</style>',
        f'<rect x="0.5" y="0.5" width="{width - 1}" height="{height - 1}" rx="10" fill="#ffffff" stroke="#d0d7de"/>',
        f'<text x="{margin_l}" y="32" font-size="18" font-weight="700">{escape(title)}</text>',
        f'<text x="{margin_l}" y="51" class="sub">{escape(subtitle)}</text>',
    ]

    # Top stacked-segment legend (5 pods/collector)
    lx = margin_l
    lines.append(f'<text x="{lx}" y="74" font-size="11" font-weight="700" fill="#475569">Stack (bottom → top):</text>')
    lx += 136
    for _, seg_lbl, seg_col in STACK_SEGMENTS:
        lines.append(f'<rect x="{lx}" y="64" width="12" height="12" rx="2.5" fill="{seg_col}"/>')
        lines.append(f'<text x="{lx + 17}" y="74" class="lbl" font-weight="600">{escape(seg_lbl)}</text>')
        lx += 126

    # Horizontal gridlines
    for i in range(5):
        frac = i / 4.0
        y = plot_t + plot_h * (1.0 - frac)
        v = max_val * frac
        stroke = "#94a3b8" if i == 0 else "#e2e8f0"
        lines.append(f'<line x1="{margin_l}" y1="{y:.1f}" x2="{width - margin_r}" y2="{y:.1f}" stroke="{stroke}"/>')
        ylbl = f"{v:.0f}%" if unit == "%" else f"{v:.0f} {unit}"
        lines.append(f'<text x="{margin_l - 10}" y="{y + 4:.1f}" text-anchor="end" class="lbl">{escape(ylbl)}</text>')

    group_w = plot_w / max(len(scenarios), 1)
    bar_w = 60.0
    bar_gap = 20.0
    bars_total_w = len(TOPOS) * bar_w + (len(TOPOS) - 1) * bar_gap

    for gi, sc in enumerate(scenarios):
        gx_left = margin_l + gi * group_w
        cx = gx_left + group_w / 2.0
        start_x = cx - bars_total_w / 2.0

        # Subtle vertical divider between scenario groups
        if gi > 0:
            lines.append(
                f'<line x1="{gx_left:.1f}" y1="{plot_t - 6:.1f}" x2="{gx_left:.1f}" y2="{plot_b + 38:.1f}" stroke="#e2e8f0" stroke-dasharray="4,3"/>'
            )

        for ti, tp in enumerate(TOPOS):
            rec = trials_by_key.get((sc, tp))
            if not rec:
                continue
            segs = get_segments(rec)
            tot = sum(segs.values())
            x = start_x + ti * (bar_w + bar_gap)
            bx_c = x + bar_w / 2.0

            cur_y = plot_b
            for seg_key, _, seg_col in STACK_SEGMENTS:
                sv = segs.get(seg_key, 0.0)
                if sv <= 0.01:
                    continue
                sh = (sv / max_val) * plot_h
                y_top = cur_y - sh
                lines.append(
                    f'<rect x="{x:.1f}" y="{y_top:.1f}" width="{bar_w:.1f}" height="{sh:.1f}" fill="{seg_col}" stroke="#ffffff" stroke-width="0.8"/>'
                )
                # Label inside tall segments only (zero collisions!)
                if sh >= 18.0:
                    seg_txt = f"{sv:.0f}%" if unit == "%" else f"{sv:.0f}"
                    lines.append(
                        f'<text x="{bx_c:.1f}" y="{y_top + sh / 2.0 + 3.5:.1f}" text-anchor="middle" class="segtxt">{escape(seg_txt)}</text>'
                    )
                cur_y = y_top

            # Crisp total + secondary metric (e.g., ms/1k req or Anon MiB) stacked cleanly above bar
            top_sub = top_sub_fn(rec)
            if top_sub:
                lines.append(
                    f'<text x="{bx_c:.1f}" y="{cur_y - 17:.1f}" text-anchor="middle" class="val">{escape(fmt_bar_val(tot, unit))}</text>'
                )
                lines.append(
                    f'<text x="{bx_c:.1f}" y="{cur_y - 5:.1f}" text-anchor="middle" class="valsub">{escape(top_sub)}</text>'
                )
            else:
                lines.append(
                    f'<text x="{bx_c:.1f}" y="{cur_y - 6:.1f}" text-anchor="middle" class="val">{escape(fmt_bar_val(tot, unit))}</text>'
                )

            # Compact topology label directly beneath each bar
            lines.append(
                f'<text x="{bx_c:.1f}" y="{plot_b + 16:.1f}" text-anchor="middle" class="barlbl">{escape(COMPACT_BAR_LABELS[tp])}</text>'
            )

        # Scenario title
        sc_title = SCENARIO_TITLES.get(sc, sc)
        lines.append(
            f'<text x="{cx:.1f}" y="{plot_b + 38:.1f}" text-anchor="middle" font-size="13" font-weight="700">{escape(sc_title)}</text>'
        )

        # Structured Per-Pod Breakdown Table Card directly below each scenario
        card_w = group_w - 16.0
        card_x = cx - card_w / 2.0
        card_y = plot_b + 48.0
        card_h = 162.0
        lines.append(
            f'<rect x="{card_x:.1f}" y="{card_y:.1f}" width="{card_w:.1f}" height="{card_h:.1f}" rx="6" fill="#f8fafc" stroke="#cbd5e1"/>'
        )

        # Column centers inside card (7 data columns + topology label)
        col_x = {
            "lbl": card_x + 10.0,
            "go": card_x + card_w * 0.30,
            "java": card_x + card_w * 0.41,
            "nodejs": card_x + card_w * 0.52,
            "python": card_x + card_w * 0.63,
            "collector": card_x + card_w * 0.74,
            "total": card_x + card_w * 0.85,
            "extra": card_x + card_w * 0.945,
        }
        headers = [
            ("go", "Go", "#0284c7"),
            ("java", "Java", "#ea580c"),
            ("nodejs", "Node", "#16a34a"),
            ("python", "Py", "#9333ea"),
            ("collector", "Col", "#334155"),
            ("total", "Tot", "#0f172a"),
            ("extra", extra_col_title, "#475569"),
        ]
        lines.append(f'<text x="{col_x["lbl"]:.1f}" y="{card_y + 18:.1f}" font-size="9.5" font-weight="700" fill="#475569">Topology</text>')
        for hk, htxt, hcol in headers:
            lines.append(
                f'<text x="{col_x[hk]:.1f}" y="{card_y + 18:.1f}" text-anchor="middle" font-size="9.5" font-weight="700" fill="{hcol}">{escape(htxt)}</text>'
            )
        lines.append(f'<line x1="{card_x + 6:.1f}" y1="{card_y + 25:.1f}" x2="{card_x + card_w - 6:.1f}" y2="{card_y + 25:.1f}" stroke="#e2e8f0"/>')

        # Find best (lowest) extra metric in this scenario to highlight in green
        extra_vals = [
            extra_col_fn(trials_by_key[(sc, tp)])[0]
            for tp in TOPOS if (sc, tp) in trials_by_key
        ]
        best_extra = min(extra_vals) if extra_vals else 0.0

        for ri, tp in enumerate(TOPOS):
            rec = trials_by_key.get((sc, tp))
            if not rec:
                continue
            ry = card_y + 46.0 + ri * 30.0
            segs = get_segments(rec)
            tot = sum(segs.values())
            if ri > 0:
                lines.append(f'<line x1="{card_x + 8:.1f}" y1="{ry - 18:.1f}" x2="{card_x + card_w - 8:.1f}" y2="{ry - 18:.1f}" stroke="#f1f5f9"/>')
            lines.append(f'<rect x="{card_x + 8:.1f}" y="{ry - 8.5:.1f}" width="7" height="7" rx="1.5" fill="{COLORS[tp]}"/>')
            lines.append(f'<text x="{card_x + 19:.1f}" y="{ry:.1f}" font-size="9.8" font-weight="600" fill="#0f172a">{escape(SHORT_LABELS[tp])}</text>')

            for sk in ("go", "java", "nodejs", "python", "collector"):
                sv = segs.get(sk, 0.0)
                stxt = "-" if (sk == "collector" and tp == "pure") else f"{sv:.0f}"
                lines.append(f'<text x="{col_x[sk]:.1f}" y="{ry:.1f}" text-anchor="middle" class="tbl">{escape(stxt)}</text>')

            lines.append(f'<text x="{col_x["total"]:.1f}" y="{ry:.1f}" text-anchor="middle" class="tbl-bold">{tot:.0f}</text>')
            ev_num, ev_txt = extra_col_fn(rec)
            ecls = "tbl-hi" if abs(ev_num - best_extra) < 1e-6 else "tbl"
            lines.append(f'<text x="{col_x["extra"]:.1f}" y="{ry:.1f}" text-anchor="middle" class="{ecls}">{escape(ev_txt)}</text>')

    lines.append("</svg>")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(lines), encoding="utf-8")


def render_3signal_delivery_svg(
    scenarios: list[str],
    trials_by_key: dict[tuple[str, str], dict],
    out_path: Path,
):
    """Horizontal 3-panel delivery & lossiness chart (Traces, Logs, Metrics)."""
    width = 1200
    height = 560
    panels = [
        ("Traces (Spans)", "span_drop_pct"),
        ("Logs", "log_drop_pct"),
        ("Metrics (Counter + Hist)", "metric_drop_pct"),
    ]

    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img">',
        f'<style>'
        f'text{{font-family:{FONT};fill:#0f172a;}}'
        f'.sub{{fill:#475569;font-size:12px;}}'
        f'.lbl{{font-size:10.5px;fill:#334155;}}'
        f'.ok{{font-size:10px;font-weight:700;fill:#15803d;}}'
        f'.loss{{font-size:10px;font-weight:700;fill:#b91c1c;}}'
        f'</style>',
        f'<rect x="0.5" y="0.5" width="{width - 1}" height="{height - 1}" rx="10" fill="#ffffff" stroke="#d0d7de"/>',
        '<text x="28" y="32" font-size="18" font-weight="700">Per-Node Collector: 3-Signal Telemetry Delivery &amp; Loss Rate</text>',
        '<text x="28" y="51" class="sub">Solid bar = delivered % (100% = lossless) · Red shaded remainder = dropped telemetry % (explicitly labeled on every row)</text>',
    ]

    lx = 28
    for tp in TOPOS:
        lines.append(f'<rect x="{lx}" y="64" width="12" height="12" rx="2.5" fill="{COLORS[tp]}"/>')
        lines.append(f'<text x="{lx + 17}" y="74" class="lbl" font-weight="500">{escape(LABELS[tp])}</text>')
        lx += 235
    lines.append(f'<rect x="{lx}" y="64" width="14" height="12" rx="2" fill="#fee2e2" stroke="#f87171" stroke-dasharray="2.5,1.5"/>')
    lines.append(f'<text x="{lx + 20}" y="74" class="lbl" fill="#b91c1c" font-weight="600">Dropped %</text>')

    gap = 18.0
    panel_w = (width - 56.0 - 2 * gap) / 3.0
    panel_y = 92.0
    panel_h = height - panel_y - 22.0

    for pi, (ptitle, drop_key) in enumerate(panels):
        px = 28.0 + pi * (panel_w + gap)
        lines.append(
            f'<rect x="{px:.1f}" y="{panel_y:.1f}" width="{panel_w:.1f}" height="{panel_h:.1f}" rx="8" fill="#f8fafc" stroke="#cbd5e1"/>'
        )
        lines.append(
            f'<text x="{px + panel_w / 2:.1f}" y="{panel_y + 24:.1f}" text-anchor="middle" font-size="14" font-weight="700">{escape(ptitle)}</text>'
        )

        bar_x = px + 84.0
        bar_max_w = panel_w - 84.0 - 116.0

        block_y = panel_y + 42.0
        block_h = (panel_h - 54.0) / max(len(scenarios), 1)

        for si, sc in enumerate(scenarios):
            by = block_y + si * block_h
            if si > 0:
                lines.append(
                    f'<line x1="{px + 12:.1f}" y1="{by - 6:.1f}" x2="{px + panel_w - 12:.1f}" y2="{by - 6:.1f}" stroke="#e2e8f0"/>'
                )
            lines.append(
                f'<text x="{px + 14:.1f}" y="{by + 11:.1f}" font-size="11.5" font-weight="700" fill="#1e293b">{escape(SCENARIO_TITLES.get(sc, sc))}</text>'
            )

            for ti, tp in enumerate(TOPOS):
                rec = trials_by_key.get((sc, tp))
                if not rec:
                    continue
                ry = by + 22.0 + ti * 24.0
                agg = rec["otelcol_counts"]["aggregate"]
                drop_pct = float(agg.get(drop_key, 0.0))
                deliv = max(0.0, 100.0 - drop_pct)
                is_drop = drop_pct > 0.1

                lines.append(
                    f'<text x="{bar_x - 8:.1f}" y="{ry + 12:.1f}" text-anchor="end" class="lbl" font-weight="600">{escape(SHORT_LABELS[tp])}</text>'
                )

                track_fill = "#fee2e2" if is_drop else "#e2e8f0"
                track_stroke = "#f87171" if is_drop else "none"
                stroke_s = f' stroke="{track_stroke}" stroke-width="1" stroke-dasharray="3,2"' if is_drop else ""
                lines.append(
                    f'<rect x="{bar_x:.1f}" y="{ry:.1f}" width="{bar_max_w:.1f}" height="16" rx="3" fill="{track_fill}"{stroke_s}/>'
                )

                dw = max(0.0, (deliv / 100.0) * bar_max_w)
                if dw > 0.5:
                    lines.append(
                        f'<rect x="{bar_x:.1f}" y="{ry:.1f}" width="{dw:.1f}" height="16" rx="3" fill="{COLORS[tp]}"/>'
                    )

                tx = bar_x + bar_max_w + 8.0
                if is_drop:
                    txt = f"{deliv:.1f}% (-{drop_pct:.1f}%)"
                    lines.append(f'<text x="{tx:.1f}" y="{ry + 12:.1f}" class="loss">{escape(txt)}</text>')
                else:
                    lines.append(f'<text x="{tx:.1f}" y="{ry + 12:.1f}" class="ok">100% (0% loss)</text>')

    lines.append("</svg>")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(lines), encoding="utf-8")


def main():
    base = Path(__file__).resolve().parent
    src = Path(sys.argv[1]) if len(sys.argv) > 1 else base / "results.json"
    if not src.exists():
        sys.exit(f"results file not found: {src}")
    trials = json.loads(src.read_text(encoding="utf-8")).get("trials", [])
    scenarios = list(dict.fromkeys(t["scenario"] for t in trials))
    by_key = {(t["scenario"], t["topology"]): t for t in trials}

    charts_dir = base / "charts"
    all_lossless = all(
        not bool(t.get("has_drops"))
        and max(
            float(t["otelcol_counts"]["aggregate"].get("span_drop_pct", 0.0)),
            float(t["otelcol_counts"]["aggregate"].get("log_drop_pct", 0.0)),
            float(t["otelcol_counts"]["aggregate"].get("metric_drop_pct", 0.0)),
        ) <= 0.1
        for t in trials
    )
    loss_note = (
        "all 4 pods concurrent, 0.00% loss across all 3 signals"
        if all_lossless
        else "all 4 pods concurrent · red outline indicates >0.1% telemetry loss"
    )
    render_stacked_throughput_svg(
        "Per-Node Collector: Stacked Per-Language Throughput (req/s)",
        f"Higher req/s is better · Each bar stacks Go + Java + Node.js + Python HTTP RPS ({loss_note})",
        scenarios,
        by_key,
        charts_dir / "throughput-comparison.svg",
    )
    render_3signal_delivery_svg(
        scenarios,
        by_key,
        charts_dir / "delivery-comparison.svg",
    )

    def cpu_ms_per_1k(rec: dict) -> tuple[float, str]:
        rps = float(rec.get("aggregate_rps", 0.0))
        val = float(rec.get("cpu_ms_per_1k_req") or (rec["total_cpu_pct"] * 10000.0 / rps if rps > 0 else 0.0))
        txt = f"{val:.1f}" if val < 100.0 else f"{val:.0f}"
        return val, txt

    render_stacked_pod_svg(
        "Per-Node Collector: Stacked Per-Pod & Collector CPU Usage",
        "Lower CPU% and ms/1k req are better · Each bar stacks Go + Java + Node.js + Python + Collector(s) (Linux cgroup v2 cpu.stat)",
        scenarios,
        by_key,
        "per_pod_cpu_pct",
        "total_cpu_pct",
        "%",
        "ms/1k",
        cpu_ms_per_1k,
        lambda r: f"{cpu_ms_per_1k(r)[1]}ms",
        charts_dir / "cpu-comparison.svg",
    )

    def anon_mib(rec: dict) -> tuple[float, str]:
        v = float(rec.get("total_anon_avg_mib", 0.0))
        return v, f"{v:.0f}"

    render_stacked_pod_svg(
        "Per-Node Collector: Stacked Per-Pod & Collector Memory Footprint (MiB)",
        "Lower MiB is better · Each bar stacks Go + Java + Node.js + Python + Collector(s) working-set RAM; Anon RSS in table",
        scenarios,
        by_key,
        "per_pod_ram_avg_mib",
        "total_ram_avg_mib",
        "MiB",
        "Anon",
        anon_mib,
        lambda r: f"{float(r.get('total_anon_avg_mib', 0.0)):.0f}a",
        charts_dir / "memory-comparison.svg",
    )
    print(f"Generated 4 readable stacked/grouped SVG charts in {charts_dir}")


if __name__ == "__main__":
    main()
