#!/usr/bin/env python3
"""Generate publication-grade, GitHub Light/Dark-friendly SVG benchmark charts.

Reads `demos/vs-pure-sdk/results.json` and emits three SVGs into
`demos/vs-pure-sdk/charts/`:
  1. cpu-comparison.svg        (4-language Fixed-Rate CPU% + Go concurrency CPU ms/1k req)
  2. memory-comparison.svg     (4-language Fixed-Rate RAM/Anon + Go concurrency RAM/Anon)
  3. throughput-comparison.svg (4-language Max-RPS Saturation + Go concurrency RPS & p99 ms)

Uses Python 3 standard library only.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any
from xml.sax.saxutils import escape

SCRIPT_DIR = Path(__file__).resolve().parent
RESULTS_PATH = SCRIPT_DIR / "results.json"
CHARTS_DIR = SCRIPT_DIR / "charts"

# Colorblind-safe palette (crisp on white card in both GitHub Light and Dark modes)
C_BG = "#ffffff"
C_CARD_BORDER = "#d0d7de"
C_PANEL_BG = "#f8fafc"
C_PANEL_BORDER = "#e2e8f0"
C_GRID = "#e2e8f0"
C_AXIS = "#94a3b8"
C_TEXT_DARK = "#0f172a"
C_TEXT_MED = "#334155"
C_TEXT_MUTED = "#64748b"

C_PURE = "#64748b"         # Slate for Traditional OTel SDK
C_PURE_STROKE = "#475569"
C_APP = "#2563eb"          # Royal Blue for App (OTLP-MMAP v2)
C_APP_STROKE = "#1d4ed8"
C_SIDECAR = "#f59e0b"      # Warm Amber stacked for otlp-mmap-collector Sidecar
C_SIDECAR_STROKE = "#d97706"

C_P99_PURE = "#dc2626"     # Vermilion-red dashed line for Pure p99 ms
C_P99_MMAP = "#0d9488"     # Teal solid line for MMAP p99 ms

C_WIN_BG = "#dcfce7"
C_WIN_BORDER = "#86efac"
C_WIN_TEXT = "#166534"

C_WARN_BG = "#fef3c7"
C_WARN_BORDER = "#fcd34d"
C_WARN_TEXT = "#92400e"

C_NEUT_BG = "#f1f5f9"
C_NEUT_BORDER = "#cbd5e1"
C_NEUT_TEXT = "#475569"

FONT_SANS = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"
FONT_MONO = "ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace"

LANG_ORDER = ["java", "go", "python", "nodejs"]


def pct_delta(new: float, old: float) -> float:
    if old == 0:
        return 0.0
    return ((new - old) / old) * 100.0


def fmt_pct(val: float) -> str:
    if abs(val) < 0.05:
        return "0.0%"
    return f"{val:+.1f}%"


def fmt_rps(val: float) -> str:
    if val >= 10000:
        return f"{val / 1000.0:.1f}k"
    if val >= 1000:
        return f"{val:,.0f}"
    return f"{val:.0f}"


def fmt_rps_exact(val: float) -> str:
    return f"{val:,.0f}"


def nice_ceil(max_val: float, steps: int = 4) -> tuple[float, list[float]]:
    if max_val <= 0:
        return 1.0, [0.0, 1.0]
    raw_step = max_val / steps
    exp = math.floor(math.log10(raw_step))
    base = 10 ** exp
    frac = raw_step / base
    for mult in (1, 2, 2.5, 5, 10):
        if frac <= mult:
            step = mult * base
            break
    else:
        step = 10 * base
    top = math.ceil(max_val / step) * step
    ticks = []
    cur = 0.0
    while cur <= top + step * 1e-6:
        ticks.append(round(cur, 6))
        cur += step
    return top, ticks


class SvgBuilder:
    def __init__(self, width: int, height: int) -> None:
        self.width = width
        self.height = height
        self.parts: list[str] = []

    def add(self, elem: str) -> None:
        self.parts.append(elem)

    def rect(
        self,
        x: float,
        y: float,
        w: float,
        h: float,
        fill: str = "none",
        stroke: str = "none",
        stroke_width: float = 1.0,
        rx: float = 0.0,
        opacity: float | None = None,
    ) -> None:
        attrs = [
            f'x="{x:.1f}"',
            f'y="{y:.1f}"',
            f'width="{max(0.0, w):.1f}"',
            f'height="{max(0.0, h):.1f}"',
            f'fill="{fill}"',
        ]
        if stroke != "none":
            attrs.append(f'stroke="{stroke}"')
            attrs.append(f'stroke-width="{stroke_width:g}"')
        if rx > 0:
            attrs.append(f'rx="{rx:g}"')
        if opacity is not None:
            attrs.append(f'opacity="{opacity:g}"')
        self.add(f"  <rect {' '.join(attrs)} />")

    def line(
        self,
        x1: float,
        y1: float,
        x2: float,
        y2: float,
        stroke: str,
        stroke_width: float = 1.0,
        dasharray: str | None = None,
    ) -> None:
        attrs = [
            f'x1="{x1:.1f}"',
            f'y1="{y1:.1f}"',
            f'x2="{x2:.1f}"',
            f'y2="{y2:.1f}"',
            f'stroke="{stroke}"',
            f'stroke-width="{stroke_width:g}"',
        ]
        if dasharray:
            attrs.append(f'stroke-dasharray="{dasharray}"')
        self.add(f"  <line {' '.join(attrs)} />")

    def polyline(
        self,
        points: list[tuple[float, float]],
        stroke: str,
        stroke_width: float = 2.2,
        dasharray: str | None = None,
    ) -> None:
        pts = " ".join(f"{x:.1f},{y:.1f}" for x, y in points)
        attrs = [
            f'points="{pts}"',
            'fill="none"',
            f'stroke="{stroke}"',
            f'stroke-width="{stroke_width:g}"',
            'stroke-linecap="round"',
            'stroke-linejoin="round"',
        ]
        if dasharray:
            attrs.append(f'stroke-dasharray="{dasharray}"')
        self.add(f"  <polyline {' '.join(attrs)} />")

    def circle(
        self,
        cx: float,
        cy: float,
        r: float,
        fill: str,
        stroke: str = "none",
        stroke_width: float = 1.5,
    ) -> None:
        attrs = [f'cx="{cx:.1f}"', f'cy="{cy:.1f}"', f'r="{r:g}"', f'fill="{fill}"']
        if stroke != "none":
            attrs.append(f'stroke="{stroke}"')
            attrs.append(f'stroke-width="{stroke_width:g}"')
        self.add(f"  <circle {' '.join(attrs)} />")

    def text(
        self,
        x: float,
        y: float,
        content: str,
        size: float = 11.0,
        fill: str = C_TEXT_DARK,
        weight: str = "400",
        anchor: str = "start",
        family: str = FONT_SANS,
        rotate: float | None = None,
    ) -> None:
        attrs = [
            f'x="{x:.1f}"',
            f'y="{y:.1f}"',
            f'font-family="{family}"',
            f'font-size="{size:g}"',
            f'font-weight="{weight}"',
            f'fill="{fill}"',
            f'text-anchor="{anchor}"',
        ]
        if rotate is not None:
            attrs.append(f'transform="rotate({rotate:g} {x:.1f} {y:.1f})"')
        self.add(f"  <text {' '.join(attrs)}>{escape(content)}</text>")

    def pill(
        self,
        cx: float,
        y: float,
        text_str: str,
        bg: str,
        border: str,
        fg: str,
        width: float | None = None,
        height: float = 17.0,
        font_size: float = 9.5,
    ) -> None:
        est_w = width if width is not None else max(46.0, len(text_str) * (font_size * 0.60) + 12.0)
        self.rect(cx - est_w / 2.0, y, est_w, height, fill=bg, stroke=border, stroke_width=0.9, rx=4.0)
        self.text(cx, y + height * 0.72, text_str, size=font_size, fill=fg, weight="600", anchor="middle")

    def render(self) -> str:
        header = (
            f'<svg xmlns="http://www.w3.org/2000/svg" '
            f'viewBox="0 0 {self.width} {self.height}" '
            f'width="{self.width}" height="{self.height}" role="img">\n'
        )
        return header + "\n".join(self.parts) + "\n</svg>\n"


def draw_card_header(
    svg: SvgBuilder,
    title: str,
    subtitle: str,
    legend_items: list[tuple[str, str, str]],
) -> None:
    """Draw outer white card, title, subtitle, and horizontal legend bar.

    legend_items: list of (kind, color, label) where kind in {'box', 'tick', 'line-dashed', 'line-solid'}
    """
    svg.rect(0.5, 0.5, svg.width - 1, svg.height - 1, fill=C_BG, stroke=C_CARD_BORDER, stroke_width=1.0, rx=12.0)
    svg.text(28, 32, title, size=18.0, fill=C_TEXT_DARK, weight="700")
    svg.text(28, 51, subtitle, size=11.5, fill=C_TEXT_MUTED, weight="400")

    # Legend bar at y=69
    lx = 28.0
    ly = 69.0
    for kind, color, label in legend_items:
        if kind == "box":
            svg.rect(lx, ly - 9.5, 11, 11, fill=color, rx=2.5)
            lx += 16
        elif kind == "tick":
            svg.rect(lx, ly - 9.5, 14, 11, fill="#94a3b8", rx=2.5)
            svg.line(lx + 1.5, ly - 4.0, lx + 12.5, ly - 4.0, stroke="#ffffff", stroke_width=2.0, dasharray="3,2")
            lx += 19
        elif kind == "line-dashed":
            svg.line(lx, ly - 4.0, lx + 18, ly - 4.0, stroke=color, stroke_width=2.2, dasharray="4,2.5")
            svg.rect(lx + 6.5, ly - 6.8, 5.5, 5.5, fill=C_BG, stroke=color, stroke_width=1.6)
            lx += 23
        elif kind == "line-solid":
            svg.line(lx, ly - 4.0, lx + 18, ly - 4.0, stroke=color, stroke_width=2.4)
            svg.circle(lx + 9.0, ly - 4.0, 3.2, fill=color, stroke=C_BG, stroke_width=1.0)
            lx += 23
        svg.text(lx, ly, label, size=11.0, fill=C_TEXT_MED, weight="500")
        lx += len(label) * 6.05 + 22


def draw_panel_frame(svg: SvgBuilder, x: float, y: float, w: float, h: float, title: str, subtitle: str) -> None:
    svg.rect(x, y, w, h, fill=C_PANEL_BG, stroke=C_PANEL_BORDER, stroke_width=1.0, rx=8.0)
    svg.text(x + 16, y + 23, title, size=13.5, fill=C_TEXT_DARK, weight="700")
    svg.text(x + 16, y + 39, subtitle, size=10.8, fill=C_TEXT_MUTED, weight="400")


def index_trials(data: dict[str, Any]) -> dict[tuple[str, str, str], dict[str, Any]]:
    return {(t["case"], t["lang"], t["mode"]): t for t in data["trials"]}


def index_sweep(data: dict[str, Any]) -> tuple[list[int], dict[tuple[int, str], dict[str, Any]]]:
    sweep = data.get("concurrency_sweep", [])
    concs = sorted({int(r["concurrency"]) for r in sweep})
    by_cm = {(int(r["concurrency"]), r["mode"]): r for r in sweep}
    return concs, by_cm


def badge_colors(delta: float, lower_is_better: bool = True) -> tuple[str, str, str]:
    good = (delta < -0.05) if lower_is_better else (delta > 0.05)
    neutral = abs(delta) <= 0.05
    if good:
        return C_WIN_BG, C_WIN_BORDER, C_WIN_TEXT
    if neutral:
        return C_NEUT_BG, C_NEUT_BORDER, C_NEUT_TEXT
    return C_WARN_BG, C_WARN_BORDER, C_WARN_TEXT


def draw_stacked_bar_panel(
    svg: SvgBuilder,
    panel_x: float,
    panel_y: float,
    panel_w: float,
    panel_h: float,
    title: str,
    subtitle: str,
    y_label: str,
    groups: list[dict[str, Any]],
    unit_suffix: str = "",
    y_max_override: float | None = None,
    lower_is_better: bool = True,
    show_anon_ticks: bool = False,
) -> None:
    """Draw a grouped Pure vs Stacked(App + Sidecar) vertical bar chart inside a panel.

    Each group dict has:
      label, sublabel, pure_val, app_val, col_val,
      badge1_text, badge1_delta, badge2_text, badge2_delta,
      optional pure_anon, total_anon
    """
    draw_panel_frame(svg, panel_x, panel_y, panel_w, panel_h, title, subtitle)

    # Top badge band: panel_y + 48 .. panel_y + 92 (two stacked compact pills per group)
    # Plot area: panel_y + 104 .. panel_y + panel_h - 46
    plot_l = panel_x + 58
    plot_r = panel_x + panel_w - 18
    plot_t = panel_y + 106
    plot_b = panel_y + panel_h - 46
    plot_w = plot_r - plot_l
    plot_h = plot_b - plot_t

    raw_max = max(max(g["pure_val"], g["app_val"] + g["col_val"]) for g in groups)
    if y_max_override is not None:
        y_max = y_max_override
        step = y_max / 4.0
        ticks = [round(i * step, 4) for i in range(5)]
    else:
        y_max, ticks = nice_ceil(raw_max * 1.14, steps=4)

    def y_of(val: float) -> float:
        return plot_b - (val / y_max) * plot_h

    # Gridlines & Y-axis labels
    for tv in ticks:
        ty = y_of(tv)
        stroke = C_AXIS if tv == 0 else C_GRID
        svg.line(plot_l, ty, plot_r, ty, stroke=stroke, stroke_width=1.0)
        if unit_suffix == "%":
            t_lbl = f"{tv:.0f}%"
        else:
            t_lbl = f"{tv:.0f}"
        svg.text(plot_l - 8, ty + 3.5, t_lbl, size=10.0, fill=C_TEXT_MUTED, anchor="end")

    # Y-axis rotated label
    svg.text(
        panel_x + 16,
        (plot_t + plot_b) / 2.0,
        y_label,
        size=10.5,
        fill=C_TEXT_MED,
        weight="600",
        anchor="middle",
        rotate=-90,
    )

    n = len(groups)
    slot_w = plot_w / n
    bar_w = min(36.0, slot_w * 0.30)
    gap = 6.0

    for i, g in enumerate(groups):
        cx = plot_l + (i + 0.5) * slot_w
        x_pure = cx - gap / 2.0 - bar_w
        x_mmap = cx + gap / 2.0

        # Aligned 2-row delta pill badges above plot area (zero collision with bars!)
        bg1, bd1, fg1 = badge_colors(g["badge1_delta"], lower_is_better=lower_is_better)
        bg2, bd2, fg2 = badge_colors(g["badge2_delta"], lower_is_better=lower_is_better)
        pill_w = min(slot_w - 8.0, 96.0)
        svg.pill(cx, panel_y + 49, g["badge1_text"], bg1, bd1, fg1, width=pill_w, height=17.0, font_size=9.2)
        svg.pill(cx, panel_y + 70, g["badge2_text"], bg2, bd2, fg2, width=pill_w, height=17.0, font_size=9.2)

        # Pure bar
        p_val = g["pure_val"]
        p_y = y_of(p_val)
        p_h = plot_b - p_y
        svg.rect(x_pure, p_y, bar_w, p_h, fill=C_PURE, stroke=C_PURE_STROKE, stroke_width=0.7, rx=3.0)
        p_txt = g.get("pure_label") or (f"{p_val:.1f}{unit_suffix}" if p_val < 100 else f"{p_val:.0f}{unit_suffix}")
        svg.text(x_pure + bar_w / 2.0, p_y - 5.0, p_txt, size=9.4, fill=C_TEXT_MED, weight="600", anchor="middle")

        # Stacked MMAP bar: App (bottom) + Sidecar (top)
        a_val = g["app_val"]
        c_val = g["col_val"]
        t_val = g.get("total_val", a_val + c_val)
        a_y = y_of(a_val)
        a_h = plot_b - a_y
        t_y = y_of(a_val + c_val)
        c_h = a_y - t_y

        svg.rect(x_mmap, a_y, bar_w, a_h, fill=C_APP, stroke=C_APP_STROKE, stroke_width=0.7, rx=2.0)
        if c_h > 0.5:
            svg.rect(x_mmap, t_y, bar_w, c_h, fill=C_SIDECAR, stroke=C_SIDECAR_STROKE, stroke_width=0.7, rx=2.0)

        # Total value above stacked bar
        t_txt = g.get("total_label") or (f"{t_val:.1f}{unit_suffix}" if t_val < 100 else f"{t_val:.0f}{unit_suffix}")
        svg.text(x_mmap + bar_w / 2.0, t_y - 5.0, t_txt, size=9.4, fill=C_TEXT_DARK, weight="700", anchor="middle")

        # Inside App bar value if room (>= 24px tall)
        if a_h >= 24.0:
            a_txt = g.get("app_label") or (f"{a_val:.1f}" if a_val < 100 else f"{a_val:.0f}")
            svg.text(
                x_mmap + bar_w / 2.0,
                a_y + a_h / 2.0 + 3.5,
                a_txt,
                size=8.8,
                fill="#ffffff",
                weight="600",
                anchor="middle",
            )

        # Inside Sidecar segment value if tall enough (>= 16px)
        if c_h >= 16.0:
            c_txt = g.get("col_label") or (f"+{c_val:.1f}" if c_val < 20 else f"+{c_val:.0f}")
            svg.text(
                x_mmap + bar_w / 2.0,
                t_y + c_h / 2.0 + 3.2,
                c_txt,
                size=8.5,
                fill=C_TEXT_DARK,
                weight="700",
                anchor="middle",
            )

        # Optional Private Anon RSS dashed white indicator line across bars
        if show_anon_ticks:
            p_anon = g.get("pure_anon", 0.0)
            t_anon = g.get("total_anon", 0.0)
            if p_anon > 0:
                ay = y_of(p_anon)
                svg.line(x_pure + 2.0, ay, x_pure + bar_w - 2.0, ay, stroke="#ffffff", stroke_width=2.0, dasharray="3,2")
            if t_anon > 0:
                ay2 = y_of(t_anon)
                svg.line(x_mmap + 2.0, ay2, x_mmap + bar_w - 2.0, ay2, stroke="#ffffff", stroke_width=2.0, dasharray="3,2")

        # X-axis category label + sublabel
        svg.text(cx, plot_b + 16, g["label"], size=11.0, fill=C_TEXT_DARK, weight="600", anchor="middle")
        svg.text(cx, plot_b + 30, g["sublabel"], size=9.5, fill=C_TEXT_MUTED, weight="400", anchor="middle")


def generate_cpu_chart(data: dict[str, Any]) -> str:
    svg = SvgBuilder(1120, 492)
    draw_card_header(
        svg,
        title="CPU Utilization: Traditional OTel SDK vs. OTLP-MMAP v2 (App + Sidecar)",
        subtitle="Linux cgroup v2 cpu.stat (zero observer effect) · --cpus=2 app, --cpus=1 sidecar · Lower is better",
        legend_items=[
            ("box", C_PURE, "Traditional OTel SDK (pure)"),
            ("box", C_APP, "App (OTLP-MMAP v2)"),
            ("box", C_SIDECAR, "otlp-mmap-collector Sidecar (stacked)"),
        ],
    )

    trials = index_trials(data)
    langs_meta = data["languages"]
    fixed_deltas = data.get("deltas_pct", {}).get("fixed-rate", {})

    # Left panel: 4-language Fixed-Rate CPU%
    left_groups = []
    for lang in LANG_ORDER:
        p = trials[("fixed-rate", lang, "pure")]
        m = trials[("fixed-rate", lang, "mmap")]
        p_cpu = p["app"]["cpu_pct"]
        a_cpu = m["app"]["cpu_pct"]
        c_cpu = m["collector"]["cpu_pct"]
        t_cpu = m["total"]["cpu_pct"]
        d_app = fixed_deltas.get("app_cpu_pct", {}).get(lang, pct_delta(a_cpu, p_cpu))
        d_tot = fixed_deltas.get("total_cpu_pct", {}).get(lang, pct_delta(t_cpu, p_cpu))
        lbl = langs_meta[lang]["display_name"] + ("*" if lang == "nodejs" else "")
        rps_k = langs_meta[lang]["fixed_rps"]
        sub = f"{rps_k:,} req/s"
        left_groups.append(
            {
                "label": lbl,
                "sublabel": sub,
                "pure_val": p_cpu,
                "app_val": a_cpu,
                "col_val": c_cpu,
                "total_val": t_cpu,
                "pure_label": f"{p_cpu:.1f}%",
                "total_label": f"{t_cpu:.1f}%",
                "app_label": f"{a_cpu:.1f}",
                "col_label": f"+{c_cpu:.1f}",
                "badge1_text": f"App {fmt_pct(d_app)}",
                "badge1_delta": d_app,
                "badge2_text": f"Tot {fmt_pct(d_tot)}",
                "badge2_delta": d_tot,
            }
        )

    draw_stacked_bar_panel(
        svg,
        panel_x=24,
        panel_y=86,
        panel_w=524,
        panel_h=366,
        title="Fixed-Rate Sustained Load (4 Languages)",
        subtitle="Avg CPU% (100% = 1 full core) at matched RPS · 20s measured",
        y_label="Avg CPU% (100% = 1 core)",
        groups=left_groups,
        unit_suffix="%",
        y_max_override=160.0,
        lower_is_better=True,
    )

    # Right panel: Go 1.26 Concurrency Scaling (CPU ms / 1k req)
    concs, by_cm = index_sweep(data)
    right_groups = []
    for c in concs:
        p = by_cm[(c, "pure")]
        m = by_cm[(c, "mmap")]
        p_ms = p["app"]["cpu_ms_per_1k_req"]
        a_ms = m["app"]["cpu_ms_per_1k_req"]
        c_ms = m["collector"]["cpu_ms_per_1k_req"]
        t_ms = m["total"]["cpu_ms_per_1k_req"]
        d_app = pct_delta(a_ms, p_ms)
        d_tot = pct_delta(t_ms, p_ms)
        right_groups.append(
            {
                "label": f"c = {c}",
                "sublabel": f"{fmt_rps(m['load']['throughput_rps'])} req/s",
                "pure_val": p_ms,
                "app_val": a_ms,
                "col_val": c_ms,
                "badge1_text": f"App {fmt_pct(d_app)}",
                "badge1_delta": d_app,
                "badge2_text": f"Tot {fmt_pct(d_tot)}",
                "badge2_delta": d_tot,
            }
        )

    draw_stacked_bar_panel(
        svg,
        panel_x=572,
        panel_y=86,
        panel_w=524,
        panel_h=366,
        title="Go 1.26 Concurrency Scaling (c = 1, 4, 16, 32)",
        subtitle="Work-normalized CPU ms / 1k req (saturation, 10s sweep, 0 drops)",
        y_label="CPU ms per 1,000 requests",
        groups=right_groups,
        unit_suffix="",
        y_max_override=240.0,
        lower_is_better=True,
    )

    svg.text(
        28,
        473,
        "*Node.js pure silently dropped 58% of logs at 2,000 req/s (upstream timer-only flush), skipping their export CPU; OTLP-MMAP v2 delivered 100% with 0 drops. 4-lang fixed-rate avg: -13.4% App CPU, +3.5% Total CPU.",
        size=10.2,
        fill=C_TEXT_MUTED,
    )
    return svg.render()


def generate_memory_chart(data: dict[str, Any]) -> str:
    svg = SvgBuilder(1120, 492)
    draw_card_header(
        svg,
        title="Memory Footprint: Traditional OTel SDK vs. OTLP-MMAP v2 (App + Sidecar)",
        subtitle="Linux cgroup v2 memory.current (working set) & memory.stat anon (private RSS) · Lower is better",
        legend_items=[
            ("box", C_PURE, "Traditional OTel SDK (pure)"),
            ("box", C_APP, "App (OTLP-MMAP v2)"),
            ("box", C_SIDECAR, "otlp-mmap-collector Sidecar (stacked)"),
            ("tick", "#ffffff", "Private Anon RSS (dashed mark)"),
        ],
    )

    trials = index_trials(data)
    langs_meta = data["languages"]
    fixed_deltas = data.get("deltas_pct", {}).get("fixed-rate", {})

    # Left panel: 4-language Fixed-Rate RAM & Anon RSS
    left_groups = []
    for lang in LANG_ORDER:
        p = trials[("fixed-rate", lang, "pure")]
        m = trials[("fixed-rate", lang, "mmap")]
        p_ram = p["app"]["ram_avg_mib"]
        a_ram = m["app"]["ram_avg_mib"]
        c_ram = m["collector"]["ram_avg_mib"]
        t_ram = m["total"]["ram_avg_mib"]
        p_anon = p["app"]["anon_avg_mib"]
        t_anon = m["total"]["anon_avg_mib"]
        d_tot = fixed_deltas.get("total_ram_avg_mib", {}).get(lang, pct_delta(t_ram, p_ram))
        d_anon = fixed_deltas.get("total_anon_rss_mib", {}).get(lang, pct_delta(t_anon, p_anon))
        left_groups.append(
            {
                "label": langs_meta[lang]["display_name"],
                "sublabel": f"{langs_meta[lang]['fixed_rps']:,} req/s",
                "pure_val": p_ram,
                "app_val": a_ram,
                "col_val": c_ram,
                "total_val": t_ram,
                "pure_anon": p_anon,
                "total_anon": t_anon,
                "badge1_text": f"Tot {fmt_pct(d_tot)}",
                "badge1_delta": d_tot,
                "badge2_text": f"Anon {fmt_pct(d_anon)}",
                "badge2_delta": d_anon,
            }
        )

    draw_stacked_bar_panel(
        svg,
        panel_x=24,
        panel_y=86,
        panel_w=524,
        panel_h=366,
        title="Fixed-Rate Sustained Load (4 Languages)",
        subtitle="Avg Working-Set RAM (MiB) · Sidecar adds only 2.6–6.2 MiB",
        y_label="Avg Memory (MiB)",
        groups=left_groups,
        unit_suffix="",
        y_max_override=120.0,
        lower_is_better=True,
        show_anon_ticks=True,
    )

    # Right panel: Go 1.26 Concurrency Scaling RAM (MiB)
    concs, by_cm = index_sweep(data)
    right_groups = []
    for c in concs:
        p = by_cm[(c, "pure")]
        m = by_cm[(c, "mmap")]
        p_ram = p["app"]["ram_avg_mib"]
        a_ram = m["app"]["ram_avg_mib"]
        c_ram = m["collector"]["ram_avg_mib"]
        t_ram = m["total"]["ram_avg_mib"]
        p_anon = p["app"]["anon_avg_mib"]
        t_anon = m["total"]["anon_avg_mib"]
        d_tot = pct_delta(t_ram, p_ram)
        d_anon = pct_delta(t_anon, p_anon)
        right_groups.append(
            {
                "label": f"c = {c}",
                "sublabel": f"App {a_ram:.1f} MiB",
                "pure_val": p_ram,
                "app_val": a_ram,
                "col_val": c_ram,
                "pure_anon": p_anon,
                "total_anon": t_anon,
                "badge1_text": f"Tot {fmt_pct(d_tot)}",
                "badge1_delta": d_tot,
                "badge2_text": f"Anon {fmt_pct(d_anon)}",
                "badge2_delta": d_anon,
            }
        )

    draw_stacked_bar_panel(
        svg,
        panel_x=572,
        panel_y=86,
        panel_w=524,
        panel_h=366,
        title="Go 1.26 Concurrency Scaling (c = 1, 4, 16, 32)",
        subtitle="Avg RAM (MiB) · Go App Private Anon stays flat at 9.6–9.9 MiB",
        y_label="Avg Memory (MiB)",
        groups=right_groups,
        unit_suffix="",
        y_max_override=48.0,
        lower_is_better=True,
        show_anon_ticks=True,
    )

    svg.text(
        28,
        473,
        "App memory.current includes shared tmpfs mmap pages (never double-counted in sidecar). 4-lang fixed-rate avg: -36.8% App RAM, -29.7% Total RAM, -35.4% Total Private Anon RSS.",
        size=10.2,
        fill=C_TEXT_MUTED,
    )
    return svg.render()


def generate_throughput_chart(data: dict[str, Any]) -> str:
    svg = SvgBuilder(1120, 492)
    draw_card_header(
        svg,
        title="Throughput & Tail Latency: Traditional OTel SDK vs. OTLP-MMAP v2",
        subtitle="Max-RPS closed-loop saturation (--cpus=2 app, --cpus=1 sidecar) · Higher RPS & lower p99 ms are better",
        legend_items=[
            ("box", C_PURE, "Traditional OTel SDK (req/s)"),
            ("box", C_APP, "OTLP-MMAP v2 (req/s)"),
            ("line-dashed", C_P99_PURE, "Pure p99 latency (ms)"),
            ("line-solid", C_P99_MMAP, "MMAP v2 p99 latency (ms)"),
        ],
    )

    trials = index_trials(data)
    langs_meta = data["languages"]
    sat_deltas = data.get("deltas_pct", {}).get("saturation", {})

    # Left panel: 4-language Max-RPS Saturation (per-language linear horizontal lanes)
    lp_x, lp_y, lp_w, lp_h = 24.0, 86.0, 524.0, 366.0
    draw_panel_frame(
        svg,
        lp_x,
        lp_y,
        lp_w,
        lp_h,
        "Max-RPS Saturation Across 4 Languages",
        "Each row scaled linearly to its peak RPS · Exact req/s & p99 ms shown",
    )

    # Order rows visually by magnitude (Go, Java, Node.js, Python)
    row_langs = ["go", "java", "nodejs", "python"]
    row_top = lp_y + 56
    row_h = 74.0
    label_x = lp_x + 14
    bar_x = lp_x + 124
    bar_max_w = 266.0
    badge_cx = lp_x + lp_w - 58

    for idx, lang in enumerate(row_langs):
        p = trials[("saturation", lang, "pure")]
        m = trials[("saturation", lang, "mmap")]
        p_rps = p["load"]["throughput_rps"]
        m_rps = m["load"]["throughput_rps"]
        p_p99 = p["load"]["latency_p99_ms"]
        m_p99 = m["load"]["latency_p99_ms"]
        d_rps = sat_deltas.get("throughput_rps", {}).get(lang, pct_delta(m_rps, p_rps))
        d_p99 = sat_deltas.get("latency_p99_ms", {}).get(lang, pct_delta(m_p99, p_p99))

        ry = row_top + idx * row_h
        if idx > 0:
            svg.line(lp_x + 14, ry - 6, lp_x + lp_w - 14, ry - 6, stroke=C_GRID, stroke_width=1.0)

        # Language title + concurrency + exact p99 comparison
        disp = langs_meta[lang]["display_name"] + ("*" if lang == "nodejs" else "")
        conc = langs_meta[lang]["saturation_concurrency"]
        svg.text(label_x, ry + 18, disp, size=12.0, fill=C_TEXT_DARK, weight="700")
        svg.text(label_x, ry + 33, f"c = {conc} · 20s", size=9.6, fill=C_TEXT_MUTED)
        if p_p99 >= 50:
            p99_txt = f"p99: {p_p99:.0f}→{m_p99:.0f}ms"
        elif p_p99 >= 10:
            p99_txt = f"p99: {p_p99:.1f}→{m_p99:.1f}ms"
        else:
            p99_txt = f"p99: {p_p99:.2f}→{m_p99:.2f}ms"
        svg.text(label_x, ry + 47, p99_txt, size=9.2, fill=C_TEXT_MED, weight="500")

        row_max = max(p_rps, m_rps)
        p_bw = max(8.0, (p_rps / row_max) * bar_max_w)
        m_bw = max(8.0, (m_rps / row_max) * bar_max_w)

        # Pure horizontal bar (top bar in row)
        y1 = ry + 6
        bh = 21.0
        svg.rect(bar_x, y1, p_bw, bh, fill=C_PURE, stroke=C_PURE_STROKE, stroke_width=0.7, rx=3.0)
        p_label = f"{fmt_rps_exact(p_rps)} req/s"
        if p_bw >= 115:
            svg.text(bar_x + 8, y1 + 14.3, p_label, size=10.0, fill="#ffffff", weight="600")
        else:
            svg.text(bar_x + p_bw + 6, y1 + 14.3, p_label, size=10.0, fill=C_TEXT_MED, weight="600")

        # MMAP horizontal bar (bottom bar in row)
        y2 = ry + 32
        svg.rect(bar_x, y2, m_bw, bh, fill=C_APP, stroke=C_APP_STROKE, stroke_width=0.7, rx=3.0)
        m_label = f"{fmt_rps_exact(m_rps)} req/s"
        if m_bw >= 115:
            svg.text(bar_x + 8, y2 + 14.3, m_label, size=10.0, fill="#ffffff", weight="700")
        else:
            svg.text(bar_x + m_bw + 6, y2 + 14.3, m_label, size=10.0, fill=C_TEXT_DARK, weight="700")

        # Right-side badges: RPS delta + p99 delta
        bg_r, bd_r, fg_r = badge_colors(d_rps, lower_is_better=False)
        rps_badge = f"{fmt_pct(d_rps)}" + ("*" if lang == "nodejs" else "")
        svg.pill(badge_cx, ry + 7, rps_badge, bg_r, bd_r, fg_r, width=82.0, height=19.0, font_size=10.0)

        bg_l, bd_l, fg_l = badge_colors(d_p99, lower_is_better=True)
        svg.pill(badge_cx, ry + 32, f"p99 {fmt_pct(d_p99)}", bg_l, bd_l, fg_l, width=82.0, height=18.0, font_size=9.2)

    # Right panel: Go 1.26 Concurrency Scaling (Dual-axis: Throughput bars + p99 ms lines)
    rp_x, rp_y, rp_w, rp_h = 572.0, 86.0, 524.0, 366.0
    draw_panel_frame(
        svg,
        rp_x,
        rp_y,
        rp_w,
        rp_h,
        "Go 1.26 Concurrency Scaling (c = 1, 4, 16, 32)",
        "Bars: Throughput (req/s) · Lines: p99 Latency (ms) · 10s sweep, 0 drops",
    )

    concs, by_cm = index_sweep(data)
    plot_l = rp_x + 56
    plot_r = rp_x + rp_w - 54
    plot_t = rp_y + 102
    plot_b = rp_y + rp_h - 46
    plot_w = plot_r - plot_l
    plot_h = plot_b - plot_t

    rps_max = 32000.0
    rps_ticks = [0.0, 8000.0, 16000.0, 24000.0, 32000.0]
    p99_max = 12.0
    p99_ticks = [0.0, 3.0, 6.0, 9.0, 12.0]

    def y_rps(val: float) -> float:
        return plot_b - (val / rps_max) * plot_h

    def y_p99(val: float) -> float:
        return plot_b - (val / p99_max) * plot_h

    # Gridlines + Left Y-axis (Throughput) + Right Y-axis (p99 ms)
    for idx, tv in enumerate(rps_ticks):
        ty = y_rps(tv)
        svg.line(plot_l, ty, plot_r, ty, stroke=C_AXIS if tv == 0 else C_GRID, stroke_width=1.0)
        lbl = "0" if tv == 0 else f"{tv / 1000:.0f}k"
        svg.text(plot_l - 8, ty + 3.5, lbl, size=10.0, fill=C_TEXT_MUTED, anchor="end")

        pv = p99_ticks[idx]
        svg.text(plot_r + 8, ty + 3.5, f"{pv:.0f}ms", size=10.0, fill=C_P99_MMAP, anchor="start")

    svg.text(
        rp_x + 15,
        (plot_t + plot_b) / 2.0,
        "Throughput (req/s)",
        size=10.5,
        fill=C_TEXT_MED,
        weight="600",
        anchor="middle",
        rotate=-90,
    )
    svg.text(
        rp_x + rp_w - 13,
        (plot_t + plot_b) / 2.0,
        "p99 Latency (ms)",
        size=10.5,
        fill=C_P99_MMAP,
        weight="600",
        anchor="middle",
        rotate=90,
    )

    n = len(concs)
    slot_w = plot_w / n
    bar_w = min(32.0, slot_w * 0.30)
    gap = 5.0

    pure_p99_pts: list[tuple[float, float]] = []
    mmap_p99_pts: list[tuple[float, float]] = []
    p99_vals: list[tuple[float, float, float]] = []

    for i, c in enumerate(concs):
        p = by_cm[(c, "pure")]
        m = by_cm[(c, "mmap")]
        p_rps = p["load"]["throughput_rps"]
        m_rps = m["load"]["throughput_rps"]
        p_p99 = p["load"]["latency_p99_ms"]
        m_p99 = m["load"]["latency_p99_ms"]
        d_rps = pct_delta(m_rps, p_rps)
        d_p99 = pct_delta(m_p99, p_p99)

        cx = plot_l + (i + 0.5) * slot_w
        x_pure = cx - gap / 2.0 - bar_w
        x_mmap = cx + gap / 2.0

        # Top badge row (Throughput % + p99 %)
        bg1, bd1, fg1 = badge_colors(d_rps, lower_is_better=False)
        bg2, bd2, fg2 = badge_colors(d_p99, lower_is_better=True)
        pill_w = min(slot_w - 8.0, 88.0)
        svg.pill(cx, rp_y + 48, f"RPS {fmt_pct(d_rps)}", bg1, bd1, fg1, width=pill_w, height=17.0, font_size=9.1)
        svg.pill(cx, rp_y + 69, f"p99 {fmt_pct(d_p99)}", bg2, bd2, fg2, width=pill_w, height=17.0, font_size=9.1)

        # Bars (slightly translucent so overlaid p99 lines remain crystal-clear!)
        py = y_rps(p_rps)
        svg.rect(x_pure, py, bar_w, plot_b - py, fill=C_PURE, stroke=C_PURE_STROKE, stroke_width=0.7, rx=3.0, opacity=0.88)
        my = y_rps(m_rps)
        svg.rect(x_mmap, my, bar_w, plot_b - my, fill=C_APP, stroke=C_APP_STROKE, stroke_width=0.7, rx=3.0, opacity=0.92)

        # Bar value labels cleanly above every bar (well separated from p99 markers/pills)
        svg.text(x_pure + bar_w / 2.0, py - 5.0, f"{p_rps / 1000:.1f}k", size=9.4, fill=C_TEXT_MED, weight="600", anchor="middle")
        svg.text(x_mmap + bar_w / 2.0, my - 5.0, f"{m_rps / 1000:.1f}k", size=9.4, fill=C_TEXT_DARK, weight="700", anchor="middle")

        pure_p99_pts.append((cx, y_p99(p_p99)))
        mmap_p99_pts.append((cx, y_p99(m_p99)))
        p99_vals.append((cx, p_p99, m_p99))

        svg.text(cx, plot_b + 16, f"c = {c}", size=11.0, fill=C_TEXT_DARK, weight="600", anchor="middle")
        svg.text(cx, plot_b + 30, f"{m_p99:.2f}ms p99", size=9.3, fill=C_P99_MMAP, weight="600", anchor="middle")

    # Overlay p99 latency polylines + markers
    svg.polyline(pure_p99_pts, stroke=C_P99_PURE, stroke_width=2.2, dasharray="5,3")
    svg.polyline(mmap_p99_pts, stroke=C_P99_MMAP, stroke_width=2.4)

    for idx, (cx, p_p99, m_p99) in enumerate(p99_vals):
        py_l = pure_p99_pts[idx][1]
        my_l = mmap_p99_pts[idx][1]
        # Pure open square marker
        svg.rect(cx - 3.5, py_l - 3.5, 7.0, 7.0, fill=C_BG, stroke=C_P99_PURE, stroke_width=1.8, rx=1.0)
        # MMAP filled circle marker
        svg.circle(cx, my_l, 4.0, fill=C_P99_MMAP, stroke=C_BG, stroke_width=1.4)

        # Callout labels for p99 where visually informative (c=16 and c=32 have clear vertical separation)
        if idx >= 2:
            # Small white halo pill behind text for high readability over bars
            lbl_p = f"{p_p99:.2f}ms"
            svg.rect(cx - 24, py_l - 21, 48, 14, fill="#ffffff", stroke=C_P99_PURE, stroke_width=0.7, rx=3.0, opacity=0.95)
            svg.text(cx, py_l - 11, lbl_p, size=8.8, fill=C_P99_PURE, weight="700", anchor="middle")

            lbl_m = f"{m_p99:.2f}ms"
            offset_y = 9.0 if idx == 2 else 10.0
            svg.rect(cx - 24, my_l + offset_y, 48, 14, fill="#ffffff", stroke=C_P99_MMAP, stroke_width=0.7, rx=3.0, opacity=0.95)
            svg.text(cx, my_l + offset_y + 10.2, lbl_m, size=8.8, fill=C_P99_MMAP, weight="700", anchor="middle")

    svg.text(
        28,
        473,
        "*Node.js pure silently dropped 89% of logs at saturation (20,992 / ~204k) due to upstream timer-only flush; OTLP-MMAP v2 delivered 100% with 0 drops. Right: 10s sweep (c=32 reflects 2-vCPU CFS contention).",
        size=10.2,
        fill=C_TEXT_MUTED,
    )
    return svg.render()


def main() -> None:
    data = json.loads(RESULTS_PATH.read_text(encoding="utf-8"))
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)

    outputs = {
        CHARTS_DIR / "cpu-comparison.svg": generate_cpu_chart(data),
        CHARTS_DIR / "memory-comparison.svg": generate_memory_chart(data),
        CHARTS_DIR / "throughput-comparison.svg": generate_throughput_chart(data),
    }

    for path, content in outputs.items():
        path.write_text(content, encoding="utf-8")
        print(f"Wrote {path.relative_to(SCRIPT_DIR.parent.parent)} ({len(content):,} bytes)")


if __name__ == "__main__":
    main()
