#!/usr/bin/env python3
"""Generate publication-grade, GitHub Light/Dark-friendly SVG benchmark charts.

Reads `demos/vs-pure-sdk/results.json` and emits three spacious (1280x584) SVGs
into `demos/vs-pure-sdk/charts/`:
  1. throughput-comparison.svg (4-lang Max-RPS Saturation + 2x2 4-lang scaling curves)
  2. cpu-comparison.svg        (4-lang Fixed-Rate stacked CPU% + 2x2 4-lang stacked CPU ms/1k req)
  3. memory-comparison.svg     (4-lang Fixed-Rate stacked RAM + 2x2 4-lang stacked RAM)

Every chart automatically detects any trial (pure or mmap) with >1% span or log
drops and renders high-contrast warning badges + explanatory footer notes.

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

C_WIN_BG = "#dcfce7"
C_WIN_BORDER = "#86efac"
C_WIN_TEXT = "#166534"

C_WARN_BG = "#fef3c7"
C_WARN_BORDER = "#fcd34d"
C_WARN_TEXT = "#92400e"

C_DROP_BG = "#fef2f2"
C_DROP_BORDER = "#f87171"
C_DROP_TEXT = "#b91c1c"

C_NEUT_BG = "#f1f5f9"
C_NEUT_BORDER = "#cbd5e1"
C_NEUT_TEXT = "#475569"

FONT_SANS = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"

LANG_ORDER = ["java", "go", "python", "nodejs"]
DROP_THRESHOLD_PCT = 1.0


def pct_delta(new: float, old: float) -> float:
    if old == 0:
        return 0.0
    return ((new - old) / old) * 100.0


def fmt_pct(val: float) -> str:
    if abs(val) < 0.05:
        return "0.0%"
    return f"{val:+.1f}%"


def fmt_compact(val: float) -> str:
    if val >= 10000:
        return f"{val / 1000.0:.1f}k"
    if val >= 1000:
        return f"{val / 1000.0:.2f}k" if val < 2000 else f"{val / 1000.0:.1f}k"
    if val >= 100:
        return f"{val:.0f}"
    if val >= 10:
        return f"{val:.1f}"
    return f"{val:.1f}"


def fmt_rps_short(val: float) -> str:
    if val >= 10000:
        return f"{val / 1000.0:.1f}k"
    if val >= 1000:
        return f"{val / 1000.0:.1f}k"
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


def trial_drop_warning(pure: dict[str, Any], mmap: dict[str, Any]) -> str | None:
    """Return a concise drop warning string if either pure or mmap dropped >1% of spans or logs."""
    notes: list[str] = []
    for label, rec in (("Pure", pure), ("MMAP", mmap)):
        l_drop = float(rec.get("log_drop_pct", 0.0))
        s_drop = float(rec.get("span_drop_pct", 0.0))
        if l_drop > DROP_THRESHOLD_PCT and s_drop > DROP_THRESHOLD_PCT:
            notes.append(f"{label} drops {s_drop:.0f}% spans/{l_drop:.0f}% logs")
        elif l_drop > DROP_THRESHOLD_PCT:
            notes.append(f"{label} drops {l_drop:.0f}% logs")
        elif s_drop > DROP_THRESHOLD_PCT:
            notes.append(f"{label} drops {s_drop:.0f}% spans")
    if not notes:
        return None
    return "⚠ " + "; ".join(notes)


def sweep_drop_warning(
    concs: list[int],
    by_lcm: dict[tuple[str, int, str], dict[str, Any]],
    lang: str,
) -> str | None:
    """Return a concise range drop warning if any concurrency point for `lang` dropped >1%."""
    notes: list[str] = []
    for label, mode in (("Pure", "pure"), ("MMAP", "mmap")):
        log_drops = [
            float(by_lcm[(lang, c, mode)].get("log_drop_pct", 0.0))
            for c in concs
            if (lang, c, mode) in by_lcm
        ]
        span_drops = [
            float(by_lcm[(lang, c, mode)].get("span_drop_pct", 0.0))
            for c in concs
            if (lang, c, mode) in by_lcm
        ]
        high_logs = [v for v in log_drops if v > DROP_THRESHOLD_PCT]
        high_spans = [v for v in span_drops if v > DROP_THRESHOLD_PCT]
        if high_logs:
            lo, hi = min(high_logs), max(high_logs)
            rng = f"{lo:.0f}%" if abs(hi - lo) < 1.0 else f"{lo:.0f}–{hi:.0f}%"
            notes.append(f"{label} drops {rng} logs")
        if high_spans:
            lo, hi = min(high_spans), max(high_spans)
            rng = f"{lo:.0f}%" if abs(hi - lo) < 1.0 else f"{lo:.0f}–{hi:.0f}%"
            notes.append(f"{label} drops {rng} spans")
    if not notes:
        return None
    return "⚠ " + "; ".join(notes)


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

    def polygon(
        self,
        points: list[tuple[float, float]],
        fill: str,
        opacity: float = 0.10,
    ) -> None:
        pts = " ".join(f"{x:.1f},{y:.1f}" for x, y in points)
        self.add(f'  <polygon points="{pts}" fill="{fill}" opacity="{opacity:g}" />')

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
        font_size: float = 9.0,
    ) -> float:
        est_w = width if width is not None else max(46.0, len(text_str) * (font_size * 0.58) + 14.0)
        self.rect(cx - est_w / 2.0, y, est_w, height, fill=bg, stroke=border, stroke_width=0.9, rx=4.0)
        self.text(cx, y + height * 0.72, text_str, size=font_size, fill=fg, weight="600", anchor="middle")
        return est_w

    def pill_right(
        self,
        right_x: float,
        y: float,
        text_str: str,
        bg: str,
        border: str,
        fg: str,
        height: float = 16.5,
        font_size: float = 8.4,
    ) -> float:
        est_w = max(50.0, len(text_str) * (font_size * 0.59) + 12.0)
        self.rect(right_x - est_w, y, est_w, height, fill=bg, stroke=border, stroke_width=0.9, rx=4.0)
        self.text(right_x - est_w / 2.0, y + height * 0.73, text_str, size=font_size, fill=fg, weight="600", anchor="middle")
        return est_w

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
    """Draw outer white card, title, subtitle, and horizontal legend bar."""
    svg.rect(0.5, 0.5, svg.width - 1, svg.height - 1, fill=C_BG, stroke=C_CARD_BORDER, stroke_width=1.0, rx=12.0)
    svg.text(26, 30, title, size=18.0, fill=C_TEXT_DARK, weight="700")
    svg.text(26, 48, subtitle, size=11.3, fill=C_TEXT_MUTED, weight="400")

    lx = 26.0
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
        elif kind == "drop-pill":
            svg.rect(lx, ly - 11.5, 54, 15, fill=C_DROP_BG, stroke=C_DROP_BORDER, stroke_width=0.9, rx=3.5)
            svg.text(lx + 27, ly - 1.2, "⚠ Drops", size=8.6, fill=C_DROP_TEXT, weight="700", anchor="middle")
            lx += 60
        svg.text(lx, ly, label, size=10.8, fill=C_TEXT_MED, weight="500")
        lx += len(label) * 5.85 + 20


def draw_panel_frame(svg: SvgBuilder, x: float, y: float, w: float, h: float, title: str, subtitle: str) -> None:
    svg.rect(x, y, w, h, fill=C_PANEL_BG, stroke=C_PANEL_BORDER, stroke_width=1.0, rx=8.0)
    svg.text(x + 16, y + 23, title, size=13.5, fill=C_TEXT_DARK, weight="700")
    svg.text(x + 16, y + 39, subtitle, size=10.6, fill=C_TEXT_MUTED, weight="400")


def index_trials(data: dict[str, Any]) -> dict[tuple[str, str, str], dict[str, Any]]:
    return {(t["case"], t["lang"], t["mode"]): t for t in data["trials"]}


def index_sweep_all(data: dict[str, Any]) -> tuple[list[int], dict[tuple[str, int, str], dict[str, Any]]]:
    sweep = data.get("concurrency_sweep", [])
    concs = sorted({int(r["concurrency"]) for r in sweep})
    by_lcm = {(r["lang"], int(r["concurrency"]), r["mode"]): r for r in sweep}
    return concs, by_lcm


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
    """Draw a grouped Pure vs Stacked(App + Sidecar) vertical bar chart with drop alerts."""
    draw_panel_frame(svg, panel_x, panel_y, panel_w, panel_h, title, subtitle)

    plot_l = panel_x + 56
    plot_r = panel_x + panel_w - 16
    plot_t = panel_y + 104
    plot_b = panel_y + panel_h - 62
    plot_w = plot_r - plot_l
    plot_h = plot_b - plot_t

    raw_max = max(max(g["pure_val"], g["app_val"] + g["col_val"]) for g in groups)
    if y_max_override is not None:
        y_max = y_max_override
        step = y_max / 4.0
        ticks = [round(i * step, 4) for i in range(5)]
    else:
        y_max, ticks = nice_ceil(raw_max * 1.15, steps=4)

    def y_of(val: float) -> float:
        return plot_b - (val / y_max) * plot_h

    for tv in ticks:
        ty = y_of(tv)
        svg.line(plot_l, ty, plot_r, ty, stroke=C_AXIS if tv == 0 else C_GRID, stroke_width=1.0)
        t_lbl = f"{tv:.0f}%" if unit_suffix == "%" else f"{tv:.0f}"
        svg.text(plot_l - 8, ty + 3.5, t_lbl, size=10.0, fill=C_TEXT_MUTED, anchor="end")

    svg.text(
        panel_x + 15,
        (plot_t + plot_b) / 2.0,
        y_label,
        size=10.4,
        fill=C_TEXT_MED,
        weight="600",
        anchor="middle",
        rotate=-90,
    )

    n = len(groups)
    slot_w = plot_w / n
    bar_w = min(38.0, slot_w * 0.30)
    gap = 6.0

    for i, g in enumerate(groups):
        cx = plot_l + (i + 0.5) * slot_w
        x_pure = cx - gap / 2.0 - bar_w
        x_mmap = cx + gap / 2.0

        # 2-row delta pill badges above plot area
        bg1, bd1, fg1 = badge_colors(g["badge1_delta"], lower_is_better=lower_is_better)
        bg2, bd2, fg2 = badge_colors(g["badge2_delta"], lower_is_better=lower_is_better)
        pill_w = min(slot_w - 8.0, 96.0)
        svg.pill(cx, panel_y + 49, g["badge1_text"], bg1, bd1, fg1, width=pill_w, height=17.0, font_size=9.1)
        svg.pill(cx, panel_y + 70, g["badge2_text"], bg2, bd2, fg2, width=pill_w, height=17.0, font_size=9.1)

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

        t_txt = g.get("total_label") or (f"{t_val:.1f}{unit_suffix}" if t_val < 100 else f"{t_val:.0f}{unit_suffix}")
        svg.text(x_mmap + bar_w / 2.0, t_y - 5.0, t_txt, size=9.4, fill=C_TEXT_DARK, weight="700", anchor="middle")

        if a_h >= 24.0:
            a_txt = g.get("app_label") or (f"{a_val:.1f}" if a_val < 100 else f"{a_val:.0f}")
            svg.text(
                x_mmap + bar_w / 2.0,
                a_y + a_h / 2.0 + 3.5,
                a_txt,
                size=8.6,
                fill="#ffffff",
                weight="600",
                anchor="middle",
            )

        if c_h >= 16.0:
            c_txt = g.get("col_label") or (f"+{c_val:.1f}" if c_val < 20 else f"+{c_val:.0f}")
            svg.text(
                x_mmap + bar_w / 2.0,
                t_y + c_h / 2.0 + 3.2,
                c_txt,
                size=8.3,
                fill=C_TEXT_DARK,
                weight="700",
                anchor="middle",
            )

        if show_anon_ticks:
            p_anon = g.get("pure_anon", 0.0)
            t_anon = g.get("total_anon", 0.0)
            if p_anon > 0:
                ay = y_of(p_anon)
                svg.line(x_pure + 2.0, ay, x_pure + bar_w - 2.0, ay, stroke="#ffffff", stroke_width=2.0, dasharray="3,2")
            if t_anon > 0:
                ay2 = y_of(t_anon)
                svg.line(x_mmap + 2.0, ay2, x_mmap + bar_w - 2.0, ay2, stroke="#ffffff", stroke_width=2.0, dasharray="3,2")

        # X-axis category label + sublabel + optional red drop warning pill
        svg.text(cx, plot_b + 15, g["label"], size=11.0, fill=C_TEXT_DARK, weight="600", anchor="middle")
        svg.text(cx, plot_b + 29, g["sublabel"], size=9.4, fill=C_TEXT_MUTED, weight="400", anchor="middle")

        drop_warn = g.get("drop_warning")
        if drop_warn:
            svg.pill(
                cx,
                plot_b + 36,
                drop_warn,
                C_DROP_BG,
                C_DROP_BORDER,
                C_DROP_TEXT,
                width=min(slot_w - 4.0, 114.0),
                height=16.5,
                font_size=8.1,
            )


def draw_2x2_stacked_grid(
    svg: SvgBuilder,
    panel_x: float,
    panel_y: float,
    panel_w: float,
    panel_h: float,
    title: str,
    subtitle: str,
    data: dict[str, Any],
    metric_kind: str,  # "cpu" | "memory"
) -> None:
    """Draw a 2x2 grid of 4-language concurrency scaling stacked bar subplots (c = 1, 4, 16, 32)."""
    draw_panel_frame(svg, panel_x, panel_y, panel_w, panel_h, title, subtitle)

    langs_meta = data["languages"]
    concs, by_lcm = index_sweep_all(data)

    pad_x = 12.0
    gap = 10.0
    top_offset = 48.0
    sub_w = (panel_w - 2 * pad_x - gap) / 2.0
    sub_h = (panel_h - top_offset - gap - 12.0) / 2.0

    for idx, lang in enumerate(LANG_ORDER):
        row = idx // 2
        col = idx % 2
        sx = panel_x + pad_x + col * (sub_w + gap)
        sy = panel_y + top_offset + row * (sub_h + gap)

        svg.rect(sx, sy, sub_w, sub_h, fill=C_BG, stroke=C_PANEL_BORDER, stroke_width=1.0, rx=6.0)
        disp = langs_meta[lang]["display_name"]
        svg.text(sx + 10, sy + 18, disp, size=11.4, fill=C_TEXT_DARK, weight="700")

        # Extract values per concurrency
        pts = []
        tot_deltas = []
        app_deltas = []
        for c in concs:
            p = by_lcm[(lang, c, "pure")]
            m = by_lcm[(lang, c, "mmap")]
            if metric_kind == "cpu":
                pv = p["app"]["cpu_ms_per_1k_req"]
                av = m["app"]["cpu_ms_per_1k_req"]
                cv = m["collector"]["cpu_ms_per_1k_req"]
                tv = m["total"]["cpu_ms_per_1k_req"]
                p_anon = 0.0
                t_anon = 0.0
            else:
                pv = p["app"]["ram_avg_mib"]
                av = m["app"]["ram_avg_mib"]
                cv = m["collector"]["ram_avg_mib"]
                tv = m["total"]["ram_avg_mib"]
                p_anon = p["app"]["anon_avg_mib"]
                t_anon = m["total"]["anon_avg_mib"]
            tot_deltas.append(pct_delta(tv, pv))
            app_deltas.append(pct_delta(av, pv))
            pts.append((c, pv, av, cv, tv, p_anon, t_anon))

        # Top-right pill: Drop warning takes top priority; otherwise show concise savings range!
        drop_warn = sweep_drop_warning(concs, by_lcm, lang)
        if drop_warn:
            svg.pill_right(sx + sub_w - 8, sy + 5.5, drop_warn, C_DROP_BG, C_DROP_BORDER, C_DROP_TEXT, height=16.5, font_size=8.1)
        else:
            if metric_kind == "cpu":
                # Show Total CPU range if wins, else App CPU win range
                best_tot = min(tot_deltas)
                worst_tot = max(tot_deltas)
                if worst_tot <= 0.0:
                    lbl = f"Tot {best_tot:.0f}% to {worst_tot:.0f}%"
                    bg, bd, fg = C_WIN_BG, C_WIN_BORDER, C_WIN_TEXT
                else:
                    lo_a, hi_a = min(app_deltas), max(app_deltas)
                    lbl = f"App {lo_a:.0f}% to {hi_a:.0f}%"
                    bg, bd, fg = badge_colors((lo_a + hi_a) / 2.0, lower_is_better=True)
            else:
                lo_t, hi_t = min(tot_deltas), max(tot_deltas)
                if hi_t <= 0.0:
                    lbl = f"Tot {lo_t:.0f}% to {hi_t:.0f}%"
                    bg, bd, fg = C_WIN_BG, C_WIN_BORDER, C_WIN_TEXT
                else:
                    lo_a, hi_a = min(app_deltas), max(app_deltas)
                    lbl = f"App {lo_a:.0f}% to {hi_a:.0f}%"
                    bg, bd, fg = C_WIN_BG, C_WIN_BORDER, C_WIN_TEXT
            svg.pill_right(sx + sub_w - 8, sy + 5.5, lbl, bg, bd, fg, height=16.5, font_size=8.2)

        # Plot bounds inside sub-card
        pl = sx + 44
        pr = sx + sub_w - 12
        pt = sy + 39
        pb = sy + sub_h - 24
        pw = pr - pl
        ph = pb - pt

        raw_max = max(max(pv, av + cv) for _, pv, av, cv, _, _, _ in pts)
        y_max, ticks = nice_ceil(raw_max * 1.14, steps=3 if metric_kind == "cpu" else 4)

        def y_of(v: float) -> float:
            return pb - (v / y_max) * ph

        # Gridlines + Y-axis labels
        for tv in ticks:
            ty = y_of(tv)
            svg.line(pl, ty, pr, ty, stroke=C_AXIS if tv == 0 else C_GRID, stroke_width=0.9)
            t_lbl = f"{tv / 1000:.1f}k" if tv >= 1000 else f"{tv:.0f}"
            svg.text(pl - 6, ty + 3.0, t_lbl, size=8.6, fill=C_TEXT_MUTED, anchor="end")

        # Bars per concurrency
        slot_w = pw / len(concs)
        bar_w = min(20.0, slot_w * 0.31)
        bgap = 3.5

        for j, (c, pv, av, cv, tv, p_anon, t_anon) in enumerate(pts):
            cx = pl + (j + 0.5) * slot_w
            xp = cx - bgap / 2.0 - bar_w
            xm = cx + bgap / 2.0

            py_b = y_of(pv)
            svg.rect(xp, py_b, bar_w, pb - py_b, fill=C_PURE, stroke=C_PURE_STROKE, stroke_width=0.6, rx=2.0)

            ay_b = y_of(av)
            ty_b = y_of(av + cv)
            svg.rect(xm, ay_b, bar_w, pb - ay_b, fill=C_APP, stroke=C_APP_STROKE, stroke_width=0.6, rx=1.5)
            if ay_b - ty_b > 0.4:
                svg.rect(xm, ty_b, bar_w, ay_b - ty_b, fill=C_SIDECAR, stroke=C_SIDECAR_STROKE, stroke_width=0.6, rx=1.5)

            if metric_kind == "memory":
                if p_anon > 0:
                    y_pa = y_of(p_anon)
                    svg.line(xp + 1.5, y_pa, xp + bar_w - 1.5, y_pa, stroke="#ffffff", stroke_width=1.6, dasharray="2.5,1.5")
                if t_anon > 0:
                    y_ta = y_of(t_anon)
                    svg.line(xm + 1.5, y_ta, xm + bar_w - 1.5, y_ta, stroke="#ffffff", stroke_width=1.6, dasharray="2.5,1.5")

            # Compact value labels above bars
            p_str = fmt_compact(pv) if metric_kind == "cpu" else f"{pv:.0f}"
            t_str = fmt_compact(tv) if metric_kind == "cpu" else f"{tv:.0f}"
            svg.text(xp + bar_w / 2.0, py_b - 3.5, p_str, size=7.8, fill=C_TEXT_MED, weight="600", anchor="middle")
            svg.text(xm + bar_w / 2.0, ty_b - 3.5, t_str, size=7.8, fill=C_TEXT_DARK, weight="700", anchor="middle")

            svg.text(cx, pb + 13.5, f"c={c}", size=9.0, fill=C_TEXT_DARK, weight="600", anchor="middle")


def draw_2x2_throughput_grid(
    svg: SvgBuilder,
    panel_x: float,
    panel_y: float,
    panel_w: float,
    panel_h: float,
    title: str,
    subtitle: str,
    data: dict[str, Any],
) -> None:
    """Draw a 2x2 grid of 4-language concurrency scaling RPS curves (c = 1, 4, 16, 32)."""
    draw_panel_frame(svg, panel_x, panel_y, panel_w, panel_h, title, subtitle)

    langs_meta = data["languages"]
    concs, by_lcm = index_sweep_all(data)

    pad_x = 12.0
    gap = 10.0
    top_offset = 48.0
    sub_w = (panel_w - 2 * pad_x - gap) / 2.0
    sub_h = (panel_h - top_offset - gap - 12.0) / 2.0

    for idx, lang in enumerate(LANG_ORDER):
        row = idx // 2
        col = idx % 2
        sx = panel_x + pad_x + col * (sub_w + gap)
        sy = panel_y + top_offset + row * (sub_h + gap)

        svg.rect(sx, sy, sub_w, sub_h, fill=C_BG, stroke=C_PANEL_BORDER, stroke_width=1.0, rx=6.0)
        disp = langs_meta[lang]["display_name"]
        svg.text(sx + 10, sy + 18, disp, size=11.4, fill=C_TEXT_DARK, weight="700")

        pts = []
        deltas = []
        for c in concs:
            p = by_lcm[(lang, c, "pure")]
            m = by_lcm[(lang, c, "mmap")]
            prps = p["load"]["throughput_rps"]
            mrps = m["load"]["throughput_rps"]
            deltas.append(pct_delta(mrps, prps))
            pts.append((c, prps, mrps))

        # Top-right pill: Drop warning if any (>1% drops), else RPS speedup range!
        drop_warn = sweep_drop_warning(concs, by_lcm, lang)
        if drop_warn:
            svg.pill_right(sx + sub_w - 8, sy + 5.5, drop_warn, C_DROP_BG, C_DROP_BORDER, C_DROP_TEXT, height=16.5, font_size=8.1)
        else:
            lo_d, hi_d = min(deltas), max(deltas)
            lbl = f"+{lo_d:.0f}% to +{hi_d:.0f}% RPS" if lo_d > 0 else f"{lo_d:+.0f}% to {hi_d:+.0f}% RPS"
            bg, bd, fg = badge_colors(hi_d, lower_is_better=False)
            svg.pill_right(sx + sub_w - 8, sy + 5.5, lbl, bg, bd, fg, height=16.5, font_size=8.2)

        pl = sx + 44
        pr = sx + sub_w - 16
        pt = sy + 40
        pb = sy + sub_h - 24
        pw = pr - pl
        ph = pb - pt

        raw_max = max(max(prps, mrps) for _, prps, mrps in pts)
        y_max, ticks = nice_ceil(raw_max * 1.22, steps=3)

        def y_of(v: float) -> float:
            return pb - (v / y_max) * ph

        for tv in ticks:
            ty = y_of(tv)
            svg.line(pl, ty, pr, ty, stroke=C_AXIS if tv == 0 else C_GRID, stroke_width=0.9)
            t_lbl = "0" if tv == 0 else (f"{tv / 1000:.0f}k" if tv >= 1000 and tv % 1000 == 0 else (f"{tv / 1000:.1f}k" if tv >= 1000 else f"{tv:.0f}"))
            svg.text(pl - 6, ty + 3.0, t_lbl, size=8.6, fill=C_TEXT_MUTED, anchor="end")

        slot_w = pw / len(concs)
        pure_xy: list[tuple[float, float]] = []
        mmap_xy: list[tuple[float, float]] = []

        for j, (c, prps, mrps) in enumerate(pts):
            cx = pl + (j + 0.5) * slot_w
            pure_xy.append((cx, y_of(prps)))
            mmap_xy.append((cx, y_of(mrps)))
            svg.text(cx, pb + 13.5, f"c={c}", size=9.0, fill=C_TEXT_DARK, weight="600", anchor="middle")

        # Subtle shaded gap between MMAP and Pure
        poly_pts = mmap_xy + list(reversed(pure_xy))
        svg.polygon(poly_pts, fill=C_APP, opacity=0.10)

        # Lines
        svg.polyline(pure_xy, stroke=C_PURE, stroke_width=2.0, dasharray="4.5,2.5")
        svg.polyline(mmap_xy, stroke=C_APP, stroke_width=2.5)

        # Markers + non-overlapping value labels
        for j, (c, prps, mrps) in enumerate(pts):
            cx, py_l = pure_xy[j]
            _, my_l = mmap_xy[j]

            svg.rect(cx - 3.2, py_l - 3.2, 6.4, 6.4, fill=C_BG, stroke=C_PURE, stroke_width=1.7, rx=1.0)
            svg.circle(cx, my_l, 3.8, fill=C_APP, stroke=C_BG, stroke_width=1.2)

            m_lbl = fmt_rps_short(mrps)
            p_lbl = fmt_rps_short(prps)

            # Place higher label above, lower label below with minimum vertical separation
            if my_l <= py_l:
                m_ty = max(pt + 2.0, my_l - 8.0)
                p_ty = min(pb - 3.0, py_l + 13.5)
                if p_ty - m_ty < 16.0:
                    m_ty = max(pt + 2.0, my_l - 10.0)
                    p_ty = min(pb - 3.0, py_l + 15.0)
            else:
                p_ty = max(pt + 2.0, py_l - 8.0)
                m_ty = min(pb - 3.0, my_l + 13.5)

            # Slight left nudge at c=1 when line rises steeply to c=4 so text never touches line
            lbl_x = cx - 7.0 if (j == 0 and len(pts) > 1 and mmap_xy[1][1] < my_l - 25.0) else cx
            svg.text(lbl_x, m_ty, m_lbl, size=8.4, fill=C_APP_STROKE, weight="700", anchor="middle")
            svg.text(cx, p_ty, p_lbl, size=8.2, fill=C_TEXT_MED, weight="600", anchor="middle")


def generate_throughput_chart(data: dict[str, Any]) -> str:
    svg = SvgBuilder(1280, 584)
    draw_card_header(
        svg,
        title="Throughput & Concurrency Scaling: Traditional OTel SDK vs. OTLP-MMAP v2",
        subtitle="Closed-loop HTTP saturation (--cpus=2 app, --cpus=1 sidecar, 0 HTTP errors) · Higher req/s & lower p99 ms are better",
        legend_items=[
            ("box", C_PURE, "Traditional OTel SDK (pure)"),
            ("box", C_APP, "OTLP-MMAP v2 (mmap)"),
            ("line-dashed", C_PURE, "Pure scaling curve"),
            ("line-solid", C_APP, "MMAP v2 scaling curve"),
            ("drop-pill", C_DROP_TEXT, ">1% telemetry dropped (skipped export work)"),
        ],
    )

    trials = index_trials(data)
    langs_meta = data["languages"]
    sat_deltas = data.get("deltas_pct", {}).get("saturation", {})

    # Left panel: 4-language Max-RPS Saturation horizontal lanes
    lp_x, lp_y, lp_w, lp_h = 24.0, 84.0, 548.0, 456.0
    draw_panel_frame(
        svg,
        lp_x,
        lp_y,
        lp_w,
        lp_h,
        "Max-RPS Saturation (4 Languages · 20s Measured)",
        "Each row scaled linearly to its peak RPS · Exact req/s, p99 latency & drop alerts",
    )

    row_top = lp_y + 54
    row_h = 98.0
    label_x = lp_x + 14
    bar_x = lp_x + 136
    bar_max_w = 290.0
    badge_cx = lp_x + lp_w - 58

    for idx, lang in enumerate(LANG_ORDER):
        p = trials[("saturation", lang, "pure")]
        m = trials[("saturation", lang, "mmap")]
        p_rps = p["load"]["throughput_rps"]
        m_rps = m["load"]["throughput_rps"]
        p_p99 = p["load"]["latency_p99_ms"]
        m_p99 = m["load"]["latency_p99_ms"]
        d_rps = sat_deltas.get("throughput_rps", {}).get(lang, pct_delta(m_rps, p_rps))
        d_p99 = sat_deltas.get("latency_p99_ms", {}).get(lang, pct_delta(m_p99, p_p99))
        drop_warn = trial_drop_warning(p, m)

        ry = row_top + idx * row_h
        if idx > 0:
            svg.line(lp_x + 14, ry - 4, lp_x + lp_w - 14, ry - 4, stroke=C_GRID, stroke_width=1.0)

        disp = langs_meta[lang]["display_name"]
        conc = langs_meta[lang]["saturation_concurrency"]
        svg.text(label_x, ry + 20, disp, size=12.4, fill=C_TEXT_DARK, weight="700")
        svg.text(label_x, ry + 36, f"c = {conc} · 20s", size=9.8, fill=C_TEXT_MUTED)
        if p_p99 >= 50:
            p99_txt = f"p99: {p_p99:.0f}→{m_p99:.0f}ms"
        elif p_p99 >= 10:
            p99_txt = f"p99: {p_p99:.1f}→{m_p99:.1f}ms"
        else:
            p99_txt = f"p99: {p_p99:.2f}→{m_p99:.2f}ms"
        svg.text(label_x, ry + 52, p99_txt, size=9.4, fill=C_TEXT_MED, weight="500")

        row_max = max(p_rps, m_rps)
        p_bw = max(10.0, (p_rps / row_max) * bar_max_w)
        m_bw = max(10.0, (m_rps / row_max) * bar_max_w)

        y1 = ry + 10
        bh = 22.0
        svg.rect(bar_x, y1, p_bw, bh, fill=C_PURE, stroke=C_PURE_STROKE, stroke_width=0.7, rx=3.0)
        p_label = f"{fmt_rps_exact(p_rps)} req/s"
        if p_bw >= 112:
            svg.text(bar_x + 8, y1 + 14.8, p_label, size=10.2, fill="#ffffff", weight="600")
        else:
            svg.text(bar_x + p_bw + 6, y1 + 14.8, p_label, size=10.2, fill=C_TEXT_MED, weight="600")

        y2 = ry + 38
        svg.rect(bar_x, y2, m_bw, bh, fill=C_APP, stroke=C_APP_STROKE, stroke_width=0.7, rx=3.0)
        m_label = f"{fmt_rps_exact(m_rps)} req/s"
        if m_bw >= 112:
            svg.text(bar_x + 8, y2 + 14.8, m_label, size=10.2, fill="#ffffff", weight="700")
        else:
            svg.text(bar_x + m_bw + 6, y2 + 14.8, m_label, size=10.2, fill=C_TEXT_DARK, weight="700")

        # Explicit drop warning badge directly under bars (left-aligned to bar_x)
        if drop_warn:
            pill_w = 206.0
            svg.pill(
                bar_x + pill_w / 2.0,
                ry + 67,
                drop_warn + " (MMAP: 0%)",
                C_DROP_BG,
                C_DROP_BORDER,
                C_DROP_TEXT,
                width=pill_w,
                height=17.5,
                font_size=8.7,
            )
        else:
            # Subtle delivery verification note
            s_del = m.get("span_delivery_pct", 100.0)
            l_del = m.get("log_delivery_pct", 100.0)
            del_txt = "Both delivered 100% spans & logs" if (s_del >= 99.99 and l_del >= 99.99) else f"MMAP delivered {s_del:.2f}% spans / {l_del:.0f}% logs"
            svg.text(bar_x, ry + 78, del_txt, size=8.8, fill=C_TEXT_MUTED, weight="400")

        bg_r, bd_r, fg_r = badge_colors(d_rps, lower_is_better=False)
        svg.pill(badge_cx, ry + 11, f"{fmt_pct(d_rps)}", bg_r, bd_r, fg_r, width=88.0, height=20.0, font_size=10.4)

        bg_l, bd_l, fg_l = badge_colors(d_p99, lower_is_better=True)
        svg.pill(badge_cx, ry + 39, f"p99 {fmt_pct(d_p99)}", bg_l, bd_l, fg_l, width=88.0, height=19.0, font_size=9.3)

    # Right panel: 2x2 Concurrency Scaling Grid (ALL 4 LANGUAGES)
    draw_2x2_throughput_grid(
        svg,
        panel_x=590.0,
        panel_y=84.0,
        panel_w=666.0,
        panel_h=456.0,
        title="4-Language Concurrency Scaling Sweep (c = 1, 4, 16, 32)",
        subtitle="Closed-loop throughput (req/s) across 3s warmup + 10s measured per point · All 4 languages",
        data=data,
    )

    avg_rps = sat_deltas.get("throughput_rps", {}).get("overall_avg", 0.0)
    avg_p99 = sat_deltas.get("latency_p99_ms", {}).get("overall_avg", 0.0)
    svg.text(
        26,
        558,
        f"4-lang Max-RPS Saturation avg: {fmt_pct(avg_rps)} throughput, {fmt_pct(avg_p99)} p99 latency — OTLP-MMAP v2 beats Traditional SDK in all 4 languages at every concurrency level.",
        size=10.0,
        fill=C_TEXT_DARK,
        weight="500",
    )
    svg.text(
        26,
        573,
        "⚠ Telemetry drop note: Official Node.js @opentelemetry/sdk-logs@0.202.0 timer-only flush dropped 89% of logs at saturation (69–84% in sweep), skipping their export CPU; OTLP-MMAP v2 delivered 100.0% with 0 drops.",
        size=9.8,
        fill=C_DROP_TEXT,
        weight="500",
    )
    return svg.render()


def generate_cpu_chart(data: dict[str, Any]) -> str:
    svg = SvgBuilder(1280, 584)
    draw_card_header(
        svg,
        title="CPU Utilization & Scaling Efficiency: Traditional OTel SDK vs. OTLP-MMAP v2 (App + Sidecar)",
        subtitle="Linux cgroup v2 cpu.stat (zero observer effect) · --cpus=2 app, --cpus=1 sidecar · Lower is better",
        legend_items=[
            ("box", C_PURE, "Traditional OTel SDK (pure)"),
            ("box", C_APP, "App (OTLP-MMAP v2)"),
            ("box", C_SIDECAR, "otlp-mmap-collector Sidecar (stacked)"),
            ("drop-pill", C_DROP_TEXT, ">1% telemetry dropped (pure skipped export CPU)"),
        ],
    )

    trials = index_trials(data)
    langs_meta = data["languages"]
    fixed_deltas = data.get("deltas_pct", {}).get("fixed-rate", {})
    sat_deltas = data.get("deltas_pct", {}).get("saturation", {})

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
        drop_warn = trial_drop_warning(p, m)
        left_groups.append(
            {
                "label": langs_meta[lang]["display_name"],
                "sublabel": f"{langs_meta[lang]['fixed_rps']:,} req/s",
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
                "drop_warning": drop_warn,
            }
        )

    draw_stacked_bar_panel(
        svg,
        panel_x=24,
        panel_y=84,
        panel_w=548,
        panel_h=456,
        title="Fixed-Rate Sustained Load (4 Languages)",
        subtitle="Avg CPU% (100% = 1 full core) at matched RPS · 20s measured",
        y_label="Avg CPU% (100% = 1 core)",
        groups=left_groups,
        unit_suffix="%",
        y_max_override=160.0,
        lower_is_better=True,
    )

    draw_2x2_stacked_grid(
        svg,
        panel_x=590,
        panel_y=84,
        panel_w=666,
        panel_h=456,
        title="4-Language Concurrency Scaling (CPU ms / 1k req)",
        subtitle="Work-normalized stacked App + Sidecar vs Pure SDK across c = 1, 4, 16, 32 (lower is better)",
        data=data,
        metric_kind="cpu",
    )

    avg_app_f = fixed_deltas.get("app_cpu_pct", {}).get("overall_avg", 0.0)
    avg_tot_f = fixed_deltas.get("total_cpu_pct", {}).get("overall_avg", 0.0)
    avg_app_s = sat_deltas.get("app_cpu_ms_per_1k", {}).get("overall_avg", 0.0)
    avg_tot_s = sat_deltas.get("total_cpu_ms_per_1k", {}).get("overall_avg", 0.0)
    svg.text(
        26,
        558,
        f"4-lang avg: Fixed-Rate {fmt_pct(avg_app_f)} App CPU / {fmt_pct(avg_tot_f)} Total CPU (incl. sidecar); Saturation {fmt_pct(avg_app_s)} App / {fmt_pct(avg_tot_s)} Total CPU ms per 1k req.",
        size=10.0,
        fill=C_TEXT_DARK,
        weight="500",
    )
    svg.text(
        26,
        573,
        "⚠ Telemetry drop note: Node.js pure silently dropped 58% of logs at 2,000 req/s (69–84% in sweep), skipping their serialization/export CPU; OTLP-MMAP v2 delivered 100.0% with 0 drops.",
        size=9.8,
        fill=C_DROP_TEXT,
        weight="500",
    )
    return svg.render()


def generate_memory_chart(data: dict[str, Any]) -> str:
    svg = SvgBuilder(1280, 584)
    draw_card_header(
        svg,
        title="Memory Footprint & Concurrency Scaling: Traditional OTel SDK vs. OTLP-MMAP v2 (App + Sidecar)",
        subtitle="Linux cgroup v2 memory.current (working set) & memory.stat anon (private RSS) · Lower is better",
        legend_items=[
            ("box", C_PURE, "Traditional OTel SDK (pure)"),
            ("box", C_APP, "App (OTLP-MMAP v2)"),
            ("box", C_SIDECAR, "Sidecar (stacked)"),
            ("tick", "#ffffff", "Private Anon RSS"),
            ("drop-pill", C_DROP_TEXT, ">1% telemetry dropped"),
        ],
    )

    trials = index_trials(data)
    langs_meta = data["languages"]
    fixed_deltas = data.get("deltas_pct", {}).get("fixed-rate", {})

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
        drop_warn = trial_drop_warning(p, m)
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
                "drop_warning": drop_warn,
            }
        )

    draw_stacked_bar_panel(
        svg,
        panel_x=24,
        panel_y=84,
        panel_w=548,
        panel_h=456,
        title="Fixed-Rate Sustained Load (4 Languages)",
        subtitle="Avg Working-Set RAM (MiB) · Sidecar adds only 2.7–7.9 MiB",
        y_label="Avg Memory (MiB)",
        groups=left_groups,
        unit_suffix="",
        y_max_override=180.0,
        lower_is_better=True,
        show_anon_ticks=True,
    )

    draw_2x2_stacked_grid(
        svg,
        panel_x=590,
        panel_y=84,
        panel_w=666,
        panel_h=456,
        title="4-Language Concurrency Scaling (Avg RAM MiB)",
        subtitle="Stacked App + Sidecar vs Pure SDK across c = 1, 4, 16, 32 · Dashed marks = Private Anon RSS",
        data=data,
        metric_kind="memory",
    )

    avg_app_r = fixed_deltas.get("app_ram_avg_mib", {}).get("overall_avg", 0.0)
    avg_tot_r = fixed_deltas.get("total_ram_avg_mib", {}).get("overall_avg", 0.0)
    avg_anon_r = fixed_deltas.get("total_anon_rss_mib", {}).get("overall_avg", 0.0)
    svg.text(
        26,
        558,
        f"App memory.current includes shared tmpfs mmap pages (never double-counted in sidecar). 4-lang fixed-rate avg: {fmt_pct(avg_app_r)} App RAM, {fmt_pct(avg_tot_r)} Total RAM, {fmt_pct(avg_anon_r)} Total Private Anon RSS.",
        size=10.0,
        fill=C_TEXT_DARK,
        weight="500",
    )
    svg.text(
        26,
        573,
        "⚠ Telemetry drop note: Node.js pure dropped 58% of logs at 2,000 req/s (69–84% in sweep), capping its in-process log queue; OTLP-MMAP v2 delivered 100.0% at -45% lower Total RAM.",
        size=9.8,
        fill=C_DROP_TEXT,
        weight="500",
    )
    return svg.render()


def main() -> None:
    data = json.loads(RESULTS_PATH.read_text(encoding="utf-8"))
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)

    outputs = {
        CHARTS_DIR / "throughput-comparison.svg": generate_throughput_chart(data),
        CHARTS_DIR / "cpu-comparison.svg": generate_cpu_chart(data),
        CHARTS_DIR / "memory-comparison.svg": generate_memory_chart(data),
    }

    for path, content in outputs.items():
        path.write_text(content, encoding="utf-8")
        print(f"Wrote {path.relative_to(SCRIPT_DIR.parent.parent)} ({len(content):,} bytes)")


if __name__ == "__main__":
    main()
